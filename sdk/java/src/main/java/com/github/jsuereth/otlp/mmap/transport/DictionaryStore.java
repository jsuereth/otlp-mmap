package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.StampedLock;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Pure binary Dictionary v2 writer, reader, and interning cache (Spec Section 9).
 *
 * <p>Operates on a slice of the single {@code FileChannel.map} {@link MemorySegment} in steady state,
 * and grows the dictionary region exponentially up to {@code max_dict_bytes} if needed.
 */
public final class DictionaryStore implements AutoCloseable {

    public static final int MAX_STRING_CACHE_SIZE = 16_384;
    public static final int MAX_ENTITY_CACHE_SIZE = 4_096;
    static final long DEFAULT_WRITE_LOCK_TIMEOUT_NS = 50_000_000L; // 50 ms

    private final FileChannel channel;
    private final long dictOffset;
    private final long maxDictBytes;
    private final int maxInternedAttrSets;
    private final StampedLock lifecycleLock;
    private final AtomicBoolean closing;
    private final AtomicBoolean unmapped;
    private final long writeLockTimeoutNs;
    private final ReentrantLock localLock = new ReentrantLock();

    // Initially a slice of the single file MemorySegment; replaced only on rare exponential growth.
    // Grown mappings use tracked Arena.ofShared() instances closed deterministically in close().
    private volatile MemorySegment dictSegment;
    private final List<Arena> grownArenas = new ArrayList<>();

    // Bounded steady-state lock-free interning caches
    private final ConcurrentHashMap<String, Integer> stringCache = new ConcurrentHashMap<>();
    private final AtomicInteger stringCacheSize = new AtomicInteger(0);
    private final ConcurrentHashMap<Integer, String> reverseStringCache = new ConcurrentHashMap<>();
    private final AtomicInteger reverseStringCacheSize = new AtomicInteger(0);
    private final ConcurrentHashMap<DictionaryCodec.ResourceEntry, Integer> resourceCache = new ConcurrentHashMap<>();
    private final AtomicInteger resourceCacheSize = new AtomicInteger(0);
    private final ConcurrentHashMap<DictionaryCodec.ScopeEntry, Integer> scopeCache = new ConcurrentHashMap<>();
    private final AtomicInteger scopeCacheSize = new AtomicInteger(0);
    private final ConcurrentHashMap<DictionaryCodec.MetricRefEntry, Integer> metricCache = new ConcurrentHashMap<>();
    private final AtomicInteger metricCacheSize = new AtomicInteger(0);
    private final ConcurrentHashMap<List<AnyValue.TlvAttr>, Integer> attrSetCache = new ConcurrentHashMap<>();
    private final AtomicInteger attrSetCacheSize = new AtomicInteger(0);

    public DictionaryStore(
            FileChannel channel,
            MemorySegment initialDictSegment,
            long dictOffset,
            long maxDictBytes,
            int maxInternedAttrSets,
            boolean initializeHeader) {
        this(channel, initialDictSegment, dictOffset, maxDictBytes, maxInternedAttrSets, initializeHeader,
                new StampedLock(), new AtomicBoolean(false), new AtomicBoolean(false), DEFAULT_WRITE_LOCK_TIMEOUT_NS);
    }

    DictionaryStore(
            FileChannel channel,
            MemorySegment initialDictSegment,
            long dictOffset,
            long maxDictBytes,
            int maxInternedAttrSets,
            boolean initializeHeader,
            StampedLock lifecycleLock,
            AtomicBoolean closing,
            AtomicBoolean unmapped,
            long writeLockTimeoutNs) {
        this.channel = channel;
        this.dictSegment = initialDictSegment;
        this.dictOffset = dictOffset;
        this.maxDictBytes = maxDictBytes == 0L ? DEFAULT_MAX_DICT_BYTES : maxDictBytes;
        this.maxInternedAttrSets = Math.max(0, maxInternedAttrSets);
        this.lifecycleLock = lifecycleLock;
        this.closing = closing;
        this.unmapped = unmapped;
        this.writeLockTimeoutNs = Math.max(1_000_000L, writeLockTimeoutNs);

        if (initializeHeader) {
            WireBuffer.putZeroes(initialDictSegment, 0, DICT_HEADER_SIZE);
            Atomics.setLongOpaque(initialDictSegment, DICT_END_OFF, DICT_HEADER_SIZE);
            Atomics.setLongOpaque(initialDictSegment, DICT_NUM_ENTRIES_OFF, 0L);
            Atomics.setLongOpaque(initialDictSegment, DICT_CAPACITY_OFF, initialDictSegment.byteSize());
            Atomics.setIntOpaque(initialDictSegment, DICT_WRITE_LOCK_OFF, 0);
        }
    }

    public long endOffset() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongAcquire(dictSegment, DICT_END_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long numEntries() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongAcquire(dictSegment, DICT_NUM_ENTRIES_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long capacity() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongAcquire(dictSegment, DICT_CAPACITY_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public MemorySegment segment() {
        return dictSegment;
    }

    /**
     * Interns a UTF-8 string into Dictionary v2. Empty string always maps to offset {@code 0}.
     */
    public int internString(String value) {
        if (value == null || value.isEmpty()) {
            return 0;
        }
        Integer cached = stringCache.get(value);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(new DictionaryCodec.StringEntry(value));
        if (stringCacheSize.get() < MAX_STRING_CACHE_SIZE) {
            Integer existing = stringCache.putIfAbsent(value, ref);
            if (existing != null) {
                return existing;
            }
            stringCacheSize.incrementAndGet();
            if (reverseStringCacheSize.get() < MAX_STRING_CACHE_SIZE
                    && reverseStringCache.putIfAbsent(ref, value) == null) {
                reverseStringCacheSize.incrementAndGet();
            }
        }
        return ref;
    }

    public int internResource(DictionaryCodec.ResourceEntry resource) {
        Integer cached = resourceCache.get(resource);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(resource);
        if (resourceCacheSize.get() < MAX_ENTITY_CACHE_SIZE) {
            Integer existing = resourceCache.putIfAbsent(resource, ref);
            if (existing != null) {
                return existing;
            }
            resourceCacheSize.incrementAndGet();
        }
        return ref;
    }

    public int internScope(DictionaryCodec.ScopeEntry scope) {
        Integer cached = scopeCache.get(scope);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(scope);
        if (scopeCacheSize.get() < MAX_ENTITY_CACHE_SIZE) {
            Integer existing = scopeCache.putIfAbsent(scope, ref);
            if (existing != null) {
                return existing;
            }
            scopeCacheSize.incrementAndGet();
        }
        return ref;
    }

    public int internMetric(DictionaryCodec.MetricRefEntry metric) {
        Integer cached = metricCache.get(metric);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(metric);
        if (metricCacheSize.get() < MAX_ENTITY_CACHE_SIZE) {
            Integer existing = metricCache.putIfAbsent(metric, ref);
            if (existing != null) {
                return existing;
            }
            metricCacheSize.incrementAndGet();
        }
        return ref;
    }

    /**
     * Interns a canonical {@code AttributeSet} (sorted ascending by resolved UTF-8 key bytes).
     * Returns {@code 0} if empty, or {@code 0} if cache cap is reached (callers then emit inline attributes).
     */
    public int internAttributeSet(List<AnyValue.TlvAttr> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return 0;
        }
        // Fast path: check cache directly before sorting
        Integer cached = attrSetCache.get(attributes);
        if (cached != null) {
            return cached;
        }
        if (attrSetCacheSize.get() >= maxInternedAttrSets) {
            return 0;
        }
        // Sort ascending by resolved UTF-8 key bytes per spec Section 9.3 Kind 5
        List<AnyValue.TlvAttr> sorted = canonicalizeAttributes(attributes);
        cached = attrSetCache.get(sorted);
        if (cached != null) {
            return cached;
        }
        if (attrSetCacheSize.get() >= maxInternedAttrSets) {
            return 0;
        }
        try {
            int ref = appendEntry(new DictionaryCodec.AttributeSetEntry(sorted));
            if (attrSetCacheSize.get() < maxInternedAttrSets) {
                Integer existing = attrSetCache.putIfAbsent(sorted, ref);
                if (existing != null) {
                    return existing;
                }
                attrSetCacheSize.incrementAndGet();
            }
            return ref;
        } catch (WireException e) {
            if (e.code() == WireException.Code.DICTIONARY_FULL) {
                return 0;
            }
            throw e;
        }
    }

    private List<AnyValue.TlvAttr> canonicalizeAttributes(List<AnyValue.TlvAttr> attrs) {
        if (attrs.size() <= 1) {
            return List.copyOf(attrs);
        }
        List<AnyValue.TlvAttr> copy = new ArrayList<>(attrs);
        copy.sort(Comparator.comparing(a -> resolveKeyForSort((int) a.keyRef())));
        return List.copyOf(copy);
    }

    private String resolveKeyForSort(int keyRef) {
        String s = reverseStringCache.get(keyRef);
        if (s != null) {
            return s;
        }
        if (keyRef >= DICT_HEADER_SIZE) {
            DictionaryCodec.Entry e = readEntry(keyRef);
            if (e instanceof DictionaryCodec.StringEntry se) {
                if (reverseStringCacheSize.get() < MAX_STRING_CACHE_SIZE
                        && reverseStringCache.putIfAbsent(keyRef, se.value()) == null) {
                    reverseStringCacheSize.incrementAndGet();
                }
                return se.value();
            }
        }
        return "";
    }

    /**
     * Appends an immutable entry to Dictionary v2 following the Spec Section 9.1 writer protocol.
     *
     * @return dictionary-relative byte offset of the new entry (always >= 64 and 8-byte aligned)
     */
    public int appendEntry(DictionaryCodec.Entry entry) {
        int payloadLen = DictionaryCodec.estimatePayloadSize(entry);
        if (payloadLen < 0) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Invalid dictionary payload length: " + payloadLen);
        }
        long entryLenLong = (long) DICT_ENTRY_ENVELOPE_SIZE + (long) payloadLen;
        long alignedLenLong = alignUp(entryLenLong, 8L);
        if (alignedLenLong > Integer.MAX_VALUE || alignedLenLong > maxDictBytes) {
            throw new WireException(
                    WireException.Code.DICTIONARY_FULL,
                    "Dictionary entry (" + alignedLenLong + ") exceeds max_dict_bytes (" + maxDictBytes + ")");
        }

        if (closing.get() || unmapped.get()) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary is closed");
        }
        // Acquire localLock BEFORE lifecycleLock.readLock() so waiters queued on localLock
        // do not hold lifecycleLock.readLock() and create a shutdown convoy against MmapFile.close().
        localLock.lock();
        try {
            if (closing.get() || unmapped.get()) {
                throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary is closed");
            }
            long stamp = lifecycleLock.readLock();
            try {
                if (closing.get() || unmapped.get()) {
                    throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary is closed");
                }
                if (!acquireSharedWriteLock()) {
                    throw new WireException(
                            WireException.Code.DICTIONARY_FULL,
                            "Timed out or closed waiting for dictionary write_lock");
                }
                try {
                    MemorySegment seg = dictSegment;
                    long end = Atomics.getLongOpaque(seg, DICT_END_OFF);
                    long cap = Atomics.getLongOpaque(seg, DICT_CAPACITY_OFF);
                    long neededEnd;
                    try {
                        neededEnd = Math.addExact(end, alignedLenLong);
                    } catch (ArithmeticException overflow) {
                        throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary offset overflow");
                    }

                    if (neededEnd > maxDictBytes) {
                        throw new WireException(
                                WireException.Code.DICTIONARY_FULL,
                                "Dictionary append (" + neededEnd + ") exceeds max_dict_bytes (" + maxDictBytes + ")");
                    }
                    if (neededEnd > cap) {
                        seg = growDictionary(neededEnd, cap);
                    }
                    if (end < 0L || end > Integer.MAX_VALUE) {
                        throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary offset exceeds 32-bit ref");
                    }

                    // Write payload + 0..7 B zero pad + metadata before publishing entry_len
                    long payloadEnd = DictionaryCodec.encodePayload(seg, end + DICT_ENTRY_ENVELOPE_SIZE, neededEnd, entry);
                    long actualEntryLenLong = payloadEnd - end;
                    if (actualEntryLenLong < DICT_ENTRY_ENVELOPE_SIZE || actualEntryLenLong > Integer.MAX_VALUE) {
                        throw new WireException(WireException.Code.DICTIONARY_FULL, "Invalid encoded dictionary entry length");
                    }
                    int actualEntryLen = (int) actualEntryLenLong;
                    long actualAlignedLen = alignUp(actualEntryLenLong, 8L);
                    WireBuffer.putZeroes(seg, payloadEnd, actualAlignedLen - actualEntryLenLong);
                    WireBuffer.putU8(seg, end + 4, entry.kind());
                    WireBuffer.putU8(seg, end + 5, 0);
                    WireBuffer.putU16(seg, end + 6, 0);

                    // Publish entry_len with Release, update num_entries, advance end with Release
                    Atomics.setIntRelease(seg, end, actualEntryLen);
                    long count = Atomics.getLongOpaque(seg, DICT_NUM_ENTRIES_OFF);
                    Atomics.setLongOpaque(seg, DICT_NUM_ENTRIES_OFF, count + 1L);
                    Atomics.setLongRelease(seg, DICT_END_OFF, end + actualAlignedLen);
                    return (int) end;
                } finally {
                    releaseSharedWriteLock();
                }
            } finally {
                lifecycleLock.unlockRead(stamp);
            }
        } finally {
            localLock.unlock();
        }
    }

    private boolean acquireSharedWriteLock() {
        MemorySegment seg = dictSegment;
        if (Atomics.casInt(seg, DICT_WRITE_LOCK_OFF, 0, 1)) {
            return true;
        }
        // Phase 1: short bounded spin
        for (int spin = 0; spin < 64; spin++) {
            if (closing.get() || unmapped.get()) {
                return false;
            }
            Thread.onSpinWait();
            seg = dictSegment;
            if (Atomics.casInt(seg, DICT_WRITE_LOCK_OFF, 0, 1)) {
                return true;
            }
        }
        // Phase 2: bounded exponential park backoff until timeout
        long deadline = System.nanoTime() + writeLockTimeoutNs;
        long parkNanos = 50_000L; // 50 us, doubling up to 1 ms
        while (System.nanoTime() < deadline) {
            if (closing.get() || unmapped.get()) {
                return false;
            }
            LockSupport.parkNanos(parkNanos);
            parkNanos = Math.min(parkNanos * 2L, 1_000_000L);
            seg = dictSegment;
            if (Atomics.casInt(seg, DICT_WRITE_LOCK_OFF, 0, 1)) {
                return true;
            }
        }
        return false;
    }

    private void releaseSharedWriteLock() {
        Atomics.setIntRelease(dictSegment, DICT_WRITE_LOCK_OFF, 0);
    }

    private MemorySegment growDictionary(long neededEnd, long currentCap) {
        if (channel == null) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "In-memory dictionary cannot grow past " + currentCap);
        }
        long newCap = currentCap;
        while (newCap < neededEnd) {
            long doubled = newCap * 2L;
            newCap = doubled <= newCap ? maxDictBytes : Math.min(doubled, maxDictBytes);
        }
        try {
            long aligned = Math.addExact(newCap, 4095L) & ~4095L;
            newCap = Math.min(aligned, maxDictBytes);
        } catch (ArithmeticException overflow) {
            newCap = maxDictBytes;
        }
        if (neededEnd > newCap) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary cannot grow to " + neededEnd);
        }
        long newFileSize;
        try {
            newFileSize = Math.addExact(dictOffset, newCap);
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary file size overflow");
        }
        Arena grownArena = null;
        try {
            // Extend file by writing a zero byte at newFileSize - 1 (OS zero-fills intermediate pages)
            ByteBuffer zero = ByteBuffer.allocate(1);
            while (zero.hasRemaining()) {
                channel.write(zero, newFileSize - 1L);
            }
            // Track grown Arena.ofShared() views so MmapFile.close() deterministically unmaps them
            grownArena = Arena.ofShared();
            MemorySegment grown = channel.map(FileChannel.MapMode.READ_WRITE, dictOffset, newCap, grownArena);
            grownArenas.add(grownArena);
            Atomics.setLongRelease(grown, DICT_CAPACITY_OFF, newCap);
            this.dictSegment = grown;
            return grown;
        } catch (IOException | RuntimeException e) {
            if (grownArena != null) {
                try { grownArena.close(); } catch (Exception ignored) {}
            }
            if (e instanceof WireException we) {
                throw we;
            }
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Failed to grow dictionary file", e);
        }
    }

    /**
     * Decodes a dictionary entry at dictionary-relative offset {@code ref} (Spec Section 9.1 reader protocol).
     */
    public DictionaryCodec.Entry readEntry(int ref) {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                throw new WireException(WireException.Code.INVALID_DICTIONARY_REF, "Dictionary is closed");
            }
            return readEntry(dictSegment, Integer.toUnsignedLong(ref));
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public static DictionaryCodec.Entry readEntry(MemorySegment dictSeg, long ref) {
        long curEnd = Atomics.getLongAcquire(dictSeg, DICT_END_OFF);
        if (ref < DICT_HEADER_SIZE || (ref % 8) != 0 || ref + DICT_ENTRY_ENVELOPE_SIZE > curEnd) {
            throw new WireException(
                    WireException.Code.INVALID_DICTIONARY_REF,
                    "Invalid dict ref " + ref + " (dict.end=" + curEnd + ")");
        }
        int entryLen = Atomics.getIntAcquire(dictSeg, ref);
        if (entryLen < DICT_ENTRY_ENVELOPE_SIZE || ref + entryLen > curEnd) {
            throw new WireException(
                    WireException.Code.INVALID_DICTIONARY_REF,
                    "Invalid dict entry_len " + entryLen + " at ref " + ref);
        }
        return DictionaryCodec.decodeEntry(dictSeg, ref, curEnd);
    }

    /**
     * Releases all grown shared arenas and clears in-process caches.
     * Caller ({@link MmapFile#close()}) holds the exclusive lifecycle write lock.
     */
    @Override
    public void close() {
        for (Arena a : grownArenas) {
            try {
                a.close();
            } catch (Exception ignored) {}
        }
        grownArenas.clear();
        stringCache.clear();
        stringCacheSize.set(0);
        reverseStringCache.clear();
        reverseStringCacheSize.set(0);
        resourceCache.clear();
        resourceCacheSize.set(0);
        scopeCache.clear();
        scopeCacheSize.set(0);
        metricCache.clear();
        metricCacheSize.set(0);
        attrSetCache.clear();
        attrSetCacheSize.set(0);
    }

    /**
     * Returns cached map size for diagnostics/tests.
     */
    public Map<String, Integer> stringCacheView() {
        return Map.copyOf(stringCache);
    }

    public int reverseStringCacheSize() {
        return reverseStringCache.size();
    }

    public int scopeCacheSize() {
        return scopeCache.size();
    }

    public int metricCacheSize() {
        return metricCache.size();
    }

    public int grownArenaCount() {
        return grownArenas.size();
    }
}
