package io.opentelemetry.mmap.transport;

import io.opentelemetry.mmap.wire.AnyValue;
import io.opentelemetry.mmap.wire.DictionaryCodec;
import io.opentelemetry.mmap.wire.WireBuffer;
import io.opentelemetry.mmap.wire.WireException;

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
import java.util.concurrent.locks.ReentrantLock;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Pure binary Dictionary v2 writer, reader, and interning cache (Spec Section 9).
 *
 * <p>Operates on a slice of the single {@code FileChannel.map} {@link MemorySegment} in steady state,
 * and grows the dictionary region exponentially up to {@code max_dict_bytes} if needed.
 */
public final class DictionaryStore {

    private final FileChannel channel;
    private final long dictOffset;
    private final long maxDictBytes;
    private final int maxInternedAttrSets;
    private final ReentrantLock localLock = new ReentrantLock();

    // Initially a slice of the single file MemorySegment; replaced only on rare exponential growth
    private volatile MemorySegment dictSegment;

    // Steady-state lock-free interning caches
    private final ConcurrentHashMap<String, Integer> stringCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<DictionaryCodec.ResourceEntry, Integer> resourceCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<DictionaryCodec.ScopeEntry, Integer> scopeCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<DictionaryCodec.MetricRefEntry, Integer> metricCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<List<AnyValue.TlvAttr>, Integer> attrSetCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, String> reverseStringCache = new ConcurrentHashMap<>();

    public DictionaryStore(
            FileChannel channel,
            MemorySegment initialDictSegment,
            long dictOffset,
            long maxDictBytes,
            int maxInternedAttrSets,
            boolean initializeHeader) {
        this.channel = channel;
        this.dictSegment = initialDictSegment;
        this.dictOffset = dictOffset;
        this.maxDictBytes = maxDictBytes == 0L ? DEFAULT_MAX_DICT_BYTES : maxDictBytes;
        this.maxInternedAttrSets = maxInternedAttrSets;

        if (initializeHeader) {
            WireBuffer.putZeroes(initialDictSegment, 0, DICT_HEADER_SIZE);
            Atomics.setLongOpaque(initialDictSegment, DICT_END_OFF, DICT_HEADER_SIZE);
            Atomics.setLongOpaque(initialDictSegment, DICT_NUM_ENTRIES_OFF, 0L);
            Atomics.setLongOpaque(initialDictSegment, DICT_CAPACITY_OFF, initialDictSegment.byteSize());
            Atomics.setIntOpaque(initialDictSegment, DICT_WRITE_LOCK_OFF, 0);
        }
    }

    public long endOffset() {
        return Atomics.getLongAcquire(dictSegment, DICT_END_OFF);
    }

    public long numEntries() {
        return Atomics.getLongAcquire(dictSegment, DICT_NUM_ENTRIES_OFF);
    }

    public long capacity() {
        return Atomics.getLongAcquire(dictSegment, DICT_CAPACITY_OFF);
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
        Integer existing = stringCache.putIfAbsent(value, ref);
        if (existing != null) {
            return existing;
        }
        reverseStringCache.put(ref, value);
        return ref;
    }

    public int internResource(DictionaryCodec.ResourceEntry resource) {
        Integer cached = resourceCache.get(resource);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(resource);
        Integer existing = resourceCache.putIfAbsent(resource, ref);
        return existing != null ? existing : ref;
    }

    public int internScope(DictionaryCodec.ScopeEntry scope) {
        Integer cached = scopeCache.get(scope);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(scope);
        Integer existing = scopeCache.putIfAbsent(scope, ref);
        return existing != null ? existing : ref;
    }

    public int internMetric(DictionaryCodec.MetricRefEntry metric) {
        Integer cached = metricCache.get(metric);
        if (cached != null) {
            return cached;
        }
        int ref = appendEntry(metric);
        Integer existing = metricCache.putIfAbsent(metric, ref);
        return existing != null ? existing : ref;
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
        if (attrSetCache.size() >= maxInternedAttrSets) {
            return 0;
        }
        // Sort ascending by resolved UTF-8 key bytes per spec Section 9.3 Kind 5
        List<AnyValue.TlvAttr> sorted = canonicalizeAttributes(attributes);
        cached = attrSetCache.get(sorted);
        if (cached != null) {
            return cached;
        }
        try {
            int ref = appendEntry(new DictionaryCodec.AttributeSetEntry(sorted));
            Integer existing = attrSetCache.putIfAbsent(sorted, ref);
            return existing != null ? existing : ref;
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
                reverseStringCache.put(keyRef, se.value());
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
        int entryLen = DICT_ENTRY_ENVELOPE_SIZE + payloadLen;
        int alignedLen = alignUp(entryLen, 8);

        localLock.lock();
        try {
            acquireSharedWriteLock();
            try {
                MemorySegment seg = dictSegment;
                long end = Atomics.getLongOpaque(seg, DICT_END_OFF);
                long cap = Atomics.getLongOpaque(seg, DICT_CAPACITY_OFF);
                long neededEnd = end + alignedLen;

                if (neededEnd > maxDictBytes) {
                    throw new WireException(
                            WireException.Code.DICTIONARY_FULL,
                            "Dictionary append (" + neededEnd + ") exceeds max_dict_bytes (" + maxDictBytes + ")");
                }
                if (neededEnd > cap) {
                    seg = growDictionary(neededEnd, cap);
                }
                if (end > Integer.MAX_VALUE) {
                    throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary offset exceeds 32-bit ref");
                }

                // Write payload + 0..7 B zero pad + metadata before publishing entry_len
                long payloadEnd = DictionaryCodec.encodePayload(seg, end + DICT_ENTRY_ENVELOPE_SIZE, neededEnd, entry);
                int actualEntryLen = (int) (payloadEnd - end);
                int actualAlignedLen = alignUp(actualEntryLen, 8);
                WireBuffer.putZeroes(seg, payloadEnd, actualAlignedLen - actualEntryLen);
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
            localLock.unlock();
        }
    }

    private void acquireSharedWriteLock() {
        MemorySegment seg = dictSegment;
        while (!Atomics.casInt(seg, DICT_WRITE_LOCK_OFF, 0, 1)) {
            Thread.onSpinWait();
            seg = dictSegment;
        }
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
        newCap = alignUp(newCap, 4096L);
        if (newCap > maxDictBytes) {
            newCap = maxDictBytes;
        }
        if (neededEnd > newCap) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Dictionary cannot grow to " + neededEnd);
        }
        try {
            long newFileSize = dictOffset + newCap;
            // Extend file by writing a zero byte at newFileSize - 1 (OS zero-fills intermediate pages)
            ByteBuffer zero = ByteBuffer.allocate(1);
            while (zero.hasRemaining()) {
                channel.write(zero, newFileSize - 1L);
            }
            // Use Arena.ofAuto() for grown dictionary views so concurrent readers never observe UAF
            MemorySegment grown = channel.map(FileChannel.MapMode.READ_WRITE, dictOffset, newCap, Arena.ofAuto());
            Atomics.setLongRelease(grown, DICT_CAPACITY_OFF, newCap);
            this.dictSegment = grown;
            return grown;
        } catch (IOException e) {
            throw new WireException(WireException.Code.DICTIONARY_FULL, "Failed to grow dictionary file", e);
        }
    }

    /**
     * Decodes a dictionary entry at dictionary-relative offset {@code ref} (Spec Section 9.1 reader protocol).
     */
    public DictionaryCodec.Entry readEntry(int ref) {
        return readEntry(dictSegment, Integer.toUnsignedLong(ref));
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
     * Returns cached map size for diagnostics/tests.
     */
    public Map<String, Integer> stringCacheView() {
        return Map.copyOf(stringCache);
    }
}
