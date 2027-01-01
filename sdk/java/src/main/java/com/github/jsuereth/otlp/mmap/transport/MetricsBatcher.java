package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.lang.foreign.MemorySegment;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Bounded Codec {@code 0x02} Columnar SoA micro-batcher for Metrics:
 * enforces {@code <= 256} rows, {@code <= 4096} total attrs, {@code <= min(maxFrameSize, 8192)} bytes,
 * a {@code <= 2 ms} daemon flush timer, and a JVM shutdown hook.
 *
 * <p>Uses per-platform-thread primitive columnar staging buffers (zero global lock, zero heap allocation)
 * for steady-state {@code attr_set_ref} rows without exemplars or inline attributes, and a bounded fallback
 * staging buffer for inline-attribute, exemplar, and virtual-thread rows.
 */
public final class MetricsBatcher implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(MetricsBatcher.class.getName());
    private static final int DEFAULT_FAST_BATCH_CAP = 128;

    private final RateLimitedLogger rateLimitedLog = new RateLimitedLogger(LOG);

    private final LaneWriter metricsLane;
    private final int maxFrameSize;
    private final int fastBatchCap;
    private final long minDaemonFlushAgeNs;

    // Fast path: strong refs in activeBuffers (cleared on close()); ThreadLocal holds WeakReference
    // so closed MetricsBatcher staging buffers are immediately GC-able in thread pools.
    private final Set<ThreadBuffer> activeBuffers = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<WeakReference<ThreadBuffer>> threadBuffer = new ThreadLocal<>();

    // Fallback path: inline-attribute, exemplar, and virtual-thread rows
    private final ReentrantLock fallbackLock = new ReentrantLock();
    private final List<Codec02.MetricRow> fallbackPending = new ArrayList<>(64);
    private int fallbackPendingAttrs = 0;
    private int fallbackEstimatedBytes = FRAME_ENVELOPE_SIZE + SOA_BATCH_HEADER_SIZE;
    private long fallbackFirstPendingNanos = 0L;
    private final MemorySegment fallbackScratch;
    private final AtomicInteger fallbackSuppressDepth = new AtomicInteger(0);

    private final ScheduledFuture<?> flushTask;
    private final Thread shutdownHook;
    private volatile boolean closed = false;

    public MetricsBatcher(
            LaneWriter metricsLane,
            ScheduledExecutorService daemonScheduler,
            long flushIntervalMs) {
        this.metricsLane = metricsLane;
        this.maxFrameSize = Math.min(metricsLane.maxFrameSize(), MAX_SOA_FRAME_SIZE);
        // Worst-case bytes per primitive row (no inline attrs, no exemplar):
        // 8(val) + 8(ts64) + 4(metric_ref) + 4(attr_set_ref) + 1(row_flags) = 25 B,
        // plus 8(envelope) + 32(header) + up to 16(section alignment padding) = 56 B.
        int maxSafeRows = Math.max(1, (this.maxFrameSize - (FRAME_ENVELOPE_SIZE + SOA_BATCH_HEADER_SIZE + 16)) / 25);
        this.fastBatchCap = Math.min(DEFAULT_FAST_BATCH_CAP, maxSafeRows);
        this.fallbackScratch = MemorySegment.ofArray(new byte[this.maxFrameSize]);

        // When flushIntervalMs >= 2, poll every 1ms and only flush buffers aged >= 1ms:
        // keeps worst-case flush latency strictly <= 2ms (Spec Section 2.1) while avoiding
        // hijacking brand-new microsecond-old buffers mid-burst into MPSC.
        long daemonPeriodMs;
        if (flushIntervalMs >= 2L) {
            this.minDaemonFlushAgeNs = 1_000_000L;
            daemonPeriodMs = 1L;
        } else {
            this.minDaemonFlushAgeNs = 0L;
            daemonPeriodMs = Math.max(1L, flushIntervalMs);
        }

        this.flushTask = daemonScheduler.scheduleAtFixedRate(
                this::flushFromDaemonQuietly,
                daemonPeriodMs,
                daemonPeriodMs,
                TimeUnit.MILLISECONDS);

        this.shutdownHook = Thread.ofPlatform()
                .name("otlp-mmap-metrics-shutdown")
                .unstarted(this::flushQuietly);
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // JVM already shutting down
        }
    }

    private ThreadBuffer getOrCreateThreadBuffer() {
        WeakReference<ThreadBuffer> ref = threadBuffer.get();
        ThreadBuffer buf = ref != null ? ref.get() : null;
        if (buf != null && !buf.released) {
            return buf;
        }
        if (closed) {
            return null;
        }
        if (activeBuffers.size() >= 64) {
            pruneDeadBuffers();
        }
        ThreadBuffer tb = new ThreadBuffer(Thread.currentThread(), fastBatchCap, maxFrameSize);
        activeBuffers.add(tb);
        if (closed) {
            activeBuffers.remove(tb);
            tb.released = true;
            return null;
        }
        threadBuffer.set(new WeakReference<>(tb));
        return tb;
    }

    private void pruneDeadBuffers() {
        for (ThreadBuffer b : activeBuffers) {
            Thread owner = b.owner.get();
            if ((owner == null || !owner.isAlive()) && b.bufLock.tryLock()) {
                try {
                    if (b.count == 0) {
                        activeBuffers.remove(b);
                    }
                } finally {
                    b.bufLock.unlock();
                }
            }
        }
    }

    /**
     * Zero-allocation, lock-free-across-threads fast path for recording a steady-state measurement
     * (no inline attributes, no exemplar) into this platform thread's primitive columnar staging buffer.
     */
    public boolean recordFast(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef) {
        if (closed) {
            return false;
        }
        if (Thread.currentThread().isVirtual()) {
            return recordFallback(new Codec02.MetricRow(
                    metricRef, timeUnixNano, isDouble, valueBits, noRecordedValue, attrSetRef, null, List.of()));
        }

        int rf = 0;
        if (isDouble) rf |= SOA_METRIC_ROW_VAL_IS_DOUBLE;
        if (noRecordedValue) rf |= SOA_METRIC_ROW_NO_RECORDED_VALUE;
        if (attrSetRef != 0) rf |= SOA_METRIC_ROW_USES_ATTR_SET;

        ThreadBuffer buf = getOrCreateThreadBuffer();
        if (buf == null) {
            return false;
        }
        buf.bufLock.lock();
        try {
            if (closed || buf.released) {
                return false;
            }
            int idx = buf.count;
            buf.metricRefs[idx] = metricRef;
            buf.timestamps[idx] = timeUnixNano;
            buf.valueBits[idx] = valueBits;
            buf.attrSetRefs[idx] = attrSetRef;
            buf.rowFlags[idx] = (byte) rf;
            idx++;
            buf.count = idx;
            if (idx == 1) {
                buf.firstPendingNanos = System.nanoTime();
                buf.hasPending = true;
            }
            if (idx >= fastBatchCap) {
                flushThreadBufferLocked(buf, true);
            }
            return true;
        } finally {
            buf.bufLock.unlock();
        }
    }

    /**
     * Records a metric row into the micro-batcher; automatically routes primitive rows to the
     * thread-local fast path and inline-attribute / exemplar rows to the general path.
     */
    public boolean record(Codec02.MetricRow row) {
        if (closed) {
            return false;
        }
        if (row.exemplar() == null && row.attributes().isEmpty() && !Thread.currentThread().isVirtual()) {
            return recordFast(
                    row.metricRef(),
                    row.timeUnixNano(),
                    row.isDouble(),
                    row.valueBits(),
                    row.noRecordedValue(),
                    row.attrSetRef());
        }
        return recordFallback(row);
    }

    private boolean recordFallback(Codec02.MetricRow row) {
        int rowAttrs = row.attributes().size();
        int rowEst = estimateRowBytes(row);

        List<Codec02.MetricRow> toFlush = null;
        fallbackLock.lock();
        try {
            if (closed) {
                return false;
            }
            if (!fallbackPending.isEmpty()
                    && (fallbackPending.size() >= MAX_SOA_ROWS
                            || fallbackPendingAttrs + rowAttrs > MAX_SOA_TOTAL_ATTRS
                            || fallbackEstimatedBytes + rowEst > maxFrameSize)) {
                toFlush = detachFallbackLocked();
            }
            if (fallbackPending.isEmpty()) {
                fallbackFirstPendingNanos = System.nanoTime();
            }
            fallbackPending.add(row);
            fallbackPendingAttrs += rowAttrs;
            fallbackEstimatedBytes += rowEst;
        } finally {
            fallbackLock.unlock();
        }

        if (toFlush != null) {
            emitFallbackBatch(toFlush, false);
        }
        return true;
    }

    /**
     * Suppresses background daemon flushes for the calling thread's staging buffer and fallback
     * buffer while an atomic collection pass (such as {@code collectAsyncInstruments}) is executing.
     */
    public void beginBatchScope() {
        fallbackSuppressDepth.incrementAndGet();
        if (!Thread.currentThread().isVirtual()) {
            ThreadBuffer buf = getOrCreateThreadBuffer();
            if (buf != null) {
                buf.bufLock.lock();
                try {
                    buf.daemonSuppressDepth++;
                } finally {
                    buf.bufLock.unlock();
                }
            }
        }
    }

    /**
     * Ends a batch scope started by {@link #beginBatchScope()}.
     */
    public void endBatchScope() {
        try {
            if (!Thread.currentThread().isVirtual()) {
                WeakReference<ThreadBuffer> ref = threadBuffer.get();
                ThreadBuffer buf = ref != null ? ref.get() : null;
                if (buf != null) {
                    buf.bufLock.lock();
                    try {
                        if (buf.daemonSuppressDepth > 0) {
                            buf.daemonSuppressDepth--;
                        }
                    } finally {
                        buf.bufLock.unlock();
                    }
                }
            }
        } finally {
            fallbackSuppressDepth.updateAndGet(v -> Math.max(0, v - 1));
        }
    }

    /**
     * Deterministically flushes all staged per-thread buffers and fallback rows.
     */
    public void flush() {
        flushFallback(false);
        Thread current = Thread.currentThread();
        for (ThreadBuffer buf : activeBuffers) {
            buf.bufLock.lock();
            try {
                Thread owner = buf.owner.get();
                if (buf.count > 0) {
                    flushThreadBufferLocked(buf, owner == current);
                }
                if ((owner == null || !owner.isAlive()) && buf.count == 0) {
                    activeBuffers.remove(buf);
                }
            } finally {
                buf.bufLock.unlock();
            }
        }
    }

    private void flushFromDaemonQuietly() {
        try {
            long nowNs = minDaemonFlushAgeNs > 0L ? System.nanoTime() : 0L;
            for (ThreadBuffer buf : activeBuffers) {
                if (!buf.hasPending) {
                    Thread owner = buf.owner.get();
                    if ((owner == null || !owner.isAlive()) && buf.bufLock.tryLock()) {
                        try {
                            if (buf.count == 0) {
                                activeBuffers.remove(buf);
                            }
                        } finally {
                            buf.bufLock.unlock();
                        }
                    }
                    continue;
                }
                if (buf.daemonSuppressDepth > 0) {
                    continue;
                }
                if (minDaemonFlushAgeNs > 0L && (nowNs - buf.firstPendingNanos) < minDaemonFlushAgeNs) {
                    continue;
                }
                if (buf.bufLock.tryLock()) {
                    try {
                        if (buf.count > 0
                                && buf.daemonSuppressDepth == 0
                                && (minDaemonFlushAgeNs == 0L
                                        || (System.nanoTime() - buf.firstPendingNanos) >= minDaemonFlushAgeNs)) {
                            // Never lease an SPSC shard on the daemon thread; route to MPSC directly
                            flushThreadBufferLocked(buf, false);
                        }
                    } finally {
                        buf.bufLock.unlock();
                    }
                }
            }
            if (fallbackSuppressDepth.get() == 0) {
                flushFallback(true);
            }
        } catch (Exception e) {
            // Never kill the daemon scheduler thread
            rateLimitedLog.logWarning("Background metrics batch flush failed", e);
        }
    }

    private void flushQuietly() {
        try {
            flush();
        } catch (Exception e) {
            // Never fail shutdown hook
            rateLimitedLog.logWarning("Shutdown metrics batch flush failed", e);
        }
    }

    private void flushThreadBufferLocked(ThreadBuffer buf, boolean useOwnerLane) {
        int n = buf.count;
        if (n <= 0) {
            buf.hasPending = false;
            return;
        }
        buf.count = 0;
        buf.hasPending = false;
        int payloadLen = Codec02.encodePrimitiveMetricsPayload(
                buf.scratch, 0L, buf.scratch.byteSize(),
                buf.metricRefs, buf.timestamps, buf.valueBits, buf.attrSetRefs, buf.rowFlags,
                n, maxFrameSize);
        if (useOwnerLane) {
            metricsLane.writeEncoded(CODEC_COLUMNAR_SOA, buf.scratch, 0L, payloadLen);
        } else {
            metricsLane.writeEncodedMpscOnly(CODEC_COLUMNAR_SOA, buf.scratch, 0L, payloadLen);
        }
    }

    private void flushFallback(boolean fromDaemon) {
        // Synchronize detach + emit on fallbackScratch (strictly outside fallbackLock) so
        // explicit flush() always waits for any in-flight daemon flush to commit to the ring
        // and consecutive fallback batches are never detached and emitted out of order.
        synchronized (fallbackScratch) {
            List<Codec02.MetricRow> toFlush;
            fallbackLock.lock();
            try {
                if (fallbackPending.isEmpty()) {
                    return;
                }
                if (fromDaemon) {
                    if (fallbackSuppressDepth.get() > 0) {
                        return;
                    }
                    if (minDaemonFlushAgeNs > 0L
                            && (System.nanoTime() - fallbackFirstPendingNanos) < minDaemonFlushAgeNs) {
                        return;
                    }
                }
                toFlush = detachFallbackLocked();
            } finally {
                fallbackLock.unlock();
            }
            emitFallbackBatchRecursive(toFlush, 0, toFlush.size(), fromDaemon);
        }
    }

    private List<Codec02.MetricRow> detachFallbackLocked() {
        List<Codec02.MetricRow> batch = new ArrayList<>(fallbackPending);
        fallbackPending.clear();
        fallbackPendingAttrs = 0;
        fallbackEstimatedBytes = FRAME_ENVELOPE_SIZE + SOA_BATCH_HEADER_SIZE;
        return batch;
    }

    private void emitFallbackBatch(List<Codec02.MetricRow> rows, boolean fromDaemon) {
        if (rows.isEmpty()) {
            return;
        }
        synchronized (fallbackScratch) {
            emitFallbackBatchRecursive(rows, 0, rows.size(), fromDaemon);
        }
    }

    private void emitFallbackBatchRecursive(List<Codec02.MetricRow> rows, int start, int end, boolean fromDaemon) {
        int count = end - start;
        if (count <= 0) {
            return;
        }
        List<Codec02.MetricRow> slice = (start == 0 && end == rows.size()) ? rows : rows.subList(start, end);
        try {
            int payloadLen = Codec02.encodeMetricsPayload(
                    fallbackScratch, 0L, fallbackScratch.byteSize(), slice, maxFrameSize);
            if (fromDaemon) {
                metricsLane.writeEncodedMpscOnly(CODEC_COLUMNAR_SOA, fallbackScratch, 0L, payloadLen);
            } else {
                metricsLane.writeEncoded(CODEC_COLUMNAR_SOA, fallbackScratch, 0L, payloadLen);
            }
        } catch (WireException e) {
            if (e.code() == WireException.Code.MESSAGE_TOO_LARGE && count > 1) {
                int mid = start + (count / 2);
                emitFallbackBatchRecursive(rows, start, mid, fromDaemon);
                emitFallbackBatchRecursive(rows, mid, end, fromDaemon);
            } else if (e.code() == WireException.Code.MESSAGE_TOO_LARGE && count == 1) {
                Codec02.MetricRow r = rows.get(start);
                try {
                    Codec01.Measurement m = new Codec01.Measurement(
                            r.metricRef(), r.timeUnixNano(), r.isDouble(), r.valueBits(),
                            r.noRecordedValue(), r.attrSetRef(), r.exemplar(), r.attributes());
                    int len = Codec01.encodeMeasurementPayload(fallbackScratch, 0L, fallbackScratch.byteSize(), m);
                    if (fromDaemon) {
                        metricsLane.writeEncodedMpscOnly(CODEC_BINARY, fallbackScratch, 0L, len);
                    } else {
                        metricsLane.writeEncoded(CODEC_BINARY, fallbackScratch, 0L, len);
                    }
                } catch (WireException oversized) {
                    rateLimitedLog.log(Level.FINE, "Dropping oversized single metric row", oversized);
                    metricsLane.recordDrop(maxFrameSize);
                }
            } else {
                rateLimitedLog.logWarning("Dropping metrics batch due to wire encoding error", e);
                metricsLane.recordDrop(maxFrameSize);
            }
        }
    }

    private static int estimateRowBytes(Codec02.MetricRow row) {
        int bytes = 32;
        if (row.exemplar() != null) {
            bytes += 36;
        }
        for (AnyValue.TlvAttr a : row.attributes()) {
            bytes += 12;
            AnyValue v = a.value();
            if (v instanceof AnyValue.Str s) {
                bytes += s.value().length() * 3;
            } else if (v instanceof AnyValue.Bytes b) {
                bytes += b.value().length;
            } else if (v instanceof AnyValue.Int || v instanceof AnyValue.DoubleVal || v instanceof AnyValue.ValueRef) {
                bytes += 8;
            } else if (v instanceof AnyValue.Array || v instanceof AnyValue.KvList) {
                bytes += 64;
            }
        }
        return bytes;
    }

    @Override
    public void close() {
        closed = true;
        flushTask.cancel(false);
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // JVM already shutting down
        }
        flush();
        for (ThreadBuffer buf : activeBuffers) {
            buf.bufLock.lock();
            try {
                buf.released = true;
            } finally {
                buf.bufLock.unlock();
            }
        }
        activeBuffers.clear();
    }

    private static final class ThreadBuffer {
        final ReentrantLock bufLock = new ReentrantLock();
        final WeakReference<Thread> owner;
        final int[] metricRefs;
        final long[] timestamps;
        final long[] valueBits;
        final int[] attrSetRefs;
        final byte[] rowFlags;
        final MemorySegment scratch;
        int count;
        volatile boolean hasPending;
        volatile long firstPendingNanos;
        volatile int daemonSuppressDepth;
        volatile boolean released;

        ThreadBuffer(Thread owner, int cap, int maxFrameSize) {
            this.owner = new WeakReference<>(owner);
            this.metricRefs = new int[cap];
            this.timestamps = new long[cap];
            this.valueBits = new long[cap];
            this.attrSetRefs = new int[cap];
            this.rowFlags = new byte[cap];
            this.scratch = MemorySegment.ofArray(new byte[maxFrameSize]);
        }
    }
}
