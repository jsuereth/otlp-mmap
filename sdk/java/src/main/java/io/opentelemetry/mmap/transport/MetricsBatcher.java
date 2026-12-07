package io.opentelemetry.mmap.transport;

import io.opentelemetry.mmap.wire.AnyValue;
import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.Codec02;
import io.opentelemetry.mmap.wire.SpanContextData;
import io.opentelemetry.mmap.wire.WireException;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Bounded Codec {@code 0x02} Columnar SoA micro-batcher for Metrics:
 * enforces {@code <= 256} rows, {@code <= 4096} total attrs, {@code <= min(maxFrameSize, 8192)} bytes,
 * a {@code <= 2 ms} daemon flush timer, and a JVM shutdown hook.
 */
public final class MetricsBatcher implements AutoCloseable {

    private final LaneWriter metricsLane;
    private final int maxFrameSize;
    private final ReentrantLock lock = new ReentrantLock();
    private final List<Codec02.MetricRow> pending = new ArrayList<>(64);
    private int pendingAttrs = 0;
    private int estimatedBytes = FRAME_ENVELOPE_SIZE + SOA_BATCH_HEADER_SIZE;
    private final MemorySegment encodeScratch;

    private final ScheduledFuture<?> flushTask;
    private final Thread shutdownHook;
    private volatile boolean closed = false;

    public MetricsBatcher(
            LaneWriter metricsLane,
            ScheduledExecutorService daemonScheduler,
            long flushIntervalMs) {
        this.metricsLane = metricsLane;
        this.maxFrameSize = Math.min(metricsLane.maxFrameSize(), MAX_SOA_FRAME_SIZE);
        this.encodeScratch = MemorySegment.ofArray(new byte[this.maxFrameSize]);

        this.flushTask = daemonScheduler.scheduleAtFixedRate(
                this::flushQuietly,
                flushIntervalMs,
                flushIntervalMs,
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

    /**
     * Records a metric row into the micro-batcher; automatically flushes if row, attribute,
     * or byte budget would be exceeded.
     */
    public boolean record(Codec02.MetricRow row) {
        if (closed) {
            return false;
        }
        int rowAttrs = row.attributes().size();
        int rowEst = estimateRowBytes(row);

        List<Codec02.MetricRow> toFlush = null;
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            if (!pending.isEmpty()
                    && (pending.size() >= MAX_SOA_ROWS
                            || pendingAttrs + rowAttrs > MAX_SOA_TOTAL_ATTRS
                            || estimatedBytes + rowEst > maxFrameSize)) {
                toFlush = detachPendingLocked();
            }
            pending.add(row);
            pendingAttrs += rowAttrs;
            estimatedBytes += rowEst;
        } finally {
            lock.unlock();
        }

        if (toFlush != null) {
            emitBatch(toFlush);
        }
        return true;
    }

    public void flush() {
        List<Codec02.MetricRow> toFlush;
        lock.lock();
        try {
            if (pending.isEmpty()) {
                return;
            }
            toFlush = detachPendingLocked();
        } finally {
            lock.unlock();
        }
        emitBatch(toFlush);
    }

    private void flushQuietly() {
        try {
            flush();
        } catch (Throwable ignored) {
            // Never kill the daemon scheduler thread
        }
    }

    private List<Codec02.MetricRow> detachPendingLocked() {
        List<Codec02.MetricRow> batch = new ArrayList<>(pending);
        pending.clear();
        pendingAttrs = 0;
        estimatedBytes = FRAME_ENVELOPE_SIZE + SOA_BATCH_HEADER_SIZE;
        return batch;
    }

    private void emitBatch(List<Codec02.MetricRow> rows) {
        if (rows.isEmpty()) {
            return;
        }
        // Synchronize scratch encoding (or split in half if exact encoded size exceeds maxFrameSize)
        synchronized (encodeScratch) {
            emitBatchRecursive(rows, 0, rows.size());
        }
    }

    private void emitBatchRecursive(List<Codec02.MetricRow> rows, int start, int end) {
        int count = end - start;
        if (count <= 0) {
            return;
        }
        List<Codec02.MetricRow> slice = (start == 0 && end == rows.size()) ? rows : rows.subList(start, end);
        try {
            int payloadLen = Codec02.encodeMetricsPayload(encodeScratch, 0L, encodeScratch.byteSize(), slice, maxFrameSize);
            metricsLane.writeEncoded(CODEC_COLUMNAR_SOA, encodeScratch, 0L, payloadLen);
        } catch (WireException e) {
            if (e.code() == WireException.Code.MESSAGE_TOO_LARGE && count > 1) {
                int mid = start + (count / 2);
                emitBatchRecursive(rows, start, mid);
                emitBatchRecursive(rows, mid, end);
            } else if (e.code() == WireException.Code.MESSAGE_TOO_LARGE && count == 1) {
                // Single row too big for SoA batch -> try Codec 0x01 fallback or drop cleanly
                Codec02.MetricRow r = rows.get(start);
                try {
                    Codec01.Measurement m = new Codec01.Measurement(
                            r.metricRef(), r.timeUnixNano(), r.isDouble(), r.valueBits(),
                            r.noRecordedValue(), r.attrSetRef(), r.exemplar(), r.attributes());
                    int len = Codec01.encodeMeasurementPayload(encodeScratch, 0L, encodeScratch.byteSize(), m);
                    metricsLane.writeEncoded(CODEC_BINARY, encodeScratch, 0L, len);
                } catch (WireException oversized) {
                    metricsLane.recordDrop(maxFrameSize);
                }
            } else {
                metricsLane.recordDrop(maxFrameSize);
            }
        }
    }

    private static int estimateRowBytes(Codec02.MetricRow row) {
        // Conservative upper bound: 8(val) + 8(ts) + 4(metric_ref) + 4(attr_set_ref) + 1(flags) + 2(csr_off) + pad
        int bytes = 32;
        if (row.exemplar() != null) {
            bytes += 36;
        }
        for (AnyValue.TlvAttr a : row.attributes()) {
            // 4(key_ref) + 4(val_u32) + 1(tag) + value bytes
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
    }
}
