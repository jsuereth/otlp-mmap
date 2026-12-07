package io.opentelemetry.mmap.transport;

import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.Codec02;
import io.opentelemetry.mmap.wire.SpanContextData;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.EnumSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Single-mapping ({@code FileChannel.map -> MemorySegment}) OTLP-MMAP v2 shared-memory file handle
 * managing the complete {@code INIT -> ACTIVE -> DRAINING -> CLOSED} lifecycle, 3 signal-isolated lanes,
 * Dictionary v2 store, daemon heartbeat, wakeup doorbell, and optional Codec {@code 0x02} Metrics batcher.
 */
public final class MmapFile implements AutoCloseable {

    private final Path path;
    private final MmapConfig config;
    private final FileHeaderLayout.FileLayout layout;
    private final FileChannel channel;
    private final Arena arena;
    private final MemorySegment segment;
    private final WakeupNotifier wakeup;
    private final DictionaryStore dictionary;
    private final LaneWriter metricsLane;
    private final LaneWriter tracesLane;
    private final LaneWriter logsLane;
    private final ScheduledExecutorService daemonScheduler;
    private final ScheduledFuture<?> heartbeatTask;
    private final MetricsBatcher metricsBatcher;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private MmapFile(
            Path path,
            MmapConfig config,
            FileHeaderLayout.FileLayout layout,
            FileChannel channel,
            Arena arena,
            MemorySegment segment) {
        this.path = path;
        this.config = config;
        this.layout = layout;
        this.channel = channel;
        this.arena = arena;
        this.segment = segment;

        // 1. Write immutable header fields with producer_state = INIT (0)
        FileHeaderLayout.writeFileHeaderInit(
                segment,
                config.featureFlags(),
                config.startTimeUnixNano(),
                layout.dictOffset(),
                config.maxDictBytes(),
                config.fileGeneration(),
                config.producerPid());

        // 2. Write all 3 LaneDescriptors and initialize all shard headers
        initLane(layout.metricsLane());
        initLane(layout.tracesLane());
        initLane(layout.logsLane());

        // 3. Initialize Dictionary v2 header
        MemorySegment dictSlice = segment.asSlice(layout.dictOffset(), config.initialDictCapacity());
        this.dictionary = new DictionaryStore(
                channel, dictSlice, layout.dictOffset(), config.maxDictBytes(), config.maxInternedAttrSets(), true);

        // 4. Create wakeup notifier & lane writers
        this.wakeup = new WakeupNotifier(segment, path, config.futexWakeup(), config.udsDoorbell());
        this.metricsLane = new LaneWriter(segment, layout.metricsLane(), config.tombstoneTimeoutMs(), wakeup);
        this.tracesLane = new LaneWriter(segment, layout.tracesLane(), config.tombstoneTimeoutMs(), wakeup);
        this.logsLane = new LaneWriter(segment, layout.logsLane(), config.tombstoneTimeoutMs(), wakeup);

        // 5. Publish initial heartbeat and producer_state = ACTIVE (1) with Release ordering
        Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, config.startTimeUnixNano());
        Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_ACTIVE);

        // 6. Start daemon scheduler (NEVER keeps JVM alive after main exits!)
        this.daemonScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon().name("otlp-mmap-daemon").unstarted(r));
        long hbMs = Math.max(100L, config.heartbeatIntervalMs());
        this.heartbeatTask = daemonScheduler.scheduleAtFixedRate(
                () -> {
                    if (!closed.get()) {
                        Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
                    }
                },
                hbMs,
                hbMs,
                TimeUnit.MILLISECONDS);

        this.metricsBatcher = config.columnarMetrics()
                ? new MetricsBatcher(metricsLane, daemonScheduler, config.metricsFlushIntervalMs())
                : null;
    }

    private void initLane(FileHeaderLayout.LaneDescriptorData lane) {
        FileHeaderLayout.writeLaneDescriptor(segment, FileHeaderLayout.laneDescriptorOffset(lane.signalKind()), lane);
        long stride = SPSC_HEADER_SIZE + lane.spscShardCapacity();
        for (int i = 0; i < lane.numSpscShards(); i++) {
            long shardOff = lane.spscBaseOffset() + i * stride;
            segment.asSlice(shardOff, SPSC_HEADER_SIZE).fill((byte) 0);
        }
        MpscShard.initHeader(segment, lane.mpscOffset(), lane.mpscCapacity(), lane.maxFrameSize(), config.tombstoneTimeoutMs());
    }

    /**
     * Creates (or truncates and re-initializes) an OTLP-MMAP v2 file with a single {@code FileChannel.map}.
     */
    public static MmapFile create(Path path, MmapConfig config) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        FileHeaderLayout.FileLayout layout = FileHeaderLayout.computeLayout(config);
        FileChannel ch = FileChannel.open(
                path,
                EnumSet.of(
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING));
        Arena arena = null;
        try {
            // Extend file to exact initial size (OS zero-fills sparse pages)
            ch.truncate(0L);
            ByteBuffer zero = ByteBuffer.allocate(1);
            while (zero.hasRemaining()) {
                ch.write(zero, layout.initialFileSize() - 1L);
            }
            arena = Arena.ofShared();
            MemorySegment mapped = ch.map(FileChannel.MapMode.READ_WRITE, 0L, layout.initialFileSize(), arena);
            return new MmapFile(path, config, layout, ch, arena, mapped);
        } catch (Throwable t) {
            if (arena != null) {
                try { arena.close(); } catch (Throwable ignored) {}
            }
            try { ch.close(); } catch (IOException ignored) {}
            throw t;
        }
    }

    public Path path() { return path; }
    public MmapConfig config() { return config; }
    public FileHeaderLayout.FileLayout layout() { return layout; }
    public MemorySegment segment() { return segment; }
    public DictionaryStore dictionary() { return dictionary; }
    public LaneWriter metricsLane() { return metricsLane; }
    public LaneWriter tracesLane() { return tracesLane; }
    public LaneWriter logsLane() { return logsLane; }
    public WakeupNotifier wakeup() { return wakeup; }

    public int producerState() {
        return Atomics.getIntAcquire(segment, HDR_PRODUCER_STATE_OFF);
    }

    public long totalDroppedFrames() {
        return Atomics.getLongOpaque(segment, HDR_DROPPED_FRAMES_OFF);
    }

    public long totalDroppedBytes() {
        return Atomics.getLongOpaque(segment, HDR_DROPPED_BYTES_OFF);
    }

    /**
     * Records a metric measurement via Codec {@code 0x02} batcher (if enabled) or crash-immediate Codec {@code 0x01}.
     */
    public boolean recordMeasurement(Codec02.MetricRow row) {
        if (metricsBatcher != null) {
            return metricsBatcher.record(row);
        }
        Codec01.Measurement m = new Codec01.Measurement(
                row.metricRef(), row.timeUnixNano(), row.isDouble(), row.valueBits(),
                row.noRecordedValue(), row.attrSetRef(), row.exemplar(), row.attributes());
        return writeMeasurement01(m);
    }

    /**
     * Zero-GC fast path for recording a steady-state measurement (no inline attributes, no exemplar)
     * into the Codec {@code 0x02} thread-local columnar batcher (if enabled) or Codec {@code 0x01} directly.
     */
    public boolean recordMeasurementFast(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef) {
        if (metricsBatcher != null) {
            return metricsBatcher.recordFast(metricRef, timeUnixNano, isDouble, valueBits, noRecordedValue, attrSetRef);
        }
        return metricsLane.writeMeasurement01Fast(
                metricRef, timeUnixNano, isDouble, valueBits, noRecordedValue, attrSetRef, null);
    }

    /**
     * Zero-GC fast path for writing a steady-state Codec {@code 0x01} Measurement with {@code attr_set_ref}.
     */
    public boolean writeMeasurement01Fast(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            int attrSetRef,
            SpanContextData spanContext) {
        return metricsLane.writeMeasurement01Fast(
                metricRef, timeUnixNano, isDouble, valueBits, false, attrSetRef, spanContext);
    }

    public boolean writeMeasurement01(Codec01.Measurement m) {
        return metricsLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeMeasurementPayload(scratch, 0L, maxLen, m));
    }

    public boolean writeSpanEvent(Codec01.SpanEvent event) {
        return tracesLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeSpanEventPayload(scratch, 0L, maxLen, event));
    }

    public boolean writeLogEvent(Codec01.LogEvent event) {
        return logsLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeLogEventPayload(scratch, 0L, maxLen, event));
    }

    /**
     * Flushes any staged Codec {@code 0x02} metrics micro-batches and wakes the collector.
     */
    public void flush() {
        if (metricsBatcher != null) {
            metricsBatcher.flush();
        }
        wakeup.forceNotify();
    }

    /**
     * Graceful shutdown: transitions {@code ACTIVE -> DRAINING}, flushes staged metrics, wakes collector,
     * transitions {@code DRAINING -> CLOSED}, releases SPSC shards, and closes mapping & file channel.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_DRAINING);
            if (metricsBatcher != null) {
                metricsBatcher.close();
            }
            heartbeatTask.cancel(false);
            daemonScheduler.shutdownNow();
            Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
            wakeup.forceNotify();
            Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_CLOSED);
            wakeup.forceNotify();
            metricsLane.close();
            tracesLane.close();
            logsLane.close();
            wakeup.close();
        } finally {
            try {
                arena.close();
            } catch (Throwable ignored) {}
            try {
                channel.close();
            } catch (IOException ignored) {}
        }
    }
}
