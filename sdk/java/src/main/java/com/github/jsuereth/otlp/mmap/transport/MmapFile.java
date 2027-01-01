package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.StampedLock;
import java.util.logging.Level;
import java.util.logging.Logger;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Single-mapping ({@code FileChannel.map -> MemorySegment}) OTLP-MMAP v2 shared-memory file handle
 * managing the complete {@code INIT -> ACTIVE -> DRAINING -> CLOSED} lifecycle, 3 signal-isolated lanes,
 * Dictionary v2 store, daemon heartbeat, wakeup doorbell, and optional Codec {@code 0x02} Metrics batcher.
 */
public final class MmapFile implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(MmapFile.class.getName());

    private static final Set<PosixFilePermission> FILE_POSIX_PERMS =
            PosixFilePermissions.fromString("rw-rw----"); // 0660
    private static final Set<PosixFilePermission> DIR_POSIX_PERMS =
            PosixFilePermissions.fromString("rwxr-x---"); // 0750

    private final Path path;
    private final MmapConfig config;
    private final FileHeaderLayout.FileLayout layout;
    private final FileChannel channel;
    private final Arena arena;
    private final MemorySegment segment;
    private final StampedLock lifecycleLock = new StampedLock();
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private final AtomicBoolean unmapped = new AtomicBoolean(false);
    private final WakeupNotifier wakeup;
    private final DictionaryStore dictionary;
    private final LaneWriter metricsLane;
    private final LaneWriter tracesLane;
    private final LaneWriter logsLane;
    private ScheduledExecutorService daemonScheduler;
    private ScheduledFuture<?> heartbeatTask;
    private MetricsBatcher metricsBatcher;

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
                channel, dictSlice, layout.dictOffset(), config.maxDictBytes(), config.maxInternedAttrSets(), true,
                lifecycleLock, closing, unmapped, DictionaryStore.DEFAULT_WRITE_LOCK_TIMEOUT_NS);

        // 4. Create wakeup notifier & lane writers sharing lifecycleLock/unmapped
        this.wakeup = new WakeupNotifier(
                segment, path, config.futexWakeup(), config.udsDoorbell(), lifecycleLock, unmapped);
        this.metricsLane = new LaneWriter(
                segment, layout.metricsLane(), config.tombstoneTimeoutMs(), wakeup, lifecycleLock, unmapped,
                config.overflowConfig(), config.startTimeUnixNano());
        this.tracesLane = new LaneWriter(
                segment, layout.tracesLane(), config.tombstoneTimeoutMs(), wakeup, lifecycleLock, unmapped,
                config.overflowConfig(), config.startTimeUnixNano());
        this.logsLane = new LaneWriter(
                segment, layout.logsLane(), config.tombstoneTimeoutMs(), wakeup, lifecycleLock, unmapped,
                config.overflowConfig(), config.startTimeUnixNano());

        // 5. Publish initial heartbeat and producer_state = ACTIVE (1) with Release ordering
        Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, config.startTimeUnixNano());
        Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_ACTIVE);
    }

    private void startDaemons() {
        // 6. Start daemon scheduler (NEVER keeps JVM alive after main exits!)
        this.daemonScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon().name("otlp-mmap-daemon").unstarted(r));
        long hbMs = Math.max(100L, config.heartbeatIntervalMs());
        this.heartbeatTask = daemonScheduler.scheduleAtFixedRate(
                this::updateHeartbeatSafe,
                hbMs,
                hbMs,
                TimeUnit.MILLISECONDS);

        this.metricsBatcher = config.columnarMetrics()
                ? new MetricsBatcher(metricsLane, daemonScheduler, config.metricsFlushIntervalMs())
                : null;
    }

    private void updateHeartbeatSafe() {
        if (closing.get() || unmapped.get()) {
            return;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (!closing.get() && !unmapped.get()) {
                Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
            }
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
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
     * Atomically creates and publishes an OTLP-MMAP v2 file with a single {@code FileChannel.map}:
     * rejects symbolic links, creates missing parent directories with {@code 0750} permissions,
     * initializes a unique temporary file with {@code CREATE_NEW} and {@code 0660} permissions
     * through {@code INIT -> ACTIVE}, then atomically renames it into place.
     */
    public static MmapFile create(Path path, MmapConfig config) throws IOException {
        Path absPath = path.toAbsolutePath();
        if (Files.isSymbolicLink(absPath)) {
            throw new IOException("Refusing to create OTLP-MMAP file over symbolic link: " + absPath);
        }
        Path parent = absPath.getParent();
        if (parent != null && !Files.exists(parent)) {
            createDirectoriesRestricted(parent);
        }
        FileHeaderLayout.FileLayout layout = FileHeaderLayout.computeLayout(config);

        Path dir = parent != null ? parent : Path.of(".");
        Path tempPath = null;
        FileChannel ch = null;
        Arena arena = null;
        MmapFile mmapFile = null;
        boolean moved = false;

        try {
            // Create unique temporary file with CREATE_NEW + 0660 POSIX permissions (fallback on non-POSIX)
            for (int attempt = 0; attempt < 16; attempt++) {
                String rand = Long.toUnsignedString(ThreadLocalRandom.current().nextLong(), 16);
                Path candidate = dir.resolve("." + absPath.getFileName() + "." + rand + ".tmp");
                try {
                    ch = openTempFileRestricted(candidate);
                    tempPath = candidate;
                    break;
                } catch (java.nio.file.FileAlreadyExistsException retry) {
                    // Retry with another random suffix
                }
            }
            if (ch == null || tempPath == null) {
                throw new IOException("Failed to create unique temporary file in " + dir);
            }

            // Extend file to exact initial size (OS zero-fills sparse pages)
            ByteBuffer zero = ByteBuffer.allocate(1);
            while (zero.hasRemaining()) {
                ch.write(zero, layout.initialFileSize() - 1L);
            }
            arena = Arena.ofShared();
            MemorySegment mapped = ch.map(FileChannel.MapMode.READ_WRITE, 0L, layout.initialFileSize(), arena);

            // Initialize header, lanes, dictionary, and transition INIT -> ACTIVE before publishing
            mmapFile = new MmapFile(path, config, layout, ch, arena, mapped);

            // Reject symlink at target path right before atomic rename
            if (Files.isSymbolicLink(absPath)) {
                throw new IOException("Refusing to overwrite symbolic link: " + absPath);
            }
            try {
                Files.move(tempPath, absPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tempPath, absPath, StandardCopyOption.REPLACE_EXISTING);
            }
            moved = true;

            mmapFile.startDaemons();
            return mmapFile;
        } catch (Throwable t) {
            if (mmapFile != null) {
                try { mmapFile.close(); } catch (Exception ignored) {}
            } else {
                if (arena != null) {
                    try { arena.close(); } catch (Exception ignored) {}
                }
                if (ch != null) {
                    try { ch.close(); } catch (IOException ignored) {}
                }
            }
            if (!moved && tempPath != null) {
                try { Files.deleteIfExists(tempPath); } catch (IOException ignored) {}
            }
            throw t;
        }
    }

    private static void createDirectoriesRestricted(Path dir) throws IOException {
        try {
            FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(DIR_POSIX_PERMS);
            Files.createDirectories(dir, attr);
            try {
                Files.setPosixFilePermissions(dir, DIR_POSIX_PERMS);
            } catch (UnsupportedOperationException | IOException ignored) {}
        } catch (UnsupportedOperationException e) {
            Files.createDirectories(dir);
        }
    }

    private static FileChannel openTempFileRestricted(Path tempPath) throws IOException {
        EnumSet<StandardOpenOption> opts = EnumSet.of(
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        FileChannel ch;
        try {
            FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(FILE_POSIX_PERMS);
            ch = FileChannel.open(tempPath, opts, attr);
            try {
                Files.setPosixFilePermissions(tempPath, FILE_POSIX_PERMS);
            } catch (UnsupportedOperationException ignored) {}
        } catch (UnsupportedOperationException e) {
            ch = FileChannel.open(tempPath, opts);
        }
        return ch;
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
    public boolean isClosed() { return closing.get() || unmapped.get(); }

    public int producerState() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return STATE_CLOSED;
            }
            return Atomics.getIntAcquire(segment, HDR_PRODUCER_STATE_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long totalDroppedFrames() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongOpaque(segment, HDR_DROPPED_FRAMES_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long totalDroppedBytes() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongOpaque(segment, HDR_DROPPED_BYTES_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long backpressureWaits() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongOpaque(segment, HDR_BACKPRESSURE_WAITS_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long shedFrames() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongOpaque(segment, HDR_SHED_FRAMES_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    /**
     * Records a metric measurement via Codec {@code 0x02} batcher (if enabled) or crash-immediate Codec {@code 0x01}.
     */
    public boolean recordMeasurement(Codec02.MetricRow row) {
        if (closing.get()) {
            return false;
        }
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
        if (closing.get()) {
            return false;
        }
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
        if (closing.get()) {
            return false;
        }
        return metricsLane.writeMeasurement01Fast(
                metricRef, timeUnixNano, isDouble, valueBits, false, attrSetRef, spanContext);
    }

    public boolean writeMeasurement01(Codec01.Measurement m) {
        if (closing.get()) {
            return false;
        }
        return metricsLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeMeasurementPayload(scratch, 0L, maxLen, m));
    }

    public boolean writeSpanEvent(Codec01.SpanEvent event) {
        if (closing.get()) {
            return false;
        }
        return tracesLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeSpanEventPayload(scratch, 0L, maxLen, event));
    }

    public boolean writeLogEvent(Codec01.LogEvent event) {
        if (closing.get()) {
            return false;
        }
        return logsLane.writeFrame(CODEC_BINARY, (scratch, maxLen) ->
                Codec01.encodeLogEventPayload(scratch, 0L, maxLen, event));
    }

    /**
     * Begins a thread-local metrics batch scope (e.g., an async observable collection pass)
     * preventing the background 2 ms flusher from splitting in-progress rows across frames.
     */
    public void beginMetricsBatchScope() {
        if (metricsBatcher != null) {
            metricsBatcher.beginBatchScope();
        }
    }

    /**
     * Ends a thread-local metrics batch scope started by {@link #beginMetricsBatchScope()}.
     */
    public void endMetricsBatchScope() {
        if (metricsBatcher != null) {
            metricsBatcher.endBatchScope();
        }
    }

    /**
     * Flushes any staged Codec {@code 0x02} metrics micro-batches and wakes the collector.
     */
    public void flush() {
        if (closing.get()) {
            return;
        }
        if (metricsBatcher != null) {
            metricsBatcher.flush();
        }
        wakeup.forceNotify();
    }

    /**
     * Graceful shutdown: transitions {@code ACTIVE -> DRAINING}, flushes staged metrics, awaits daemon termination,
     * transitions {@code DRAINING -> CLOSED}, acquires exclusive lifecycle write lock, releases grown dictionary arenas,
     * wakeup FDs, and closes main mapping & file channel without racing concurrent writers.
     */
    @Override
    public void close() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        try {
            Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_DRAINING);
            if (metricsBatcher != null) {
                metricsBatcher.close();
            }
            if (heartbeatTask != null) {
                heartbeatTask.cancel(false);
            }
            if (daemonScheduler != null) {
                daemonScheduler.shutdown();
                try {
                    if (!daemonScheduler.awaitTermination(2L, TimeUnit.SECONDS)) {
                        daemonScheduler.shutdownNow();
                        daemonScheduler.awaitTermination(2L, TimeUnit.SECONDS);
                    }
                } catch (InterruptedException e) {
                    daemonScheduler.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }
            Atomics.setLongOpaque(segment, HDR_PRODUCER_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
            wakeup.forceNotify();
            Atomics.setIntRelease(segment, HDR_PRODUCER_STATE_OFF, STATE_CLOSED);
            wakeup.forceNotify();
            metricsLane.clearSpscOwnershipHeaders();
            tracesLane.clearSpscOwnershipHeaders();
            logsLane.clearSpscOwnershipHeaders();
        } finally {
            long writeStamp = lifecycleLock.writeLock();
            try {
                unmapped.set(true);
                metricsLane.clearPooledBuffers();
                tracesLane.clearPooledBuffers();
                logsLane.clearPooledBuffers();
                try {
                    wakeup.close();
                } catch (Exception e) {
                    LOG.log(Level.WARNING, "Failed to close wakeup notifier during MmapFile shutdown", e);
                }
                try {
                    dictionary.close();
                } catch (Exception e) {
                    LOG.log(Level.WARNING, "Failed to close dictionary store during MmapFile shutdown", e);
                }
                try {
                    arena.close();
                } catch (Exception e) {
                    LOG.log(Level.WARNING, "Failed to close shared memory arena during MmapFile shutdown", e);
                }
            } finally {
                lifecycleLock.unlockWrite(writeStamp);
            }
            try {
                channel.close();
            } catch (IOException e) {
                LOG.log(Level.WARNING, "Failed to close file channel during MmapFile shutdown", e);
            }
        }
    }
}
