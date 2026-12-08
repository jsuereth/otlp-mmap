package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.lang.foreign.MemorySegment;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Binary layout codec for the 256-byte OTLP-MMAP v2 File Header and 64-byte {@code LaneDescriptor}.
 */
public final class FileHeaderLayout {

    private FileHeaderLayout() {}

    public record FileHeaderData(
            int version,
            int featureFlags,
            long startTimeUnixNano,
            long laneDirOffset,
            long dictOffset,
            long maxDictBytes,
            long fileGeneration,
            int producerPid,
            long producerHeartbeatNs,
            int producerState,
            int collectorPid,
            long collectorHeartbeatNs,
            long droppedFrames,
            long droppedBytes,
            int waitState,
            int wakeEpoch) {}

    public record LaneDescriptorData(
            int signalKind,
            int numSpscShards,
            long spscBaseOffset,
            long spscShardCapacity,
            long mpscOffset,
            long mpscCapacity,
            int maxFrameSize,
            int defaultCodec,
            long claimedSpscMask,
            long laneDroppedFrames) {}

    public record FileLayout(
            LaneDescriptorData metricsLane,
            LaneDescriptorData tracesLane,
            LaneDescriptorData logsLane,
            long dictOffset,
            long initialFileSize) {}

    /**
     * Computes tightly packed 64-byte aligned offsets for all 3 lanes and Dictionary v2.
     */
    public static FileLayout computeLayout(MmapConfig cfg) {
        try {
            long cursor = FIRST_LANE_OFFSET; // 448 (0x1C0)
            int s = cfg.numSpscShards();
            int staging = 0; // HAS_MMAP_STAGED_SOA not enabled by default

            LaneDescriptorData metrics = layoutLane(
                    SIGNAL_METRICS, s, cursor, cfg.metricsSpscCap(), cfg.metricsMpscCap(),
                    cfg.metricsMaxFrameSize(), cfg.columnarMetrics() ? CODEC_COLUMNAR_SOA : CODEC_BINARY, staging);
            cursor = laneEndOffset(metrics, staging);

            LaneDescriptorData traces = layoutLane(
                    SIGNAL_TRACES, s, cursor, cfg.tracesSpscCap(), cfg.tracesMpscCap(),
                    cfg.tracesMaxFrameSize(), CODEC_BINARY, staging);
            cursor = laneEndOffset(traces, staging);

            LaneDescriptorData logs = layoutLane(
                    SIGNAL_LOGS, s, cursor, cfg.logsSpscCap(), cfg.logsMpscCap(),
                    cfg.logsMaxFrameSize(), CODEC_BINARY, staging);
            cursor = laneEndOffset(logs, staging);

            long dictOffset = alignUpExact(cursor, CACHE_LINE_SIZE);
            long initialFileSize = Math.addExact(dictOffset, cfg.initialDictCapacity());
            return new FileLayout(metrics, traces, logs, dictOffset, initialFileSize);
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "File layout arithmetic overflow", overflow);
        }
    }

    private static long alignUpExact(long value, long alignment) {
        long added = Math.addExact(value, alignment - 1L);
        return added & ~(alignment - 1L);
    }

    private static LaneDescriptorData layoutLane(
            int signalKind,
            int numSpscShards,
            long startCursor,
            long spscCap,
            long mpscCap,
            int maxFrameSize,
            int defaultCodec,
            int stagingSlabBytes) {
        long cursor = alignUpExact(startCursor, CACHE_LINE_SIZE);
        long spscBase = 0L;
        long effectiveSpscCap = 0L;
        if (numSpscShards > 0) {
            spscBase = cursor;
            effectiveSpscCap = spscCap;
            long stride = Math.addExact(Math.addExact((long) SPSC_HEADER_SIZE, spscCap), (long) stagingSlabBytes);
            long totalSpsc = Math.multiplyExact((long) numSpscShards, stride);
            cursor = alignUpExact(Math.addExact(cursor, totalSpsc), CACHE_LINE_SIZE);
        }
        long mpscOffset = cursor;
        return new LaneDescriptorData(
                signalKind, numSpscShards, spscBase, effectiveSpscCap,
                mpscOffset, mpscCap, maxFrameSize, defaultCodec, 0L, 0L);
    }

    private static long laneEndOffset(LaneDescriptorData lane, int stagingSlabBytes) {
        long end = Math.addExact(Math.addExact(lane.mpscOffset(), (long) MPSC_HEADER_SIZE), lane.mpscCapacity());
        return alignUpExact(end, CACHE_LINE_SIZE);
    }

    /**
     * Writes the 256-byte File Header with {@code producer_state = INIT (0)}.
     * Caller publishes {@code producer_state = ACTIVE (1)} via Release store as the final init step.
     */
    public static void writeFileHeaderInit(
            MemorySegment seg,
            int featureFlags,
            long startTimeUnixNano,
            long dictOffset,
            long maxDictBytes,
            long fileGeneration,
            int producerPid) {
        WireBuffer.checkWritable(0, FILE_HEADER_SIZE, seg.byteSize(), "FileHeader");
        WireBuffer.putZeroes(seg, 0, FILE_HEADER_SIZE);
        WireBuffer.putBytes(seg, HDR_MAGIC_OFF, MAGIC_BYTES);
        WireBuffer.putI32(seg, HDR_VERSION_OFF, PROTOCOL_VERSION);
        WireBuffer.putI32(seg, HDR_FEATURE_FLAGS_OFF, featureFlags);
        WireBuffer.putI64(seg, HDR_START_TIME_NS_OFF, startTimeUnixNano);
        WireBuffer.putI64(seg, HDR_LANE_DIR_OFFSET_OFF, LANE_DIR_OFFSET);
        WireBuffer.putI64(seg, HDR_DICT_OFFSET_OFF, dictOffset);
        WireBuffer.putI64(seg, HDR_MAX_DICT_BYTES_OFF, maxDictBytes);
        WireBuffer.putI64(seg, HDR_FILE_GENERATION_OFF, fileGeneration);
        WireBuffer.putI32(seg, HDR_PRODUCER_PID_OFF, producerPid);
        WireBuffer.putI32(seg, HDR_RESERVED_0_OFF, 0);
    }

    public static void writeFileHeader(MemorySegment seg, FileHeaderData h) {
        writeFileHeaderInit(
                seg, h.featureFlags(), h.startTimeUnixNano(), h.dictOffset(),
                h.maxDictBytes(), h.fileGeneration(), h.producerPid());
        if (seg.isNative()) {
            Atomics.setLongOpaque(seg, HDR_PRODUCER_HEARTBEAT_NS_OFF, h.producerHeartbeatNs());
            Atomics.setIntOpaque(seg, HDR_COLLECTOR_PID_OFF, h.collectorPid());
            Atomics.setLongOpaque(seg, HDR_COLLECTOR_HEARTBEAT_NS_OFF, h.collectorHeartbeatNs());
            Atomics.setLongOpaque(seg, HDR_DROPPED_FRAMES_OFF, h.droppedFrames());
            Atomics.setLongOpaque(seg, HDR_DROPPED_BYTES_OFF, h.droppedBytes());
            Atomics.setIntOpaque(seg, HDR_WAIT_STATE_OFF, h.waitState());
            Atomics.setIntOpaque(seg, HDR_WAKE_EPOCH_OFF, h.wakeEpoch());
            Atomics.setIntRelease(seg, HDR_PRODUCER_STATE_OFF, h.producerState());
        } else {
            WireBuffer.putI64(seg, HDR_PRODUCER_HEARTBEAT_NS_OFF, h.producerHeartbeatNs());
            WireBuffer.putI32(seg, HDR_COLLECTOR_PID_OFF, h.collectorPid());
            WireBuffer.putI64(seg, HDR_COLLECTOR_HEARTBEAT_NS_OFF, h.collectorHeartbeatNs());
            WireBuffer.putI64(seg, HDR_DROPPED_FRAMES_OFF, h.droppedFrames());
            WireBuffer.putI64(seg, HDR_DROPPED_BYTES_OFF, h.droppedBytes());
            WireBuffer.putI32(seg, HDR_WAIT_STATE_OFF, h.waitState());
            WireBuffer.putI32(seg, HDR_WAKE_EPOCH_OFF, h.wakeEpoch());
            WireBuffer.putI32(seg, HDR_PRODUCER_STATE_OFF, h.producerState());
        }
    }

    public static FileHeaderData readFileHeader(MemorySegment seg) {
        if (seg.byteSize() < FILE_HEADER_SIZE) {
            throw new WireException(WireException.Code.TRUNCATED, "File shorter than 256-byte header");
        }
        long magic = WireBuffer.getI64(seg, HDR_MAGIC_OFF);
        if (magic != MAGIC_LE) {
            throw new WireException(WireException.Code.INVALID_MAGIC, "Invalid magic: 0x" + Long.toHexString(magic));
        }
        int version = WireBuffer.getI32(seg, HDR_VERSION_OFF);
        if (version != PROTOCOL_VERSION) {
            throw new WireException(WireException.Code.INVALID_VERSION, "Unsupported version: " + version);
        }
        int featureFlags = WireBuffer.getI32(seg, HDR_FEATURE_FLAGS_OFF);
        if ((featureFlags & ~FEATURE_KNOWN_MASK) != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Unknown feature_flags: 0x" + Integer.toHexString(featureFlags));
        }
        int reserved0 = WireBuffer.getI32(seg, HDR_RESERVED_0_OFF);
        if (reserved0 != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Header reserved_0 != 0");
        }
        long laneDirOffset = WireBuffer.getI64(seg, HDR_LANE_DIR_OFFSET_OFF);
        if (laneDirOffset != LANE_DIR_OFFSET) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "lane_dir_offset must be 256, got " + laneDirOffset);
        }
        long dictOffset = WireBuffer.getI64(seg, HDR_DICT_OFFSET_OFF);
        if ((dictOffset % CACHE_LINE_SIZE) != 0) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "dict_offset not 64B aligned: " + dictOffset);
        }
        boolean nativeSeg = seg.isNative();
        return new FileHeaderData(
                version,
                featureFlags,
                WireBuffer.getI64(seg, HDR_START_TIME_NS_OFF),
                laneDirOffset,
                dictOffset,
                WireBuffer.getI64(seg, HDR_MAX_DICT_BYTES_OFF),
                WireBuffer.getI64(seg, HDR_FILE_GENERATION_OFF),
                WireBuffer.getI32(seg, HDR_PRODUCER_PID_OFF),
                nativeSeg ? Atomics.getLongOpaque(seg, HDR_PRODUCER_HEARTBEAT_NS_OFF) : WireBuffer.getI64(seg, HDR_PRODUCER_HEARTBEAT_NS_OFF),
                nativeSeg ? Atomics.getIntAcquire(seg, HDR_PRODUCER_STATE_OFF) : WireBuffer.getI32(seg, HDR_PRODUCER_STATE_OFF),
                nativeSeg ? Atomics.getIntOpaque(seg, HDR_COLLECTOR_PID_OFF) : WireBuffer.getI32(seg, HDR_COLLECTOR_PID_OFF),
                nativeSeg ? Atomics.getLongOpaque(seg, HDR_COLLECTOR_HEARTBEAT_NS_OFF) : WireBuffer.getI64(seg, HDR_COLLECTOR_HEARTBEAT_NS_OFF),
                nativeSeg ? Atomics.getLongOpaque(seg, HDR_DROPPED_FRAMES_OFF) : WireBuffer.getI64(seg, HDR_DROPPED_FRAMES_OFF),
                nativeSeg ? Atomics.getLongOpaque(seg, HDR_DROPPED_BYTES_OFF) : WireBuffer.getI64(seg, HDR_DROPPED_BYTES_OFF),
                nativeSeg ? Atomics.getIntOpaque(seg, HDR_WAIT_STATE_OFF) : WireBuffer.getI32(seg, HDR_WAIT_STATE_OFF),
                nativeSeg ? Atomics.getIntOpaque(seg, HDR_WAKE_EPOCH_OFF) : WireBuffer.getI32(seg, HDR_WAKE_EPOCH_OFF));
    }

    public static void writeLaneDescriptor(MemorySegment seg, long offset, LaneDescriptorData lane) {
        WireBuffer.checkWritable(offset, LANE_DESCRIPTOR_SIZE, seg.byteSize(), "LaneDescriptor");
        WireBuffer.putZeroes(seg, offset, LANE_DESCRIPTOR_SIZE);
        WireBuffer.putI32(seg, offset + LANE_SIGNAL_KIND_OFF, lane.signalKind());
        WireBuffer.putI32(seg, offset + LANE_NUM_SPSC_SHARDS_OFF, lane.numSpscShards());
        WireBuffer.putI64(seg, offset + LANE_SPSC_BASE_OFFSET_OFF, lane.spscBaseOffset());
        WireBuffer.putI64(seg, offset + LANE_SPSC_SHARD_CAP_OFF, lane.spscShardCapacity());
        WireBuffer.putI64(seg, offset + LANE_MPSC_OFFSET_OFF, lane.mpscOffset());
        WireBuffer.putI64(seg, offset + LANE_MPSC_CAP_OFF, lane.mpscCapacity());
        WireBuffer.putI32(seg, offset + LANE_MAX_FRAME_SIZE_OFF, lane.maxFrameSize());
        WireBuffer.putI32(seg, offset + LANE_DEFAULT_CODEC_OFF, lane.defaultCodec());
        if (seg.isNative()) {
            Atomics.setLongOpaque(seg, offset + LANE_CLAIMED_SPSC_MASK_OFF, lane.claimedSpscMask());
            Atomics.setLongOpaque(seg, offset + LANE_DROPPED_FRAMES_OFF, lane.laneDroppedFrames());
        } else {
            WireBuffer.putI64(seg, offset + LANE_CLAIMED_SPSC_MASK_OFF, lane.claimedSpscMask());
            WireBuffer.putI64(seg, offset + LANE_DROPPED_FRAMES_OFF, lane.laneDroppedFrames());
        }
    }

    public static LaneDescriptorData readLaneDescriptor(MemorySegment seg, long offset) {
        WireBuffer.checkRemaining(offset, LANE_DESCRIPTOR_SIZE, seg.byteSize(), "LaneDescriptor");
        int signalKind = WireBuffer.getI32(seg, offset + LANE_SIGNAL_KIND_OFF);
        int numSpsc = WireBuffer.getI32(seg, offset + LANE_NUM_SPSC_SHARDS_OFF);
        long spscBase = WireBuffer.getI64(seg, offset + LANE_SPSC_BASE_OFFSET_OFF);
        long spscCap = WireBuffer.getI64(seg, offset + LANE_SPSC_SHARD_CAP_OFF);
        long mpscOff = WireBuffer.getI64(seg, offset + LANE_MPSC_OFFSET_OFF);
        long mpscCap = WireBuffer.getI64(seg, offset + LANE_MPSC_CAP_OFF);
        int maxFrame = WireBuffer.getI32(seg, offset + LANE_MAX_FRAME_SIZE_OFF);
        int defaultCodec = WireBuffer.getI32(seg, offset + LANE_DEFAULT_CODEC_OFF);
        boolean nativeSeg = seg.isNative();
        long claimed = nativeSeg
                ? Atomics.getLongAcquire(seg, offset + LANE_CLAIMED_SPSC_MASK_OFF)
                : WireBuffer.getI64(seg, offset + LANE_CLAIMED_SPSC_MASK_OFF);
        long dropped = nativeSeg
                ? Atomics.getLongOpaque(seg, offset + LANE_DROPPED_FRAMES_OFF)
                : WireBuffer.getI64(seg, offset + LANE_DROPPED_FRAMES_OFF);
        if (numSpsc == 0 && (spscBase != 0 || spscCap != 0)) {
            throw new WireException(WireException.Code.INVALID_CONFIG, "spsc base/cap must be 0 when num_spsc_shards == 0");
        }
        return new LaneDescriptorData(
                signalKind, numSpsc, spscBase, spscCap, mpscOff, mpscCap,
                maxFrame, defaultCodec, claimed, dropped);
    }

    public static long laneDescriptorOffset(int signalKind) {
        return LANE_DIR_OFFSET + (long) (signalKind - 1) * LANE_DESCRIPTOR_SIZE;
    }
}
