package io.opentelemetry.mmap.transport;

import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.SpanContextData;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.ConcurrentLinkedQueue;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Hybrid per-lane producer managing exclusive platform-thread SPSC shard leases,
 * automatic Aeron MPSC routing for Java Virtual Threads ({@link Thread#isVirtual()}),
 * full-shard overflow spill, reusable zero-GC scratch buffers, and atomic drop accounting.
 */
public final class LaneWriter implements AutoCloseable {

    private static final int MAX_POOLED_VIRTUAL_SCRATCH = 64;

    private final MemorySegment fileSegment;
    private final long laneDescOffset;
    private final int signalKind;
    private final int maxFrameSize;
    private final int maxPayloadSize;
    private final SpscShard[] spscShards;
    private final MpscShard mpscShard;
    private final WakeupNotifier wakeup;

    private final ThreadLocal<PlatformThreadState> platformState;
    private final ConcurrentLinkedQueue<MemorySegment> virtualScratchPool = new ConcurrentLinkedQueue<>();

    @FunctionalInterface
    public interface PayloadEncoder {
        /**
         * Encodes frame payload into {@code scratch[0 .. maxPayloadSize)} and returns exact payload byte length.
         */
        int encode(MemorySegment scratch, int maxPayloadSize);
    }

    public LaneWriter(
            MemorySegment fileSegment,
            FileHeaderLayout.LaneDescriptorData desc,
            int tombstoneTimeoutMs,
            WakeupNotifier wakeup) {
        this.fileSegment = fileSegment;
        this.laneDescOffset = FileHeaderLayout.laneDescriptorOffset(desc.signalKind());
        this.signalKind = desc.signalKind();
        this.maxFrameSize = desc.maxFrameSize();
        this.maxPayloadSize = maxFrameSize - FRAME_ENVELOPE_SIZE;
        this.wakeup = wakeup;

        int numSpsc = desc.numSpscShards();
        this.spscShards = new SpscShard[numSpsc];
        long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
        for (int i = 0; i < numSpsc; i++) {
            long shardOff = desc.spscBaseOffset() + i * stride;
            this.spscShards[i] = new SpscShard(fileSegment, shardOff, desc.spscShardCapacity(), maxFrameSize);
        }
        this.mpscShard = new MpscShard(
                fileSegment, desc.mpscOffset(), desc.mpscCapacity(), maxFrameSize, tombstoneTimeoutMs);

        this.platformState = ThreadLocal.withInitial(this::initPlatformThreadState);
    }

    public int signalKind() {
        return signalKind;
    }

    public int maxFrameSize() {
        return maxFrameSize;
    }

    public int maxPayloadSize() {
        return maxPayloadSize;
    }

    public int spscShardCount() {
        return spscShards.length;
    }

    public MpscShard mpscShard() {
        return mpscShard;
    }

    public SpscShard spscShard(int idx) {
        return spscShards[idx];
    }

    /**
     * Encodes into a zero-GC reusable scratch segment and commits to this lane.
     *
     * @return {@code true} if committed, {@code false} if dropped (full or oversized)
     */
    public boolean writeFrame(int codecId, PayloadEncoder encoder) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = virtualScratchPool.poll();
            if (scratch == null) {
                scratch = MemorySegment.ofArray(new byte[maxPayloadSize]);
            }
            try {
                int payloadLen = encoder.encode(scratch, maxPayloadSize);
                return writeEncodedVirtual(codecId, scratch, 0L, payloadLen);
            } finally {
                if (virtualScratchPool.size() < MAX_POOLED_VIRTUAL_SCRATCH) {
                    virtualScratchPool.offer(scratch);
                }
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = encoder.encode(state.scratch, maxPayloadSize);
            return writeEncodedPlatform(state, codecId, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a steady-state Codec {@code 0x01} Measurement
     * (no inline attributes) directly into the lane's reusable scratch segment and ring.
     */
    public boolean writeMeasurement01Fast(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef,
            SpanContextData spanContext) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = virtualScratchPool.poll();
            if (scratch == null) {
                scratch = MemorySegment.ofArray(new byte[maxPayloadSize]);
            }
            try {
                int payloadLen = Codec01.encodeMeasurementFast(
                        scratch, 0L, maxPayloadSize, metricRef, timeUnixNano,
                        isDouble, valueBits, noRecordedValue, attrSetRef, spanContext);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                if (virtualScratchPool.size() < MAX_POOLED_VIRTUAL_SCRATCH) {
                    virtualScratchPool.offer(scratch);
                }
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeMeasurementFast(
                    state.scratch, 0L, maxPayloadSize, metricRef, timeUnixNano,
                    isDouble, valueBits, noRecordedValue, attrSetRef, spanContext);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Writes an already-encoded payload slice into this lane.
     */
    public boolean writeEncoded(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (Thread.currentThread().isVirtual()) {
            return writeEncodedVirtual(codecId, payloadSrc, payloadOffset, payloadLen);
        }
        PlatformThreadState state = platformState.get();
        return writeEncodedPlatform(state, codecId, payloadSrc, payloadOffset, payloadLen);
    }

    private boolean writeEncodedVirtual(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        // Virtual threads ALWAYS route directly to the Aeron MPSC overflow shard (never lease SPSC shards)
        SpscShard.WriteResult res = mpscShard.tryWrite(
                codecId, signalKind, payloadSrc, payloadOffset, payloadLen, null, wakeup);
        if (res == SpscShard.WriteResult.OK) {
            return true;
        }
        recordDrop(payloadLen);
        return false;
    }

    private boolean writeEncodedPlatform(
            PlatformThreadState state, int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (state.leasedShard != null) {
            SpscShard.WriteResult res = state.leasedShard.tryWrite(
                    codecId, signalKind, payloadSrc, payloadOffset, payloadLen, wakeup);
            if (res == SpscShard.WriteResult.OK) {
                return true;
            }
            if (res == SpscShard.WriteResult.MESSAGE_TOO_LARGE) {
                recordDrop(payloadLen);
                return false;
            }
            // Full-shard overflow spill to MPSC (Spec Section 5.2)
        }
        SpscShard.WriteResult res = mpscShard.tryWrite(
                codecId, signalKind, payloadSrc, payloadOffset, payloadLen, state.mpscCachedHead, wakeup);
        if (res == SpscShard.WriteResult.OK) {
            return true;
        }
        recordDrop(payloadLen);
        return false;
    }

    public void recordDrop(int payloadBytes) {
        Atomics.addLong(fileSegment, laneDescOffset + LANE_DROPPED_FRAMES_OFF, 1L);
        Atomics.addLong(fileSegment, HDR_DROPPED_FRAMES_OFF, 1L);
        Atomics.addLong(fileSegment, HDR_DROPPED_BYTES_OFF, Math.max(0, payloadBytes));
    }

    public long laneDroppedFrames() {
        return Atomics.getLongOpaque(fileSegment, laneDescOffset + LANE_DROPPED_FRAMES_OFF);
    }

    public long claimedSpscMask() {
        return Atomics.getLongAcquire(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF);
    }

    /**
     * Releases the current platform thread's SPSC shard lease (if any).
     */
    public void releaseCurrentThreadShard() {
        if (Thread.currentThread().isVirtual()) {
            return;
        }
        PlatformThreadState state = platformState.get();
        if (state.shardIndex >= 0) {
            int idx = state.shardIndex;
            spscShards[idx].setOwnerTid(0L);
            Atomics.andLongRelease(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF, ~(1L << idx));
            state.shardIndex = -1;
            state.leasedShard = null;
        }
        platformState.remove();
    }

    private PlatformThreadState initPlatformThreadState() {
        int leasedIdx = tryLeaseSpscShard();
        SpscShard shard = leasedIdx >= 0 ? spscShards[leasedIdx] : null;
        if (shard != null) {
            shard.syncOnAcquire();
            shard.setOwnerTid(Thread.currentThread().threadId());
        }
        return new PlatformThreadState(
                leasedIdx, shard, MemorySegment.ofArray(new byte[maxPayloadSize]), new long[] {0L});
    }

    private int tryLeaseSpscShard() {
        int n = spscShards.length;
        if (n == 0) {
            return -1;
        }
        long maskOffset = laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF;
        while (true) {
            long current = Atomics.getLongAcquire(fileSegment, maskOffset);
            int bit = -1;
            for (int i = 0; i < n; i++) {
                if ((current & (1L << i)) == 0L) {
                    bit = i;
                    break;
                }
            }
            if (bit < 0) {
                return -1;
            }
            if (Atomics.casLong(fileSegment, maskOffset, current, current | (1L << bit))) {
                return bit;
            }
        }
    }

    @Override
    public void close() {
        for (int i = 0; i < spscShards.length; i++) {
            spscShards[i].setOwnerTid(0L);
        }
        Atomics.setLongRelease(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF, 0L);
        virtualScratchPool.clear();
    }

    private static final class PlatformThreadState {
        int shardIndex;
        SpscShard leasedShard;
        final MemorySegment scratch;
        final long[] mpscCachedHead;

        PlatformThreadState(int shardIndex, SpscShard leasedShard, MemorySegment scratch, long[] mpscCachedHead) {
            this.shardIndex = shardIndex;
            this.leasedShard = leasedShard;
            this.scratch = scratch;
            this.mpscCachedHead = mpscCachedHead;
        }
    }
}
