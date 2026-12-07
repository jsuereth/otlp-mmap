package io.opentelemetry.mmap.transport;

import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.SpanContextData;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;

/**
 * Hybrid per-lane producer managing exclusive platform-thread SPSC shard leases,
 * automatic Aeron MPSC routing for Java Virtual Threads ({@link Thread#isVirtual()}),
 * full-shard overflow spill, reusable zero-GC scratch buffers, and atomic drop accounting.
 */
public final class LaneWriter implements AutoCloseable {

    private static final int MAX_POOLED_VIRTUAL_SCRATCH = 64;
    // 16 references (64 bytes under compressed oops) stride to eliminate false sharing across virtual threads
    private static final int VIRTUAL_SCRATCH_STRIDE = 16;

    private final MemorySegment fileSegment;
    private final long laneDescOffset;
    private final int signalKind;
    private final int maxFrameSize;
    private final int maxPayloadSize;
    private final SpscShard[] spscShards;
    private final MpscShard mpscShard;
    private final WakeupNotifier wakeup;

    private final ThreadLocal<PlatformThreadState> platformState;
    private final AtomicReferenceArray<MemorySegment> virtualScratchSlots =
            new AtomicReferenceArray<>(MAX_POOLED_VIRTUAL_SCRATCH * VIRTUAL_SCRATCH_STRIDE);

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

    private MemorySegment acquireVirtualScratch() {
        int slot = ((int) (Thread.currentThread().threadId() & (MAX_POOLED_VIRTUAL_SCRATCH - 1))) * VIRTUAL_SCRATCH_STRIDE;
        MemorySegment scratch = virtualScratchSlots.getAndSet(slot, null);
        return scratch != null ? scratch : MemorySegment.ofArray(new byte[maxPayloadSize]);
    }

    private void releaseVirtualScratch(MemorySegment scratch) {
        int slot = ((int) (Thread.currentThread().threadId() & (MAX_POOLED_VIRTUAL_SCRATCH - 1))) * VIRTUAL_SCRATCH_STRIDE;
        virtualScratchSlots.setRelease(slot, scratch);
    }

    /**
     * Encodes into a zero-GC reusable scratch segment and commits to this lane.
     *
     * @return {@code true} if committed, {@code false} if dropped (full or oversized)
     */
    public boolean writeFrame(int codecId, PayloadEncoder encoder) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = encoder.encode(scratch, maxPayloadSize);
                return writeEncodedVirtual(codecId, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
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
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeMeasurementFast(
                        scratch, 0L, maxPayloadSize, metricRef, timeUnixNano,
                        isDouble, valueBits, noRecordedValue, attrSetRef, spanContext);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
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
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} StartSpan with zero attributes.
     */
    public boolean writeStartSpanNoAttrsFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long startTimeUnixNano,
            int spanKind,
            int flags,
            boolean hasParentSpanId,
            long parentSpanId,
            String name,
            String traceState) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeStartSpanNoAttrsFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                        startTimeUnixNano, spanKind, flags, hasParentSpanId, parentSpanId, name, traceState);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeStartSpanNoAttrsFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                    startTimeUnixNano, spanKind, flags, hasParentSpanId, parentSpanId, name, traceState);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} StartSpan with 0..4 inline attributes.
     */
    public boolean writeStartSpanInlineFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long startTimeUnixNano,
            int spanKind,
            int flags,
            boolean hasParentSpanId,
            long parentSpanId,
            String name,
            String traceState,
            int attrCount,
            int k0, byte t0, String o0, long v0,
            int k1, byte t1, String o1, long v1,
            int k2, byte t2, String o2, long v2,
            int k3, byte t3, String o3, long v3) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeStartSpanInlineFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                        startTimeUnixNano, spanKind, flags, hasParentSpanId, parentSpanId, name, traceState,
                        attrCount, k0, t0, o0, v0, k1, t1, o1, v1, k2, t2, o2, v2, k3, t3, o3, v3);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeStartSpanInlineFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                    startTimeUnixNano, spanKind, flags, hasParentSpanId, parentSpanId, name, traceState,
                    attrCount, k0, t0, o0, v0, k1, t1, o1, v1, k2, t2, o2, v2, k3, t3, o3, v3);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} EndSpan.
     */
    public boolean writeEndSpanFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long endTimeUnixNano,
            int statusCode,
            String statusMessage) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeEndSpanFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                        endTimeUnixNano, statusCode, statusMessage);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeEndSpanFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                    endTimeUnixNano, statusCode, statusMessage);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} SetStatus.
     */
    public boolean writeSetStatusFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int statusCode,
            String statusMessage) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeSetStatusFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                        statusCode, statusMessage);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeSetStatusFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                    statusCode, statusMessage);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} AddEvent with zero attributes.
     */
    public boolean writeAddEventEmptyFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long timeUnixNano,
            String name) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeAddEventEmptyFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId, timeUnixNano, name);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeAddEventEmptyFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId, timeUnixNano, name);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} UpdateAttributes with 1 inline attribute.
     */
    public boolean writeUpdateSingleAttrFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int keyRef,
            byte attrType,
            String strVal,
            long longVal) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeUpdateSingleAttrFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                        keyRef, attrType, strVal, longVal);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeUpdateSingleAttrFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId,
                    keyRef, attrType, strVal, longVal);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} ChangeSpanName.
     */
    public boolean writeChangeSpanNameFast(
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            String name) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeChangeSpanNameFast(
                        scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId, name);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeChangeSpanNameFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, traceIdHi, traceIdLo, spanId, name);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} LogEvent with String body and zero attributes.
     */
    public boolean writeLogEventNoAttrsFast(
            int scopeRef,
            long timeUnixNano,
            int severityNumber,
            long observedTimeUnixNano,
            int eventNameRef,
            boolean hasSpanCtx,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int spanFlags,
            String severityText,
            String bodyString) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeLogEventNoAttrsFast(
                        scratch, 0L, maxPayloadSize, scopeRef, timeUnixNano, severityNumber,
                        observedTimeUnixNano, eventNameRef, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                        severityText, bodyString);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeLogEventNoAttrsFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, timeUnixNano, severityNumber,
                    observedTimeUnixNano, eventNameRef, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                    severityText, bodyString);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Zero-GC, closure-free fast path for writing a Codec {@code 0x01} LogEvent with String body and 0..4 inline attributes.
     */
    public boolean writeLogEventInlineFast(
            int scopeRef,
            long timeUnixNano,
            int severityNumber,
            long observedTimeUnixNano,
            int eventNameRef,
            boolean hasSpanCtx,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int spanFlags,
            String severityText,
            String bodyString,
            int attrCount,
            int k0, byte t0, String o0, long v0,
            int k1, byte t1, String o1, long v1,
            int k2, byte t2, String o2, long v2,
            int k3, byte t3, String o3, long v3) {
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = Codec01.encodeLogEventInlineFast(
                        scratch, 0L, maxPayloadSize, scopeRef, timeUnixNano, severityNumber,
                        observedTimeUnixNano, eventNameRef, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                        severityText, bodyString, attrCount,
                        k0, t0, o0, v0, k1, t1, o1, v1, k2, t2, o2, v2, k3, t3, o3, v3);
                return writeEncodedVirtual(CODEC_BINARY, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = platformState.get();
            int payloadLen = Codec01.encodeLogEventInlineFast(
                    state.scratch, 0L, maxPayloadSize, scopeRef, timeUnixNano, severityNumber,
                    observedTimeUnixNano, eventNameRef, hasSpanCtx, traceIdHi, traceIdLo, spanId, spanFlags,
                    severityText, bodyString, attrCount,
                    k0, t0, o0, v0, k1, t1, o1, v1, k2, t2, o2, v2, k3, t3, o3, v3);
            return writeEncodedPlatform(state, CODEC_BINARY, state.scratch, 0L, payloadLen);
        }
    }

    /**
     * Writes an already-encoded payload slice into this lane (routing via the current platform thread's SPSC shard if leased).
     */
    public boolean writeEncoded(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (Thread.currentThread().isVirtual()) {
            return writeEncodedVirtual(codecId, payloadSrc, payloadOffset, payloadLen);
        }
        PlatformThreadState state = platformState.get();
        return writeEncodedPlatform(state, codecId, payloadSrc, payloadOffset, payloadLen);
    }

    /**
     * Writes an already-encoded payload slice directly to the lane's MPSC overflow shard without leasing an SPSC shard.
     * Used by daemon flushers and cross-thread flush calls so background threads never steal SPSC shards from worker threads.
     */
    public boolean writeEncodedMpscOnly(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        return writeEncodedVirtual(codecId, payloadSrc, payloadOffset, payloadLen);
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
        for (int i = 0; i < virtualScratchSlots.length(); i += VIRTUAL_SCRATCH_STRIDE) {
            virtualScratchSlots.setOpaque(i, null);
        }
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
