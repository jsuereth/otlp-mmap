package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;

import java.lang.foreign.MemorySegment;
import java.lang.ref.WeakReference;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.StampedLock;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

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
    private final StampedLock lifecycleLock;
    private final AtomicBoolean unmapped;
    private final OverflowConfig overflowConfig;
    private final OverflowConfig.OverflowMode overflowMode;
    private final long startTimeUnixNano;
    private final long mpscOffset;
    private final long mpscCapacity;

    // Strong references live in activePlatformStates (cleared on close()); ThreadLocal holds only WeakReference
    // so closed MmapFile buffers and SPSC shards are immediately GC-able in long-lived thread pools.
    private final Set<PlatformThreadState> activePlatformStates = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<WeakReference<PlatformThreadState>> platformState = new ThreadLocal<>();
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
        this(fileSegment, desc, tombstoneTimeoutMs, wakeup, new StampedLock(), new AtomicBoolean(false));
    }

    LaneWriter(
            MemorySegment fileSegment,
            FileHeaderLayout.LaneDescriptorData desc,
            int tombstoneTimeoutMs,
            WakeupNotifier wakeup,
            StampedLock lifecycleLock,
            AtomicBoolean unmapped) {
        this(fileSegment, desc, tombstoneTimeoutMs, wakeup, lifecycleLock, unmapped,
                OverflowConfig.dropDefault(), MmapConfig.currentEpochNanos());
    }

    LaneWriter(
            MemorySegment fileSegment,
            FileHeaderLayout.LaneDescriptorData desc,
            int tombstoneTimeoutMs,
            WakeupNotifier wakeup,
            StampedLock lifecycleLock,
            AtomicBoolean unmapped,
            OverflowConfig overflowConfig,
            long startTimeUnixNano) {
        this.fileSegment = fileSegment;
        this.laneDescOffset = FileHeaderLayout.laneDescriptorOffset(desc.signalKind());
        this.signalKind = desc.signalKind();
        this.maxFrameSize = desc.maxFrameSize();
        this.maxPayloadSize = maxFrameSize - FRAME_ENVELOPE_SIZE;
        this.wakeup = wakeup;
        this.lifecycleLock = lifecycleLock;
        this.unmapped = unmapped;
        this.overflowConfig = overflowConfig != null ? overflowConfig : OverflowConfig.dropDefault();
        this.overflowMode = this.overflowConfig.modeForSignal(this.signalKind);
        this.startTimeUnixNano = startTimeUnixNano;
        this.mpscOffset = desc.mpscOffset();
        this.mpscCapacity = desc.mpscCapacity();

        int numSpsc = desc.numSpscShards();
        this.spscShards = new SpscShard[numSpsc];
        long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
        for (int i = 0; i < numSpsc; i++) {
            long shardOff = desc.spscBaseOffset() + i * stride;
            this.spscShards[i] = new SpscShard(fileSegment, shardOff, desc.spscShardCapacity(), maxFrameSize);
        }
        this.mpscShard = new MpscShard(
                fileSegment, desc.mpscOffset(), desc.mpscCapacity(), maxFrameSize, tombstoneTimeoutMs);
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

    private PlatformThreadState getPlatformState() {
        WeakReference<PlatformThreadState> ref = platformState.get();
        PlatformThreadState state = ref != null ? ref.get() : null;
        if (state != null) {
            return state;
        }
        state = initPlatformThreadState();
        if (state != null) {
            platformState.set(new WeakReference<>(state));
        }
        return state;
    }

    private MemorySegment acquireVirtualScratch() {
        int slot = ((int) (Thread.currentThread().threadId() & (MAX_POOLED_VIRTUAL_SCRATCH - 1))) * VIRTUAL_SCRATCH_STRIDE;
        MemorySegment scratch = virtualScratchSlots.getAndSet(slot, null);
        return scratch != null ? scratch : MemorySegment.ofArray(new byte[maxPayloadSize]);
    }

    private void releaseVirtualScratch(MemorySegment scratch) {
        if (unmapped.get()) {
            return;
        }
        int slot = ((int) (Thread.currentThread().threadId() & (MAX_POOLED_VIRTUAL_SCRATCH - 1))) * VIRTUAL_SCRATCH_STRIDE;
        virtualScratchSlots.setRelease(slot, scratch);
    }

    /**
     * Encodes into a zero-GC reusable scratch segment and commits to this lane.
     *
     * @return {@code true} if committed, {@code false} if dropped (full, oversized, or closed)
     */
    public boolean writeFrame(int codecId, PayloadEncoder encoder) {
        if (unmapped.get()) {
            return false;
        }
        if (Thread.currentThread().isVirtual()) {
            MemorySegment scratch = acquireVirtualScratch();
            try {
                int payloadLen = encoder.encode(scratch, maxPayloadSize);
                return writeEncodedVirtual(codecId, scratch, 0L, payloadLen);
            } finally {
                releaseVirtualScratch(scratch);
            }
        } else {
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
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
            PlatformThreadState state = getPlatformState();
            if (state == null) {
                return false;
            }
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
        if (unmapped.get()) {
            return false;
        }
        if (Thread.currentThread().isVirtual()) {
            return writeEncodedVirtual(codecId, payloadSrc, payloadOffset, payloadLen);
        }
        PlatformThreadState state = getPlatformState();
        if (state == null) {
            return false;
        }
        return writeEncodedPlatform(state, codecId, payloadSrc, payloadOffset, payloadLen);
    }

    /**
     * Writes an already-encoded payload slice directly to the lane's MPSC overflow shard without leasing an SPSC shard.
     * Used by daemon flushers and cross-thread flush calls so background threads never steal SPSC shards from worker threads.
     */
    public boolean writeEncodedMpscOnly(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        return writeEncodedVirtual(codecId, payloadSrc, payloadOffset, payloadLen);
    }

    private boolean isDrainingLocked() {
        return Atomics.getIntAcquire(fileSegment, HDR_PRODUCER_STATE_OFF) >= STATE_DRAINING;
    }

    private boolean isCollectorAliveLocked() {
        long deadMs = overflowConfig.deadCollectorMs();
        if (deadMs <= 0L) {
            return true;
        }
        long hb = Atomics.getLongAcquire(fileSegment, HDR_COLLECTOR_HEARTBEAT_NS_OFF);
        long now = MmapConfig.currentEpochNanos();
        long threshNs = deadMs * 1_000_000L;
        if (hb == 0L) {
            return now >= startTimeUnixNano && (now - startTimeUnixNano) <= threshNs;
        }
        return now <= hb || (now - hb) <= threshNs;
    }

    /**
     * Returns {@code true} if adaptive shedding is configured and this lane's MPSC ring fill
     * meets or exceeds {@link OverflowConfig#shedWatermarkPct()}.
     */
    public boolean isAboveShedWatermark() {
        int wm = overflowConfig.shedWatermarkPct();
        if (wm <= 0 || unmapped.get() || mpscCapacity <= 0L) {
            return false;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return false;
            }
            long tail = Atomics.getLongOpaque(fileSegment, mpscOffset + MPSC_TAIL_OFF);
            long head = Atomics.getLongAcquire(fileSegment, mpscOffset + MPSC_HEAD_OFF);
            if (tail <= head) {
                return false;
            }
            long used = tail - head;
            return (used * 100L) / mpscCapacity >= wm;
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public OverflowConfig overflowConfig() {
        return overflowConfig;
    }

    private boolean writeEncodedVirtual(int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (unmapped.get()) {
            return false;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return false;
            }
            // Virtual threads ALWAYS route directly to the Aeron MPSC overflow shard (never lease SPSC shards)
            SpscShard.WriteResult res = mpscShard.tryWriteLocked(
                    codecId, signalKind, payloadSrc, payloadOffset, payloadLen, null, wakeup);
            if (res == SpscShard.WriteResult.OK) {
                return true;
            }
            if (res == SpscShard.WriteResult.MESSAGE_TOO_LARGE
                    || overflowMode == OverflowConfig.OverflowMode.DROP
                    || isDrainingLocked()
                    || !isCollectorAliveLocked()) {
                recordDropLocked(payloadLen);
                return false;
            }
            Atomics.addLong(fileSegment, HDR_BACKPRESSURE_WAITS_OFF, 1L);
            wakeup.notifyIfSleepingLocked();
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
        return retryWriteWithBackpressure(null, codecId, payloadSrc, payloadOffset, payloadLen);
    }

    private boolean writeEncodedPlatform(
            PlatformThreadState state, int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (unmapped.get()) {
            return false;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return false;
            }
            SpscShard.WriteResult res = tryWritePlatformOnceLocked(state, codecId, payloadSrc, payloadOffset, payloadLen);
            if (res == SpscShard.WriteResult.OK) {
                return true;
            }
            if (res == SpscShard.WriteResult.MESSAGE_TOO_LARGE
                    || overflowMode == OverflowConfig.OverflowMode.DROP
                    || isDrainingLocked()
                    || !isCollectorAliveLocked()) {
                recordDropLocked(payloadLen);
                return false;
            }
            Atomics.addLong(fileSegment, HDR_BACKPRESSURE_WAITS_OFF, 1L);
            wakeup.notifyIfSleepingLocked();
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
        return retryWriteWithBackpressure(state, codecId, payloadSrc, payloadOffset, payloadLen);
    }

    private SpscShard.WriteResult tryWritePlatformOnceLocked(
            PlatformThreadState state, int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        if (state.leasedShard != null) {
            SpscShard.WriteResult res = state.leasedShard.tryWriteLocked(
                    codecId, signalKind, payloadSrc, payloadOffset, payloadLen, wakeup);
            if (res == SpscShard.WriteResult.OK || res == SpscShard.WriteResult.MESSAGE_TOO_LARGE) {
                return res;
            }
            // Full-shard overflow spill to MPSC (Spec Section 5.2)
        }
        return mpscShard.tryWriteLocked(
                codecId, signalKind, payloadSrc, payloadOffset, payloadLen, state.mpscCachedHead, wakeup);
    }

    /**
     * ADR-010 backpressure retry loop. Releases {@link #lifecycleLock} between attempts so
     * {@link MmapFile#close()} and dictionary growth never stall waiting on a parked writer,
     * and uses virtual-thread-friendly {@link LockSupport#parkNanos(long)} (never pinning carriers).
     */
    private boolean retryWriteWithBackpressure(
            PlatformThreadState state, int codecId, MemorySegment payloadSrc, long payloadOffset, int payloadLen) {
        boolean hasDeadline = overflowMode == OverflowConfig.OverflowMode.BLOCK_TIMEOUT;
        long deadlineNs = hasDeadline ? System.nanoTime() + overflowConfig.timeoutMs() * 1_000_000L : 0L;

        // Short spin phase to absorb transient collector drain stalls without parking
        for (int spin = 0; spin < 32; spin++) {
            if (unmapped.get()) {
                return false;
            }
            long stamp = lifecycleLock.readLock();
            try {
                if (unmapped.get()) {
                    return false;
                }
                SpscShard.WriteResult res = (state != null)
                        ? tryWritePlatformOnceLocked(state, codecId, payloadSrc, payloadOffset, payloadLen)
                        : mpscShard.tryWriteLocked(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, null, wakeup);
                if (res == SpscShard.WriteResult.OK) {
                    return true;
                }
            } finally {
                lifecycleLock.unlockRead(stamp);
            }
            Thread.onSpinWait();
        }

        long backoffNs = 50_000L; // 50 us -> 1 ms cap
        while (true) {
            if (unmapped.get()) {
                return false;
            }
            long sleepNs = backoffNs;
            if (hasDeadline) {
                long remNs = deadlineNs - System.nanoTime();
                if (remNs <= 0L) {
                    recordDrop(payloadLen);
                    return false;
                }
                if (remNs < sleepNs) {
                    sleepNs = remNs;
                }
            }
            LockSupport.parkNanos(sleepNs);
            if (backoffNs < 1_000_000L) {
                backoffNs = Math.min(1_000_000L, backoffNs * 2L);
            }
            long stamp = lifecycleLock.readLock();
            try {
                if (unmapped.get()) {
                    return false;
                }
                if (isDrainingLocked() || !isCollectorAliveLocked()) {
                    recordDropLocked(payloadLen);
                    return false;
                }
                SpscShard.WriteResult res = (state != null)
                        ? tryWritePlatformOnceLocked(state, codecId, payloadSrc, payloadOffset, payloadLen)
                        : mpscShard.tryWriteLocked(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, null, wakeup);
                if (res == SpscShard.WriteResult.OK) {
                    return true;
                }
                wakeup.notifyIfSleepingLocked();
            } finally {
                lifecycleLock.unlockRead(stamp);
            }
        }
    }

    private void recordDropLocked(int payloadBytes) {
        Atomics.addLong(fileSegment, laneDescOffset + LANE_DROPPED_FRAMES_OFF, 1L);
        Atomics.addLong(fileSegment, HDR_DROPPED_FRAMES_OFF, 1L);
        Atomics.addLong(fileSegment, HDR_DROPPED_BYTES_OFF, Math.max(0, payloadBytes));
    }

    public void recordShed(int payloadBytes) {
        if (unmapped.get()) {
            return;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return;
            }
            recordDropLocked(payloadBytes);
            Atomics.addLong(fileSegment, HDR_SHED_FRAMES_OFF, 1L);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public void recordDrop(int payloadBytes) {
        if (unmapped.get()) {
            return;
        }
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return;
            }
            recordDropLocked(payloadBytes);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long laneDroppedFrames() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongOpaque(fileSegment, laneDescOffset + LANE_DROPPED_FRAMES_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    public long claimedSpscMask() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return 0L;
            }
            return Atomics.getLongAcquire(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    /**
     * Releases the current platform thread's SPSC shard lease (if any).
     */
    public void releaseCurrentThreadShard() {
        if (Thread.currentThread().isVirtual()) {
            return;
        }
        WeakReference<PlatformThreadState> ref = platformState.get();
        PlatformThreadState state = ref != null ? ref.get() : null;
        platformState.remove();
        if (state == null) {
            return;
        }
        activePlatformStates.remove(state);
        if (state.shardIndex >= 0) {
            long stamp = lifecycleLock.readLock();
            try {
                if (!unmapped.get()) {
                    int idx = state.shardIndex;
                    spscShards[idx].setOwnerTid(0L);
                    Atomics.andLongRelease(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF, ~(1L << idx));
                }
            } finally {
                lifecycleLock.unlockRead(stamp);
            }
            state.shardIndex = -1;
            state.leasedShard = null;
        }
    }

    private PlatformThreadState initPlatformThreadState() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return null;
            }
            int leasedIdx = tryLeaseSpscShardLocked();
            SpscShard shard = leasedIdx >= 0 ? spscShards[leasedIdx] : null;
            if (shard != null) {
                shard.syncOnAcquire();
                shard.setOwnerTid(Thread.currentThread().threadId());
            }
            PlatformThreadState state = new PlatformThreadState(
                    Thread.currentThread(),
                    leasedIdx,
                    shard,
                    MemorySegment.ofArray(new byte[maxPayloadSize]),
                    new long[] {0L});
            if (activePlatformStates.size() >= 64) {
                pruneDeadPlatformStates();
            }
            activePlatformStates.add(state);
            return state;
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    private void pruneDeadPlatformStates() {
        for (PlatformThreadState st : activePlatformStates) {
            Thread owner = st.owner.get();
            if (owner == null || !owner.isAlive()) {
                activePlatformStates.remove(st);
            }
        }
    }

    private int tryLeaseSpscShardLocked() {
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

    /**
     * Clears SPSC ownership headers while the file mapping is still live (called by {@link MmapFile#close()}
     * prior to acquiring the exclusive unmap write lock).
     */
    void clearSpscOwnershipHeaders() {
        long stamp = lifecycleLock.readLock();
        try {
            if (unmapped.get()) {
                return;
            }
            for (int i = 0; i < spscShards.length; i++) {
                spscShards[i].setOwnerTid(0L);
            }
            Atomics.setLongRelease(fileSegment, laneDescOffset + LANE_CLAIMED_SPSC_MASK_OFF, 0L);
        } finally {
            lifecycleLock.unlockRead(stamp);
        }
    }

    /**
     * Releases all strong references to thread-local buffers so closed lanes are GC-able in thread pools.
     */
    void clearPooledBuffers() {
        activePlatformStates.clear();
        for (int i = 0; i < virtualScratchSlots.length(); i += VIRTUAL_SCRATCH_STRIDE) {
            virtualScratchSlots.setOpaque(i, null);
        }
    }

    @Override
    public void close() {
        clearSpscOwnershipHeaders();
        clearPooledBuffers();
    }

    public int activePlatformStateCount() {
        return activePlatformStates.size();
    }

    private static final class PlatformThreadState {
        final WeakReference<Thread> owner;
        int shardIndex;
        SpscShard leasedShard;
        final MemorySegment scratch;
        final long[] mpscCachedHead;

        PlatformThreadState(Thread owner, int shardIndex, SpscShard leasedShard, MemorySegment scratch, long[] mpscCachedHead) {
            this.owner = new WeakReference<>(owner);
            this.shardIndex = shardIndex;
            this.leasedShard = leasedShard;
            this.scratch = scratch;
            this.mpscCachedHead = mpscCachedHead;
        }
    }
}
