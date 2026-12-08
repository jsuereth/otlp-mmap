package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.lang.foreign.MemorySegment;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Aeron-style Multi-Producer Single-Consumer (MPSC) byte-stream overflow shard (Spec Section 6.2):
 * 192 B header + power-of-two data buffer, 2-phase negative-length reservation, tombstone recovery,
 * and mandatory L1-hot batch zeroing before advancing {@code head}.
 */
public final class MpscShard {

    private final MemorySegment header;
    private final MemorySegment data;
    private final long capacity;
    private final long mask;
    private final int maxFrameSize;
    private final int tombstoneTimeoutMs;
    // Shared monotonic cached head for virtual threads / non-cached callers (avoids per-frame MPSC_HEAD_OFF acquire & wakeup storm)
    private volatile long sharedCachedHead;

    public MpscShard(MemorySegment fileSegment, long mpscOffset, long capacity, int maxFrameSize, int tombstoneTimeoutMs) {
        this.header = fileSegment.asSlice(mpscOffset, MPSC_HEADER_SIZE);
        this.data = fileSegment.asSlice(mpscOffset + MPSC_HEADER_SIZE, capacity);
        this.capacity = capacity;
        this.mask = capacity - 1L;
        this.maxFrameSize = maxFrameSize;
        this.tombstoneTimeoutMs = tombstoneTimeoutMs;
        this.sharedCachedHead = Atomics.getLongAcquire(header, MPSC_HEAD_OFF);
    }

    /**
     * Initializes the immutable CL0 MPSC shard header fields (called during file INIT state).
     */
    public static void initHeader(
            MemorySegment fileSegment, long mpscOffset, long capacity, int maxFrameSize, int tombstoneTimeoutMs) {
        WireBuffer.putZeroes(fileSegment, mpscOffset, MPSC_HEADER_SIZE);
        WireBuffer.putI64(fileSegment, mpscOffset + MPSC_CAPACITY_OFF, capacity);
        WireBuffer.putI32(fileSegment, mpscOffset + MPSC_MAX_FRAME_SIZE_OFF, maxFrameSize);
        WireBuffer.putI32(fileSegment, mpscOffset + MPSC_TOMBSTONE_TIMEOUT_MS_OFF, tombstoneTimeoutMs);
    }

    public int tombstoneTimeoutMs() {
        return tombstoneTimeoutMs;
    }

    /**
     * Writes a frame payload using Aeron 2-phase negative-length reservation.
     *
     * @param cachedHeadHolder 1-element array holding this producer's cached head (or {@code null} for virtual threads)
     */
    public SpscShard.WriteResult tryWrite(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            long[] cachedHeadHolder,
            WakeupNotifier wakeup) {
        return tryWriteInternal(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, cachedHeadHolder, wakeup, false);
    }

    /**
     * Package-private variant called by {@link LaneWriter} while already holding the lifecycle read lock.
     */
    SpscShard.WriteResult tryWriteLocked(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            long[] cachedHeadHolder,
            WakeupNotifier wakeup) {
        return tryWriteInternal(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, cachedHeadHolder, wakeup, true);
    }

    private SpscShard.WriteResult tryWriteInternal(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            long[] cachedHeadHolder,
            WakeupNotifier wakeup,
            boolean callerHoldsLifecycleLock) {
        if (payloadLen < 0 || payloadLen > maxFrameSize - FRAME_ENVELOPE_SIZE) {
            return SpscShard.WriteResult.MESSAGE_TOO_LARGE;
        }
        int frameLen = FRAME_ENVELOPE_SIZE + payloadLen;
        int alignedLen = alignUp(frameLen, 8);
        if (alignedLen > maxFrameSize) {
            return SpscShard.WriteResult.MESSAGE_TOO_LARGE;
        }

        long cachedHead = cachedHeadHolder != null
                ? cachedHeadHolder[0]
                : sharedCachedHead;

        long cur = Atomics.getLongOpaque(header, MPSC_TAIL_OFF);
        long off;
        long padBytes;
        long writeOff;
        long needed;

        // Reservation CAS loop using witness-returning compareAndExchange
        while (true) {
            off = cur & mask;
            long remaining = capacity - off;
            if (alignedLen <= remaining) {
                padBytes = 0L;
                writeOff = off;
                needed = alignedLen;
            } else {
                padBytes = remaining;
                writeOff = 0L;
                needed = padBytes + alignedLen;
            }

            // Wraparound-safe unsigned capacity check: free = capacity - (cur - cachedHead) < needed
            long used = cur - cachedHead;
            if (Long.compareUnsigned(used, capacity) > 0 || Long.compareUnsigned(capacity - used, needed) < 0) {
                cachedHead = Atomics.getLongAcquire(header, MPSC_HEAD_OFF);
                if (cachedHeadHolder != null) {
                    cachedHeadHolder[0] = cachedHead;
                } else {
                    sharedCachedHead = cachedHead;
                }
                used = cur - cachedHead;
                if (Long.compareUnsigned(used, capacity) > 0 || Long.compareUnsigned(capacity - used, needed) < 0) {
                    return SpscShard.WriteResult.FULL;
                }
            }

            long witness = Atomics.caeLong(header, MPSC_TAIL_OFF, cur, cur + needed);
            if (witness == cur) {
                break;
            }
            cur = witness;
            Thread.onSpinWait();
        }

        // Phase 1: Negative-length reservation (crash-recovery fence)
        Atomics.setIntRelease(data, writeOff, -alignedLen);

        if (padBytes > 0) {
            WireBuffer.putI32(data, off + 4, (CODEC_PADDING & 0xFF) | ((SIGNAL_PADDING & 0xFF) << 8));
            Atomics.setIntRelease(data, off, (int) padBytes);
        }

        // Payload write
        WireBuffer.putI32(data, writeOff + 4, (codecId & 0xFF) | ((signalKind & 0xFF) << 8));
        if (payloadLen > 0) {
            MemorySegment.copy(payloadSrc, payloadOffset, data, writeOff + FRAME_ENVELOPE_SIZE, payloadLen);
        }
        int padZero = alignedLen - frameLen;
        if (padZero > 0) {
            WireBuffer.putZeroes(data, writeOff + frameLen, padZero);
        }

        // Phase 2: Commit (flip length positive with Release ordering)
        Atomics.setIntRelease(data, writeOff, frameLen);

        // Empty-transition wakeup guard
        if (wakeup != null && Long.compareUnsigned((cur + needed) - cachedHead, needed) <= 0) {
            if (callerHoldsLifecycleLock) {
                wakeup.notifyIfSleepingLocked();
            } else {
                wakeup.notifyIfSleeping();
            }
        }
        return SpscShard.WriteResult.OK;
    }

    /**
     * Consumer reader for MPSC overflow shard with HoL-free tombstone recovery and mandatory L1-hot batch zeroing.
     */
    public static final class Reader {
        private final MemorySegment fileHeader;
        private final MemorySegment header;
        private final MemorySegment data;
        private final long capacity;
        private final long mask;
        private final int maxFrameSize;
        private final int tombstoneTimeoutMs;
        private long localHead;
        private long stalledOffset = -1L;
        private long stalledSinceNanos = 0L;

        public Reader(MemorySegment fileSegment, long mpscOffset, long capacity, int maxFrameSize, int tombstoneTimeoutMs) {
            this.fileHeader = fileSegment;
            this.header = fileSegment.asSlice(mpscOffset, MPSC_HEADER_SIZE);
            this.data = fileSegment.asSlice(mpscOffset + MPSC_HEADER_SIZE, capacity);
            this.capacity = capacity;
            this.mask = capacity - 1L;
            this.maxFrameSize = maxFrameSize;
            this.tombstoneTimeoutMs = tombstoneTimeoutMs;
            this.localHead = Atomics.getLongAcquire(header, MPSC_HEAD_OFF);
        }

        public int drain(SpscShard.FrameHandler handler, long maxBytes) {
            long startHead = localHead;
            long cur = startHead;
            int frames = 0;

            while (Long.compareUnsigned(cur - startHead, maxBytes) < 0) {
                long off = cur & mask;
                int rawLen = Atomics.getIntAcquire(data, off);
                if (rawLen > 0) {
                    stalledOffset = -1L;
                    if (rawLen < FRAME_ENVELOPE_SIZE || rawLen > maxFrameSize) {
                        throw new WireException(WireException.Code.INVALID_FRAME, "MPSC invalid frame_len: " + rawLen);
                    }
                    int codecId = WireBuffer.getU8(data, off + 4);
                    int signalKind = WireBuffer.getU8(data, off + 5);
                    int frameFlags = WireBuffer.getU16(data, off + 6);
                    if (frameFlags != 0) {
                        throw new WireException(WireException.Code.INVALID_FLAGS, "MPSC frame_flags != 0");
                    }
                    if (codecId == CODEC_PADDING) {
                        if (off + rawLen != capacity) {
                            throw new WireException(WireException.Code.INVALID_FRAME, "MPSC padding does not reach wrap");
                        }
                        cur += rawLen;
                        continue;
                    }
                    handler.onFrame(codecId, signalKind, data.asSlice(off + FRAME_ENVELOPE_SIZE, rawLen - FRAME_ENVELOPE_SIZE));
                    cur += alignUp(rawLen, 8);
                    frames++;
                } else if (rawLen == 0) {
                    break;
                } else {
                    // Negative length: in-flight reservation
                    long skipLen = -(long) rawLen;
                    if (skipLen < FRAME_ENVELOPE_SIZE || (skipLen % 8) != 0 || skipLen > maxFrameSize) {
                        throw new WireException(WireException.Code.INVALID_FRAME, "MPSC invalid tombstone skip_len: " + skipLen);
                    }
                    boolean producerClosed = Atomics.getIntAcquire(fileHeader, HDR_PRODUCER_STATE_OFF) == STATE_CLOSED;
                    long now = System.nanoTime();
                    if (stalledOffset != cur) {
                        stalledOffset = cur;
                        stalledSinceNanos = now;
                    }
                    boolean timedOut = (now - stalledSinceNanos) >= (long) tombstoneTimeoutMs * 1_000_000L;
                    if (producerClosed || timedOut) {
                        // Tombstone skip: advance past dead reservation and continue draining
                        cur += skipLen;
                        stalledOffset = -1L;
                        continue;
                    }
                    break;
                }
            }

            // Mandatory L1-hot batch zeroing BEFORE advancing head
            if (cur != startHead) {
                long drained = cur - startHead;
                long startOff = startHead & mask;
                long endOff = cur & mask;
                if (Long.compareUnsigned(drained, capacity) >= 0) {
                    data.fill((byte) 0);
                } else if (startOff < endOff) {
                    data.asSlice(startOff, endOff - startOff).fill((byte) 0);
                } else {
                    data.asSlice(startOff, capacity - startOff).fill((byte) 0);
                    if (endOff > 0) {
                        data.asSlice(0, endOff).fill((byte) 0);
                    }
                }
                Atomics.setLongRelease(header, MPSC_HEAD_OFF, cur);
                localHead = cur;
            }
            return frames;
        }
    }
}
