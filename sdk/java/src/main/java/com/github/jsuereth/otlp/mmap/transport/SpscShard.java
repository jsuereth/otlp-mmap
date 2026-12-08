package com.github.jsuereth.otlp.mmap.transport;

import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.lang.foreign.MemorySegment;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Single-Producer Single-Consumer (SPSC) byte-stream shard (Spec Section 6.1):
 * 128 B header + power-of-two data buffer, zero CAS, zero {@code memset}.
 */
public final class SpscShard {

    public enum WriteResult {
        OK,
        FULL,
        MESSAGE_TOO_LARGE
    }

    private final MemorySegment header;
    private final MemorySegment data;
    private final long capacity;
    private final long mask;
    private final int maxFrameSize;

    // Single-producer thread-local state (valid because this shard is exclusively leased to one platform thread)
    private long localTail;
    private long cachedHead;

    public SpscShard(MemorySegment fileSegment, long shardOffset, long capacity, int maxFrameSize) {
        this.header = fileSegment.asSlice(shardOffset, SPSC_HEADER_SIZE);
        this.data = fileSegment.asSlice(shardOffset + SPSC_HEADER_SIZE, capacity);
        this.capacity = capacity;
        this.mask = capacity - 1L;
        this.maxFrameSize = maxFrameSize;
        this.localTail = Atomics.getLongOpaque(header, SPSC_TAIL_OFF);
        this.cachedHead = Atomics.getLongAcquire(header, SPSC_HEAD_OFF);
    }

    public void setOwnerTid(long tid) {
        Atomics.setLongOpaque(header, SPSC_OWNER_TID_OFF, tid);
    }

    public long ownerTid() {
        return Atomics.getLongOpaque(header, SPSC_OWNER_TID_OFF);
    }

    /**
     * Refreshes local producer cursors when a thread newly acquires a previously used shard.
     */
    public void syncOnAcquire() {
        this.localTail = Atomics.getLongAcquire(header, SPSC_TAIL_OFF);
        this.cachedHead = Atomics.getLongAcquire(header, SPSC_HEAD_OFF);
    }

    /**
     * Writes a frame payload copied from {@code payloadSrc[payloadOffset .. payloadOffset + payloadLen)}
     * with zero CAS and zero heap allocation.
     */
    public WriteResult tryWrite(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            WakeupNotifier wakeup) {
        return tryWriteInternal(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, wakeup, false);
    }

    /**
     * Package-private variant called by {@link LaneWriter} while already holding the lifecycle read lock.
     */
    WriteResult tryWriteLocked(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            WakeupNotifier wakeup) {
        return tryWriteInternal(codecId, signalKind, payloadSrc, payloadOffset, payloadLen, wakeup, true);
    }

    private WriteResult tryWriteInternal(
            int codecId,
            int signalKind,
            MemorySegment payloadSrc,
            long payloadOffset,
            int payloadLen,
            WakeupNotifier wakeup,
            boolean callerHoldsLifecycleLock) {
        if (payloadLen < 0 || payloadLen > maxFrameSize - FRAME_ENVELOPE_SIZE) {
            return WriteResult.MESSAGE_TOO_LARGE;
        }
        int frameLen = FRAME_ENVELOPE_SIZE + payloadLen;
        int alignedLen = alignUp(frameLen, 8);
        if (alignedLen > maxFrameSize) {
            return WriteResult.MESSAGE_TOO_LARGE;
        }

        long off = localTail & mask;
        long remaining = capacity - off;
        long padBytes;
        long writeOff;
        long needed;
        if (alignedLen <= remaining) {
            padBytes = 0L;
            writeOff = off;
            needed = alignedLen;
        } else {
            padBytes = remaining;
            writeOff = 0L;
            needed = padBytes + alignedLen;
        }

        // Wraparound-safe unsigned capacity check: free = capacity - (localTail - cachedHead) < needed
        long used = localTail - cachedHead;
        if (Long.compareUnsigned(used, capacity) > 0 || Long.compareUnsigned(capacity - used, needed) < 0) {
            cachedHead = Atomics.getLongAcquire(header, SPSC_HEAD_OFF);
            used = localTail - cachedHead;
            if (Long.compareUnsigned(used, capacity) > 0 || Long.compareUnsigned(capacity - used, needed) < 0) {
                return WriteResult.FULL;
            }
        }

        if (padBytes > 0) {
            long padEnv = Integer.toUnsignedLong((int) padBytes)
                    | ((long) (CODEC_PADDING & 0xFF) << 32)
                    | ((long) (SIGNAL_PADDING & 0xFF) << 40);
            WireBuffer.putI64(data, off, padEnv);
        }

        // Write frame envelope, payload, and 0..7 B zero padding
        long frameEnv = Integer.toUnsignedLong(frameLen)
                | ((long) (codecId & 0xFF) << 32)
                | ((long) (signalKind & 0xFF) << 40);
        WireBuffer.putI64(data, writeOff, frameEnv);
        if (payloadLen > 0) {
            MemorySegment.copy(payloadSrc, payloadOffset, data, writeOff + FRAME_ENVELOPE_SIZE, payloadLen);
        }
        int padZero = alignedLen - frameLen;
        if (padZero > 0) {
            WireBuffer.putZeroes(data, writeOff + frameLen, padZero);
        }

        long newTail = localTail + needed;
        Atomics.setLongRelease(header, SPSC_TAIL_OFF, newTail);
        localTail = newTail;

        // Empty-transition wakeup guard
        if (wakeup != null && Long.compareUnsigned(localTail - cachedHead, needed) <= 0) {
            if (callerHoldsLifecycleLock) {
                wakeup.notifyIfSleepingLocked();
            } else {
                wakeup.notifyIfSleeping();
            }
        }
        return WriteResult.OK;
    }

    /**
     * Consumer callback for drained frames.
     */
    @FunctionalInterface
    public interface FrameHandler {
        void onFrame(int codecId, int signalKind, MemorySegment payloadSlice);
    }

    /**
     * Consumer reader for SPSC shards (used for round-trip & conformance verification).
     */
    public static final class Reader {
        private final MemorySegment header;
        private final MemorySegment data;
        private final long capacity;
        private final long mask;
        private final int maxFrameSize;
        private long localHead;

        public Reader(MemorySegment fileSegment, long shardOffset, long capacity, int maxFrameSize) {
            this.header = fileSegment.asSlice(shardOffset, SPSC_HEADER_SIZE);
            this.data = fileSegment.asSlice(shardOffset + SPSC_HEADER_SIZE, capacity);
            this.capacity = capacity;
            this.mask = capacity - 1L;
            this.maxFrameSize = maxFrameSize;
            this.localHead = Atomics.getLongAcquire(header, SPSC_HEAD_OFF);
        }

        public int drain(FrameHandler handler, long maxBytes) {
            long availTail = Atomics.getLongAcquire(header, SPSC_TAIL_OFF);
            long cur = localHead;
            long start = cur;
            int frames = 0;

            while (cur != availTail && Long.compareUnsigned(cur - start, maxBytes) < 0) {
                long off = cur & mask;
                int frameLen = WireBuffer.getI32(data, off);
                if (frameLen < FRAME_ENVELOPE_SIZE || frameLen > maxFrameSize) {
                    throw new WireException(WireException.Code.INVALID_FRAME, "SPSC invalid frame_len: " + frameLen);
                }
                int codecId = WireBuffer.getU8(data, off + 4);
                int signalKind = WireBuffer.getU8(data, off + 5);
                int frameFlags = WireBuffer.getU16(data, off + 6);
                if (frameFlags != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "SPSC frame_flags != 0");
                }
                if (codecId == CODEC_PADDING) {
                    if (off + frameLen != capacity) {
                        throw new WireException(WireException.Code.INVALID_FRAME, "SPSC padding does not reach wrap");
                    }
                    cur += frameLen;
                    continue;
                }
                long alignedLen = alignUp(frameLen, 8);
                if (Long.compareUnsigned(availTail - cur, alignedLen) < 0) {
                    throw new WireException(WireException.Code.TRUNCATED, "SPSC frame exceeds avail_tail");
                }
                handler.onFrame(codecId, signalKind, data.asSlice(off + FRAME_ENVELOPE_SIZE, frameLen - FRAME_ENVELOPE_SIZE));
                cur += alignedLen;
                frames++;
            }

            if (cur != start) {
                Atomics.setLongRelease(header, SPSC_HEAD_OFF, cur);
                localHead = cur;
            }
            return frames;
        }
    }
}
