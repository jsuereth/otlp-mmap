#![deny(unsafe_code)]

use crate::error::{ProtocolError, RingWriteError};
use crate::layout::{
    CodecId, FRAME_ENVELOPE_SIZE, MPSC_HEADER_SIZE, SPSC_HEADER_SIZE, SPSC_STAGING_SLAB_SIZE,
    SignalKind, align_up,
};
use crate::shm::{ShmMapping, is_pid_alive};
use std::sync::atomic::Ordering;
use std::time::Instant;

// SPSC shard header offsets (128 B total)
const SPSC_HEAD_OFF: usize = 0;
const SPSC_ACKED_HEAD_OFF: usize = 8;
const SPSC_TAIL_OFF: usize = 64;
const SPSC_OWNER_TID_OFF: usize = 72;
const SPSC_STAGING_BYTES_OFF: usize = 80;
const SPSC_STAGING_SEQ_OFF: usize = 84;

// MPSC shard header offsets (192 B total)
const MPSC_CAPACITY_OFF: usize = 0;
const MPSC_MAX_FRAME_SIZE_OFF: usize = 8;
const MPSC_TOMBSTONE_TIMEOUT_OFF: usize = 12;
const MPSC_HEAD_OFF: usize = 64;
const MPSC_ACKED_HEAD_OFF: usize = 72;
const MPSC_TAIL_OFF: usize = 128;

/// Outcome of a single frame write into a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOutcome {
    /// True if the producer observed an empty/near-empty transition and should notify the collector.
    pub should_notify: bool,
    /// Aligned byte length consumed in the ring.
    pub aligned_len: usize,
}

/// Single-Producer Single-Consumer (SPSC) byte-stream shard handle (Producer side).
/// Zero CAS, zero `memset(0)` on consumer.
pub struct SpscProducer {
    shard_offset: usize,
    data_offset: usize,
    capacity: u64,
    mask: u64,
    max_frame_size: u32,
    has_staging: bool,
    local_tail: u64,
    cached_head: u64,
}

impl SpscProducer {
    /// Attaches to an SPSC shard at `shard_offset`.
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        capacity: u64,
        max_frame_size: u32,
        has_staging: bool,
    ) -> Self {
        let local_tail = shm
            .atomic_u64(shard_offset + SPSC_TAIL_OFF)
            .load(Ordering::Relaxed);
        let cached_head = shm
            .atomic_u64(shard_offset + SPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        Self {
            shard_offset,
            data_offset: shard_offset + SPSC_HEADER_SIZE,
            capacity,
            mask: capacity - 1,
            max_frame_size,
            has_staging,
            local_tail,
            cached_head,
        }
    }

    #[inline]
    pub fn set_owner_tid(&self, shm: &ShmMapping, tid: u64) {
        shm.atomic_u64(self.shard_offset + SPSC_OWNER_TID_OFF)
            .store(tid, Ordering::Relaxed);
    }

    /// Writes a pre-encoded payload into this SPSC shard (zero CAS).
    pub fn try_write(
        &mut self,
        shm: &ShmMapping,
        codec_id: CodecId,
        signal_kind: SignalKind,
        payload: &[u8],
    ) -> Result<WriteOutcome, RingWriteError> {
        let frame_len = FRAME_ENVELOPE_SIZE + payload.len();
        let aligned_len = align_up(frame_len, 8);
        if aligned_len > self.max_frame_size as usize {
            return Err(RingWriteError::MessageTooLarge {
                frame_len: aligned_len,
                max_frame_size: self.max_frame_size,
            });
        }

        let off = (self.local_tail & self.mask) as usize;
        let remaining = (self.capacity as usize) - off;
        let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
            (0usize, off, aligned_len as u64)
        } else {
            (remaining, 0usize, (remaining + aligned_len) as u64)
        };

        // Overflow-safe capacity check
        if self.local_tail + needed > self.cached_head + self.capacity {
            self.cached_head = shm
                .atomic_u64(self.shard_offset + SPSC_HEAD_OFF)
                .load(Ordering::Acquire);
            if self.local_tail + needed > self.cached_head + self.capacity {
                return Err(RingWriteError::Full);
            }
        }

        // Write wraparound padding if needed
        if pad_bytes > 0 {
            let pad_pos = self.data_offset + off;
            shm.write_i32_le(pad_pos, pad_bytes as i32);
            shm.write_u8(pad_pos + 4, CodecId::Padding as u8);
            shm.write_u8(pad_pos + 5, SignalKind::Padding as u8);
            shm.write_u16_le(pad_pos + 6, 0);
        }

        // Write frame envelope + payload + trailing pad zeros
        let pos = self.data_offset + write_off;
        shm.write_i32_le(pos, frame_len as i32);
        shm.write_u8(pos + 4, codec_id as u8);
        shm.write_u8(pos + 5, signal_kind as u8);
        shm.write_u16_le(pos + 6, 0);
        shm.write_bytes(pos + FRAME_ENVELOPE_SIZE, payload);
        if aligned_len > frame_len {
            shm.zero_bytes(pos + frame_len, aligned_len - frame_len);
        }

        let new_tail = self.local_tail + needed;
        shm.atomic_u64(self.shard_offset + SPSC_TAIL_OFF)
            .store(new_tail, Ordering::Release);
        self.local_tail = new_tail;

        // Clear staging slab after flush if active
        if self.has_staging {
            let staging_bytes = shm.atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF);
            if staging_bytes.load(Ordering::Relaxed) != 0 {
                staging_bytes.store(0, Ordering::Release);
            }
        }

        let should_notify = self.local_tail.saturating_sub(self.cached_head) <= needed;
        Ok(WriteOutcome {
            should_notify,
            aligned_len,
        })
    }

    /// Writes a self-contained framed Codec `0x02` snapshot into the optional `4 KiB`
    /// SPSC staging slab (`HAS_MMAP_STAGED_SOA`) for zero-loss `SIGKILL` salvage.
    pub fn write_staging_snapshot(&self, shm: &ShmMapping, framed_bytes: &[u8]) -> bool {
        if !self.has_staging
            || framed_bytes.len() < FRAME_ENVELOPE_SIZE
            || framed_bytes.len() > SPSC_STAGING_SLAB_SIZE
        {
            return false;
        }
        let slab_off = self.data_offset + (self.capacity as usize);
        shm.write_bytes(slab_off, framed_bytes);
        shm.atomic_u32(self.shard_offset + SPSC_STAGING_SEQ_OFF)
            .fetch_add(1, Ordering::Release);
        shm.atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF)
            .store(framed_bytes.len() as u32, Ordering::Release);
        true
    }
}

/// Single-Producer Single-Consumer (SPSC) byte-stream shard consumer.
/// Zero per-frame atomics, zero `memset(0)`.
pub struct SpscConsumer {
    shard_offset: usize,
    data_offset: usize,
    capacity: u64,
    mask: u64,
    max_frame_size: u32,
    has_staging: bool,
    local_head: u64,
    staging_salvaged: bool,
}

impl SpscConsumer {
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        capacity: u64,
        max_frame_size: u32,
        has_staging: bool,
    ) -> Self {
        let local_head = shm
            .atomic_u64(shard_offset + SPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        Self {
            shard_offset,
            data_offset: shard_offset + SPSC_HEADER_SIZE,
            capacity,
            mask: capacity - 1,
            max_frame_size,
            has_staging,
            local_head,
            staging_salvaged: false,
        }
    }

    #[inline]
    pub fn has_data(&self, shm: &ShmMapping) -> bool {
        let tail = shm
            .atomic_u64(self.shard_offset + SPSC_TAIL_OFF)
            .load(Ordering::Acquire);
        tail != self.local_head
    }

    /// Drains up to `max_frames` frames (or `batch_bytes`) from this SPSC shard,
    /// invoking `on_frame(codec_id, signal_kind, payload)` with zero heap allocations.
    pub fn drain<F>(
        &mut self,
        shm: &ShmMapping,
        max_frames: usize,
        batch_bytes: usize,
        mut on_frame: F,
    ) -> Result<usize, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        let avail_tail = shm
            .atomic_u64(self.shard_offset + SPSC_TAIL_OFF)
            .load(Ordering::Acquire);
        let start_head = self.local_head;
        let mut cur = start_head;
        let mut frames = 0usize;

        while cur < avail_tail && frames < max_frames && (cur - start_head) < batch_bytes as u64 {
            let off = (cur & self.mask) as usize;
            let pos = self.data_offset + off;
            let raw_len = shm.read_i32_le(pos);
            let codec_raw = shm.read_u8(pos + 4);
            let signal_raw = shm.read_u8(pos + 5);
            let frame_flags = shm.read_u16_le(pos + 6);

            if frame_flags != 0 {
                return Err(ProtocolError::UnknownFlags(frame_flags as u32));
            }
            if raw_len < FRAME_ENVELOPE_SIZE as i32 {
                return Err(ProtocolError::InvalidFrameLen {
                    len: raw_len,
                    max_frame_size: self.max_frame_size,
                });
            }
            let frame_len = raw_len as usize;
            let aligned_len = align_up(frame_len, 8) as u64;
            if codec_raw == CodecId::Padding as u8 {
                if cur + (frame_len as u64) > avail_tail || off + frame_len > self.capacity as usize
                {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                cur += frame_len as u64;
                continue;
            }
            if aligned_len > self.max_frame_size as u64
                || cur + aligned_len > avail_tail
                || off + frame_len > self.capacity as usize
            {
                return Err(ProtocolError::InvalidFrameLen {
                    len: raw_len,
                    max_frame_size: self.max_frame_size,
                });
            }

            let codec_id = CodecId::from_u8(codec_raw)?;
            let signal_kind = SignalKind::from_u8(signal_raw)?;
            let payload = shm.slice(pos + FRAME_ENVELOPE_SIZE, frame_len - FRAME_ENVELOPE_SIZE);
            on_frame(codec_id, signal_kind, payload);
            frames += 1;
            cur += aligned_len;
        }

        if cur > start_head {
            shm.atomic_u64(self.shard_offset + SPSC_HEAD_OFF)
                .store(cur, Ordering::Release);
            shm.atomic_u64(self.shard_offset + SPSC_ACKED_HEAD_OFF)
                .store(cur, Ordering::Release);
            self.local_head = cur;
        }
        Ok(frames)
    }

    /// Salvages the optional `4 KiB` SPSC staging slab on confirmed producer death (`HAS_MMAP_STAGED_SOA`).
    pub fn salvage_staging<F>(
        &mut self,
        shm: &ShmMapping,
        mut on_frame: F,
    ) -> Result<bool, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        if !self.has_staging || self.staging_salvaged {
            return Ok(false);
        }
        let len = shm
            .atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF)
            .load(Ordering::Acquire) as usize;
        if !(FRAME_ENVELOPE_SIZE..=SPSC_STAGING_SLAB_SIZE).contains(&len) {
            return Ok(false);
        }
        let slab_off = self.data_offset + (self.capacity as usize);
        let raw_len = shm.read_i32_le(slab_off);
        if raw_len < FRAME_ENVELOPE_SIZE as i32 || (raw_len as usize) > len {
            return Err(ProtocolError::InvalidFrameLen {
                len: raw_len,
                max_frame_size: SPSC_STAGING_SLAB_SIZE as u32,
            });
        }
        let codec_id = CodecId::from_u8(shm.read_u8(slab_off + 4))?;
        let signal_kind = SignalKind::from_u8(shm.read_u8(slab_off + 5))?;
        let payload = shm.slice(
            slab_off + FRAME_ENVELOPE_SIZE,
            (raw_len as usize) - FRAME_ENVELOPE_SIZE,
        );
        on_frame(codec_id, signal_kind, payload);
        shm.atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF)
            .store(0, Ordering::Release);
        self.staging_salvaged = true;
        Ok(true)
    }
}

// ============================================================================
// Aeron-Style MPSC Overflow Byte-Stream Shard (192 B Header)
// ============================================================================

/// Initializes an MPSC shard's immutable CL0 header fields (`capacity`, `max_frame_size`, `tombstone_timeout_ms`).
pub fn init_mpsc_header(
    shm: &ShmMapping,
    mpsc_offset: usize,
    capacity: u64,
    max_frame_size: u32,
    tombstone_timeout_ms: u32,
) {
    shm.write_u64_le(mpsc_offset + MPSC_CAPACITY_OFF, capacity);
    shm.write_u32_le(mpsc_offset + MPSC_MAX_FRAME_SIZE_OFF, max_frame_size);
    shm.write_u32_le(
        mpsc_offset + MPSC_TOMBSTONE_TIMEOUT_OFF,
        tombstone_timeout_ms,
    );
}

/// Multi-Producer Single-Consumer (MPSC) Aeron-style byte-stream producer.
/// Implements 2-phase negative-length reservation (`frame_len = -aligned_len`)
/// and overflow-safe capacity checks (`cur + needed > cached_head + cap`).
pub struct MpscProducer {
    shard_offset: usize,
    data_offset: usize,
    capacity: u64,
    mask: u64,
    max_frame_size: u32,
    cached_head: u64,
}

impl MpscProducer {
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        capacity: u64,
        max_frame_size: u32,
    ) -> Self {
        let cached_head = shm
            .atomic_u64(shard_offset + MPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        Self {
            shard_offset,
            data_offset: shard_offset + MPSC_HEADER_SIZE,
            capacity,
            mask: capacity - 1,
            max_frame_size,
            cached_head,
        }
    }

    /// Writes a pre-encoded payload into the shared Aeron MPSC shard.
    pub fn try_write(
        &mut self,
        shm: &ShmMapping,
        codec_id: CodecId,
        signal_kind: SignalKind,
        payload: &[u8],
    ) -> Result<WriteOutcome, RingWriteError> {
        let frame_len = FRAME_ENVELOPE_SIZE + payload.len();
        let aligned_len = align_up(frame_len, 8);
        if aligned_len > self.max_frame_size as usize {
            return Err(RingWriteError::MessageTooLarge {
                frame_len: aligned_len,
                max_frame_size: self.max_frame_size,
            });
        }

        let tail_atom = shm.atomic_u64(self.shard_offset + MPSC_TAIL_OFF);
        let head_atom = shm.atomic_u64(self.shard_offset + MPSC_HEAD_OFF);

        let mut cur = tail_atom.load(Ordering::Relaxed);
        let (reserved_cur, off, pad_bytes, write_off, needed) = loop {
            let off = (cur & self.mask) as usize;
            let remaining = (self.capacity as usize) - off;
            let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
                (0usize, off, aligned_len as u64)
            } else {
                (remaining, 0usize, (remaining + aligned_len) as u64)
            };

            // Overflow-safe capacity check (NEVER `cur - cached_head`, which underflows on preemption!)
            if cur + needed > self.cached_head + self.capacity {
                self.cached_head = head_atom.load(Ordering::Acquire);
                if cur + needed > self.cached_head + self.capacity {
                    return Err(RingWriteError::Full);
                }
            }

            match tail_atom.compare_exchange_weak(
                cur,
                cur + needed,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break (cur, off, pad_bytes, write_off, needed),
                Err(actual) => cur = actual,
            }
        };

        // Phase 1: Negative-length reservation fence so dead threads can be tombstone-skipped
        let pos = self.data_offset + write_off;
        shm.atomic_i32(pos)
            .store(-(aligned_len as i32), Ordering::Release);

        // If wraparound occurred, commit padding frame at old tail offset
        if pad_bytes > 0 {
            let pad_pos = self.data_offset + off;
            shm.write_u8(pad_pos + 4, CodecId::Padding as u8);
            shm.write_u8(pad_pos + 5, SignalKind::Padding as u8);
            shm.write_u16_le(pad_pos + 6, 0);
            shm.atomic_i32(pad_pos)
                .store(pad_bytes as i32, Ordering::Release);
        }

        // Write payload + trailing pad zeros
        shm.write_u8(pos + 4, codec_id as u8);
        shm.write_u8(pos + 5, signal_kind as u8);
        shm.write_u16_le(pos + 6, 0);
        shm.write_bytes(pos + FRAME_ENVELOPE_SIZE, payload);
        if aligned_len > frame_len {
            shm.zero_bytes(pos + frame_len, aligned_len - frame_len);
        }

        // Phase 2: Commit by flipping length positive with Release ordering
        shm.atomic_i32(pos)
            .store(frame_len as i32, Ordering::Release);

        let should_notify = (reserved_cur + needed).saturating_sub(self.cached_head) <= needed;
        Ok(WriteOutcome {
            should_notify,
            aligned_len,
        })
    }

    /// Helper used strictly in testing to simulate a producer thread crashing mid-write
    /// after Phase 1 (leaving a negative `frame_len = -aligned_len` reservation in place).
    pub fn reserve_uncommitted_for_test(
        &mut self,
        shm: &ShmMapping,
        payload_len: usize,
    ) -> Result<usize, RingWriteError> {
        let frame_len = FRAME_ENVELOPE_SIZE + payload_len;
        let aligned_len = align_up(frame_len, 8);
        if aligned_len > self.max_frame_size as usize {
            return Err(RingWriteError::MessageTooLarge {
                frame_len: aligned_len,
                max_frame_size: self.max_frame_size,
            });
        }
        let tail_atom = shm.atomic_u64(self.shard_offset + MPSC_TAIL_OFF);
        let head_atom = shm.atomic_u64(self.shard_offset + MPSC_HEAD_OFF);
        let mut cur = tail_atom.load(Ordering::Relaxed);
        let (off, pad_bytes, write_off) = loop {
            let off = (cur & self.mask) as usize;
            let remaining = (self.capacity as usize) - off;
            let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
                (0usize, off, aligned_len as u64)
            } else {
                (remaining, 0usize, (remaining + aligned_len) as u64)
            };
            if cur + needed > self.cached_head + self.capacity {
                self.cached_head = head_atom.load(Ordering::Acquire);
                if cur + needed > self.cached_head + self.capacity {
                    return Err(RingWriteError::Full);
                }
            }
            match tail_atom.compare_exchange_weak(
                cur,
                cur + needed,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break (off, pad_bytes, write_off),
                Err(actual) => cur = actual,
            }
        };
        let pos = self.data_offset + write_off;
        shm.atomic_i32(pos)
            .store(-(aligned_len as i32), Ordering::Release);
        if pad_bytes > 0 {
            let pad_pos = self.data_offset + off;
            shm.write_u8(pad_pos + 4, CodecId::Padding as u8);
            shm.write_u8(pad_pos + 5, SignalKind::Padding as u8);
            shm.write_u16_le(pad_pos + 6, 0);
            shm.atomic_i32(pad_pos)
                .store(pad_bytes as i32, Ordering::Release);
        }
        Ok(aligned_len)
    }
}

/// Aeron-style MPSC shard consumer with HoL-free tombstone skip & L1-hot batch zeroing.
pub struct MpscConsumer {
    shard_offset: usize,
    data_offset: usize,
    capacity: u64,
    mask: u64,
    max_frame_size: u32,
    tombstone_timeout_ms: u32,
    local_head: u64,
    /// Tracks `(stalled_cursor, first_observed_instant)` for negative-length tombstone timeout.
    stalled_at: Option<(u64, Instant)>,
    tombstones_skipped: u64,
}

impl MpscConsumer {
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        expected_capacity: u64,
        expected_max_frame_size: u32,
    ) -> Result<Self, ProtocolError> {
        let cap = shm.read_u64_le(shard_offset + MPSC_CAPACITY_OFF);
        let mfs = shm.read_u32_le(shard_offset + MPSC_MAX_FRAME_SIZE_OFF);
        let timeout_ms = shm.read_u32_le(shard_offset + MPSC_TOMBSTONE_TIMEOUT_OFF);
        if cap != expected_capacity || mfs != expected_max_frame_size {
            return Err(ProtocolError::InvalidLayout(
                "MPSC shard header does not match LaneDescriptor",
            ));
        }
        let local_head = shm
            .atomic_u64(shard_offset + MPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        Ok(Self {
            shard_offset,
            data_offset: shard_offset + MPSC_HEADER_SIZE,
            capacity: cap,
            mask: cap - 1,
            max_frame_size: mfs,
            tombstone_timeout_ms: if timeout_ms == 0 { 50 } else { timeout_ms },
            local_head,
            stalled_at: None,
            tombstones_skipped: 0,
        })
    }

    #[inline]
    pub fn tombstones_skipped(&self) -> u64 {
        self.tombstones_skipped
    }

    #[inline]
    pub fn has_data(&self, shm: &ShmMapping) -> bool {
        let off = (self.local_head & self.mask) as usize;
        shm.atomic_i32(self.data_offset + off)
            .load(Ordering::Acquire)
            != 0
    }

    /// Drains up to `max_frames` frames (or `batch_bytes`) from this MPSC shard,
    /// skipping stalled/dead negative-length reservations and performing mandatory
    /// L1-hot batch zeroing BEFORE advancing `head` with `Release`.
    ///
    /// `dead_check_pid` should be `Some(pid)` only when `pid` was observed alive in the
    /// same PID namespace at file open time (preventing false-positive `ESRCH` skips across
    /// isolated container PID namespaces).
    pub fn drain<F>(
        &mut self,
        shm: &ShmMapping,
        dead_check_pid: Option<u32>,
        producer_closed: bool,
        max_frames: usize,
        batch_bytes: usize,
        mut on_frame: F,
    ) -> Result<usize, ProtocolError>
    where
        F: FnMut(CodecId, SignalKind, &[u8]),
    {
        let start_head = self.local_head;
        let mut cur = start_head;
        let mut frames = 0usize;

        while frames < max_frames && (cur - start_head) < batch_bytes as u64 {
            let off = (cur & self.mask) as usize;
            let pos = self.data_offset + off;
            let raw_len = shm.atomic_i32(pos).load(Ordering::Acquire);

            if raw_len == 0 {
                // Empty / pre-Phase-1 slot
                break;
            }

            if raw_len > 0 {
                self.stalled_at = None;
                let frame_len = raw_len as usize;
                let codec_raw = shm.read_u8(pos + 4);
                let signal_raw = shm.read_u8(pos + 5);
                let frame_flags = shm.read_u16_le(pos + 6);
                if frame_flags != 0 {
                    return Err(ProtocolError::UnknownFlags(frame_flags as u32));
                }
                if frame_len < FRAME_ENVELOPE_SIZE {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                if codec_raw == CodecId::Padding as u8 {
                    if off + frame_len > self.capacity as usize {
                        return Err(ProtocolError::InvalidFrameLen {
                            len: raw_len,
                            max_frame_size: self.max_frame_size,
                        });
                    }
                    cur += frame_len as u64;
                    continue;
                }
                let aligned_len = align_up(frame_len, 8);
                if aligned_len > self.max_frame_size as usize
                    || off + frame_len > self.capacity as usize
                {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                let codec_id = CodecId::from_u8(codec_raw)?;
                let signal_kind = SignalKind::from_u8(signal_raw)?;
                let payload = shm.slice(pos + FRAME_ENVELOPE_SIZE, frame_len - FRAME_ENVELOPE_SIZE);
                on_frame(codec_id, signal_kind, payload);
                frames += 1;
                cur += aligned_len as u64;
            } else {
                // raw_len < 0: In-flight Phase-1 reservation
                let skip_len = raw_len.unsigned_abs() as u64;
                if skip_len < FRAME_ENVELOPE_SIZE as u64
                    || !skip_len.is_multiple_of(8)
                    || skip_len > self.max_frame_size as u64
                    || off + (skip_len as usize) > self.capacity as usize
                {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }

                let now = Instant::now();
                let timed_out = match self.stalled_at {
                    Some((stalled_cur, since)) if stalled_cur == cur => {
                        now.duration_since(since).as_millis() >= self.tombstone_timeout_ms as u128
                    }
                    _ => {
                        self.stalled_at = Some((cur, now));
                        false
                    }
                };

                let pid_dead = dead_check_pid.is_some_and(|pid| !is_pid_alive(pid));
                let dead = producer_closed || pid_dead || timed_out;
                if dead {
                    self.stalled_at = None;
                    self.tombstones_skipped += 1;
                    cur += skip_len;
                    continue;
                }
                break;
            }
        }

        // Mandatory L1-hot batch zeroing BEFORE advancing head with Release
        if cur > start_head {
            let drained = (cur - start_head) as usize;
            let start_off = (start_head & self.mask) as usize;
            let cap = self.capacity as usize;
            if drained >= cap {
                shm.zero_bytes(self.data_offset, cap);
            } else if start_off + drained <= cap {
                shm.zero_bytes(self.data_offset + start_off, drained);
            } else {
                let first = cap - start_off;
                shm.zero_bytes(self.data_offset + start_off, first);
                shm.zero_bytes(self.data_offset, drained - first);
            }

            shm.atomic_u64(self.shard_offset + MPSC_HEAD_OFF)
                .store(cur, Ordering::Release);
            shm.atomic_u64(self.shard_offset + MPSC_ACKED_HEAD_OFF)
                .store(cur, Ordering::Release);
            self.local_head = cur;
        }

        Ok(frames)
    }
}
