#![deny(unsafe_code)]

use crate::error::{ProtocolError, RingWriteError};
use crate::layout::{
    CodecId, FRAME_ENVELOPE_SIZE, MPSC_HEADER_SIZE, SPSC_HEADER_SIZE, SPSC_STAGING_SLAB_SIZE,
    SignalKind, align_up, checked_align_up,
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

    /// Estimates ring occupancy percentage (`0..=100`), refreshing `cached_head` only when
    /// the cached estimate meets or exceeds `refresh_threshold_pct` (`0 ns` overhead when below).
    #[inline]
    pub fn fill_pct(&mut self, shm: &ShmMapping, refresh_threshold_pct: u8) -> u8 {
        if self.capacity == 0 {
            return 100;
        }
        let est = ((self.local_tail.saturating_sub(self.cached_head) * 100) / self.capacity)
            .min(100) as u8;
        if est < refresh_threshold_pct {
            return est;
        }
        self.cached_head = shm
            .atomic_u64(self.shard_offset + SPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        ((self.local_tail.saturating_sub(self.cached_head) * 100) / self.capacity).min(100) as u8
    }

    /// Refreshes `head` and returns `true` iff this SPSC shard has room for `aligned_len` bytes.
    #[inline]
    pub fn has_space_for(&mut self, shm: &ShmMapping, aligned_len: usize) -> bool {
        if !self.local_tail.is_multiple_of(8) {
            return false;
        }
        self.cached_head = shm
            .atomic_u64(self.shard_offset + SPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        let off = (self.local_tail & self.mask) as usize;
        let remaining = (self.capacity as usize) - off;
        let needed = if aligned_len <= remaining {
            aligned_len as u64
        } else {
            (remaining + aligned_len) as u64
        };
        let Some(next_tail) = self.local_tail.checked_add(needed) else {
            return false;
        };
        // `next_tail` is verified `<= u64::MAX` via `checked_add`, so `saturating_add` is
        // mathematically identical to `u128` widening without 128-bit arithmetic.
        next_tail <= self.cached_head.saturating_add(self.capacity)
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
        if !self.local_tail.is_multiple_of(8) {
            return Err(RingWriteError::Full);
        }

        let off = (self.local_tail & self.mask) as usize;
        let remaining = (self.capacity as usize) - off;
        let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
            (0usize, off, aligned_len as u64)
        } else {
            (remaining, 0usize, (remaining + aligned_len) as u64)
        };

        let Some(new_tail) = self.local_tail.checked_add(needed) else {
            return Err(RingWriteError::Full);
        };

        // Overflow- and underflow-safe capacity check: `new_tail` is already verified `<= u64::MAX`
        // via `checked_add`, so `cached_head.saturating_add(capacity)` is mathematically identical
        // to `u128` widening without 128-bit arithmetic.
        if new_tail > self.cached_head.saturating_add(self.capacity) {
            self.cached_head = shm
                .atomic_u64(self.shard_offset + SPSC_HEAD_OFF)
                .load(Ordering::Acquire);
            if new_tail > self.cached_head.saturating_add(self.capacity) {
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
/// Zero per-frame atomics, zero `memset(0)`, zero steady-state heap allocations
/// (copies each frame payload into a pre-allocated consumer-private scratch buffer).
pub struct SpscConsumer {
    shard_offset: usize,
    data_offset: usize,
    capacity: u64,
    mask: u64,
    max_frame_size: u32,
    has_staging: bool,
    local_head: u64,
    staging_salvaged: bool,
    /// Pre-allocated consumer-private snapshot buffer (`R-01`: never borrow `MAP_SHARED`).
    scratch: Vec<u8>,
}

impl SpscConsumer {
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        capacity: u64,
        max_frame_size: u32,
        has_staging: bool,
    ) -> Result<Self, ProtocolError> {
        if !capacity.is_power_of_two() || capacity < FRAME_ENVELOPE_SIZE as u64 {
            return Err(ProtocolError::InvalidLayout(
                "SPSC capacity must be a power of two >= 8",
            ));
        }
        let data_offset = shard_offset
            .checked_add(SPSC_HEADER_SIZE)
            .ok_or(ProtocolError::InvalidLayout("SPSC data_offset overflow"))?;
        let data_end = data_offset
            .checked_add(capacity as usize)
            .ok_or(ProtocolError::InvalidLayout("SPSC data_end overflow"))?;
        let total_end = if has_staging {
            data_end
                .checked_add(SPSC_STAGING_SLAB_SIZE)
                .ok_or(ProtocolError::InvalidLayout("SPSC staging end overflow"))?
        } else {
            data_end
        };
        if total_end > shm.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: total_end,
                actual: shm.len(),
            });
        }
        let local_head = shm
            .try_atomic_u64(shard_offset + SPSC_HEAD_OFF)?
            .load(Ordering::Acquire);
        if !local_head.is_multiple_of(8) {
            return Err(ProtocolError::InvalidAlignment {
                offset: local_head,
                align: 8,
            });
        }
        let scratch_len = (max_frame_size as usize).max(SPSC_STAGING_SLAB_SIZE);
        Ok(Self {
            shard_offset,
            data_offset,
            capacity,
            mask: capacity - 1,
            max_frame_size,
            has_staging,
            local_head,
            staging_salvaged: false,
            scratch: vec![0u8; scratch_len],
        })
    }

    #[inline]
    pub fn has_data(&self, shm: &ShmMapping) -> bool {
        shm.try_atomic_u64(self.shard_offset + SPSC_TAIL_OFF)
            .map(|a| a.load(Ordering::Acquire) > self.local_head)
            .unwrap_or(false)
    }

    /// Drains up to `max_frames` frames (or `batch_bytes`) from this SPSC shard,
    /// atomically snapshotting each frame payload into consumer-private memory before
    /// invoking `on_frame(codec_id, signal_kind, payload)` with zero steady-state heap allocations.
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
            .try_atomic_u64(self.shard_offset + SPSC_TAIL_OFF)?
            .load(Ordering::Acquire);
        if avail_tail < self.local_head {
            return Err(ProtocolError::InvalidLayout(
                "SPSC tail regressed below head",
            ));
        }
        let start_head = self.local_head;
        let mut cur = start_head;
        let mut frames = 0usize;
        let cap = self.capacity as usize;

        while cur < avail_tail && frames < max_frames && (cur - start_head) < batch_bytes as u64 {
            let off = (cur & self.mask) as usize;
            if off
                .checked_add(FRAME_ENVELOPE_SIZE)
                .is_none_or(|end| end > cap)
            {
                return Err(ProtocolError::InvalidLayout(
                    "SPSC frame envelope crosses shard boundary",
                ));
            }
            let pos = self.data_offset + off;
            let mut env = [0u8; FRAME_ENVELOPE_SIZE];
            shm.copy_from_shm_relaxed(pos, &mut env)?;
            let raw_len = i32::from_le_bytes([env[0], env[1], env[2], env[3]]);
            let codec_raw = env[4];
            let signal_raw = env[5];
            let frame_flags = u16::from_le_bytes([env[6], env[7]]);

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
            if codec_raw == CodecId::Padding as u8 {
                if !frame_len.is_multiple_of(8) || off.checked_add(frame_len) != Some(cap) {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                let next_cur = cur
                    .checked_add(frame_len as u64)
                    .ok_or(ProtocolError::InvalidLayout("SPSC cursor overflow"))?;
                if next_cur > avail_tail {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                cur = next_cur;
                continue;
            }
            let aligned_len =
                checked_align_up(frame_len, 8).ok_or(ProtocolError::InvalidFrameLen {
                    len: raw_len,
                    max_frame_size: self.max_frame_size,
                })?;
            let next_cur = cur
                .checked_add(aligned_len as u64)
                .ok_or(ProtocolError::InvalidLayout("SPSC cursor overflow"))?;
            if aligned_len > self.max_frame_size as usize
                || next_cur > avail_tail
                || off.checked_add(aligned_len).is_none_or(|end| end > cap)
            {
                return Err(ProtocolError::InvalidFrameLen {
                    len: raw_len,
                    max_frame_size: self.max_frame_size,
                });
            }

            let codec_id = CodecId::from_u8(codec_raw)?;
            let signal_kind = SignalKind::from_u8(signal_raw)?;
            let payload_len = frame_len - FRAME_ENVELOPE_SIZE;
            shm.copy_from_shm_relaxed(pos + FRAME_ENVELOPE_SIZE, &mut self.scratch[..payload_len])?;
            on_frame(codec_id, signal_kind, &self.scratch[..payload_len]);
            frames += 1;
            cur = next_cur;
        }

        if cur > start_head {
            shm.try_atomic_u64(self.shard_offset + SPSC_HEAD_OFF)?
                .store(cur, Ordering::Release);
            shm.try_atomic_u64(self.shard_offset + SPSC_ACKED_HEAD_OFF)?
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
            .try_atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF)?
            .load(Ordering::Acquire) as usize;
        if !(FRAME_ENVELOPE_SIZE..=SPSC_STAGING_SLAB_SIZE).contains(&len) {
            return Ok(false);
        }
        let slab_off = self.data_offset + (self.capacity as usize);
        let mut env = [0u8; FRAME_ENVELOPE_SIZE];
        shm.copy_from_shm_relaxed(slab_off, &mut env)?;
        let raw_len = i32::from_le_bytes([env[0], env[1], env[2], env[3]]);
        let codec_raw = env[4];
        let signal_raw = env[5];
        let frame_flags = u16::from_le_bytes([env[6], env[7]]);
        if frame_flags != 0 {
            return Err(ProtocolError::UnknownFlags(frame_flags as u32));
        }
        if raw_len < FRAME_ENVELOPE_SIZE as i32 || (raw_len as usize) > len {
            return Err(ProtocolError::InvalidFrameLen {
                len: raw_len,
                max_frame_size: SPSC_STAGING_SLAB_SIZE as u32,
            });
        }
        let codec_id = CodecId::from_u8(codec_raw)?;
        let signal_kind = SignalKind::from_u8(signal_raw)?;
        let payload_len = (raw_len as usize) - FRAME_ENVELOPE_SIZE;
        shm.copy_from_shm_relaxed(
            slab_off + FRAME_ENVELOPE_SIZE,
            &mut self.scratch[..payload_len],
        )?;
        on_frame(codec_id, signal_kind, &self.scratch[..payload_len]);
        shm.try_atomic_u32(self.shard_offset + SPSC_STAGING_BYTES_OFF)?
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

    /// Estimates MPSC ring occupancy percentage (`0..=100`), refreshing `cached_head` only when
    /// the cached estimate meets or exceeds `refresh_threshold_pct`.
    #[inline]
    pub fn fill_pct(&mut self, shm: &ShmMapping, refresh_threshold_pct: u8) -> u8 {
        if self.capacity == 0 {
            return 100;
        }
        let cur = shm
            .atomic_u64(self.shard_offset + MPSC_TAIL_OFF)
            .load(Ordering::Relaxed);
        let est = ((cur.saturating_sub(self.cached_head) * 100) / self.capacity).min(100) as u8;
        if est < refresh_threshold_pct {
            return est;
        }
        self.cached_head = shm
            .atomic_u64(self.shard_offset + MPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        ((cur.saturating_sub(self.cached_head) * 100) / self.capacity).min(100) as u8
    }

    /// Refreshes `head` and returns `true` iff this MPSC shard currently has room for `aligned_len`.
    #[inline]
    pub fn has_space_for(&mut self, shm: &ShmMapping, aligned_len: usize) -> bool {
        let cur = shm
            .atomic_u64(self.shard_offset + MPSC_TAIL_OFF)
            .load(Ordering::Relaxed);
        if !cur.is_multiple_of(8) {
            return false;
        }
        self.cached_head = shm
            .atomic_u64(self.shard_offset + MPSC_HEAD_OFF)
            .load(Ordering::Acquire);
        let off = (cur & self.mask) as usize;
        let remaining = (self.capacity as usize) - off;
        let needed = if aligned_len <= remaining {
            aligned_len as u64
        } else {
            (remaining + aligned_len) as u64
        };
        let Some(next_tail) = cur.checked_add(needed) else {
            return false;
        };
        // `next_tail` is verified `<= u64::MAX` via `checked_add`, so `saturating_add` is
        // mathematically identical to `u128` widening without 128-bit arithmetic.
        next_tail <= self.cached_head.saturating_add(self.capacity)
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
        let (next_tail, off, pad_bytes, write_off, needed) = loop {
            if !cur.is_multiple_of(8) {
                return Err(RingWriteError::Full);
            }
            let off = (cur & self.mask) as usize;
            let remaining = (self.capacity as usize) - off;
            let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
                (0usize, off, aligned_len as u64)
            } else {
                (remaining, 0usize, (remaining + aligned_len) as u64)
            };

            let Some(next_tail) = cur.checked_add(needed) else {
                return Err(RingWriteError::Full);
            };

            // Overflow- and underflow-safe capacity check (NEVER `cur - cached_head` and never
            // unchecked `cur + needed` or `cached_head + capacity`!). Since `next_tail` is already
            // verified `<= u64::MAX` via `checked_add`, `cached_head.saturating_add(capacity)` is
            // mathematically identical to `u128` widening without 128-bit arithmetic.
            if next_tail > self.cached_head.saturating_add(self.capacity) {
                self.cached_head = head_atom.load(Ordering::Acquire);
                if next_tail > self.cached_head.saturating_add(self.capacity) {
                    return Err(RingWriteError::Full);
                }
            }

            match tail_atom.compare_exchange_weak(
                cur,
                next_tail,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break (next_tail, off, pad_bytes, write_off, needed),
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

        let should_notify = next_tail.saturating_sub(self.cached_head) <= needed;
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
            if !cur.is_multiple_of(8) {
                return Err(RingWriteError::Full);
            }
            let off = (cur & self.mask) as usize;
            let remaining = (self.capacity as usize) - off;
            let (pad_bytes, write_off, needed) = if aligned_len <= remaining {
                (0usize, off, aligned_len as u64)
            } else {
                (remaining, 0usize, (remaining + aligned_len) as u64)
            };
            let Some(next_tail) = cur.checked_add(needed) else {
                return Err(RingWriteError::Full);
            };
            if next_tail > self.cached_head.saturating_add(self.capacity) {
                self.cached_head = head_atom.load(Ordering::Acquire);
                if next_tail > self.cached_head.saturating_add(self.capacity) {
                    return Err(RingWriteError::Full);
                }
            }
            match tail_atom.compare_exchange_weak(
                cur,
                next_tail,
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

/// Aeron-style MPSC shard consumer with HoL-free tombstone skip, L1-hot batch zeroing,
/// and zero-UB atomic snapshot copying into a pre-allocated consumer-private scratch buffer.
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
    /// Pre-allocated consumer-private snapshot buffer (`R-01`: never borrow `MAP_SHARED`).
    scratch: Vec<u8>,
}

impl MpscConsumer {
    pub fn attach(
        shm: &ShmMapping,
        shard_offset: usize,
        expected_capacity: u64,
        expected_max_frame_size: u32,
    ) -> Result<Self, ProtocolError> {
        let cap = shm.try_read_u64_le(shard_offset + MPSC_CAPACITY_OFF)?;
        let mfs = shm.try_read_u32_le(shard_offset + MPSC_MAX_FRAME_SIZE_OFF)?;
        let timeout_ms = shm.try_read_u32_le(shard_offset + MPSC_TOMBSTONE_TIMEOUT_OFF)?;
        if cap != expected_capacity || mfs != expected_max_frame_size {
            return Err(ProtocolError::InvalidLayout(
                "MPSC shard header does not match LaneDescriptor",
            ));
        }
        if !cap.is_power_of_two() || cap < FRAME_ENVELOPE_SIZE as u64 {
            return Err(ProtocolError::InvalidLayout(
                "MPSC capacity must be a power of two >= 8",
            ));
        }
        let data_offset = shard_offset
            .checked_add(MPSC_HEADER_SIZE)
            .ok_or(ProtocolError::InvalidLayout("MPSC data_offset overflow"))?;
        let data_end = data_offset
            .checked_add(cap as usize)
            .ok_or(ProtocolError::InvalidLayout("MPSC data_end overflow"))?;
        if data_end > shm.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: data_end,
                actual: shm.len(),
            });
        }
        let local_head = shm
            .try_atomic_u64(shard_offset + MPSC_HEAD_OFF)?
            .load(Ordering::Acquire);
        if !local_head.is_multiple_of(8) {
            return Err(ProtocolError::InvalidAlignment {
                offset: local_head,
                align: 8,
            });
        }
        Ok(Self {
            shard_offset,
            data_offset,
            capacity: cap,
            mask: cap - 1,
            max_frame_size: mfs,
            tombstone_timeout_ms: if timeout_ms == 0 { 50 } else { timeout_ms },
            local_head,
            stalled_at: None,
            tombstones_skipped: 0,
            scratch: vec![0u8; mfs as usize],
        })
    }

    #[inline]
    pub fn tombstones_skipped(&self) -> u64 {
        self.tombstones_skipped
    }

    #[inline]
    pub fn has_data(&self, shm: &ShmMapping) -> bool {
        let off = (self.local_head & self.mask) as usize;
        if off
            .checked_add(4)
            .is_none_or(|e| e > self.capacity as usize)
        {
            return false;
        }
        shm.try_atomic_i32(self.data_offset + off)
            .map(|a| a.load(Ordering::Acquire) != 0)
            .unwrap_or(false)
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
        let cap = self.capacity as usize;
        // Never drain more than one full ring capacity before zeroing and advancing `head`;
        // otherwise `cur` would wrap onto unzeroed frames already read earlier in this batch.
        let max_batch_bytes = (batch_bytes as u64).min(self.capacity);

        while frames < max_frames && (cur - start_head) < max_batch_bytes {
            let off = (cur & self.mask) as usize;
            if off
                .checked_add(FRAME_ENVELOPE_SIZE)
                .is_none_or(|end| end > cap)
            {
                return Err(ProtocolError::InvalidLayout(
                    "MPSC frame envelope crosses shard boundary",
                ));
            }
            let pos = self.data_offset + off;
            let raw_len = shm.try_atomic_i32(pos)?.load(Ordering::Acquire);

            if raw_len == 0 {
                // Empty / pre-Phase-1 slot
                break;
            }

            if raw_len > 0 {
                self.stalled_at = None;
                let frame_len = raw_len as usize;
                let mut hdr_tail = [0u8; 4];
                shm.copy_from_shm_relaxed(pos + 4, &mut hdr_tail)?;
                let codec_raw = hdr_tail[0];
                let signal_raw = hdr_tail[1];
                let frame_flags = u16::from_le_bytes([hdr_tail[2], hdr_tail[3]]);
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
                    if !frame_len.is_multiple_of(8) || off.checked_add(frame_len) != Some(cap) {
                        return Err(ProtocolError::InvalidFrameLen {
                            len: raw_len,
                            max_frame_size: self.max_frame_size,
                        });
                    }
                    cur = cur
                        .checked_add(frame_len as u64)
                        .ok_or(ProtocolError::InvalidLayout("MPSC cursor overflow"))?;
                    continue;
                }
                let aligned_len =
                    checked_align_up(frame_len, 8).ok_or(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    })?;
                let next_cur = cur
                    .checked_add(aligned_len as u64)
                    .ok_or(ProtocolError::InvalidLayout("MPSC cursor overflow"))?;
                if aligned_len > self.max_frame_size as usize
                    || off.checked_add(aligned_len).is_none_or(|end| end > cap)
                {
                    return Err(ProtocolError::InvalidFrameLen {
                        len: raw_len,
                        max_frame_size: self.max_frame_size,
                    });
                }
                let codec_id = CodecId::from_u8(codec_raw)?;
                let signal_kind = SignalKind::from_u8(signal_raw)?;
                let payload_len = frame_len - FRAME_ENVELOPE_SIZE;
                shm.copy_from_shm_relaxed(
                    pos + FRAME_ENVELOPE_SIZE,
                    &mut self.scratch[..payload_len],
                )?;
                on_frame(codec_id, signal_kind, &self.scratch[..payload_len]);
                frames += 1;
                cur = next_cur;
            } else {
                // raw_len < 0: In-flight Phase-1 reservation
                let skip_len = raw_len.unsigned_abs() as u64;
                if skip_len < FRAME_ENVELOPE_SIZE as u64
                    || !skip_len.is_multiple_of(8)
                    || skip_len > self.max_frame_size as u64
                    || off
                        .checked_add(skip_len as usize)
                        .is_none_or(|end| end > cap)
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
                    cur = cur
                        .checked_add(skip_len)
                        .ok_or(ProtocolError::InvalidLayout(
                            "MPSC tombstone cursor overflow",
                        ))?;
                    continue;
                }
                break;
            }
        }

        // Mandatory L1-hot batch zeroing BEFORE advancing head with Release
        if cur > start_head {
            let drained = (cur - start_head) as usize;
            let start_off = (start_head & self.mask) as usize;
            if drained >= cap {
                shm.try_zero_bytes(self.data_offset, cap)?;
            } else if start_off + drained <= cap {
                shm.try_zero_bytes(self.data_offset + start_off, drained)?;
            } else {
                let first = cap - start_off;
                shm.try_zero_bytes(self.data_offset + start_off, first)?;
                shm.try_zero_bytes(self.data_offset, drained - first)?;
            }

            shm.try_atomic_u64(self.shard_offset + MPSC_HEAD_OFF)?
                .store(cur, Ordering::Release);
            shm.try_atomic_u64(self.shard_offset + MPSC_ACKED_HEAD_OFF)?
                .store(cur, Ordering::Release);
            self.local_head = cur;
        }

        Ok(frames)
    }
}
