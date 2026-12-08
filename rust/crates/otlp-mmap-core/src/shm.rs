//! Minimal, strictly audited `unsafe` primitives for shared-memory mappings,
//! cross-process atomics, Linux shared `futex`, and OS thread/process queries.
//!
//! Every other module in `otlp-mmap-core` compiles under `#![deny(unsafe_code)]`.

use crate::error::ProtocolError;
use memmap2::{Mmap, MmapMut, MmapOptions};
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicI32, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Atomically copies `dst.len()` bytes from `[off .. off + dst.len())` of a page-aligned
/// `MAP_SHARED` mapping into consumer-private memory using relaxed `AtomicU64` + `AtomicU8` loads.
///
/// This avoids creating any `&[u8]` borrow over mutable shared memory (preventing Rust aliasing
/// UB, data races, and TOCTOU mutations during frame/dictionary decoding).
///
/// # Safety
/// `base` must point to a live, page-aligned (`>= 8`-byte aligned) mapping of at least `map_len`
/// bytes for the duration of this call.
#[inline]
unsafe fn copy_from_raw_shm_relaxed(
    base: *const u8,
    map_len: usize,
    off: usize,
    dst: &mut [u8],
) -> Result<(), ProtocolError> {
    let len = dst.len();
    let end = off
        .checked_add(len)
        .ok_or(ProtocolError::InvalidLayout("shm copy offset overflow"))?;
    if end > map_len {
        return Err(ProtocolError::BufferTooShort {
            expected: end,
            actual: map_len,
        });
    }
    if len == 0 {
        return Ok(());
    }

    let mut i = 0usize;
    // Leading unaligned bytes until `(off + i)` is 8-byte aligned.
    // Because `base` is page-aligned (>= 4096), `base.add(off + i)` is 8-byte aligned iff
    // `(off + i)` is a multiple of 8.
    while i < len && !(off + i).is_multiple_of(8) {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        dst[i] = atom.load(Ordering::Relaxed);
        i += 1;
    }

    // 8-byte aligned bulk word loads.
    while i + 8 <= len {
        // SAFETY: `off + i` is 8-byte aligned (and `base` is page-aligned), and
        // `off + i + 8 <= end <= map_len`.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU64) };
        let word = atom.load(Ordering::Relaxed);
        dst[i..i + 8].copy_from_slice(&word.to_ne_bytes());
        i += 8;
    }

    // Trailing < 8 bytes.
    while i < len {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        dst[i] = atom.load(Ordering::Relaxed);
        i += 1;
    }

    Ok(())
}

/// Shared writable memory-mapped region supporting concurrent cross-thread and
/// cross-process atomic and disjoint byte-range operations without creating
/// aliasing `&mut [u8]` references.
pub struct ShmMapping {
    // Kept alive for the lifetime of `base`; never accessed via `&mut [u8]` after construction.
    _mmap: MmapMut,
    base: *mut u8,
    len: usize,
}

// SAFETY: `ShmMapping` owns an OS `MAP_SHARED` mapping whose base address and
// length are immutable for the lifetime of `ShmMapping`. All accesses go through
// explicit atomic primitives or protocol-synchronized disjoint byte offsets.
unsafe impl Send for ShmMapping {}
unsafe impl Sync for ShmMapping {}

impl ShmMapping {
    /// Maps `[offset .. offset + len)` of `file` as writable `MAP_SHARED`.
    pub fn map_mut_range(file: &File, offset: u64, len: usize) -> io::Result<Self> {
        // SAFETY: The caller provides a valid open `File` whose length is at least `offset + len`.
        // The mapping is shared across processes per the OTLP-MMAP protocol; concurrent reads/writes
        // are synchronized by atomic head/tail/entry_len/state words.
        let mut mmap = unsafe { MmapOptions::new().offset(offset).len(len).map_mut(file)? };
        let base = mmap.as_mut_ptr();
        let actual_len = mmap.len();
        Ok(Self {
            _mmap: mmap,
            base,
            len: actual_len,
        })
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Checked, non-panicking reference to an `AtomicU32` at byte offset `off`.
    #[inline]
    pub fn try_atomic_u32(&self, off: usize) -> Result<&AtomicU32, ProtocolError> {
        if !off.is_multiple_of(4) {
            return Err(ProtocolError::InvalidAlignment {
                offset: off as u64,
                align: 4,
            });
        }
        let end = off
            .checked_add(4)
            .ok_or(ProtocolError::InvalidLayout("atomic_u32 offset overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        // SAFETY: `off` is 4-byte aligned, `self.base` is page-aligned, and `[off..off+4)` is in bounds.
        Ok(unsafe { &*(self.base.add(off) as *const AtomicU32) })
    }

    /// Checked, non-panicking reference to an `AtomicI32` at byte offset `off`.
    #[inline]
    pub fn try_atomic_i32(&self, off: usize) -> Result<&AtomicI32, ProtocolError> {
        if !off.is_multiple_of(4) {
            return Err(ProtocolError::InvalidAlignment {
                offset: off as u64,
                align: 4,
            });
        }
        let end = off
            .checked_add(4)
            .ok_or(ProtocolError::InvalidLayout("atomic_i32 offset overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        // SAFETY: `off` is 4-byte aligned, `self.base` is page-aligned, and `[off..off+4)` is in bounds.
        Ok(unsafe { &*(self.base.add(off) as *const AtomicI32) })
    }

    /// Checked, non-panicking reference to an `AtomicU64` at byte offset `off`.
    #[inline]
    pub fn try_atomic_u64(&self, off: usize) -> Result<&AtomicU64, ProtocolError> {
        if !off.is_multiple_of(8) {
            return Err(ProtocolError::InvalidAlignment {
                offset: off as u64,
                align: 8,
            });
        }
        let end = off
            .checked_add(8)
            .ok_or(ProtocolError::InvalidLayout("atomic_u64 offset overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        // SAFETY: `off` is 8-byte aligned, `self.base` is page-aligned, and `[off..off+8)` is in bounds.
        Ok(unsafe { &*(self.base.add(off) as *const AtomicU64) })
    }

    /// Returns a reference to an `AtomicU32` at byte offset `off`.
    ///
    /// Panics if `off` is unaligned or out of bounds (producer-validated offsets only).
    #[inline]
    pub fn atomic_u32(&self, off: usize) -> &AtomicU32 {
        self.try_atomic_u32(off)
            .expect("atomic_u32 out of bounds or misaligned")
    }

    /// Returns a reference to an `AtomicI32` at byte offset `off`.
    #[inline]
    pub fn atomic_i32(&self, off: usize) -> &AtomicI32 {
        self.try_atomic_i32(off)
            .expect("atomic_i32 out of bounds or misaligned")
    }

    /// Returns a reference to an `AtomicU64` at byte offset `off`.
    #[inline]
    pub fn atomic_u64(&self, off: usize) -> &AtomicU64 {
        self.try_atomic_u64(off)
            .expect("atomic_u64 out of bounds or misaligned")
    }

    /// Copies `src` into `[off .. off + src.len())` of the mapping.
    ///
    /// Caller must ensure no concurrent writer mutates the same byte range.
    #[inline]
    pub fn write_bytes(&self, off: usize, src: &[u8]) {
        let end = off.checked_add(src.len()).expect("write_bytes overflow");
        assert!(
            end <= self.len,
            "write_bytes out of bounds: off={off}, src_len={}, len={}",
            src.len(),
            self.len
        );
        if src.is_empty() {
            return;
        }
        // SAFETY: `[off .. off + src.len())` is bounds-checked within the live mapping,
        // and `src` is a separate Rust slice (non-overlapping with `self.base`).
        unsafe {
            std::ptr::copy_nonoverlapping(src.as_ptr(), self.base.add(off), src.len());
        }
    }

    /// Atomically snapshots `[off .. off + dst.len())` from shared memory into `dst`
    /// using relaxed `AtomicU64` + `AtomicU8` loads (zero UB even under concurrent mutation).
    #[inline]
    pub fn copy_from_shm_relaxed(&self, off: usize, dst: &mut [u8]) -> Result<(), ProtocolError> {
        // SAFETY: `self.base` is page-aligned and valid for `self.len` bytes.
        unsafe { copy_from_raw_shm_relaxed(self.base as *const u8, self.len, off, dst) }
    }

    /// Reads `[off .. off + dst.len())` into `dst` via atomic relaxed snapshot copy.
    #[inline]
    pub fn read_bytes(&self, off: usize, dst: &mut [u8]) {
        self.copy_from_shm_relaxed(off, dst)
            .expect("read_bytes out of bounds");
    }

    /// Checked, non-panicking zeroing of `[off .. off + len)`.
    #[inline]
    pub fn try_zero_bytes(&self, off: usize, len: usize) -> Result<(), ProtocolError> {
        let end = off
            .checked_add(len)
            .ok_or(ProtocolError::InvalidLayout("zero_bytes offset overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        if len == 0 {
            return Ok(());
        }
        // SAFETY: `[off .. off + len)` is within the live mapping and exclusively owned by
        // the calling producer/consumer per the ring protocol.
        unsafe {
            std::ptr::write_bytes(self.base.add(off), 0, len);
        }
        Ok(())
    }

    /// Zeros `[off .. off + len)` in place (used for padding and MPSC L1-hot batch zeroing).
    #[inline]
    pub fn zero_bytes(&self, off: usize, len: usize) {
        self.try_zero_bytes(off, len)
            .expect("zero_bytes out of bounds");
    }

    #[inline]
    pub fn write_u8(&self, off: usize, v: u8) {
        assert!(off < self.len, "write_u8 out of bounds");
        // SAFETY: `off < self.len`.
        unsafe {
            self.base.add(off).write(v);
        }
    }

    #[inline]
    pub fn try_read_u8(&self, off: usize) -> Result<u8, ProtocolError> {
        if off >= self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: off.saturating_add(1),
                actual: self.len,
            });
        }
        // SAFETY: `off < self.len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(self.base.add(off) as *const AtomicU8) };
        Ok(atom.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn read_u8(&self, off: usize) -> u8 {
        self.try_read_u8(off).expect("read_u8 out of bounds")
    }

    #[inline]
    pub fn write_u16_le(&self, off: usize, v: u16) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn try_read_u16_le(&self, off: usize) -> Result<u16, ProtocolError> {
        let mut b = [0u8; 2];
        self.copy_from_shm_relaxed(off, &mut b)?;
        Ok(u16::from_le_bytes(b))
    }

    #[inline]
    pub fn read_u16_le(&self, off: usize) -> u16 {
        self.try_read_u16_le(off)
            .expect("read_u16_le out of bounds")
    }

    #[inline]
    pub fn write_u32_le(&self, off: usize, v: u32) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn try_read_u32_le(&self, off: usize) -> Result<u32, ProtocolError> {
        let mut b = [0u8; 4];
        self.copy_from_shm_relaxed(off, &mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    #[inline]
    pub fn read_u32_le(&self, off: usize) -> u32 {
        self.try_read_u32_le(off)
            .expect("read_u32_le out of bounds")
    }

    #[inline]
    pub fn write_i32_le(&self, off: usize, v: i32) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn try_read_i32_le(&self, off: usize) -> Result<i32, ProtocolError> {
        let mut b = [0u8; 4];
        self.copy_from_shm_relaxed(off, &mut b)?;
        Ok(i32::from_le_bytes(b))
    }

    #[inline]
    pub fn read_i32_le(&self, off: usize) -> i32 {
        self.try_read_i32_le(off)
            .expect("read_i32_le out of bounds")
    }

    #[inline]
    pub fn write_u64_le(&self, off: usize, v: u64) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn try_read_u64_le(&self, off: usize) -> Result<u64, ProtocolError> {
        let mut b = [0u8; 8];
        self.copy_from_shm_relaxed(off, &mut b)?;
        Ok(u64::from_le_bytes(b))
    }

    #[inline]
    pub fn read_u64_le(&self, off: usize) -> u64 {
        self.try_read_u64_le(off)
            .expect("read_u64_le out of bounds")
    }
}

/// Read-only memory-mapped region used for growable Dictionary v2 reader remaps.
pub struct ShmReadOnlyMapping {
    _mmap: Mmap,
    base: *const u8,
    len: usize,
}

// SAFETY: `ShmReadOnlyMapping` owns a read-only `MAP_SHARED` mapping whose address and
// length are immutable for its lifetime.
unsafe impl Send for ShmReadOnlyMapping {}
unsafe impl Sync for ShmReadOnlyMapping {}

impl ShmReadOnlyMapping {
    /// Maps `[offset .. offset + len)` of `file` read-only.
    pub fn map_range(file: &File, offset: u64, len: usize) -> io::Result<Self> {
        // SAFETY: File length is verified >= offset + len by caller; all consumer reads use
        // atomic snapshot copies into private memory.
        let mmap = unsafe { MmapOptions::new().offset(offset).len(len).map(file)? };
        let base = mmap.as_ptr();
        let actual_len = mmap.len();
        Ok(Self {
            _mmap: mmap,
            base,
            len: actual_len,
        })
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn try_atomic_u32(&self, off: usize) -> Result<&AtomicU32, ProtocolError> {
        if !off.is_multiple_of(4) {
            return Err(ProtocolError::InvalidAlignment {
                offset: off as u64,
                align: 4,
            });
        }
        let end = off
            .checked_add(4)
            .ok_or(ProtocolError::InvalidLayout("ro atomic_u32 overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        // SAFETY: Aligned and bounds-checked within live page-aligned mapping.
        Ok(unsafe { &*(self.base.add(off) as *const AtomicU32) })
    }

    #[inline]
    pub fn try_atomic_u64(&self, off: usize) -> Result<&AtomicU64, ProtocolError> {
        if !off.is_multiple_of(8) {
            return Err(ProtocolError::InvalidAlignment {
                offset: off as u64,
                align: 8,
            });
        }
        let end = off
            .checked_add(8)
            .ok_or(ProtocolError::InvalidLayout("ro atomic_u64 overflow"))?;
        if end > self.len {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.len,
            });
        }
        // SAFETY: Aligned and bounds-checked within live page-aligned mapping.
        Ok(unsafe { &*(self.base.add(off) as *const AtomicU64) })
    }

    #[inline]
    pub fn atomic_u32(&self, off: usize) -> &AtomicU32 {
        self.try_atomic_u32(off)
            .expect("ro atomic_u32 out of bounds or misaligned")
    }

    #[inline]
    pub fn atomic_u64(&self, off: usize) -> &AtomicU64 {
        self.try_atomic_u64(off)
            .expect("ro atomic_u64 out of bounds or misaligned")
    }

    /// Atomically snapshots `[off .. off + dst.len())` from shared memory into `dst`
    /// using relaxed `AtomicU64` + `AtomicU8` loads (zero UB even under concurrent mutation).
    #[inline]
    pub fn copy_from_shm_relaxed(&self, off: usize, dst: &mut [u8]) -> Result<(), ProtocolError> {
        // SAFETY: `self.base` is page-aligned and valid for `self.len` bytes.
        unsafe { copy_from_raw_shm_relaxed(self.base, self.len, off, dst) }
    }
}

/// Blocks on a Linux cross-process shared `futex` (`FUTEX_WAIT` WITHOUT `FUTEX_PRIVATE_FLAG`)
/// while `*futex_word == expected`, bounded by `timeout_ms`.
///
/// On non-Linux targets, sleeps briefly in user space as a portable fallback.
#[cfg(target_os = "linux")]
pub fn futex_wait_shared(futex_word: &AtomicU32, expected: u32, timeout_ms: u32) {
    let ts = libc::timespec {
        tv_sec: (timeout_ms / 1000) as libc::time_t,
        tv_nsec: ((timeout_ms % 1000) as libc::c_long) * 1_000_000,
    };
    let ptr: *const u32 = futex_word as *const AtomicU32 as *const u32;
    // SAFETY: `futex_word` is a valid aligned `AtomicU32` on a live shared mapping, and `ts`
    // is a valid `timespec` for the duration of the syscall. `FUTEX_WAIT` (without
    // `FUTEX_PRIVATE_FLAG`) coordinates across independent processes sharing the same inode/page.
    unsafe {
        libc::syscall(
            libc::SYS_futex,
            ptr,
            libc::FUTEX_WAIT,
            expected,
            &ts as *const libc::timespec,
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(not(target_os = "linux"))]
pub fn futex_wait_shared(futex_word: &AtomicU32, expected: u32, timeout_ms: u32) {
    if futex_word.load(Ordering::Acquire) == expected {
        std::thread::sleep(std::time::Duration::from_millis(timeout_ms.min(5) as u64));
    }
}

/// Wakes up to `count` waiters on a Linux cross-process shared `futex`
/// (`FUTEX_WAKE` WITHOUT `FUTEX_PRIVATE_FLAG`).
#[cfg(target_os = "linux")]
pub fn futex_wake_shared(futex_word: &AtomicU32, count: i32) {
    let ptr: *const u32 = futex_word as *const AtomicU32 as *const u32;
    // SAFETY: `futex_word` is a valid aligned `AtomicU32` on a live shared mapping.
    unsafe {
        libc::syscall(
            libc::SYS_futex,
            ptr,
            libc::FUTEX_WAKE,
            count,
            std::ptr::null::<libc::timespec>(),
            std::ptr::null::<u32>(),
            0u32,
        );
    }
}

#[cfg(not(target_os = "linux"))]
pub fn futex_wake_shared(_futex_word: &AtomicU32, _count: i32) {}

/// Checks whether an OS process ID is still alive (`kill(pid, 0) != ESRCH`).
/// Returns `true` if `pid == 0` (unavailable) so we never prematurely declare dead.
#[cfg(unix)]
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return true;
    }
    let Ok(raw_pid) = i32::try_from(pid) else {
        return true;
    };
    // SAFETY: Signal `0` performs only existence/permission checking and delivers no signal.
    let rc = unsafe { libc::kill(raw_pid, 0) };
    if rc == 0 {
        return true;
    }
    let err = io::Error::last_os_error();
    err.raw_os_error() != Some(libc::ESRCH)
}

#[cfg(not(unix))]
pub fn is_pid_alive(_pid: u32) -> bool {
    true
}

/// Returns the current OS thread ID (`SYS_gettid` on Linux).
#[cfg(target_os = "linux")]
pub fn current_tid() -> u64 {
    // SAFETY: `SYS_gettid` takes no arguments and always succeeds on Linux.
    let tid = unsafe { libc::syscall(libc::SYS_gettid) };
    if tid > 0 { tid as u64 } else { 0 }
}

#[cfg(not(target_os = "linux"))]
pub fn current_tid() -> u64 {
    0
}

/// Returns current UNIX epoch time in nanoseconds.
#[inline]
pub fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Generates a non-zero 64-bit random generation ID without external crate dependencies.
pub fn random_file_generation() -> u64 {
    let mut seed = now_unix_nanos() ^ ((std::process::id() as u64) << 32) ^ (current_tid() << 16);
    // SplitMix64 finalizer
    seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = seed;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    if z == 0 { 1 } else { z }
}

// Re-export Ordering for convenience inside shm helpers.
#[allow(unused_imports)]
use Ordering as _Ordering;
