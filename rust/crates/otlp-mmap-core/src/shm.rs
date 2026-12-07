//! Minimal, strictly audited `unsafe` primitives for shared-memory mappings,
//! cross-process atomics, Linux shared `futex`, and OS thread/process queries.
//!
//! Every other module in `otlp-mmap-core` compiles under `#![deny(unsafe_code)]`.

use memmap2::{Mmap, MmapMut, MmapOptions};
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicI32, AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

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

    /// Returns a reference to an `AtomicU32` at byte offset `off`.
    ///
    /// Panics in debug/release if `off` is unaligned or out of bounds.
    #[inline]
    pub fn atomic_u32(&self, off: usize) -> &AtomicU32 {
        assert!(
            off.is_multiple_of(4) && off.checked_add(4).is_some_and(|e| e <= self.len),
            "atomic_u32 out of bounds or misaligned: off={off}, len={}",
            self.len
        );
        // SAFETY: `off` is 4-byte aligned and `[off..off+4)` lies within the live mapping.
        // The base address of `mmap()` is page-aligned (>= 4096), so `base.add(off)` is
        // properly aligned for `AtomicU32`.
        unsafe { &*(self.base.add(off) as *const AtomicU32) }
    }

    /// Returns a reference to an `AtomicI32` at byte offset `off`.
    #[inline]
    pub fn atomic_i32(&self, off: usize) -> &AtomicI32 {
        assert!(
            off.is_multiple_of(4) && off.checked_add(4).is_some_and(|e| e <= self.len),
            "atomic_i32 out of bounds or misaligned: off={off}, len={}",
            self.len
        );
        // SAFETY: `off` is 4-byte aligned and `[off..off+4)` lies within the live mapping.
        unsafe { &*(self.base.add(off) as *const AtomicI32) }
    }

    /// Returns a reference to an `AtomicU64` at byte offset `off`.
    #[inline]
    pub fn atomic_u64(&self, off: usize) -> &AtomicU64 {
        assert!(
            off.is_multiple_of(8) && off.checked_add(8).is_some_and(|e| e <= self.len),
            "atomic_u64 out of bounds or misaligned: off={off}, len={}",
            self.len
        );
        // SAFETY: `off` is 8-byte aligned and `[off..off+8)` lies within the live mapping.
        unsafe { &*(self.base.add(off) as *const AtomicU64) }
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

    /// Reads `[off .. off + dst.len())` into `dst`.
    ///
    /// Caller must ensure protocol synchronization (e.g., `Acquire` load of `tail`/`frame_len`).
    #[inline]
    pub fn read_bytes(&self, off: usize, dst: &mut [u8]) {
        let end = off.checked_add(dst.len()).expect("read_bytes overflow");
        assert!(
            end <= self.len,
            "read_bytes out of bounds: off={off}, dst_len={}, len={}",
            dst.len(),
            self.len
        );
        if dst.is_empty() {
            return;
        }
        // SAFETY: `[off .. off + dst.len())` is bounds-checked within the live mapping.
        unsafe {
            std::ptr::copy_nonoverlapping(self.base.add(off), dst.as_mut_ptr(), dst.len());
        }
    }

    /// Borrows an immutable slice `[off .. off + len)` from the mapping for zero-copy decoding.
    ///
    /// Caller must guarantee no concurrent writer mutates `[off .. off + len)` for the
    /// duration of the returned borrow (guaranteed by SPSC `tail`/`head`, MPSC positive `frame_len`,
    /// or Dictionary immutability).
    #[inline]
    pub fn slice(&self, off: usize, len: usize) -> &[u8] {
        let end = off.checked_add(len).expect("slice overflow");
        assert!(
            end <= self.len,
            "slice out of bounds: off={off}, req_len={len}, len={}",
            self.len
        );
        // SAFETY: `[off .. off + len)` is within the live mapping and immutable while borrowed
        // per the ring/dictionary acquire-release protocol.
        unsafe { std::slice::from_raw_parts(self.base.add(off), len) }
    }

    /// Zeros `[off .. off + len)` in place (used for padding and MPSC L1-hot batch zeroing).
    #[inline]
    pub fn zero_bytes(&self, off: usize, len: usize) {
        let end = off.checked_add(len).expect("zero_bytes overflow");
        assert!(
            end <= self.len,
            "zero_bytes out of bounds: off={off}, req_len={len}, len={}",
            self.len
        );
        if len == 0 {
            return;
        }
        // SAFETY: `[off .. off + len)` is within the live mapping and exclusively owned by
        // the calling producer/consumer per the ring protocol.
        unsafe {
            std::ptr::write_bytes(self.base.add(off), 0, len);
        }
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
    pub fn read_u8(&self, off: usize) -> u8 {
        assert!(off < self.len, "read_u8 out of bounds");
        // SAFETY: `off < self.len`.
        unsafe { self.base.add(off).read() }
    }

    #[inline]
    pub fn write_u16_le(&self, off: usize, v: u16) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn read_u16_le(&self, off: usize) -> u16 {
        let mut b = [0u8; 2];
        self.read_bytes(off, &mut b);
        u16::from_le_bytes(b)
    }

    #[inline]
    pub fn write_u32_le(&self, off: usize, v: u32) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn read_u32_le(&self, off: usize) -> u32 {
        let mut b = [0u8; 4];
        self.read_bytes(off, &mut b);
        u32::from_le_bytes(b)
    }

    #[inline]
    pub fn write_i32_le(&self, off: usize, v: i32) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn read_i32_le(&self, off: usize) -> i32 {
        let mut b = [0u8; 4];
        self.read_bytes(off, &mut b);
        i32::from_le_bytes(b)
    }

    #[inline]
    pub fn write_u64_le(&self, off: usize, v: u64) {
        self.write_bytes(off, &v.to_le_bytes());
    }

    #[inline]
    pub fn read_u64_le(&self, off: usize) -> u64 {
        let mut b = [0u8; 8];
        self.read_bytes(off, &mut b);
        u64::from_le_bytes(b)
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
        // SAFETY: File length is verified >= offset + len by caller; dictionary entries
        // are immutable once published via `entry_len` / `dict.end` Release stores.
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
    pub fn atomic_u32(&self, off: usize) -> &AtomicU32 {
        assert!(
            off.is_multiple_of(4) && off.checked_add(4).is_some_and(|e| e <= self.len),
            "ro atomic_u32 out of bounds or misaligned"
        );
        // SAFETY: Aligned and bounds-checked within live mapping.
        unsafe { &*(self.base.add(off) as *const AtomicU32) }
    }

    #[inline]
    pub fn atomic_u64(&self, off: usize) -> &AtomicU64 {
        assert!(
            off.is_multiple_of(8) && off.checked_add(8).is_some_and(|e| e <= self.len),
            "ro atomic_u64 out of bounds or misaligned"
        );
        // SAFETY: Aligned and bounds-checked within live mapping.
        unsafe { &*(self.base.add(off) as *const AtomicU64) }
    }

    #[inline]
    pub fn slice(&self, off: usize, len: usize) -> &[u8] {
        let end = off.checked_add(len).expect("ro slice overflow");
        assert!(end <= self.len, "ro slice out of bounds");
        // SAFETY: `[off .. off + len)` is within the live mapping and immutable once committed.
        unsafe { std::slice::from_raw_parts(self.base.add(off), len) }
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
