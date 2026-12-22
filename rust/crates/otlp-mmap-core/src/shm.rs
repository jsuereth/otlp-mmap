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

// ============================================================================
// Process-Wide SIGBUS Quarantine Guard (`R-04`)
//
// On POSIX/Linux, a compromised producer with write access to a regular tmpfs
// file can invoke `ftruncate(fd, 0)` while `otlp-mmap-collector` holds an
// active `MAP_SHARED` mapping, triggering `SIGBUS` on the next page fault.
//
// Rather than crashing the shared node collector (or using UB-prone
// `siglongjmp` across Rust frames), this guard tracks active `ShmMapping` and
// `ShmReadOnlyMapping` virtual ranges in a fixed, lock-free atomic table
// (0 ns hot-path cost). When `SIGBUS` fires inside a tracked mapping:
//   1. The async-signal-safe `SA_SIGINFO` handler atomically replaces the
//      faulting VMA with demand-paged zero pages at the exact same address via
//      `mmap(base, len, prot, MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0)`.
//   2. Marks the slot `poisoned = true` and returns normally.
//   3. The faulting instruction retries cleanly against valid zero pages;
//      `FileProcessor` observes `is_poisoned()` on the very next check and
//      immediately quarantines only that `(path, generation)` while sibling
//      pods continue draining uninterrupted.
// ============================================================================

#[cfg(unix)]
mod sigbus_guard {
    use std::io;
    use std::sync::Once;
    use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU64, AtomicUsize, Ordering};

    /// Maximum concurrently tracked shared-memory mappings.
    ///
    /// Sized to comfortably exceed `otlp-mmap-collector`'s `MAX_SAFE_ACTIVE_FILES` (1024)
    /// multiplied by up to 3 active mappings per file (`ShmMapping` + `ShmReadOnlyMapping` +
    /// temporary remap during dictionary growth), with headroom for concurrent churn.
    pub const MAX_SLOTS: usize = 4096;

    // Low 3 bits of `GuardSlot::state` encode the slot lifecycle status; the upper 61 bits
    // encode a monotonically increasing per-slot generation counter (`GEN_STEP = 1 << 3`).
    //
    // Packing `(generation, status)` into a single `AtomicU64` eliminates both ABA races and
    // torn `(base, len)` reads in `sigbus_handler`:
    //   - `register()` bumps `generation` whenever transitioning `EMPTY -> INIT`, writes
    //     `base`/`len`/`prot`, and publishes `gen | ACTIVE` with `Release`.
    //   - `sigbus_handler()` snapshots `st1 = state.load(Acquire)`, loads `base`/`len` with
    //     `Acquire`, and re-checks `st2 = state.load(Acquire)` with the exact same `gen`.
    //     Because `base`/`len`/`prot` are immutable for the entire lifetime of `gen`, matching
    //     generations guarantee a consistent, untorn `(base, len)` pair.
    //   - `sigbus_handler()` then performs a generation-pinned CAS
    //     `(gen | ACTIVE) -> (gen | FAULTING)` with `AcqRel`, so a recycled slot (which has a
    //     strictly higher generation) can NEVER match and trigger `MAP_FIXED` over unrelated VMAs.
    //   - `unregister()` spins while `status == FAULTING` before transitioning to `gen | EMPTY`
    //     and allowing `Drop` to invoke `munmap()`, ensuring `MAP_FIXED` and `munmap()` are
    //     strictly serialized for the same mapping.
    const STATE_MASK: u64 = 0x7;
    const GEN_STEP: u64 = 1 << 3;

    const STATUS_EMPTY: u64 = 0;
    const STATUS_INIT: u64 = 1;
    const STATUS_ACTIVE: u64 = 2;
    const STATUS_FAULTING: u64 = 3;
    const STATUS_POISONED: u64 = 4;

    #[derive(Clone, Copy, Debug)]
    pub struct SlotToken {
        idx: usize,
        gen_bits: u64,
    }

    struct GuardSlot {
        state: AtomicU64,
        base: AtomicUsize,
        len: AtomicUsize,
        prot: AtomicU32,
    }

    impl GuardSlot {
        const fn new() -> Self {
            Self {
                state: AtomicU64::new(STATUS_EMPTY),
                base: AtomicUsize::new(0),
                len: AtomicUsize::new(0),
                prot: AtomicU32::new(0),
            }
        }
    }

    static SLOTS: [GuardSlot; MAX_SLOTS] = [const { GuardSlot::new() }; MAX_SLOTS];
    static NEXT_SLOT_HINT: AtomicUsize = AtomicUsize::new(0);
    static INSTALL_ONCE: Once = Once::new();
    static INSTALL_ERRNO: AtomicI32 = AtomicI32::new(0);
    static INSTALLED: AtomicBool = AtomicBool::new(false);

    /// Installs the process-wide `SA_SIGINFO` `SIGBUS` quarantine handler (idempotent and
    /// thread-safe via `std::sync::Once`).
    ///
    /// Unrelated `SIGBUS` faults outside registered shared-memory ranges restore
    /// `SIG_DFL` and re-raise `SIGBUS` so genuine bugs still crash with a core dump.
    pub fn install() -> io::Result<()> {
        INSTALL_ONCE.call_once(|| {
            // SAFETY: `sigbus_handler` is an `extern "C"` `SA_SIGINFO` handler that invokes only
            // async-signal-safe operations (atomic loads/CAS/stores, `spin_loop`, `libc::mmap`,
            // `libc::sigemptyset`, `libc::sigaction`, `libc::raise`). `INSTALL_ONCE` ensures
            // `libc::sigaction` is executed at most once across concurrent callers.
            unsafe {
                let mut act: libc::sigaction = std::mem::zeroed();
                act.sa_sigaction = sigbus_handler as *const () as usize;
                act.sa_flags = libc::SA_SIGINFO;
                libc::sigemptyset(&mut act.sa_mask);
                if libc::sigaction(libc::SIGBUS, &act, std::ptr::null_mut()) == 0 {
                    INSTALLED.store(true, Ordering::Release);
                } else {
                    let err = io::Error::last_os_error()
                        .raw_os_error()
                        .unwrap_or(libc::EINVAL);
                    INSTALL_ERRNO.store(err, Ordering::Release);
                }
            }
        });
        if INSTALLED.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(io::Error::from_raw_os_error(
                INSTALL_ERRNO.load(Ordering::Acquire),
            ))
        }
    }

    /// Returns `true` if `install()` has succeeded in this process.
    #[inline]
    pub fn is_installed() -> bool {
        INSTALLED.load(Ordering::Acquire)
    }

    /// Registers a live mapping range in the lock-free `SIGBUS` guard table.
    ///
    /// Returns `Ok(None)` for empty (`len == 0`) ranges or when the table is full while the
    /// `SIGBUS` guard has not been installed; returns `Err` if the guard IS installed and the
    /// table is exhausted so a protected collector never silently leaves a mapping unguarded.
    pub fn register(base: usize, len: usize, writable: bool) -> io::Result<Option<SlotToken>> {
        if len == 0 {
            return Ok(None);
        }
        let prot = if writable {
            (libc::PROT_READ | libc::PROT_WRITE) as u32
        } else {
            libc::PROT_READ as u32
        };
        let start = NEXT_SLOT_HINT.fetch_add(1, Ordering::Relaxed) % MAX_SLOTS;
        for step in 0..MAX_SLOTS {
            let idx = (start + step) % MAX_SLOTS;
            let slot = &SLOTS[idx];
            let cur = slot.state.load(Ordering::Acquire);
            if (cur & STATE_MASK) != STATUS_EMPTY {
                continue;
            }
            let next_gen = (cur & !STATE_MASK).wrapping_add(GEN_STEP);
            let init_state = next_gen | STATUS_INIT;
            if slot
                .state
                .compare_exchange(cur, init_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                // Exclusive ownership of `slot` in `STATUS_INIT` with `next_gen`.
                // `base`, `len`, and `prot` are published before `next_gen | STATUS_ACTIVE`
                // and remain strictly immutable until `unregister()` transitions to `STATUS_EMPTY`.
                slot.base.store(base, Ordering::Release);
                slot.len.store(len, Ordering::Release);
                slot.prot.store(prot, Ordering::Release);
                slot.state
                    .store(next_gen | STATUS_ACTIVE, Ordering::Release);
                return Ok(Some(SlotToken {
                    idx,
                    gen_bits: next_gen,
                }));
            }
        }
        if is_installed() {
            return Err(io::Error::other(format!(
                "SIGBUS guard table exhausted ({MAX_SLOTS} active mappings); refusing unguarded mapping"
            )));
        }
        Ok(None)
    }

    /// Returns `true` iff a `SIGBUS` truncation fault was caught for this mapping slot.
    #[inline]
    pub fn is_poisoned(token: Option<SlotToken>) -> bool {
        let Some(tok) = token else {
            return false;
        };
        let st = SLOTS[tok.idx].state.load(Ordering::Acquire);
        (st & !STATE_MASK) == tok.gen_bits
            && matches!(st & STATE_MASK, STATUS_FAULTING | STATUS_POISONED)
    }

    /// Unregisters a mapping slot BEFORE `munmap` runs, spinning past any concurrent
    /// `SIGBUS` handler transition so `MAP_FIXED` can never race with `munmap`.
    pub fn unregister(token: Option<SlotToken>) {
        let Some(tok) = token else {
            return;
        };
        let slot = &SLOTS[tok.idx];
        loop {
            let cur = slot.state.load(Ordering::Acquire);
            if (cur & !STATE_MASK) != tok.gen_bits {
                // Defensive: slot no longer belongs to this generation.
                break;
            }
            match cur & STATE_MASK {
                STATUS_FAULTING => std::hint::spin_loop(),
                STATUS_ACTIVE | STATUS_POISONED => {
                    let empty_state = tok.gen_bits | STATUS_EMPTY;
                    if slot
                        .state
                        .compare_exchange(cur, empty_state, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break;
                    }
                }
                _ => break,
            }
        }
    }

    extern "C" fn sigbus_handler(
        sig: libc::c_int,
        info: *mut libc::siginfo_t,
        _ucontext: *mut libc::c_void,
    ) {
        if !info.is_null() {
            // SAFETY: The kernel delivers a valid `siginfo_t` pointer for `SA_SIGINFO` handlers.
            let fault_addr = unsafe { (*info).si_addr() } as usize;
            for slot in &SLOTS {
                // Step 1: Read generation + status with Acquire ordering.
                let st1 = slot.state.load(Ordering::Acquire);
                let status1 = st1 & STATE_MASK;
                if status1 != STATUS_ACTIVE
                    && status1 != STATUS_FAULTING
                    && status1 != STATUS_POISONED
                {
                    continue;
                }
                let gen_bits = st1 & !STATE_MASK;

                // Step 2: Snapshot `(base, len)` with Acquire loads, then re-read `state` after
                // an Acquire fence to verify the slot stayed in the exact same generation.
                // Any concurrent `unregister()` + `register()` bumps `gen_bits`, invalidating a
                // torn read. Moreover, the mapping that caused *this* synchronous `SIGBUS` was
                // already registered before the fault and remains live on this thread, so a slot
                // whose generation changed during the scan cannot be the faulting mapping.
                let base = slot.base.load(Ordering::Acquire);
                let len = slot.len.load(Ordering::Acquire);
                std::sync::atomic::fence(Ordering::Acquire);
                let st2 = slot.state.load(Ordering::Acquire);
                let status2 = st2 & STATE_MASK;
                if (st2 & !STATE_MASK) != gen_bits
                    || status2 == STATUS_EMPTY
                    || status2 == STATUS_INIT
                {
                    continue;
                }
                if fault_addr < base || fault_addr.wrapping_sub(base) >= len {
                    continue;
                }

                // Matched an untorn `(gen_bits, base, len)` entry covering `fault_addr`.
                if status2 == STATUS_POISONED {
                    return;
                }
                if status2 == STATUS_FAULTING {
                    while slot.state.load(Ordering::Acquire) == (gen_bits | STATUS_FAULTING) {
                        std::hint::spin_loop();
                    }
                    if slot.state.load(Ordering::Acquire) == (gen_bits | STATUS_POISONED) {
                        return;
                    }
                    continue;
                }

                // Step 3: Generation-pinned CAS `(gen_bits | ACTIVE) -> (gen_bits | FAULTING)`.
                // Because `gen_bits` is included in the CAS expected value, ABA reuse of this slot
                // for a different mapping can NEVER satisfy this CAS.
                match slot.state.compare_exchange(
                    gen_bits | STATUS_ACTIVE,
                    gen_bits | STATUS_FAULTING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        // Defense-in-depth: re-verify `base`/`len` while holding `STATUS_FAULTING`
                        // (which blocks `unregister()` from calling `munmap()` on this range).
                        let checked_base = slot.base.load(Ordering::Acquire);
                        let checked_len = slot.len.load(Ordering::Acquire);
                        let prot = slot.prot.load(Ordering::Acquire) as libc::c_int;
                        if checked_base != base
                            || checked_len != len
                            || fault_addr < checked_base
                            || fault_addr.wrapping_sub(checked_base) >= checked_len
                        {
                            slot.state
                                .store(gen_bits | STATUS_ACTIVE, Ordering::Release);
                            continue;
                        }

                        // SAFETY:
                        // 1. `checked_base` is page-aligned and `checked_len` is the live length of
                        //    an active `ShmMapping`/`ShmReadOnlyMapping` VMA registered under
                        //    `gen_bits`.
                        // 2. Holding `gen_bits | STATUS_FAULTING` prevents `GuardHandle::drop`
                        //    (via `unregister()`) from completing `munmap()` until we store
                        //    `gen_bits | STATUS_POISONED`, so `MAP_FIXED` strictly targets only
                        //    this mapping's VMA and can never overwrite unrelated virtual memory.
                        // 3. `libc::mmap` is async-signal-safe per POSIX / Linux syscall semantics
                        //    and atomically replaces the truncated file-backed VMA with private
                        //    demand-paged zero pages at the exact same virtual address.
                        let mapped = unsafe {
                            libc::mmap(
                                checked_base as *mut libc::c_void,
                                checked_len,
                                prot,
                                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_FIXED,
                                -1,
                                0,
                            )
                        };
                        slot.state
                            .store(gen_bits | STATUS_POISONED, Ordering::Release);
                        if mapped != libc::MAP_FAILED {
                            return;
                        }
                        // On catastrophic `mmap` failure (OOM), fall through to default `SIGBUS`.
                        break;
                    }
                    Err(actual) => {
                        if (actual & !STATE_MASK) != gen_bits {
                            // Slot was unregistered and reused by a different mapping; keep scanning.
                            continue;
                        }
                        if actual == (gen_bits | STATUS_FAULTING) {
                            while slot.state.load(Ordering::Acquire) == (gen_bits | STATUS_FAULTING)
                            {
                                std::hint::spin_loop();
                            }
                            if slot.state.load(Ordering::Acquire) == (gen_bits | STATUS_POISONED) {
                                return;
                            }
                        } else if actual == (gen_bits | STATUS_POISONED) {
                            return;
                        }
                    }
                }
            }
        }

        // Unrelated SIGBUS: restore default handler and re-raise immediately.
        // SAFETY: `sigemptyset`, `sigaction`, and `raise` are async-signal-safe POSIX functions.
        unsafe {
            let mut dfl: libc::sigaction = std::mem::zeroed();
            dfl.sa_sigaction = libc::SIG_DFL;
            libc::sigemptyset(&mut dfl.sa_mask);
            libc::sigaction(sig, &dfl, std::ptr::null_mut());
            libc::raise(sig);
        }
    }
}

/// Maximum number of concurrent mappings tracked by the POSIX `SIGBUS` quarantine guard.
#[cfg(unix)]
pub const SIGBUS_GUARD_MAX_SLOTS: usize = sigbus_guard::MAX_SLOTS;

/// Installs the process-wide POSIX `SIGBUS` quarantine guard (`R-04`).
///
/// Safe to call multiple times (idempotent). On non-Unix platforms this is a no-op.
pub fn install_sigbus_guard() -> io::Result<()> {
    #[cfg(unix)]
    {
        sigbus_guard::install()
    }
    #[cfg(not(unix))]
    {
        Ok(())
    }
}

/// Returns `true` if the POSIX `SIGBUS` quarantine guard is installed in this process.
#[inline]
pub fn is_sigbus_guard_installed() -> bool {
    #[cfg(unix)]
    {
        sigbus_guard::is_installed()
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// RAII handle that unregisters a guarded mapping BEFORE `_mmap` is unmapped on drop.
struct GuardHandle {
    #[cfg(unix)]
    slot: Option<sigbus_guard::SlotToken>,
}

impl GuardHandle {
    fn register(_base: usize, _len: usize, _writable: bool) -> io::Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self {
                slot: sigbus_guard::register(_base, _len, _writable)?,
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    #[inline]
    fn is_poisoned(&self) -> bool {
        #[cfg(unix)]
        {
            sigbus_guard::is_poisoned(self.slot)
        }
        #[cfg(not(unix))]
        {
            false
        }
    }
}

impl Drop for GuardHandle {
    fn drop(&mut self) {
        #[cfg(unix)]
        sigbus_guard::unregister(self.slot);
    }
}

/// Returns the runtime OS page size (guaranteed positive power of two on Unix).
fn os_page_size() -> io::Result<usize> {
    #[cfg(unix)]
    {
        // SAFETY: `sysconf(_SC_PAGESIZE)` is thread-safe and has no memory preconditions.
        let sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if sz <= 0 {
            return Err(io::Error::other(
                "sysconf(_SC_PAGESIZE) returned non-positive page size",
            ));
        }
        Ok(sz as usize)
    }
    #[cfg(not(unix))]
    {
        Ok(4096)
    }
}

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

/// Atomically writes `src` into `[off .. off + src.len())` of a page-aligned writable
/// `MAP_SHARED` mapping using relaxed `AtomicU64` + `AtomicU8` stores.
///
/// Using atomic stores instead of `ptr::copy_nonoverlapping` ensures that even under concurrent
/// `&self` calls or adversarial cross-process `MAP_SHARED` mutation, no Rust/LLVM data-race UB
/// can occur (unsynchronized callers can only observe torn bytes, never UB).
///
/// # Safety
/// `base` must point to a live, writable, page-aligned (`>= 8`-byte aligned) mapping of at least
/// `map_len` bytes for the duration of this call.
#[inline]
unsafe fn write_to_raw_shm_relaxed(
    base: *mut u8,
    map_len: usize,
    off: usize,
    src: &[u8],
) -> Result<(), ProtocolError> {
    let len = src.len();
    let end = off
        .checked_add(len)
        .ok_or(ProtocolError::InvalidLayout("shm write offset overflow"))?;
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
    while i < len && !(off + i).is_multiple_of(8) {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        atom.store(src[i], Ordering::Relaxed);
        i += 1;
    }

    while i + 8 <= len {
        // SAFETY: `off + i` is 8-byte aligned (and `base` is page-aligned), and
        // `off + i + 8 <= end <= map_len`.
        let word = u64::from_ne_bytes([
            src[i],
            src[i + 1],
            src[i + 2],
            src[i + 3],
            src[i + 4],
            src[i + 5],
            src[i + 6],
            src[i + 7],
        ]);
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU64) };
        atom.store(word, Ordering::Relaxed);
        i += 8;
    }

    while i < len {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        atom.store(src[i], Ordering::Relaxed);
        i += 1;
    }

    Ok(())
}

/// Atomically zeros `[off .. off + len)` of a page-aligned writable `MAP_SHARED` mapping using
/// relaxed `AtomicU64` + `AtomicU8` stores.
///
/// Using atomic stores instead of `ptr::write_bytes` prevents data-race UB in `MpscConsumer::drain`
/// even if an adversarial producer mutates `MAP_SHARED` bytes concurrently (`R-01`), while hitting
/// pure 8-byte word stores on aligned ring frames with zero heap allocations.
///
/// # Safety
/// `base` must point to a live, writable, page-aligned (`>= 8`-byte aligned) mapping of at least
/// `map_len` bytes for the duration of this call.
#[inline]
unsafe fn zero_raw_shm_relaxed(
    base: *mut u8,
    map_len: usize,
    off: usize,
    len: usize,
) -> Result<(), ProtocolError> {
    let end = off
        .checked_add(len)
        .ok_or(ProtocolError::InvalidLayout("zero_bytes offset overflow"))?;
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
    while i < len && !(off + i).is_multiple_of(8) {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        atom.store(0, Ordering::Relaxed);
        i += 1;
    }

    while i + 8 <= len {
        // SAFETY: `off + i` is 8-byte aligned (and `base` is page-aligned), and
        // `off + i + 8 <= end <= map_len`.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU64) };
        atom.store(0, Ordering::Relaxed);
        i += 8;
    }

    while i < len {
        // SAFETY: `off + i < end <= map_len` and `AtomicU8` has alignment 1.
        let atom = unsafe { &*(base.add(off + i) as *const AtomicU8) };
        atom.store(0, Ordering::Relaxed);
        i += 1;
    }

    Ok(())
}

/// Shared writable memory-mapped region supporting concurrent cross-thread and
/// cross-process atomic operations without creating aliasing `&[u8]` / `&mut [u8]` references.
pub struct ShmMapping {
    // Field drop order is declaration order: `_guard` MUST be dropped BEFORE `_mmap`
    // so the SIGBUS guard table entry is cleared before `munmap` frees the virtual range.
    _guard: GuardHandle,
    // Kept alive for the lifetime of `base`; never accessed via `&mut [u8]` after construction.
    _mmap: MmapMut,
    base: *mut u8,
    len: usize,
}

// SAFETY:
// 1. `ShmMapping` owns an OS `MAP_SHARED` mapping whose `base` pointer (verified page-aligned and
//    >= 8-byte aligned at construction) and `len` are immutable for the lifetime of `ShmMapping`.
//    `_guard` is dropped before `_mmap`, serializing any in-flight `SIGBUS` `MAP_FIXED` against
//    `munmap`.
// 2. Sharing `&ShmMapping` across threads (`Sync`) is sound because no `&[u8]` or `&mut [u8]`
//    reference over `MAP_SHARED` memory is ever constructed, and EVERY read, write, and zeroing
//    method uses atomic operations (`AtomicU64`/`AtomicU32`/`AtomicI32`/`AtomicU8`, relaxed or
//    stronger). Thus concurrent `&self` calls or adversarial cross-process writes can NEVER cause
//    Rust/LLVM data-race UB.
// 3. Known error scenario: callers that invoke relaxed write methods (`write_bytes`, `write_*`,
//    `zero_bytes`) on overlapping byte ranges without protocol synchronization can produce torn
//    bytes (a logic error, never memory-safety UB). Within `otlp-mmap-core`, every protocol writer
//    guards payload/header writes with explicit atomic ownership:
//      - `SpscProducer`: single-producer `claimed_spsc_mask` CAS lease + `SPSC_TAIL` `Release`.
//      - `MpscProducer`: `MPSC_TAIL` `AcqRel` CAS reservation + Phase-1/2 `frame_len` `Release`.
//      - `MpscConsumer::drain`: zeros drained slots strictly before `MPSC_HEAD` `Release`.
//      - `DictionaryWriter`: cross-process `DICT_WRITE_LOCK` CAS + `entry_len`/`DICT_END` `Release`.
//      - `MmapWriter::create`: private temp file exclusively owned prior to atomic `rename()`.
unsafe impl Send for ShmMapping {}
unsafe impl Sync for ShmMapping {}

impl ShmMapping {
    /// Maps `[offset .. offset + len)` of `file` as writable `MAP_SHARED`.
    ///
    /// `offset` MUST be a multiple of the OS page size (`sysconf(_SC_PAGESIZE)` on Unix) so that
    /// `base` is strictly page-aligned (and therefore >= 8-byte aligned) for both atomic word
    /// accessors and `sigbus_handler`'s `MAP_FIXED` VMA replacement.
    pub fn map_mut_range(file: &File, offset: u64, len: usize) -> io::Result<Self> {
        let page_size = os_page_size()?;
        if !offset.is_multiple_of(page_size as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("mmap offset {offset} is not a multiple of OS page size {page_size}"),
            ));
        }
        // SAFETY: The caller provides a valid open `File` whose length is at least `offset + len`.
        // `offset` is verified page-aligned above. All subsequent accesses go strictly through
        // atomic primitives (`AtomicU64`/`AtomicU32`/`AtomicI32`/`AtomicU8`) without creating any
        // `&[u8]`/`&mut [u8]` aliases over shared memory.
        let mut mmap = unsafe { MmapOptions::new().offset(offset).len(len).map_mut(file)? };
        let base = mmap.as_mut_ptr();
        let actual_len = mmap.len();
        if actual_len > 0 && !(base as usize).is_multiple_of(page_size.max(8)) {
            return Err(io::Error::other(format!(
                "OS mmap returned unaligned base address {:#x} (page_size={page_size})",
                base as usize
            )));
        }
        let _guard = GuardHandle::register(base as usize, actual_len, true)?;
        Ok(Self {
            _guard,
            _mmap: mmap,
            base,
            len: actual_len,
        })
    }

    /// Returns `true` if a concurrent `ftruncate()` triggered `SIGBUS` on this mapping
    /// and the quarantine guard replaced it with zero pages (`R-04`).
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self._guard.is_poisoned()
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

    /// Checked, non-panicking atomic write of `src` into `[off .. off + src.len())` using relaxed
    /// `AtomicU64` + `AtomicU8` stores (zero data-race UB even under concurrent `&self` access).
    ///
    /// Protocol callers must still synchronize writes with an atomic guard (CAS reservation, SPSC
    /// lease, or `Release`/`Acquire` publish) to prevent torn logical frames.
    #[inline]
    pub fn try_write_bytes(&self, off: usize, src: &[u8]) -> Result<(), ProtocolError> {
        // SAFETY: `self.base` is verified page-aligned (>= 8-byte aligned) and live for `self.len`
        // writable bytes. All writes execute via relaxed `AtomicU64`/`AtomicU8` stores.
        unsafe { write_to_raw_shm_relaxed(self.base, self.len, off, src) }
    }

    /// Copies `src` into `[off .. off + src.len())` of the mapping via relaxed atomic stores.
    ///
    /// Panics if `[off .. off + src.len())` overflows or exceeds `self.len()`.
    #[inline]
    pub fn write_bytes(&self, off: usize, src: &[u8]) {
        self.try_write_bytes(off, src)
            .expect("write_bytes out of bounds or overflow");
    }

    /// Atomically snapshots `[off .. off + dst.len())` from shared memory into `dst`
    /// using relaxed `AtomicU64` + `AtomicU8` loads (zero UB even under concurrent mutation).
    #[inline]
    pub fn copy_from_shm_relaxed(&self, off: usize, dst: &mut [u8]) -> Result<(), ProtocolError> {
        // SAFETY: `self.base` is verified page-aligned (>= 8-byte aligned) and valid for `self.len` bytes.
        unsafe { copy_from_raw_shm_relaxed(self.base as *const u8, self.len, off, dst) }
    }

    /// Reads `[off .. off + dst.len())` into `dst` via atomic relaxed snapshot copy.
    #[inline]
    pub fn read_bytes(&self, off: usize, dst: &mut [u8]) {
        self.copy_from_shm_relaxed(off, dst)
            .expect("read_bytes out of bounds");
    }

    /// Checked, non-panicking atomic zeroing of `[off .. off + len)` via relaxed `AtomicU64` +
    /// `AtomicU8` stores (zero data-race UB even under concurrent adversarial `MAP_SHARED` writes).
    #[inline]
    pub fn try_zero_bytes(&self, off: usize, len: usize) -> Result<(), ProtocolError> {
        // SAFETY: `self.base` is verified page-aligned (>= 8-byte aligned) and live for `self.len`
        // writable bytes. All stores execute via relaxed `AtomicU64`/`AtomicU8`.
        unsafe { zero_raw_shm_relaxed(self.base, self.len, off, len) }
    }

    /// Zeros `[off .. off + len)` in place via relaxed atomic stores (used for padding and MPSC
    /// L1-hot batch zeroing).
    #[inline]
    pub fn zero_bytes(&self, off: usize, len: usize) {
        self.try_zero_bytes(off, len)
            .expect("zero_bytes out of bounds");
    }

    #[inline]
    pub fn write_u8(&self, off: usize, v: u8) {
        assert!(off < self.len, "write_u8 out of bounds");
        // SAFETY: `off < self.len`, `self.base` is writable for `self.len` bytes, and `AtomicU8`
        // has alignment 1. Using a relaxed atomic store avoids data-race UB under `&self`.
        let atom = unsafe { &*(self.base.add(off) as *const AtomicU8) };
        atom.store(v, Ordering::Relaxed);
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
    // `_guard` MUST be declared before `_mmap` so unregister runs before `munmap`.
    _guard: GuardHandle,
    _mmap: Mmap,
    base: *const u8,
    len: usize,
}

// SAFETY: `ShmReadOnlyMapping` owns a read-only `MAP_SHARED` mapping whose `base` (verified
// page-aligned and >= 8-byte aligned at construction) and `len` are immutable for its lifetime.
// `_guard` drops before `_mmap`, and all reads use atomic primitives (`AtomicU64`/`AtomicU32`/
// `AtomicU8`), preventing aliasing and data-race UB even under concurrent cross-process writers.
unsafe impl Send for ShmReadOnlyMapping {}
unsafe impl Sync for ShmReadOnlyMapping {}

impl ShmReadOnlyMapping {
    /// Maps `[offset .. offset + len)` of `file` read-only.
    ///
    /// `offset` MUST be a multiple of the OS page size (`sysconf(_SC_PAGESIZE)` on Unix) so that
    /// `base` is strictly page-aligned (>= 8-byte aligned) for atomic loads and `SIGBUS` `MAP_FIXED`.
    pub fn map_range(file: &File, offset: u64, len: usize) -> io::Result<Self> {
        let page_size = os_page_size()?;
        if !offset.is_multiple_of(page_size as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("mmap offset {offset} is not a multiple of OS page size {page_size}"),
            ));
        }
        // SAFETY: File length is verified >= offset + len by caller, and `offset` is verified
        // page-aligned above. All consumer reads use atomic loads into private memory.
        let mmap = unsafe { MmapOptions::new().offset(offset).len(len).map(file)? };
        let base = mmap.as_ptr();
        let actual_len = mmap.len();
        if actual_len > 0 && !(base as usize).is_multiple_of(page_size.max(8)) {
            return Err(io::Error::other(format!(
                "OS mmap returned unaligned base address {:#x} (page_size={page_size})",
                base as usize
            )));
        }
        let _guard = GuardHandle::register(base as usize, actual_len, false)?;
        Ok(Self {
            _guard,
            _mmap: mmap,
            base,
            len: actual_len,
        })
    }

    /// Returns `true` if a concurrent `ftruncate()` triggered `SIGBUS` on this mapping (`R-04`).
    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self._guard.is_poisoned()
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
        tv_sec: (timeout_ms / 1000) as _,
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
