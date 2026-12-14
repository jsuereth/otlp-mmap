#![deny(unsafe_code)]

use crate::layout::{CONSUMER_SPIN_ITERS, DEFAULT_WAKEUP_TIMEOUT_MS, feature_flags};
use crate::shm::{ShmMapping, futex_wait_shared, futex_wake_shared};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};
use std::sync::atomic::{Ordering, fence};

/// File header offset of `wait_state: AtomicU32` (CL2, `0 = RUNNING`, `1 = SLEEPING`).
pub const WAIT_STATE_OFFSET: usize = 128;
/// File header offset of `wake_epoch: AtomicU32` (CL2).
pub const WAKE_EPOCH_OFFSET: usize = 132;
/// File header offset of `producer_waiters: AtomicU32` (CL2, Spec Section 10.3.2).
pub const PRODUCER_WAITERS_OFFSET: usize = 136;
/// File header offset of `space_epoch: AtomicU32` (CL2, Spec Section 10.3.2).
pub const SPACE_EPOCH_OFFSET: usize = 140;

pub const WAIT_RUNNING: u32 = 0;
pub const WAIT_SLEEPING: u32 = 1;

/// Derives the companion `AF_UNIX` `SOCK_DGRAM` doorbell path (`<mmap_path>.sock`).
pub fn doorbell_socket_path(mmap_path: &Path) -> PathBuf {
    let mut os = mmap_path.as_os_str().to_os_string();
    os.push(".sock");
    PathBuf::from(os)
}

/// Producer-side wakeup notifier (Spec Section 10).
pub struct ProducerWakeup {
    feature_flags: u32,
    uds_socket: Option<(UnixDatagram, PathBuf)>,
}

impl ProducerWakeup {
    pub fn new(mmap_path: &Path, flags: u32) -> Self {
        let uds_socket = if (flags & feature_flags::HAS_UDS_DOORBELL) != 0 {
            UnixDatagram::unbound().ok().and_then(|sock| {
                sock.set_nonblocking(true).ok()?;
                Some((sock, doorbell_socket_path(mmap_path)))
            })
        } else {
            None
        };
        Self {
            feature_flags: flags,
            uds_socket,
        }
    }

    /// Invokes the Dekker-fenced wakeup protocol.
    ///
    /// Callers SHOULD guard this behind the empty-transition check (`occupied <= needed`)
    /// or call once per flushed micro-batch so saturated bursts do not pay `fence(SeqCst)`.
    #[inline]
    pub fn notify(&self, header_shm: &ShmMapping) {
        fence(Ordering::SeqCst);
        let wait_state = header_shm.atomic_u32(WAIT_STATE_OFFSET);
        if wait_state.load(Ordering::Relaxed) == WAIT_SLEEPING {
            let wake_epoch = header_shm.atomic_u32(WAKE_EPOCH_OFFSET);
            wake_epoch.fetch_add(1, Ordering::Relaxed);
            if wait_state
                .compare_exchange(
                    WAIT_SLEEPING,
                    WAIT_RUNNING,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                if (self.feature_flags & feature_flags::HAS_FUTEX_WAKEUP) != 0 {
                    futex_wake_shared(wait_state, 1);
                }
                if let Some((sock, path)) = &self.uds_socket {
                    let _ = sock.send_to(&[1u8], path);
                }
            }
        }
    }

    /// Unconditionally forces a wakeup (e.g., on `DRAINING`/`CLOSED` shutdown transition).
    pub fn notify_force(&self, header_shm: &ShmMapping) {
        let wait_state = header_shm.atomic_u32(WAIT_STATE_OFFSET);
        let wake_epoch = header_shm.atomic_u32(WAKE_EPOCH_OFFSET);
        wake_epoch.fetch_add(1, Ordering::Release);
        wait_state.store(WAIT_RUNNING, Ordering::Release);
        if (self.feature_flags & feature_flags::HAS_FUTEX_WAKEUP) != 0 {
            futex_wake_shared(wait_state, i32::MAX);
        }
        if let Some((sock, path)) = &self.uds_socket {
            let _ = sock.send_to(&[1u8], path);
        }
    }

    /// Waits for ring space using Dekker-paired `producer_waiters` / `space_epoch` Linux shared
    /// `futex` when `HAS_BACKPRESSURE_WAKEUP` is set, or bounded sleep backoff otherwise (ADR-010).
    ///
    /// `has_space` MUST re-check ring capacity before sleeping to prevent lost wakeups.
    pub fn wait_for_space<F>(
        &self,
        header_shm: &ShmMapping,
        max_wait_ms: u32,
        backoff_us: u64,
        mut has_space: F,
    ) where
        F: FnMut() -> bool,
    {
        if (self.feature_flags & feature_flags::HAS_BACKPRESSURE_WAKEUP) != 0 {
            let Ok(waiters) = header_shm.try_atomic_u32(PRODUCER_WAITERS_OFFSET) else {
                std::thread::sleep(std::time::Duration::from_micros(backoff_us));
                return;
            };
            let Ok(epoch_atom) = header_shm.try_atomic_u32(SPACE_EPOCH_OFFSET) else {
                std::thread::sleep(std::time::Duration::from_micros(backoff_us));
                return;
            };
            waiters.fetch_add(1, Ordering::SeqCst);
            let epoch = epoch_atom.load(Ordering::SeqCst);
            if !has_space() {
                futex_wait_shared(epoch_atom, epoch, max_wait_ms.clamp(1, 10));
            }
            waiters.fetch_sub(1, Ordering::Release);
        } else {
            let sleep_us = backoff_us.min((max_wait_ms as u64).saturating_mul(1000).max(50));
            std::thread::sleep(std::time::Duration::from_micros(sleep_us));
        }
    }
}

/// Maximum queued doorbell datagrams drained per wakeup cycle (`R-15`).
const MAX_UDS_DRAIN_DATAGRAMS: usize = 64;

/// Owned `AF_UNIX` doorbell socket tracked by `(dev, ino)` so `Drop` only unlinks
/// the exact socket inode it created (preventing rotation-unlink races, `R-15`).
struct OwnedDoorbellSocket {
    sock: UnixDatagram,
    path: PathBuf,
    dev: u64,
    ino: u64,
}

/// Consumer-side wakeup waiter (Spec Section 10).
pub struct ConsumerWakeup {
    feature_flags: u32,
    timeout_ms: u32,
    uds_socket: Option<OwnedDoorbellSocket>,
}

impl ConsumerWakeup {
    pub fn new(mmap_path: &Path, flags: u32, timeout_ms: Option<u32>) -> Self {
        let timeout_ms = timeout_ms.unwrap_or(DEFAULT_WAKEUP_TIMEOUT_MS).max(1);
        let uds_socket = if (flags & feature_flags::HAS_UDS_DOORBELL) != 0 {
            let path = doorbell_socket_path(mmap_path);
            let safe_to_bind = match std::fs::symlink_metadata(&path) {
                Ok(meta) => {
                    if meta.file_type().is_socket() {
                        let _ = std::fs::remove_file(&path);
                        true
                    } else {
                        // Refuse to unlink symlinks, regular files, FIFOs, or directories!
                        false
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
                Err(_) => false,
            };
            if safe_to_bind {
                UnixDatagram::bind(&path).ok().and_then(|sock| {
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660));
                    sock.set_read_timeout(Some(std::time::Duration::from_millis(
                        timeout_ms as u64,
                    )))
                    .ok()?;
                    let meta = std::fs::symlink_metadata(&path).ok()?;
                    if !meta.file_type().is_socket() {
                        return None;
                    }
                    Some(OwnedDoorbellSocket {
                        sock,
                        path,
                        dev: meta.dev(),
                        ino: meta.ino(),
                    })
                })
            } else {
                None
            }
        } else {
            None
        };
        Self {
            feature_flags: flags,
            timeout_ms,
            uds_socket,
        }
    }

    /// Returns `true` if the `AF_UNIX` doorbell socket was successfully bound.
    #[inline]
    pub fn has_uds_socket(&self) -> bool {
        self.uds_socket.is_some()
    }

    /// Performs adaptive spin (`500` iters) -> Dekker `SeqCst` sleep -> shared `futex` / UDS wait.
    ///
    /// `has_data` MUST check all active lanes (`SPSC tail > head` or `MPSC frame_len != 0`).
    pub fn wait<F>(&self, header_shm: &ShmMapping, mut has_data: F)
    where
        F: FnMut() -> bool,
    {
        // 1. Adaptive spin
        for _ in 0..CONSUMER_SPIN_ITERS {
            if has_data() {
                return;
            }
            std::hint::spin_loop();
        }

        // 2. Dekker sleep transition
        let Ok(wait_state) = header_shm.try_atomic_u32(WAIT_STATE_OFFSET) else {
            return;
        };
        wait_state.store(WAIT_SLEEPING, Ordering::SeqCst);
        if has_data() {
            wait_state.store(WAIT_RUNNING, Ordering::Relaxed);
            return;
        }

        // 3. Kernel sleep
        if (self.feature_flags & feature_flags::HAS_FUTEX_WAKEUP) != 0 {
            futex_wait_shared(wait_state, WAIT_SLEEPING, self.timeout_ms);
        } else if let Some(doorbell) = &self.uds_socket {
            let mut buf = [0u8; 64];
            if doorbell.sock.recv(&mut buf).is_ok() {
                // Drain queued datagrams in a bounded non-blocking loop so 1-byte floods
                // cannot trigger repeated empty wakeups (`R-15`).
                if doorbell.sock.set_nonblocking(true).is_ok() {
                    for _ in 0..MAX_UDS_DRAIN_DATAGRAMS {
                        match doorbell.sock.recv(&mut buf) {
                            Ok(_) => continue,
                            Err(_) => break,
                        }
                    }
                    let _ = doorbell.sock.set_nonblocking(false);
                    let _ = doorbell
                        .sock
                        .set_read_timeout(Some(std::time::Duration::from_millis(
                            self.timeout_ms as u64,
                        )));
                }
            }
        } else {
            std::thread::sleep(std::time::Duration::from_millis(
                self.timeout_ms.min(5) as u64
            ));
        }

        // 4. Resume
        wait_state.store(WAIT_RUNNING, Ordering::Relaxed);
    }

    /// Wakes any producers blocked on `space_epoch` after advancing ring `head` (Spec Section 10.3.2).
    ///
    /// Zero steady-state overhead when `HAS_BACKPRESSURE_WAKEUP` is unset or `producer_waiters == 0`.
    #[inline]
    pub fn notify_space_available(&self, header_shm: &ShmMapping) {
        if (self.feature_flags & feature_flags::HAS_BACKPRESSURE_WAKEUP) == 0 {
            return;
        }
        fence(Ordering::SeqCst);
        let Ok(waiters) = header_shm.try_atomic_u32(PRODUCER_WAITERS_OFFSET) else {
            return;
        };
        if waiters.load(Ordering::Relaxed) > 0
            && let Ok(epoch_atom) = header_shm.try_atomic_u32(SPACE_EPOCH_OFFSET)
        {
            epoch_atom.fetch_add(1, Ordering::Release);
            futex_wake_shared(epoch_atom, i32::MAX);
        }
    }
}

impl Drop for ConsumerWakeup {
    fn drop(&mut self) {
        if let Some(doorbell) = &self.uds_socket
            && let Ok(meta) = std::fs::symlink_metadata(&doorbell.path)
            && meta.file_type().is_socket()
            && meta.dev() == doorbell.dev
            && meta.ino() == doorbell.ino
        {
            let _ = std::fs::remove_file(&doorbell.path);
        }
    }
}
