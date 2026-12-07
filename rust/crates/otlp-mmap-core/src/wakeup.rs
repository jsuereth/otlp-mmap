#![deny(unsafe_code)]

use crate::layout::{CONSUMER_SPIN_ITERS, DEFAULT_WAKEUP_TIMEOUT_MS, feature_flags};
use crate::shm::{ShmMapping, futex_wait_shared, futex_wake_shared};
use std::os::unix::net::UnixDatagram;
use std::path::{Path, PathBuf};
use std::sync::atomic::{Ordering, fence};

/// File header offset of `wait_state: AtomicU32` (CL2, `0 = RUNNING`, `1 = SLEEPING`).
pub const WAIT_STATE_OFFSET: usize = 128;
/// File header offset of `wake_epoch: AtomicU32` (CL2).
pub const WAKE_EPOCH_OFFSET: usize = 132;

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
}

/// Consumer-side wakeup waiter (Spec Section 10).
pub struct ConsumerWakeup {
    feature_flags: u32,
    timeout_ms: u32,
    uds_socket: Option<(UnixDatagram, PathBuf)>,
}

impl ConsumerWakeup {
    pub fn new(mmap_path: &Path, flags: u32, timeout_ms: Option<u32>) -> Self {
        let timeout_ms = timeout_ms.unwrap_or(DEFAULT_WAKEUP_TIMEOUT_MS).max(1);
        let uds_socket = if (flags & feature_flags::HAS_UDS_DOORBELL) != 0 {
            let path = doorbell_socket_path(mmap_path);
            let _ = std::fs::remove_file(&path);
            UnixDatagram::bind(&path).ok().and_then(|sock| {
                sock.set_read_timeout(Some(std::time::Duration::from_millis(timeout_ms as u64)))
                    .ok()?;
                Some((sock, path))
            })
        } else {
            None
        };
        Self {
            feature_flags: flags,
            timeout_ms,
            uds_socket,
        }
    }

    /// Performs adaptive spin (`500` iters) -> Dekker `SeqCst` sleep -> shared `futex` / UDS wait.
    ///
    /// `has_data` MUST check all active lanes (`SPSC tail != head` or `MPSC frame_len != 0`).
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
        let wait_state = header_shm.atomic_u32(WAIT_STATE_OFFSET);
        wait_state.store(WAIT_SLEEPING, Ordering::SeqCst);
        if has_data() {
            wait_state.store(WAIT_RUNNING, Ordering::Relaxed);
            return;
        }

        // 3. Kernel sleep
        if (self.feature_flags & feature_flags::HAS_FUTEX_WAKEUP) != 0 {
            futex_wait_shared(wait_state, WAIT_SLEEPING, self.timeout_ms);
        } else if let Some((sock, _)) = &self.uds_socket {
            let mut buf = [0u8; 64];
            let _ = sock.recv(&mut buf);
        } else {
            std::thread::sleep(std::time::Duration::from_millis(
                self.timeout_ms.min(5) as u64
            ));
        }

        // 4. Resume
        wait_state.store(WAIT_RUNNING, Ordering::Relaxed);
    }
}

impl Drop for ConsumerWakeup {
    fn drop(&mut self) {
        if let Some((_, path)) = &self.uds_socket {
            let _ = std::fs::remove_file(path);
        }
    }
}
