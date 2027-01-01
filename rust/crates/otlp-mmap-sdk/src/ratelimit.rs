//! Lock-free monotonic burst+interval rate limiter for hot-path SDK diagnostics.
//!
//! Modeled on upstream OpenTelemetry's `ThrottlingLogger`: permits an initial burst of
//! [`DEFAULT_ERROR_LOG_BURST`] diagnostics so distinct simultaneous failures surface
//! immediately, then throttles sustained hot-path errors to at most one emission per
//! [`DEFAULT_ERROR_LOG_INTERVAL`] with zero heap allocations on suppressed calls.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Default minimum interval between sustained throttled hot-path diagnostics (5 seconds).
pub(crate) const DEFAULT_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(5);

/// Default initial burst of hot-path diagnostics before sustained throttling engages.
pub(crate) const DEFAULT_ERROR_LOG_BURST: u64 = 5;

pub(crate) struct ErrorRateLimiter {
    start: Instant,
    interval_ns: u64,
    burst: u64,
    burst_used: AtomicU64,
    last_emit_ns: AtomicU64,
    suppressed: AtomicU64,
}

impl ErrorRateLimiter {
    pub(crate) fn new(interval: Duration, burst: u64) -> Self {
        let interval_ns = interval.as_nanos().clamp(1, u64::MAX as u128) as u64;
        Self {
            start: Instant::now(),
            interval_ns,
            burst: burst.max(1),
            burst_used: AtomicU64::new(0),
            last_emit_ns: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    pub(crate) fn with_defaults() -> Self {
        Self::new(DEFAULT_ERROR_LOG_INTERVAL, DEFAULT_ERROR_LOG_BURST)
    }

    /// Returns `Some(suppressed_count)` when emitting a diagnostic is permitted, or
    /// `None` when rate-limited (zero heap allocations).
    #[inline]
    pub(crate) fn try_acquire(&self) -> Option<u64> {
        let now_ns = self.start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        loop {
            let used = self.burst_used.load(Ordering::Relaxed);
            if used >= self.burst {
                break;
            }
            if self
                .burst_used
                .compare_exchange_weak(used, used + 1, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                self.last_emit_ns.store(now_ns, Ordering::Relaxed);
                return Some(0);
            }
        }
        let prev = self.last_emit_ns.load(Ordering::Relaxed);
        if now_ns.saturating_sub(prev) >= self.interval_ns
            && self
                .last_emit_ns
                .compare_exchange(prev, now_ns, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            return Some(self.suppressed.swap(0, Ordering::Relaxed));
        }
        self.suppressed.fetch_add(1, Ordering::Relaxed);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn burst_suppresses_and_recovers_after_window() {
        let rl = ErrorRateLimiter::new(Duration::from_millis(25), 2);
        assert_eq!(rl.try_acquire(), Some(0));
        assert_eq!(rl.try_acquire(), Some(0));
        for _ in 0..8 {
            assert_eq!(rl.try_acquire(), None);
        }
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(rl.try_acquire(), Some(8));
        assert_eq!(rl.try_acquire(), None);
    }
}
