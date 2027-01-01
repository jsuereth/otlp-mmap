package otel

import (
	"fmt"
	"sync/atomic"
	"time"

	otelapi "go.opentelemetry.io/otel"
)

const (
	// defaultErrorLogInterval is the minimum interval between sustained throttled
	// hot-path error reports routed to go.opentelemetry.io/otel.Handle.
	defaultErrorLogInterval = 5 * time.Second

	// defaultErrorLogBurst is the initial burst of hot-path error reports permitted
	// before sustained interval throttling engages.
	defaultErrorLogBurst = 5
)

// errorRateLimiter is a lock-free burst+interval rate limiter modeled on
// upstream OpenTelemetry's ThrottlingLogger. Suppressed calls perform zero
// heap allocations and never invoke fmt.Errorf or otel.Handle.
type errorRateLimiter struct {
	start      time.Time
	intervalNs int64
	burst      int64
	burstUsed  atomic.Int64
	lastEmitNs atomic.Int64
	suppressed atomic.Int64
}

func newErrorRateLimiter(interval time.Duration, burst int64) *errorRateLimiter {
	if interval <= 0 {
		interval = defaultErrorLogInterval
	}
	if burst < 1 {
		burst = defaultErrorLogBurst
	}
	return &errorRateLimiter{
		start:      time.Now(),
		intervalNs: int64(interval),
		burst:      burst,
	}
}

func newDefaultErrorRateLimiter() *errorRateLimiter {
	return newErrorRateLimiter(defaultErrorLogInterval, defaultErrorLogBurst)
}

// allow reports whether an error may be emitted now and how many prior similar
// errors were suppressed since the previous emission. Zero heap allocations.
func (r *errorRateLimiter) allow() (bool, int64) {
	nowNs := int64(time.Since(r.start))
	for {
		used := r.burstUsed.Load()
		if used >= r.burst {
			break
		}
		if r.burstUsed.CompareAndSwap(used, used+1) {
			r.lastEmitNs.Store(nowNs)
			return true, 0
		}
	}
	prev := r.lastEmitNs.Load()
	if nowNs-prev >= r.intervalNs && r.lastEmitNs.CompareAndSwap(prev, nowNs) {
		return true, r.suppressed.Swap(0)
	}
	r.suppressed.Add(1)
	return false, 0
}

// handle routes err through otel.Handle subject to burst+interval rate limiting.
// When suppressed, performs zero heap allocations.
func (r *errorRateLimiter) handle(err error) {
	if err == nil {
		return
	}
	ok, suppressed := r.allow()
	if !ok {
		return
	}
	if suppressed > 0 {
		otelapi.Handle(fmt.Errorf("%w (suppressed %d similar errors)", err, suppressed))
		return
	}
	otelapi.Handle(err)
}
