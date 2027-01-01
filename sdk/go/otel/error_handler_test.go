package otel

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/jsuereth/otlp-mmap/sdk/go/mmap"
)

type recordingErrorHandler struct {
	mu   sync.Mutex
	errs []error
}

func (h *recordingErrorHandler) Handle(err error) {
	h.mu.Lock()
	h.errs = append(h.errs, err)
	h.mu.Unlock()
}

func (h *recordingErrorHandler) snapshot() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]error, len(h.errs))
	copy(out, h.errs)
	return out
}

func (h *recordingErrorHandler) reset() {
	h.mu.Lock()
	h.errs = nil
	h.mu.Unlock()
}

func TestErrorHandlerHooks(t *testing.T) {
	prev := otelapi.GetErrorHandler()
	rec := &recordingErrorHandler{}
	otelapi.SetErrorHandler(rec)
	defer otelapi.SetErrorHandler(prev)

	path := filepath.Join(t.TempDir(), "error-hooks.otlp")
	cfg := mmap.DefaultConfig(mmap.PresetEdge2MiB)
	cfg.HeartbeatInterval = 0
	cfg.Overflow = mmap.DropAllOverflowConfig()
	cfg.Traces.MaxFrameSize = 256
	cfg.Traces.MPSCCapacity = 4096
	cfg.Traces.NumSPSCShards = 0

	p, err := NewProvider(path, WithConfig(cfg), WithObservableInterval(0))
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	t.Run("async callback error and panic routed to otel.Handle", func(t *testing.T) {
		rec.reset()
		m := p.MeterProvider().Meter("error-hook-test")
		g1, err := m.Int64ObservableGauge("err.gauge")
		if err != nil {
			t.Fatalf("Int64ObservableGauge: %v", err)
		}
		g2, err := m.Int64ObservableGauge("panic.gauge")
		if err != nil {
			t.Fatalf("Int64ObservableGauge: %v", err)
		}
		g3, err := m.Int64ObservableGauge("healthy.gauge")
		if err != nil {
			t.Fatalf("Int64ObservableGauge: %v", err)
		}

		sentinelErr := errors.New("boom-callback-error")
		var healthyRan bool

		reg1, err := m.RegisterCallback(func(_ context.Context, _ metric.Observer) error {
			return sentinelErr
		}, g1)
		if err != nil {
			t.Fatalf("RegisterCallback 1: %v", err)
		}
		defer func() { _ = reg1.Unregister() }()

		reg2, err := m.RegisterCallback(func(_ context.Context, _ metric.Observer) error {
			panic("boom-callback-panic")
		}, g2)
		if err != nil {
			t.Fatalf("RegisterCallback 2: %v", err)
		}
		defer func() { _ = reg2.Unregister() }()

		reg3, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
			healthyRan = true
			o.ObserveInt64(g3, 42)
			return nil
		}, g3)
		if err != nil {
			t.Fatalf("RegisterCallback 3: %v", err)
		}
		defer func() { _ = reg3.Unregister() }()

		if err := p.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if !healthyRan {
			t.Fatal("expected healthy callback to still execute after sibling error/panic")
		}

		errs := rec.snapshot()
		var sawSentinel, sawPanic bool
		for _, e := range errs {
			if errors.Is(e, sentinelErr) {
				sawSentinel = true
			}
			if strings.Contains(e.Error(), "boom-callback-panic") {
				sawPanic = true
			}
		}
		if !sawSentinel {
			t.Errorf("expected custom error handler to receive sentinel callback error; got %v", errs)
		}
		if !sawPanic {
			t.Errorf("expected custom error handler to receive recovered callback panic; got %v", errs)
		}
	})

	t.Run("oversized span write error routed to otel.Handle", func(t *testing.T) {
		rec.reset()
		tr := p.TracerProvider().Tracer("oversized-test")
		_, sp := tr.Start(context.Background(), strings.Repeat("x", 1024))
		sp.End()

		errs := rec.snapshot()
		var sawTooLarge bool
		for _, e := range errs {
			if errors.Is(e, mmap.ErrMessageTooLarge) {
				sawTooLarge = true
				break
			}
		}
		if !sawTooLarge {
			t.Errorf("expected ErrMessageTooLarge via otel.Handle; got %v", errs)
		}
	})

	t.Run("normal ring saturation does not spam otel.Handle", func(t *testing.T) {
		rec.reset()
		tr := p.TracerProvider().Tracer("ring-full-test")
		for i := 0; i < 300; i++ {
			_, sp := tr.Start(context.Background(), "small")
			sp.End()
		}
		if p.Writer().TracesDroppedFrames() == 0 {
			t.Fatal("expected traces ring to saturate and record drops")
		}
		if errs := rec.snapshot(); len(errs) != 0 {
			t.Errorf("expected zero otel.Handle calls on normal ring saturation; got %d: %v", len(errs), errs)
		}
	})

	t.Run("malformed OTEL_RESOURCE_ATTRIBUTES routed to otel.Handle", func(t *testing.T) {
		rec.reset()
		parsed := parseOtelResourceAttributes("good=1,bad_no_eq,bad.pct=%ZZ")
		if len(parsed) != 1 || string(parsed[0].Key) != "good" {
			t.Fatalf("unexpected parsed attrs: %v", parsed)
		}
		errs := rec.snapshot()
		if len(errs) != 2 {
			t.Errorf("expected 2 malformed OTEL_RESOURCE_ATTRIBUTES errors via otel.Handle; got %d: %v", len(errs), errs)
		}
	})

	t.Run("repeated hot-path write errors are rate limited", func(t *testing.T) {
		rec.reset()
		pRL, err := NewProvider(filepath.Join(t.TempDir(), "rl.otlp"), WithConfig(cfg), WithObservableInterval(0))
		if err != nil {
			t.Fatalf("NewProvider: %v", err)
		}
		defer func() { _ = pRL.Shutdown(context.Background()) }()

		tr := pRL.TracerProvider().Tracer("rl-test")
		bigName := strings.Repeat("x", 1024)
		for i := 0; i < 40; i++ {
			_, sp := tr.Start(context.Background(), bigName)
			sp.End()
		}
		errs := rec.snapshot()
		if len(errs) != int(defaultErrorLogBurst) {
			t.Errorf("expected repeated write errors to be capped at burst=%d; got %d", defaultErrorLogBurst, len(errs))
		}
	})

	t.Run("rate limiter window reports suppressed count and is zero-alloc when suppressed", func(t *testing.T) {
		rec.reset()
		rl := newErrorRateLimiter(25*time.Millisecond, 2)
		sentinel := errors.New("repeated-error")
		for i := 0; i < 10; i++ {
			rl.handle(sentinel)
		}
		if got := len(rec.snapshot()); got != 2 {
			t.Fatalf("expected 2 burst errors, got %d", got)
		}
		allocs := testing.AllocsPerRun(100, func() {
			rl.handle(sentinel)
		})
		if allocs != 0 {
			t.Fatalf("suppressed errorRateLimiter.handle allocs = %.2f, want 0", allocs)
		}
		time.Sleep(40 * time.Millisecond)
		rl.handle(sentinel)
		errs := rec.snapshot()
		if len(errs) != 3 {
			t.Fatalf("expected 3 errors after window elapsed, got %d", len(errs))
		}
		if !strings.Contains(errs[2].Error(), "suppressed ") {
			t.Errorf("expected suppressed count annotation after window; got %q", errs[2].Error())
		}
	})
}
