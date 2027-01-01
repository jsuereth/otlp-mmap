package scenarios

import (
	"context"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "D1", Suite: "D", Title: "Cumulative Multi-Cycle", MultiCycle: true, Run: scenarioD1})
	register(Descriptor{ID: "D2", Suite: "D", Title: "Delta Multi-Cycle + Idle Gap + UpDownCounter", MultiCycle: true, Run: scenarioD2})
	register(Descriptor{ID: "D3", Suite: "D", Title: "LowMemory Temporality", MultiCycle: true, Run: scenarioD3})
}

// D1: Cumulative Multi-Cycle (Cycle 1: +5, Cycle 2: idle, Cycle 3: +7 => 5 -> 5 -> 12).
func scenarioD1(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	meter := mp.Meter("conformance.d1")
	ctr, err := meter.Int64Counter("d1.cumulative.counter")
	if err != nil {
		return err
	}
	attrs := metric.WithAttributes(attribute.String("env", "test"))

	// Cycle 1: +5
	ctr.Add(ctx, 5, attrs)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 2: idle (0 new recordings)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 3: +7
	ctr.Add(ctx, 7, attrs)
	return flush(ctx)
}

// D2: Delta Multi-Cycle + Idle Gap + UpDownCounter + ExpHistogram (d2.exp_hist).
func scenarioD2(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	meter := mp.Meter("conformance.d2")

	ctr, err := meter.Int64Counter("d2.delta.counter")
	if err != nil {
		return err
	}
	ud, err := meter.Int64UpDownCounter("d2.delta.updown")
	if err != nil {
		return err
	}
	expHist, err := meter.Float64Histogram("d2.exp_hist")
	if err != nil {
		return err
	}

	attrs := metric.WithAttributes(attribute.String("op", "work"))

	// Cycle 1: Counter +5, UpDownCounter +10, ExpHistogram [1.0, 1000.0]
	ctr.Add(ctx, 5, attrs)
	ud.Add(ctx, 10, attrs)
	expHist.Record(ctx, 1.0, attrs)
	expHist.Record(ctx, 1000.0, attrs)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 2: idle (no recordings)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 3: Counter +3, UpDownCounter -4, ExpHistogram [2.0]
	ctr.Add(ctx, 3, attrs)
	ud.Add(ctx, -4, attrs)
	expHist.Record(ctx, 2.0, attrs)
	return flush(ctx)
}

// D3: LowMemory Temporality across all 6 instruments:
// sync Counter & Histogram -> DELTA; sync UpDownCounter, async ObservableCounter &
// async ObservableUpDownCounter -> CUMULATIVE; async ObservableGauge -> Gauge.
func scenarioD3(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	meter := mp.Meter("conformance.d3")

	ctr, err := meter.Int64Counter("d3.lowmem.counter")
	if err != nil {
		return err
	}
	hist, err := meter.Float64Histogram("d3.lowmem.hist")
	if err != nil {
		return err
	}
	ud, err := meter.Int64UpDownCounter("d3.lowmem.updown")
	if err != nil {
		return err
	}
	obsCtr, err := meter.Int64ObservableCounter("d3.lowmem.obs_counter")
	if err != nil {
		return err
	}
	obsUd, err := meter.Int64ObservableUpDownCounter("d3.lowmem.obs_updown")
	if err != nil {
		return err
	}
	obsGauge, err := meter.Int64ObservableGauge("d3.lowmem.obs_gauge")
	if err != nil {
		return err
	}

	attrs := metric.WithAttributes(attribute.String("tier", "lowmem"))

	var cycle atomic.Int64
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		switch cycle.Load() {
		case 1:
			o.ObserveInt64(obsCtr, 100, attrs)
			o.ObserveInt64(obsUd, 50, attrs)
			o.ObserveInt64(obsGauge, 10, attrs)
		case 2:
			o.ObserveInt64(obsCtr, 130, attrs)
			o.ObserveInt64(obsUd, 35, attrs)
			o.ObserveInt64(obsGauge, 20, attrs)
		}
		return nil
	}, obsCtr, obsUd, obsGauge)
	if err != nil {
		return err
	}
	defer func() { _ = reg.Unregister() }()

	// Cycle 1
	cycle.Store(1)
	ctr.Add(ctx, 4, attrs)
	hist.Record(ctx, 25.0, attrs)
	ud.Add(ctx, 10, attrs)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 2
	cycle.Store(2)
	ctr.Add(ctx, 6, attrs)
	hist.Record(ctx, 75.0, attrs)
	ud.Add(ctx, -3, attrs)
	return flush(ctx)
}
