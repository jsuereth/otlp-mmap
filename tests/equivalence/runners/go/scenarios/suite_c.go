package scenarios

import (
	"context"
	"math"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "C1", Suite: "C", Title: "Sync Counter (Int64 & Float64)", Run: scenarioC1})
	register(Descriptor{ID: "C2", Suite: "C", Title: "Sync UpDownCounter (Int64 & Float64)", Run: scenarioC2})
	register(Descriptor{ID: "C3", Suite: "C", Title: "Sync Gauge (Int64 & Float64)", Run: scenarioC3})
	register(Descriptor{ID: "C4", Suite: "C", Title: "Sync Histogram (ExplicitBucketHistogram)", Run: scenarioC4})
	register(Descriptor{ID: "C5", Suite: "C", Title: "Base2ExponentialBucketHistogram", Run: scenarioC5})
	register(Descriptor{ID: "C6", Suite: "C", Title: "Async ObservableCounter & ObservableUpDownCounter", MultiCycle: true, Run: scenarioC6})
	register(Descriptor{ID: "C7", Suite: "C", Title: "Async ObservableGauge", MultiCycle: true, Run: scenarioC7})
	register(Descriptor{ID: "C8", Suite: "C", Title: "Metric Attributes Edge Cases", Run: scenarioC8})
}

// C1: Sync Counter (Int64 & Float64) across multiple attribute sets + NaN ignored.
func scenarioC1(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c1")

	ic, err := meter.Int64Counter("c1.int.counter", metric.WithDescription("int counter"), metric.WithUnit("1"))
	if err != nil {
		return err
	}
	ic.Add(ctx, 5, metric.WithAttributes(attribute.String("method", "GET")))
	ic.Add(ctx, 7, metric.WithAttributes(attribute.String("method", "GET")))
	ic.Add(ctx, 3, metric.WithAttributes(attribute.String("method", "POST")))

	fc, err := meter.Float64Counter("c1.float.counter", metric.WithDescription("float counter"), metric.WithUnit("s"))
	if err != nil {
		return err
	}
	fc.Add(ctx, 1.5, metric.WithAttributes(attribute.String("method", "GET")))
	fc.Add(ctx, math.NaN(), metric.WithAttributes(attribute.String("method", "GET")))
	fc.Add(ctx, 2.25, metric.WithAttributes(attribute.String("method", "GET")))
	fc.Add(ctx, 0.5, metric.WithAttributes(attribute.String("method", "POST")))
	return nil
}

// C2: Sync UpDownCounter (Int64 & Float64) with positive & negative deltas + NaN ignored.
func scenarioC2(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c2")

	iud, err := meter.Int64UpDownCounter("c2.int.updown")
	if err != nil {
		return err
	}
	iud.Add(ctx, 10, metric.WithAttributes(attribute.String("pool", "db")))
	iud.Add(ctx, -4, metric.WithAttributes(attribute.String("pool", "db")))
	iud.Add(ctx, -9, metric.WithAttributes(attribute.String("pool", "db"))) // net -3

	fud, err := meter.Float64UpDownCounter("c2.float.updown")
	if err != nil {
		return err
	}
	fud.Add(ctx, 10.5, metric.WithAttributes(attribute.String("pool", "cache")))
	fud.Add(ctx, math.NaN(), metric.WithAttributes(attribute.String("pool", "cache")))
	fud.Add(ctx, -4.0, metric.WithAttributes(attribute.String("pool", "cache")))
	fud.Add(ctx, -9.25, metric.WithAttributes(attribute.String("pool", "cache"))) // net -2.75
	return nil
}

// C3: Sync Gauge (Int64 & Float64) updated repeatedly within one collection window + NaN ignored.
func scenarioC3(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c3")

	ig, err := meter.Int64Gauge("c3.int.gauge")
	if err != nil {
		return err
	}
	ig.Record(ctx, 42, metric.WithAttributes(attribute.String("sensor", "temp")))
	ig.Record(ctx, 99, metric.WithAttributes(attribute.String("sensor", "temp")))
	ig.Record(ctx, 17, metric.WithAttributes(attribute.String("sensor", "temp")))

	fg, err := meter.Float64Gauge("c3.float.gauge")
	if err != nil {
		return err
	}
	fg.Record(ctx, 42.5, metric.WithAttributes(attribute.String("sensor", "load")))
	fg.Record(ctx, 99.0, metric.WithAttributes(attribute.String("sensor", "load")))
	fg.Record(ctx, math.NaN(), metric.WithAttributes(attribute.String("sensor", "load")))
	fg.Record(ctx, 17.25, metric.WithAttributes(attribute.String("sensor", "load")))
	return nil
}

// C4: Sync Histogram (ExplicitBucketHistogram): default boundaries, advisory boundaries,
// exact upper-inclusive boundary values, NaN/+Inf/-Inf ignored, and negative values omitting sum.
func scenarioC4(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c4")

	ih, err := meter.Int64Histogram("c4.int.hist.default")
	if err != nil {
		return err
	}
	for _, v := range []int64{0, 5, 10, 50, 100, 10000, 10001} {
		ih.Record(ctx, v, metric.WithAttributes(attribute.String("kind", "default")))
	}

	fh, err := meter.Float64Histogram("c4.float.hist.advisory",
		metric.WithExplicitBucketBoundaries(10, 50, 100),
	)
	if err != nil {
		return err
	}
	for _, v := range []float64{0, 5, 10, 50, 100, 10000, 10001, math.NaN(), math.Inf(1), math.Inf(-1)} {
		fh.Record(ctx, v, metric.WithAttributes(attribute.String("kind", "positive")))
	}

	fhNeg, err := meter.Float64Histogram("c4.float.hist.negative",
		metric.WithExplicitBucketBoundaries(10, 50, 100),
	)
	if err != nil {
		return err
	}
	fhNeg.Record(ctx, -5.0, metric.WithAttributes(attribute.String("kind", "negative")))
	fhNeg.Record(ctx, 10.0, metric.WithAttributes(attribute.String("kind", "negative")))
	return nil
}

// C5: Base2ExponentialBucketHistogram via view matching "exp.latency*".
func scenarioC5(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c5")

	expPos, err := meter.Float64Histogram("exp.latency")
	if err != nil {
		return err
	}
	for _, v := range []float64{0.0, 0.005, 1.0, 2.0, 4.0, 100.0, 100000.0, math.NaN(), math.Inf(1), math.Inf(-1)} {
		expPos.Record(ctx, v, metric.WithAttributes(attribute.String("series", "pos")))
	}

	expNeg, err := meter.Float64Histogram("exp.latency.negative")
	if err != nil {
		return err
	}
	for _, v := range []float64{-2.0, -8.0, 4.0} {
		expNeg.Record(ctx, v, metric.WithAttributes(attribute.String("series", "neg")))
	}
	return nil
}

// C6: Async ObservableCounter & ObservableUpDownCounter with static {src: "proc"} and
// disappearing/reappearing {src: "ephemeral"} series across 3 cycles.
func scenarioC6(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	meter := mp.Meter("conformance.c6")

	obsCounter, err := meter.Int64ObservableCounter("c6.async.counter")
	if err != nil {
		return err
	}
	obsUpDown, err := meter.Int64ObservableUpDownCounter("c6.async.updown")
	if err != nil {
		return err
	}

	var cycle atomic.Int64
	procAttrs := metric.WithAttributes(attribute.String("src", "proc"))
	ephAttrs := metric.WithAttributes(attribute.String("src", "ephemeral"))

	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		switch cycle.Load() {
		case 1:
			o.ObserveInt64(obsCounter, 100, procAttrs)
			o.ObserveInt64(obsUpDown, 50, procAttrs)
			o.ObserveInt64(obsCounter, 10, ephAttrs)
			o.ObserveInt64(obsUpDown, 5, ephAttrs)
		case 2:
			o.ObserveInt64(obsCounter, 130, procAttrs)
			o.ObserveInt64(obsUpDown, 35, procAttrs)
			// ephemeral intentionally omitted in Cycle 2
		case 3:
			o.ObserveInt64(obsCounter, 130, procAttrs)
			o.ObserveInt64(obsUpDown, 45, procAttrs)
			o.ObserveInt64(obsCounter, 25, ephAttrs)
			o.ObserveInt64(obsUpDown, 2, ephAttrs)
		}
		return nil
	}, obsCounter, obsUpDown)
	if err != nil {
		return err
	}
	defer func() { _ = reg.Unregister() }()

	// Cycle 1: proc=(100, 50), ephemeral=(10, 5)
	cycle.Store(1)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 2: proc=(130, 35), ephemeral omitted
	cycle.Store(2)
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 3: proc=(130, 45), ephemeral=(25, 2) reappears
	cycle.Store(3)
	return flush(ctx)
}

// C7: Async ObservableGauge with dynamic series across 2 cycles.
func scenarioC7(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	meter := mp.Meter("conformance.c7")

	obsGauge, err := meter.Int64ObservableGauge("c7.async.gauge")
	if err != nil {
		return err
	}

	var cycle atomic.Int64
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		switch cycle.Load() {
		case 1:
			o.ObserveInt64(obsGauge, 10, metric.WithAttributes(attribute.String("host", "a")))
			o.ObserveInt64(obsGauge, 20, metric.WithAttributes(attribute.String("host", "b")))
		case 2:
			o.ObserveInt64(obsGauge, 15, metric.WithAttributes(attribute.String("host", "a")))
			o.ObserveInt64(obsGauge, 30, metric.WithAttributes(attribute.String("host", "c")))
		}
		return nil
	}, obsGauge)
	if err != nil {
		return err
	}
	defer func() { _ = reg.Unregister() }()

	cycle.Store(1)
	if err := flush(ctx); err != nil {
		return err
	}

	cycle.Store(2)
	return flush(ctx)
}

// C8: Metric Attributes Edge Cases (empty set {}, duplicate keys k=1,k=2 -> k=2, slice attributes).
func scenarioC8(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.c8")

	ctr, err := meter.Int64Counter("c8.attrs.counter")
	if err != nil {
		return err
	}
	// Empty attribute set {}
	ctr.Add(ctx, 1)
	// Duplicate keys in one recording: last wins (k="second")
	ctr.Add(ctx, 2, metric.WithAttributes(
		attribute.String("k", "first"),
		attribute.String("k", "second"),
	))
	// Confirm deduplication merges with canonical k="second"
	ctr.Add(ctx, 3, metric.WithAttributes(attribute.String("k", "second")))
	// Slice attributes
	ctr.Add(ctx, 4, metric.WithAttributes(
		attribute.StringSlice("tags", []string{"a", "b"}),
		attribute.Int64Slice("nums", []int64{1, 2, 3}),
	))
	return nil
}
