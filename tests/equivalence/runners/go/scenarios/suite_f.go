package scenarios

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "F1_trace_based", Suite: "F", Title: "ExemplarFilter Mode (trace_based)", Run: scenarioF1})
	register(Descriptor{ID: "F1_always_off", Suite: "F", Title: "ExemplarFilter Mode (always_off)", Run: scenarioF1})
	register(Descriptor{ID: "F1_always_on", Suite: "F", Title: "ExemplarFilter Mode (always_on)", Run: scenarioF1})
	register(Descriptor{ID: "F2", Suite: "F", Title: "Exemplar filtered_attributes Population", Run: scenarioF2})
	register(Descriptor{ID: "F3", Suite: "F", Title: "Reservoir Sizing per Aggregation", Run: scenarioF3})
	register(Descriptor{ID: "F4", Suite: "F", Title: "Unconditional Exemplar Reset on Export", MultiCycle: true, Run: scenarioF4})
}

// F1: ExemplarFilter modes (trace_based, always_off, always_on) across sampled, unsampled, and no-span contexts.
func scenarioF1(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.f1")
	meter := mp.Meter("conformance.f1")

	ctr, err := meter.Int64Counter("f1.exemplar.counter")
	if err != nil {
		return err
	}

	// 1. Active sampled span context
	sampledCtx, span := tracer.Start(ctx, "f1.sampled.span")
	ctr.Add(sampledCtx, 10, metric.WithAttributes(attribute.String("ctx", "sampled")))
	span.End()

	// 2. Active unsampled valid SpanContext
	unsampledSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0xF1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		SpanID:     trace.SpanID{0xF1, 1, 2, 3, 4, 5, 6, 7},
		TraceFlags: 0, // NOT sampled
	})
	unsampledCtx := trace.ContextWithSpanContext(ctx, unsampledSC)
	ctr.Add(unsampledCtx, 20, metric.WithAttributes(attribute.String("ctx", "unsampled")))

	// 3. No span context
	ctr.Add(context.Background(), 30, metric.WithAttributes(attribute.String("ctx", "none")))
	return nil
}

// F2: filtered_attributes Population (view retains http.method; drops request.id & user.tier into filtered_attributes).
func scenarioF2(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.f2")
	meter := mp.Meter("conformance.f2")

	reqs, err := meter.Int64Counter("f2.http.requests")
	if err != nil {
		return err
	}

	spanCtx, span := tracer.Start(ctx, "f2.req.span")
	reqs.Add(spanCtx, 1, metric.WithAttributes(
		attribute.String("http.method", "POST"),
		attribute.String("request.id", "req-042"),
		attribute.String("user.tier", "enterprise"),
	))
	span.End()
	return nil
}

// F3: Reservoir Sizing per Aggregation (30 sampled observations for Counter, Gauge, ExplicitHistogram [4 buckets], ExpHistogram).
func scenarioF3(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.f3")
	meter := mp.Meter("conformance.f3")

	ctr, err := meter.Int64Counter("f3.counter")
	if err != nil {
		return err
	}
	gauge, err := meter.Float64Gauge("f3.gauge")
	if err != nil {
		return err
	}
	explicitHist, err := meter.Float64Histogram("f3.explicit_hist",
		metric.WithExplicitBucketBoundaries(10, 50, 100),
	)
	if err != nil {
		return err
	}
	expHist, err := meter.Float64Histogram("f3.exp_hist")
	if err != nil {
		return err
	}

	bucketSamples := []float64{5.0, 25.0, 75.0, 150.0}

	spanCtx, span := tracer.Start(ctx, "f3.reservoir.span")
	for i := 0; i < 30; i++ {
		ctr.Add(spanCtx, int64(i+1))
		gauge.Record(spanCtx, float64(i+1))
		explicitHist.Record(spanCtx, bucketSamples[i%len(bucketSamples)])
		expHist.Record(spanCtx, float64(i+1)*1.5)
	}
	span.End()
	return nil
}

// F4: Unconditional Exemplar Reset on Export in Cumulative mode.
func scenarioF4(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush FlushFunc) error {
	tracer := tp.Tracer("conformance.f4")
	meter := mp.Meter("conformance.f4")

	ctr, err := meter.Int64Counter("f4.counter")
	if err != nil {
		return err
	}

	// Cycle 1: 5 sampled observations
	spanCtx, span := tracer.Start(ctx, "f4.cycle1.span")
	for i := 0; i < 5; i++ {
		ctr.Add(spanCtx, 1, metric.WithAttributes(attribute.String("op", "read")))
	}
	span.End()
	if err := flush(ctx); err != nil {
		return err
	}

	// Cycle 2: 0 observations -> unchanged cumulative sum (5) with 0 exemplars
	return flush(ctx)
}
