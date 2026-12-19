package scenarios

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "H1_disabled", Suite: "H", Title: "Config disabled: true exports zero telemetry", Run: scenarioH1})
	register(Descriptor{ID: "H1_otap", Suite: "H", Title: "OTAP/gRPC Transport Parity", Run: scenarioH1})
	register(Descriptor{ID: "H2", Suite: "H", Title: "Named Policies & Multi-File Rules", Run: scenarioH2})
}

// H1: Core multi-signal workload (Traces + Metrics + Logs) used for disabled:true and OTAP/gRPC parity.
func scenarioH1(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.h1")
	meter := mp.Meter("conformance.h1")
	logger := lp.Logger("conformance.h1")

	rootCtx, root := tracer.Start(ctx, "h1.root",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("transport", "parity")),
	)
	childCtx, child := tracer.Start(rootCtx, "h1.child",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.Int("attempt", 1)),
	)
	child.SetStatus(codes.Ok, "")
	child.End()

	ctr, err := meter.Int64Counter("h1.requests")
	if err != nil {
		return err
	}
	ctr.Add(rootCtx, 4, metric.WithAttributes(attribute.String("route", "/parity")))

	gauge, err := meter.Float64Gauge("h1.temperature")
	if err != nil {
		return err
	}
	gauge.Record(rootCtx, 21.5, metric.WithAttributes(attribute.String("zone", "a")))

	hist, err := meter.Float64Histogram("h1.latency", metric.WithExplicitBucketBoundaries(10, 50, 100))
	if err != nil {
		return err
	}
	hist.Record(rootCtx, 15.0)
	hist.Record(rootCtx, 75.0)

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetSeverityText("INFO")
	rec.SetEventName("h1.parity.log")
	rec.SetBody(attribute.StringValue("otap parity log"))
	rec.AddAttributes(attribute.String("component", "h1"))
	logger.Emit(childCtx, rec)

	root.End()
	return nil
}

// H2: Named Policies & Multi-File workload (run per file in --mmap-dir: audit-app.otlp and app.otlp).
func scenarioH2(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.h2")
	meter := mp.Meter("conformance.h2")
	logger := lp.Logger("conformance.h2")

	spanCtx, span := tracer.Start(ctx, "h2.policy.span",
		trace.WithAttributes(attribute.String("policy.test", "multifile")),
	)

	ctr, err := meter.Int64Counter("h2.policy.counter")
	if err != nil {
		return err
	}
	ctr.Add(spanCtx, 3, metric.WithAttributes(attribute.String("kind", "multifile")))

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetEventName("h2.policy.log")
	rec.SetBody(attribute.StringValue("multifile policy log"))
	logger.Emit(spanCtx, rec)

	span.End()
	return nil
}
