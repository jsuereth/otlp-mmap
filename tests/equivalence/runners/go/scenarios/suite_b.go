package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "B1", Suite: "B", Title: "Hierarchy, Kinds, TraceState & Remote Parent", Run: scenarioB1})
	register(Descriptor{ID: "B2", Suite: "B", Title: "Span Lifecycle Mutations", Run: scenarioB2})
	register(Descriptor{ID: "B3", Suite: "B", Title: "SetStatus Precedence & Description Rules", Run: scenarioB3})
	register(Descriptor{ID: "B4", Suite: "B", Title: "Post-End() Immutability", Run: scenarioB4})
	register(Descriptor{ID: "B5", Suite: "B", Title: "Span Limits & dropped_*_count", Run: scenarioB5})
	register(Descriptor{ID: "B6_shared_sdk", Suite: "B", Title: "Sampling Boundary (shared_sdk_config)", Run: scenarioB6})
	register(Descriptor{ID: "B6_post_sample_off", Suite: "B", Title: "Sampling Boundary (post_sample always_off)", Run: scenarioB6})
	register(Descriptor{ID: "B6_post_sample_on", Suite: "B", Title: "Sampling Boundary (post_sample always_on)", Run: scenarioB6})
	register(Descriptor{ID: "B7", Suite: "B", Title: "Batch Processor & Shutdown Drain", Run: scenarioB7})
}

// B1: Hierarchy, all 5 SpanKinds, TraceState, and remote parent SpanContext.
func scenarioB1(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b1")

	ts, err := trace.ParseTraceState("vendor1=a,vendor2=b")
	if err != nil {
		return err
	}
	remoteParent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
		Remote:     true,
	})
	parentCtx := trace.ContextWithRemoteSpanContext(ctx, remoteParent)

	rootCtx, rootSpan := tracer.Start(parentCtx, "b1.server", trace.WithSpanKind(trace.SpanKindServer))

	children := []struct {
		name string
		kind trace.SpanKind
	}{
		{name: "b1.internal", kind: trace.SpanKindInternal},
		{name: "b1.client", kind: trace.SpanKindClient},
		{name: "b1.producer", kind: trace.SpanKindProducer},
		{name: "b1.consumer", kind: trace.SpanKindConsumer},
	}
	for _, ch := range children {
		_, childSpan := tracer.Start(rootCtx, ch.name, trace.WithSpanKind(ch.kind))
		childSpan.End()
	}

	rootSpan.End()
	return nil
}

// B2: Span Lifecycle Mutations (SetName, SetAttributes overwrite, AddEvent, RecordError, AddLink).
func scenarioB2(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b2")

	linkTS, err := trace.ParseTraceState("linkvendor=lv1")
	if err != nil {
		return err
	}
	linkSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f},
		SpanID:     trace.SpanID{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28},
		TraceFlags: trace.FlagsSampled,
		TraceState: linkTS,
		Remote:     true,
	})

	_, span := tracer.Start(ctx, "b2.initial.name",
		trace.WithTimestamp(time.Unix(0, 1_700_000_000_000_000_000)),
		trace.WithAttributes(
			attribute.String("attr.overwrite", "initial"),
			attribute.String("attr.keep", "kept"),
		),
	)
	span.SetName("b2.final.name")
	span.SetAttributes(
		attribute.String("attr.overwrite", "updated"),
		attribute.Int64("attr.added", 7),
	)
	span.AddEvent("b2.custom.event",
		trace.WithTimestamp(time.Unix(0, 1_700_000_000_100_000_000)),
		trace.WithAttributes(
			attribute.String("ev.key", "ev.val"),
			attribute.Int64("ev.seq", 1),
		),
	)
	span.RecordError(errors.New("disk full"),
		trace.WithTimestamp(time.Unix(0, 1_700_000_000_200_000_000)),
	)
	span.AddLink(trace.Link{
		SpanContext: linkSC,
		Attributes: []attribute.KeyValue{
			attribute.String("link.kind", "follow-up"),
		},
	})
	span.End(trace.WithTimestamp(time.Unix(0, 1_700_000_000_500_000_000)))
	return nil
}

// B3: SetStatus Precedence (Ok > Error > Unset) & Description Rules.
func scenarioB3(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b3")

	// (a) Unset("ignored") -> stays Unset, ""
	_, s1 := tracer.Start(ctx, "b3.unset_only")
	s1.SetStatus(codes.Unset, "ignored")
	s1.End()

	// (b)-(d) Error("db timeout") -> Error("retry failed") -> Unset("nope") -> stays Error, "retry failed"
	_, s2 := tracer.Start(ctx, "b3.error_stays")
	s2.SetStatus(codes.Error, "db timeout")
	s2.SetStatus(codes.Error, "retry failed")
	s2.SetStatus(codes.Unset, "nope")
	s2.End()

	// Full (a)-(f) sequence: Unset -> Error -> Error -> Unset -> Ok("ignored msg") -> Error("too late")
	_, s3 := tracer.Start(ctx, "b3.ok_precedence")
	s3.SetStatus(codes.Unset, "ignored")
	s3.SetStatus(codes.Error, "db timeout")
	s3.SetStatus(codes.Error, "retry failed")
	s3.SetStatus(codes.Unset, "nope")
	s3.SetStatus(codes.Ok, "ignored msg")
	s3.SetStatus(codes.Error, "too late")
	s3.End()
	return nil
}

// B4: Post-End() Immutability.
func scenarioB4(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b4")

	linkSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x44, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		SpanID:     trace.SpanID{0x44, 1, 2, 3, 4, 5, 6, 7},
		TraceFlags: trace.FlagsSampled,
	})

	_, span := tracer.Start(ctx, "b4.immutable",
		trace.WithAttributes(attribute.String("state", "before-end")),
	)
	span.End()

	// All post-End() calls MUST be strict no-ops.
	span.SetName("b4.mutated.after.end")
	span.SetAttributes(
		attribute.String("state", "after-end"),
		attribute.String("late.attr", "forbidden"),
	)
	span.AddEvent("b4.late.event")
	span.AddLink(trace.Link{SpanContext: linkSC})
	span.SetStatus(codes.Error, "late error")
	span.End()
	return nil
}

// B5: Span Limits & dropped_*_count.
// Configured limits: attribute_value_length_limit=8, attribute_count_limit=3,
// event_count_limit=2, link_count_limit=2, event_attribute_count_limit=2, link_attribute_count_limit=2.
func scenarioB5(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b5")

	makeLink := func(idx byte) trace.Link {
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    trace.TraceID{0xB5, idx, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14},
			SpanID:     trace.SpanID{0xB5, idx, 1, 2, 3, 4, 5, 6},
			TraceFlags: trace.FlagsSampled,
		})
		return trace.Link{
			SpanContext: sc,
			Attributes: []attribute.KeyValue{
				attribute.String("la1", "0123456789ABCDEF"),
				attribute.Int("la2", int(idx)),
				attribute.String("la3.drop", "drop-me-3"),
				attribute.String("la4.drop", "drop-me-4"),
			},
		}
	}

	_, span := tracer.Start(ctx, "b5.limits.span",
		trace.WithAttributes(
			attribute.String("a1.long", "0123456789ABCDEF"),
			attribute.StringSlice("a2.arr", []string{"abcdefghijkl", "short"}),
			attribute.Int("a3.keep", 3),
			attribute.String("a4.drop", "dropped-4"),
			attribute.String("a5.drop", "dropped-5"),
			attribute.String("a6.drop", "dropped-6"),
		),
		trace.WithLinks(
			makeLink(1),
			makeLink(2),
			makeLink(3),
			makeLink(4),
		),
	)

	for i := 1; i <= 4; i++ {
		span.AddEvent(fmt.Sprintf("b5.ev.%d", i),
			trace.WithTimestamp(time.Unix(0, 1_700_000_000_000_000_000+int64(i)*1_000_000)),
			trace.WithAttributes(
				attribute.String("ea1", "1234567890123456"),
				attribute.Int("ea2", i),
				attribute.String("ea3.drop", "dropped-3"),
				attribute.String("ea4.drop", "dropped-4"),
			),
		)
	}

	span.End()
	return nil
}

// B6: Sampling Boundary (shared_sdk_config, post_sample_off, post_sample_on).
func scenarioB6(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b6")
	for i := 0; i < 5; i++ {
		_, span := tracer.Start(ctx, fmt.Sprintf("b6.span.%d", i),
			trace.WithAttributes(attribute.Int("seq", i)),
		)
		span.End()
	}
	return nil
}

// B7: Batch Processor & Shutdown Drain (50 spans with max_export_batch_size=16, schedule_delay=5000ms).
func scenarioB7(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.b7")
	for i := 0; i < 50; i++ {
		_, span := tracer.Start(ctx, fmt.Sprintf("b7.batch.span.%02d", i),
			trace.WithAttributes(attribute.Int("index", i)),
		)
		span.End()
	}
	return nil
}
