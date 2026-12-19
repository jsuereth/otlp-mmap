package scenarios

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "G1", Suite: "G", Title: "Full LogRecord Data Model & AnyValue Bodies", Run: scenarioG1})
	register(Descriptor{ID: "G2", Suite: "G", Title: "Trace-Correlated Logs", Run: scenarioG2})
	register(Descriptor{ID: "G3", Suite: "G", Title: "LoggerConfigurator Filtering", Run: scenarioG3})
	register(Descriptor{ID: "G4", Suite: "G", Title: "Log Attribute Limits (Body Exempt)", Run: scenarioG4})
}

// G1: Full LogRecord Data Model & every AnyValue body kind.
func scenarioG1(ctx context.Context, _ trace.TracerProvider, _ metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	logger := lp.Logger("conformance.g1",
		log.WithInstrumentationVersion("1.0.0"),
		log.WithSchemaURL(defaultSchemaURL),
	)

	baseTS := int64(1_700_000_000_000_000_000)
	entries := []struct {
		sev       log.Severity
		sevText   string
		eventName string
		body      attribute.Value
		hasBody   bool
	}{
		{log.SeverityUndefined, "", "g1.unspec", attribute.StringValue("unspecified severity"), true},
		{log.SeverityTrace, "TRACE", "g1.str", attribute.StringValue("hello log body"), true},
		{log.SeverityDebug, "DEBUG", "g1.int", attribute.Int64Value(123456789), true},
		{log.SeverityInfo, "INFO", "g1.float", attribute.Float64Value(3.14159), true},
		{log.SeverityWarn, "WARN", "g1.bool", attribute.BoolValue(true), true},
		{log.SeverityError, "ERROR", "g1.bytes", attribute.ByteSliceValue([]byte{0xDE, 0xAD, 0xBE, 0xEF}), true},
		{
			log.SeverityFatal, "FATAL", "g1.slice",
			attribute.SliceValue(
				attribute.StringValue("elem1"),
				attribute.Int64Value(42),
				attribute.SliceValue(attribute.BoolValue(false)),
			),
			true,
		},
		{
			log.SeverityInfo, "INFO", "g1.map",
			attribute.MapValue(
				attribute.String("msg", "nested map"),
				attribute.Slice("tags", attribute.StringValue("vip"), attribute.Int64Value(7)),
				attribute.Map("inner", attribute.Bool("ok", true)),
			),
			true,
		},
		{log.SeverityInfo, "INFO", "g1.empty", attribute.Value{}, false},
	}

	for i, e := range entries {
		var rec log.Record
		rec.SetTimestamp(time.Unix(0, baseTS+int64(i)*1_000_000))
		rec.SetObservedTimestamp(time.Unix(0, baseTS+int64(i)*1_000_000+500_000))
		rec.SetSeverity(e.sev)
		if e.sevText != "" {
			rec.SetSeverityText(e.sevText)
		}
		rec.SetEventName(e.eventName)
		if e.hasBody {
			rec.SetBody(e.body)
		}
		rec.AddAttributes(attribute.Int("entry.idx", i))
		logger.Emit(ctx, rec)
	}
	return nil
}

// G2: Trace-Correlated Logs (active sampled span, active unsampled span, background context).
func scenarioG2(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.g2")
	logger := lp.Logger("conformance.g2")

	// 1. Inside active sampled span
	sampledCtx, span := tracer.Start(ctx, "g2.sampled.span")
	var r1 log.Record
	r1.SetTimestamp(time.Unix(0, 1_700_000_000_001_000_000))
	r1.SetSeverity(log.SeverityInfo)
	r1.SetEventName("g2.sampled")
	r1.SetBody(attribute.StringValue("inside sampled span"))
	logger.Emit(sampledCtx, r1)
	span.End()

	// 2. Inside active unsampled valid SpanContext
	unsampledSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x62, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		SpanID:     trace.SpanID{0x62, 1, 2, 3, 4, 5, 6, 7},
		TraceFlags: 0,
	})
	var r2 log.Record
	r2.SetTimestamp(time.Unix(0, 1_700_000_000_002_000_000))
	r2.SetSeverity(log.SeverityWarn)
	r2.SetEventName("g2.unsampled")
	r2.SetBody(attribute.StringValue("inside unsampled span"))
	logger.Emit(trace.ContextWithSpanContext(ctx, unsampledSC), r2)

	// 3. Outside any span (context.Background())
	var r3 log.Record
	r3.SetTimestamp(time.Unix(0, 1_700_000_000_003_000_000))
	r3.SetSeverity(log.SeverityError)
	r3.SetEventName("g2.no_span")
	r3.SetBody(attribute.StringValue("outside span"))
	logger.Emit(context.Background(), r3)
	return nil
}

// G3: LoggerConfigurator Filtering:
// default_config: { minimum_severity: info }
// noisy.* -> enabled: false
// audit.* -> minimum_severity: debug
// sampled.* -> trace_based: true
func scenarioG3(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	tracer := tp.Tracer("conformance.g3")

	defLog := lp.Logger("app.default")
	noisyLog := lp.Logger("noisy.worker")
	auditLog := lp.Logger("audit.trail")
	sampledLog := lp.Logger("sampled.api")

	emit := func(l log.Logger, emitCtx context.Context, sev log.Severity, eventName, body string) {
		var r log.Record
		r.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
		r.SetSeverity(sev)
		r.SetEventName(eventName)
		r.SetBody(attribute.StringValue(body))
		l.Emit(emitCtx, r)
	}

	// app.default (minimum_severity: info): DEBUG dropped; INFO, WARN, UNSPECIFIED(0) kept.
	emit(defLog, ctx, log.SeverityDebug, "g3.default.debug", "default debug dropped")
	emit(defLog, ctx, log.SeverityInfo, "g3.default.info", "default info kept")
	emit(defLog, ctx, log.SeverityWarn, "g3.default.warn", "default warn kept")
	emit(defLog, ctx, log.SeverityUndefined, "g3.default.unspec", "default unspec kept")

	// noisy.worker (enabled: false): all dropped.
	emit(noisyLog, ctx, log.SeverityInfo, "g3.noisy.info", "noisy info dropped")
	emit(noisyLog, ctx, log.SeverityError, "g3.noisy.error", "noisy error dropped")
	emit(noisyLog, ctx, log.SeverityUndefined, "g3.noisy.unspec", "noisy unspec dropped")

	// audit.trail (minimum_severity: debug): DEBUG, INFO, UNSPECIFIED kept.
	emit(auditLog, ctx, log.SeverityDebug, "g3.audit.debug", "audit debug kept")
	emit(auditLog, ctx, log.SeverityInfo, "g3.audit.info", "audit info kept")
	emit(auditLog, ctx, log.SeverityUndefined, "g3.audit.unspec", "audit unspec kept")

	// sampled.api (trace_based: true): sampled-span & trace-less kept; unsampled-span dropped.
	sampledCtx, span := tracer.Start(ctx, "g3.sampled.span")
	emit(sampledLog, sampledCtx, log.SeverityInfo, "g3.sampled.with_sampled_span", "sampled kept")
	span.End()

	unsampledSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x63, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		SpanID:     trace.SpanID{0x63, 1, 2, 3, 4, 5, 6, 7},
		TraceFlags: 0,
	})
	emit(sampledLog, trace.ContextWithSpanContext(ctx, unsampledSC), log.SeverityError, "g3.sampled.with_unsampled_span", "unsampled dropped")
	emit(sampledLog, context.Background(), log.SeverityInfo, "g3.sampled.no_span", "no span kept")
	return nil
}

// G4: Log Attribute Limits (attribute_count_limit=2, attribute_value_length_limit=8; 200-char body exempt).
func scenarioG4(ctx context.Context, _ trace.TracerProvider, _ metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	logger := lp.Logger("conformance.g4")

	longBody := strings.Repeat("B", 200)
	longVal := strings.Repeat("v", 30)

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityWarn)
	rec.SetSeverityText("WARN")
	rec.SetEventName("g4.limits")
	rec.SetBody(attribute.StringValue(longBody))
	rec.AddAttributes(
		attribute.String("k1", "11111111"+longVal),
		attribute.String("k2", "22222222"+longVal),
		attribute.String("k3.drop", "33333333"+longVal),
		attribute.String("k4.drop", "44444444"+longVal),
		attribute.String("k5.drop", "55555555"+longVal),
	)
	logger.Emit(ctx, rec)
	return nil
}
