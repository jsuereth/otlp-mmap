package scenarios

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const defaultSchemaURL = "https://opentelemetry.io/schemas/1.28.0"

func init() {
	register(Descriptor{ID: "A1", Suite: "A", Title: "All Attribute Value Types", Run: scenarioA1})
	register(Descriptor{ID: "A2", Suite: "A", Title: "Multi-Scope Identity", Run: scenarioA2})
	register(Descriptor{ID: "A3_fill_missing", Suite: "A", Title: "Declarative Config Resource Enrichment (fill_missing)", Run: scenarioA3})
	register(Descriptor{ID: "A3_override", Suite: "A", Title: "Declarative Config Resource Enrichment (override)", Run: scenarioA3})
	register(Descriptor{ID: "A3_sdk_only", Suite: "A", Title: "Declarative Config Resource Enrichment (sdk_only)", Run: scenarioA3})
	register(Descriptor{ID: "A4", Suite: "A", Title: "Resource Entities (entity_refs)", Run: scenarioA4})
	register(Descriptor{ID: "A5", Suite: "A", Title: "Config ${ENV:-default} & Type Coercion", Run: scenarioA5})
}

func allTypeAttrs(prefix string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String(prefix+".str", "hello-world"),
		attribute.Bool(prefix+".bool", true),
		attribute.Int64(prefix+".int64", -9876543210),
		attribute.Float64(prefix+".float64", 123.456),
		attribute.StringSlice(prefix+".str_arr", []string{"one", "two", ""}),
		attribute.BoolSlice(prefix+".bool_arr", []bool{true, false, true}),
		attribute.Int64Slice(prefix+".int64_arr", []int64{-1, 0, 42}),
		attribute.Float64Slice(prefix+".float64_arr", []float64{-1.5, 0.0, 2.25}),
		attribute.String(prefix+".empty_str", ""),
		attribute.String(prefix+".utf8", "日本語🚀"),
	}
}

// A1: All Attribute Value Types across Resource (via harness), Scope, Span, Metric, and Log.
func scenarioA1(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	scopeAttrs := allTypeAttrs("scope")

	tracer := tp.Tracer("conformance.a1",
		trace.WithInstrumentationVersion("1.0.0"),
		trace.WithInstrumentationAttributes(scopeAttrs...),
	)
	_, span := tracer.Start(ctx, "a1.all_types.span",
		trace.WithAttributes(allTypeAttrs("span")...),
	)
	span.End()

	meter := mp.Meter("conformance.a1",
		metric.WithInstrumentationVersion("1.0.0"),
		metric.WithInstrumentationAttributes(scopeAttrs...),
	)
	ctr, err := meter.Int64Counter("a1.all_types.counter")
	if err != nil {
		return err
	}
	ctr.Add(ctx, 1, metric.WithAttributes(allTypeAttrs("metric")...))

	logger := lp.Logger("conformance.a1",
		log.WithInstrumentationVersion("1.0.0"),
		log.WithInstrumentationAttributes(scopeAttrs...),
	)
	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetSeverityText("INFO")
	rec.SetBody(attribute.StringValue("a1 all types log"))
	rec.AddAttributes(allTypeAttrs("log")...)
	logger.Emit(ctx, rec)
	return nil
}

// A2: Multi-Scope Identity (different version, different schema_url, plus scope attributes).
func scenarioA2(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	scopes := []struct {
		name      string
		version   string
		schemaURL string
		tag       string
	}{
		{name: "conformance.multi", version: "1.0.0", schemaURL: "", tag: "v1"},
		{name: "conformance.multi", version: "2.0.0", schemaURL: "", tag: "v2"},
		{name: "conformance.multi", version: "2.0.0", schemaURL: defaultSchemaURL, tag: "v2-schema"},
	}

	for _, sc := range scopes {
		tOpts := []trace.TracerOption{
			trace.WithInstrumentationVersion(sc.version),
			trace.WithInstrumentationAttributes(attribute.String("scope.tag", sc.tag)),
		}
		if sc.schemaURL != "" {
			tOpts = append(tOpts, trace.WithSchemaURL(sc.schemaURL))
		}
		_, span := tp.Tracer(sc.name, tOpts...).Start(ctx, "a2.span."+sc.tag)
		span.End()

		mOpts := []metric.MeterOption{
			metric.WithInstrumentationVersion(sc.version),
			metric.WithInstrumentationAttributes(attribute.String("scope.tag", sc.tag)),
		}
		if sc.schemaURL != "" {
			mOpts = append(mOpts, metric.WithSchemaURL(sc.schemaURL))
		}
		ctr, err := mp.Meter(sc.name, mOpts...).Int64Counter("a2.counter")
		if err != nil {
			return err
		}
		ctr.Add(ctx, 1, metric.WithAttributes(attribute.String("scope.tag", sc.tag)))

		lOpts := []log.LoggerOption{
			log.WithInstrumentationVersion(sc.version),
			log.WithInstrumentationAttributes(attribute.String("scope.tag", sc.tag)),
		}
		if sc.schemaURL != "" {
			lOpts = append(lOpts, log.WithSchemaURL(sc.schemaURL))
		}
		var rec log.Record
		rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
		rec.SetSeverity(log.SeverityInfo)
		rec.SetBody(attribute.StringValue("a2 log " + sc.tag))
		lp.Logger(sc.name, lOpts...).Emit(ctx, rec)
	}
	return nil
}

// A3: Declarative Config Resource Enrichment (fill_missing, override, sdk_only).
func scenarioA3(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	_, span := tp.Tracer("conformance.a3").Start(ctx, "a3.resource.span")
	span.End()

	ctr, err := mp.Meter("conformance.a3").Int64Counter("a3.resource.counter")
	if err != nil {
		return err
	}
	ctr.Add(ctx, 1)

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.StringValue("a3 resource log"))
	lp.Logger("conformance.a3").Emit(ctx, rec)
	return nil
}

// A4: Resource Entities (OTel API portion; mmap EntityRef wiring lives in internal/harness/mmap.go).
func scenarioA4(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	_, span := tp.Tracer("conformance.a4").Start(ctx, "a4.entity.span")
	span.End()

	ctr, err := mp.Meter("conformance.a4").Int64Counter("a4.entity.counter")
	if err != nil {
		return err
	}
	ctr.Add(ctx, 1)

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.StringValue("a4 entity log"))
	lp.Logger("conformance.a4").Emit(ctx, rec)
	return nil
}

// A5: Config ${ENV:-default} & Type Coercion.
func scenarioA5(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, lp log.LoggerProvider, _ FlushFunc) error {
	_, span := tp.Tracer("conformance.a5").Start(ctx, "a5.env.span")
	span.End()

	ctr, err := mp.Meter("conformance.a5").Int64Counter("a5.env.counter")
	if err != nil {
		return err
	}
	ctr.Add(ctx, 1)

	var rec log.Record
	rec.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.StringValue("a5 env log"))
	lp.Logger("conformance.a5").Emit(ctx, rec)
	return nil
}
