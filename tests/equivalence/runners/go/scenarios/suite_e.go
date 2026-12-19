package scenarios

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	register(Descriptor{ID: "E1", Suite: "E", Title: "Selectors, Globs, Rename & Description", Run: scenarioE1})
	register(Descriptor{ID: "E2", Suite: "E", Title: "Drop View & Multi-View Fan-Out", Run: scenarioE2})
	register(Descriptor{ID: "E3", Suite: "E", Title: "attribute_keys Filtering & Series Merging", Run: scenarioE3})
	register(Descriptor{ID: "E4", Suite: "E", Title: "View Aggregation Overrides", Run: scenarioE4})
	register(Descriptor{
		ID:            "E5",
		Suite:         "E",
		Title:         "Cardinality Limits & Overflow Bucket",
		PendingReason: "PENDING(P1-cardinality-limit): collector allows limit non-overflow series plus 1 overflow point vs OTel limit total",
		Run:           scenarioE5,
	})
}

// E1: Selectors, case-insensitive globs, single-char ?, unit, meter identity, rename & description.
func scenarioE1(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.e1")

	// (1) Case-insensitive glob "http.server.*" -> "http.server.renamed" / "Renamed via wildcard view"
	httpDur, err := meter.Float64Histogram("HTTP.Server.Duration", metric.WithDescription("original http desc"))
	if err != nil {
		return err
	}
	httpDur.Record(ctx, 12.5, metric.WithAttributes(attribute.String("route", "/home")))

	// (2) Single-char glob "db.?.time" + unit "ms" -> "db.query.time_ms" / "Matched single-char glob and unit"
	dbTime, err := meter.Float64Histogram("db.q.time", metric.WithUnit("ms"), metric.WithDescription("original db desc"))
	if err != nil {
		return err
	}
	dbTime.Record(ctx, 4.5, metric.WithAttributes(attribute.String("db.system", "postgres")))

	// (3) Full meter identity + instrument_type: counter -> "e1.meter.matched" / "Matched by full meter identity"
	specialMeter := mp.Meter("e1.special.meter",
		metric.WithInstrumentationVersion("2.0.0"),
		metric.WithSchemaURL(defaultSchemaURL),
	)
	specialCtr, err := specialMeter.Int64Counter("e1.special.counter", metric.WithDescription("original special desc"))
	if err != nil {
		return err
	}
	specialCtr.Add(ctx, 7, metric.WithAttributes(attribute.String("kind", "special")))

	// (4) Unmatched instrument keeps original name & description.
	unmatched, err := meter.Int64Counter("e1.unmatched.counter", metric.WithDescription("unmatched original"))
	if err != nil {
		return err
	}
	unmatched.Add(ctx, 3)
	return nil
}

// E2: Drop View (internal.debug.*) & Multi-View Fan-Out (rpc.duration -> explicit + exp).
func scenarioE2(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.e2")

	debugNoise, err := meter.Int64Counter("internal.debug.noise")
	if err != nil {
		return err
	}
	debugNoise.Add(ctx, 999, metric.WithAttributes(attribute.String("drop", "yes")))

	rpcDur, err := meter.Float64Histogram("rpc.duration")
	if err != nil {
		return err
	}
	for _, v := range []float64{5.0, 25.0, 75.0, 150.0} {
		rpcDur.Record(ctx, v, metric.WithAttributes(attribute.String("rpc.service", "orders")))
	}
	return nil
}

// E3: attribute_keys Filtering (excluded wins over included) & Series Merging.
func scenarioE3(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.e3")

	reqs, err := meter.Int64Counter("http.requests")
	if err != nil {
		return err
	}
	// 3 recordings differing only in tenant (excluded) and request.id (not included) -> merged into 1 series (sum=6).
	reqs.Add(ctx, 1, metric.WithAttributes(
		attribute.String("http.method", "GET"),
		attribute.Int("http.status_code", 200),
		attribute.String("tenant", "acme"),
		attribute.String("request.id", "req-1"),
	))
	reqs.Add(ctx, 2, metric.WithAttributes(
		attribute.String("http.method", "GET"),
		attribute.Int("http.status_code", 200),
		attribute.String("tenant", "beta"),
		attribute.String("request.id", "req-2"),
	))
	reqs.Add(ctx, 3, metric.WithAttributes(
		attribute.String("http.method", "GET"),
		attribute.Int("http.status_code", 200),
		attribute.String("tenant", "gamma"),
		attribute.String("request.id", "req-3"),
	))
	return nil
}

// E4: View Aggregation Overrides (custom boundaries + no min/max, counter -> last_value, empty boundaries).
func scenarioE4(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.e4")

	customHist, err := meter.Float64Histogram("e4.hist.custom")
	if err != nil {
		return err
	}
	for _, v := range []float64{0.5, 5.0, 50.0, 200.0} {
		customHist.Record(ctx, v)
	}

	counterAsGauge, err := meter.Int64Counter("e4.counter.as_gauge")
	if err != nil {
		return err
	}
	counterAsGauge.Add(ctx, 5, metric.WithAttributes(attribute.String("slot", "a")))
	counterAsGauge.Add(ctx, 12, metric.WithAttributes(attribute.String("slot", "a")))

	emptyBoundsHist, err := meter.Float64Histogram("e4.hist.empty_bounds")
	if err != nil {
		return err
	}
	emptyBoundsHist.Record(ctx, 3.0)
	emptyBoundsHist.Record(ctx, 7.0)
	return nil
}

// E5: Cardinality Limits & Overflow Bucket (reader default=5, view limit=3, 8 distinct series each).
func scenarioE5(ctx context.Context, _ trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, _ FlushFunc) error {
	meter := mp.Meter("conformance.e5")

	defLimited, err := meter.Int64Counter("e5.default_limited")
	if err != nil {
		return err
	}
	viewLimited, err := meter.Int64Counter("e5.view_limited")
	if err != nil {
		return err
	}

	for i := 0; i < 8; i++ {
		uid := fmt.Sprintf("u%d", i)
		defLimited.Add(ctx, 1, metric.WithAttributes(attribute.String("user_id", uid)))
		viewLimited.Add(ctx, 1, metric.WithAttributes(attribute.String("user_id", uid)))
	}
	return nil
}
