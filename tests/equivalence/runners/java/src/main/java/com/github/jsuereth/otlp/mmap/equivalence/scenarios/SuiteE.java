package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;

import java.util.List;

final class SuiteE {

    private SuiteE() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("E1", "E", "Selectors, Globs, Rename & Description", SuiteE::scenarioE1),
                ScenarioDescriptor.of("E2", "E", "Drop View & Multi-View Fan-Out", SuiteE::scenarioE2),
                ScenarioDescriptor.of("E3", "E", "attribute_keys Filtering & Series Merging", SuiteE::scenarioE3),
                ScenarioDescriptor.of("E4", "E", "View Aggregation Overrides", SuiteE::scenarioE4),
                ScenarioDescriptor.pending(
                        "E5",
                        "E",
                        "Cardinality Limits & Overflow Bucket",
                        false,
                        "PENDING(P1-cardinality-limit): collector allows limit non-overflow series plus 1 overflow point vs OTel limit total",
                        SuiteE::scenarioE5));
    }

    // E1: Selectors, case-insensitive globs, single-char ?, unit, meter identity, rename & description.
    private static void scenarioE1(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.e1");

        // (1) Case-insensitive glob "http.server.*" -> "http.server.renamed" / "Renamed via wildcard view"
        DoubleHistogram httpDur = meter.histogramBuilder("HTTP.Server.Duration")
                .setDescription("original http desc")
                .build();
        httpDur.record(12.5d, Attributes.of(AttributeKey.stringKey("route"), "/home"));

        // (2) Single-char glob "db.?.time" + unit "ms" -> "db.query.time_ms" / "Matched single-char glob and unit"
        DoubleHistogram dbTime = meter.histogramBuilder("db.q.time")
                .setUnit("ms")
                .setDescription("original db desc")
                .build();
        dbTime.record(4.5d, Attributes.of(AttributeKey.stringKey("db.system"), "postgres"));

        // (3) Full meter identity + instrument_type: counter -> "e1.meter.matched" / "Matched by full meter identity"
        Meter specialMeter = otel.getMeterProvider()
                .meterBuilder("e1.special.meter")
                .setInstrumentationVersion("2.0.0")
                .setSchemaUrl(ScenarioRegistry.DEFAULT_SCHEMA_URL)
                .build();
        LongCounter specialCtr = specialMeter.counterBuilder("e1.special.counter")
                .setDescription("original special desc")
                .build();
        specialCtr.add(7L, Attributes.of(AttributeKey.stringKey("kind"), "special"));

        // (4) Unmatched instrument keeps original name & description.
        LongCounter unmatched = meter.counterBuilder("e1.unmatched.counter")
                .setDescription("unmatched original")
                .build();
        unmatched.add(3L);
    }

    // E2: Drop View (internal.debug.*) & Multi-View Fan-Out (rpc.duration -> explicit + exp).
    private static void scenarioE2(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.e2");

        LongCounter debugNoise = meter.counterBuilder("internal.debug.noise").build();
        debugNoise.add(999L, Attributes.of(AttributeKey.stringKey("drop"), "yes"));

        DoubleHistogram rpcDur = meter.histogramBuilder("rpc.duration").build();
        Attributes orders = Attributes.of(AttributeKey.stringKey("rpc.service"), "orders");
        for (double v : new double[] {5.0d, 25.0d, 75.0d, 150.0d}) {
            rpcDur.record(v, orders);
        }
    }

    // E3: attribute_keys Filtering (excluded wins over included) & Series Merging.
    private static void scenarioE3(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.e3");

        LongCounter reqs = meter.counterBuilder("http.requests").build();
        reqs.add(1L, Attributes.builder()
                .put("http.method", "GET")
                .put("http.status_code", 200L)
                .put("tenant", "acme")
                .put("request.id", "req-1")
                .build());
        reqs.add(2L, Attributes.builder()
                .put("http.method", "GET")
                .put("http.status_code", 200L)
                .put("tenant", "beta")
                .put("request.id", "req-2")
                .build());
        reqs.add(3L, Attributes.builder()
                .put("http.method", "GET")
                .put("http.status_code", 200L)
                .put("tenant", "gamma")
                .put("request.id", "req-3")
                .build());
    }

    // E4: View Aggregation Overrides (custom boundaries + no min/max, histogram -> sum, empty boundaries).
    private static void scenarioE4(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.e4");

        DoubleHistogram customHist = meter.histogramBuilder("e4.hist.custom").build();
        for (double v : new double[] {0.5d, 5.0d, 50.0d, 200.0d}) {
            customHist.record(v);
        }

        DoubleHistogram histAsSum = meter.histogramBuilder("e4.hist.as_sum").build();
        Attributes slotA = Attributes.of(AttributeKey.stringKey("slot"), "a");
        histAsSum.record(5.0d, slotA);
        histAsSum.record(12.0d, slotA);

        DoubleHistogram emptyBoundsHist = meter.histogramBuilder("e4.hist.empty_bounds").build();
        emptyBoundsHist.record(3.0d);
        emptyBoundsHist.record(7.0d);
    }

    // E5: Cardinality Limits & Overflow Bucket (reader default=5, view limit=3, 8 distinct series each).
    private static void scenarioE5(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.e5");

        LongCounter defLimited = meter.counterBuilder("e5.default_limited").build();
        LongCounter viewLimited = meter.counterBuilder("e5.view_limited").build();

        for (int i = 0; i < 8; i++) {
            Attributes attrs = Attributes.of(AttributeKey.stringKey("user_id"), "u" + i);
            defLimited.add(1L, attrs);
            viewLimited.add(1L, attrs);
        }
    }
}
