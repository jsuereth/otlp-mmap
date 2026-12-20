package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.LoggerBuilder;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.TracerBuilder;

import java.util.List;
import java.util.concurrent.TimeUnit;

final class SuiteA {

    private static final long FIXED_TS_NS = 1_700_000_000_000_000_000L;

    private SuiteA() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("A1", "A", "All Attribute Value Types", SuiteA::scenarioA1),
                ScenarioDescriptor.of("A2", "A", "Multi-Scope Identity", SuiteA::scenarioA2),
                ScenarioDescriptor.of(
                        "A3_fill_missing", "A", "Declarative Config Resource Enrichment (fill_missing)", SuiteA::scenarioA3),
                ScenarioDescriptor.of(
                        "A3_override", "A", "Declarative Config Resource Enrichment (override)", SuiteA::scenarioA3),
                ScenarioDescriptor.of(
                        "A3_sdk_only", "A", "Declarative Config Resource Enrichment (sdk_only)", SuiteA::scenarioA3),
                ScenarioDescriptor.of("A4", "A", "Resource Entities (entity_refs)", SuiteA::scenarioA4),
                ScenarioDescriptor.of("A5", "A", "Config ${ENV:-default} & Type Coercion", SuiteA::scenarioA5));
    }

    private static Attributes allTypeAttrs(String prefix) {
        return Attributes.builder()
                .put(prefix + ".str", "hello-world")
                .put(prefix + ".bool", true)
                .put(prefix + ".int64", -9876543210L)
                .put(prefix + ".float64", 123.456d)
                .put(AttributeKey.stringArrayKey(prefix + ".str_arr"), List.of("one", "two", ""))
                .put(AttributeKey.booleanArrayKey(prefix + ".bool_arr"), List.of(true, false, true))
                .put(AttributeKey.longArrayKey(prefix + ".int64_arr"), List.of(-1L, 0L, 42L))
                .put(AttributeKey.doubleArrayKey(prefix + ".float64_arr"), List.of(-1.5d, 0.0d, 2.25d))
                .put(prefix + ".empty_str", "")
                .put(prefix + ".utf8", "\u65E5\u672C\u8A9E\uD83D\uDE80")
                .build();
    }

    // A1: All Attribute Value Types across Resource (via harness), Scope, Span, Metric, and Log.
    private static void scenarioA1(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider()
                .tracerBuilder("conformance.a1")
                .setInstrumentationVersion("1.0.0")
                .build();
        Span span = tracer.spanBuilder("a1.all_types.span")
                .setAllAttributes(allTypeAttrs("span"))
                .startSpan();
        span.end();

        Meter meter = otel.getMeterProvider()
                .meterBuilder("conformance.a1")
                .setInstrumentationVersion("1.0.0")
                .build();
        LongCounter ctr = meter.counterBuilder("a1.all_types.counter").build();
        ctr.add(1L, allTypeAttrs("metric"));

        Logger logger = otel.getLogsBridge()
                .loggerBuilder("conformance.a1")
                .setInstrumentationVersion("1.0.0")
                .build();
        logger.logRecordBuilder()
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setSeverityText("INFO")
                .setBody("a1 all types log")
                .setAllAttributes(allTypeAttrs("log"))
                .emit();
    }

    // A2: Multi-Scope Identity (different version, different schema_url).
    private static void scenarioA2(OpenTelemetry otel, Runnable flush) {
        record ScopeSpec(String name, String version, String schemaUrl, String tag) {}
        List<ScopeSpec> scopes = List.of(
                new ScopeSpec("conformance.multi", "1.0.0", "", "v1"),
                new ScopeSpec("conformance.multi", "2.0.0", "", "v2"),
                new ScopeSpec("conformance.multi", "2.0.0", ScenarioRegistry.DEFAULT_SCHEMA_URL, "v2-schema"));

        for (ScopeSpec sc : scopes) {
            TracerBuilder tb = otel.getTracerProvider()
                    .tracerBuilder(sc.name())
                    .setInstrumentationVersion(sc.version());
            if (!sc.schemaUrl().isEmpty()) {
                tb.setSchemaUrl(sc.schemaUrl());
            }
            tb.build().spanBuilder("a2.span." + sc.tag()).startSpan().end();

            MeterBuilder mb = otel.getMeterProvider()
                    .meterBuilder(sc.name())
                    .setInstrumentationVersion(sc.version());
            if (!sc.schemaUrl().isEmpty()) {
                mb.setSchemaUrl(sc.schemaUrl());
            }
            LongCounter ctr = mb.build().counterBuilder("a2.counter").build();
            ctr.add(1L, Attributes.of(AttributeKey.stringKey("scope.tag"), sc.tag()));

            LoggerBuilder lb = otel.getLogsBridge()
                    .loggerBuilder(sc.name())
                    .setInstrumentationVersion(sc.version());
            if (!sc.schemaUrl().isEmpty()) {
                lb.setSchemaUrl(sc.schemaUrl());
            }
            lb.build().logRecordBuilder()
                    .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                    .setSeverity(Severity.INFO)
                    .setBody("a2 log " + sc.tag())
                    .emit();
        }
    }

    // A3: Declarative Config Resource Enrichment (fill_missing, override, sdk_only).
    private static void scenarioA3(OpenTelemetry otel, Runnable flush) {
        otel.getTracerProvider().get("conformance.a3").spanBuilder("a3.resource.span").startSpan().end();
        otel.getMeterProvider().get("conformance.a3").counterBuilder("a3.resource.counter").build().add(1L);
        otel.getLogsBridge().get("conformance.a3").logRecordBuilder()
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setBody("a3 resource log")
                .emit();
    }

    // A4: Resource Entities (OTel API portion; mmap EntityRef wiring lives in harness/MmapHarness.java).
    private static void scenarioA4(OpenTelemetry otel, Runnable flush) {
        otel.getTracerProvider().get("conformance.a4").spanBuilder("a4.entity.span").startSpan().end();
        otel.getMeterProvider().get("conformance.a4").counterBuilder("a4.entity.counter").build().add(1L);
        otel.getLogsBridge().get("conformance.a4").logRecordBuilder()
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setBody("a4 entity log")
                .emit();
    }

    // A5: Config ${ENV:-default} & Type Coercion.
    private static void scenarioA5(OpenTelemetry otel, Runnable flush) {
        otel.getTracerProvider().get("conformance.a5").spanBuilder("a5.env.span").startSpan().end();
        otel.getMeterProvider().get("conformance.a5").counterBuilder("a5.env.counter").build().add(1L);
        otel.getLogsBridge().get("conformance.a5").logRecordBuilder()
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setBody("a5 env log")
                .emit();
    }
}
