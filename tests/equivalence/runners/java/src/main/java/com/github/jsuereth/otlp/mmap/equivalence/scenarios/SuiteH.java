package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleGauge;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;

import java.util.List;
import java.util.concurrent.TimeUnit;

final class SuiteH {

    private static final long FIXED_TS_NS = 1_700_000_000_000_000_000L;

    private SuiteH() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("H1_disabled", "H", "Config disabled: true exports zero telemetry", SuiteH::scenarioH1),
                ScenarioDescriptor.of("H1_otap", "H", "OTAP/gRPC Transport Parity", SuiteH::scenarioH1),
                ScenarioDescriptor.of("H2", "H", "Named Policies & Multi-File Rules", SuiteH::scenarioH2));
    }

    // H1: Core multi-signal workload (Traces + Metrics + Logs) used for disabled:true and OTAP/gRPC parity.
    private static void scenarioH1(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.h1");
        Meter meter = otel.getMeterProvider().get("conformance.h1");
        Logger logger = otel.getLogsBridge().get("conformance.h1");

        Span root = tracer.spanBuilder("h1.root")
                .setSpanKind(SpanKind.SERVER)
                .setAttribute("transport", "parity")
                .startSpan();
        Context rootCtx = Context.root().with(root);

        Span child = tracer.spanBuilder("h1.child")
                .setParent(rootCtx)
                .setSpanKind(SpanKind.CLIENT)
                .setAttribute("attempt", 1L)
                .startSpan();
        Context childCtx = rootCtx.with(child);
        child.setStatus(StatusCode.OK, "");
        child.end();

        LongCounter ctr = meter.counterBuilder("h1.requests").build();
        ctr.add(4L, Attributes.of(AttributeKey.stringKey("route"), "/parity"), rootCtx);

        DoubleGauge gauge = meter.gaugeBuilder("h1.temperature").build();
        gauge.set(21.5d, Attributes.of(AttributeKey.stringKey("zone"), "a"), rootCtx);

        DoubleHistogram hist = meter.histogramBuilder("h1.latency")
                .setExplicitBucketBoundariesAdvice(List.of(10.0d, 50.0d, 100.0d))
                .build();
        hist.record(15.0d, Attributes.empty(), rootCtx);
        hist.record(75.0d, Attributes.empty(), rootCtx);

        logger.logRecordBuilder()
                .setContext(childCtx)
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setSeverityText("INFO")
                .setEventName("h1.parity.log")
                .setBody("otap parity log")
                .setAttribute("component", "h1")
                .emit();

        root.end();
    }

    // H2: Named Policies & Multi-File workload (run per file in --mmap-dir: audit-app.otlp and app.otlp).
    private static void scenarioH2(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.h2");
        Meter meter = otel.getMeterProvider().get("conformance.h2");
        Logger logger = otel.getLogsBridge().get("conformance.h2");

        Span span = tracer.spanBuilder("h2.policy.span")
                .setAttribute("policy.test", "multifile")
                .startSpan();
        Context spanCtx = Context.root().with(span);

        LongCounter ctr = meter.counterBuilder("h2.policy.counter").build();
        ctr.add(3L, Attributes.of(AttributeKey.stringKey("kind"), "multifile"), spanCtx);

        logger.logRecordBuilder()
                .setContext(spanCtx)
                .setTimestamp(FIXED_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setEventName("h2.policy.log")
                .setBody("multifile policy log")
                .emit();

        span.end();
    }
}
