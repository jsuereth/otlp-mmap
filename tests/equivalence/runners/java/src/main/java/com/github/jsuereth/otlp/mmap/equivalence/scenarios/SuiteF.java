package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleGauge;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;

import java.util.List;

final class SuiteF {

    private SuiteF() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("F1_trace_based", "F", "ExemplarFilter Mode (trace_based)", SuiteF::scenarioF1),
                ScenarioDescriptor.of("F1_always_off", "F", "ExemplarFilter Mode (always_off)", SuiteF::scenarioF1),
                ScenarioDescriptor.of("F1_always_on", "F", "ExemplarFilter Mode (always_on)", SuiteF::scenarioF1),
                ScenarioDescriptor.of("F2", "F", "Exemplar filtered_attributes Population", SuiteF::scenarioF2),
                ScenarioDescriptor.of("F3", "F", "Reservoir Sizing per Aggregation", SuiteF::scenarioF3),
                ScenarioDescriptor.multiCycle(
                        "F4", "F", "Unconditional Exemplar Reset on Export", SuiteF::scenarioF4));
    }

    // F1: ExemplarFilter modes (trace_based, always_off, always_on) across sampled, unsampled, and no-span contexts.
    private static void scenarioF1(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.f1");
        Meter meter = otel.getMeterProvider().get("conformance.f1");

        LongCounter ctr = meter.counterBuilder("f1.exemplar.counter").build();

        // 1. Active sampled span context
        Span span = tracer.spanBuilder("f1.sampled.span").startSpan();
        Context sampledCtx = Context.root().with(span);
        ctr.add(10L, Attributes.of(AttributeKey.stringKey("ctx"), "sampled"), sampledCtx);
        span.end();

        // 2. Active unsampled valid SpanContext
        SpanContext unsampledSc = SpanContext.create(
                "f10102030405060708090a0b0c0d0e0f",
                "f101020304050607",
                TraceFlags.getDefault(), // NOT sampled
                TraceState.getDefault());
        Context unsampledCtx = Context.root().with(Span.wrap(unsampledSc));
        ctr.add(20L, Attributes.of(AttributeKey.stringKey("ctx"), "unsampled"), unsampledCtx);

        // 3. No span context
        ctr.add(30L, Attributes.of(AttributeKey.stringKey("ctx"), "none"), Context.root());
    }

    // F2: filtered_attributes Population (view retains http.method; drops request.id & user.tier into filtered_attributes).
    private static void scenarioF2(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.f2");
        Meter meter = otel.getMeterProvider().get("conformance.f2");

        LongCounter reqs = meter.counterBuilder("f2.http.requests").build();

        Span span = tracer.spanBuilder("f2.req.span").startSpan();
        Context spanCtx = Context.root().with(span);
        reqs.add(
                1L,
                Attributes.builder()
                        .put("http.method", "POST")
                        .put("request.id", "req-042")
                        .put("user.tier", "enterprise")
                        .build(),
                spanCtx);
        span.end();
    }

    // F3: Reservoir Sizing per Aggregation (30 sampled observations for Counter, Gauge, ExplicitHistogram [4 buckets], ExpHistogram).
    private static void scenarioF3(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.f3");
        Meter meter = otel.getMeterProvider().get("conformance.f3");

        LongCounter ctr = meter.counterBuilder("f3.counter").build();
        DoubleGauge gauge = meter.gaugeBuilder("f3.gauge").build();
        DoubleHistogram explicitHist = meter.histogramBuilder("f3.explicit_hist")
                .setExplicitBucketBoundariesAdvice(List.of(10.0d, 50.0d, 100.0d))
                .build();
        DoubleHistogram expHist = meter.histogramBuilder("f3.exp_hist").build();

        double[] bucketSamples = {5.0d, 25.0d, 75.0d, 150.0d};

        Span span = tracer.spanBuilder("f3.reservoir.span").startSpan();
        Context spanCtx = Context.root().with(span);
        for (int i = 0; i < 30; i++) {
            ctr.add(i + 1L, Attributes.empty(), spanCtx);
            gauge.set(i + 1.0d, Attributes.empty(), spanCtx);
            explicitHist.record(bucketSamples[i % bucketSamples.length], Attributes.empty(), spanCtx);
            expHist.record((i + 1.0d) * 1.5d, Attributes.empty(), spanCtx);
        }
        span.end();
    }

    // F4: Unconditional Exemplar Reset on Export in Cumulative mode.
    private static void scenarioF4(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.f4");
        Meter meter = otel.getMeterProvider().get("conformance.f4");

        LongCounter ctr = meter.counterBuilder("f4.counter").build();
        Attributes opRead = Attributes.of(AttributeKey.stringKey("op"), "read");

        // Cycle 1: 5 sampled observations
        Span span = tracer.spanBuilder("f4.cycle1.span").startSpan();
        Context spanCtx = Context.root().with(span);
        for (int i = 0; i < 5; i++) {
            ctr.add(1L, opRead, spanCtx);
        }
        span.end();
        flush.run();

        // Cycle 2: 0 observations -> unchanged cumulative sum (5) with 0 exemplars
        flush.run();
    }
}
