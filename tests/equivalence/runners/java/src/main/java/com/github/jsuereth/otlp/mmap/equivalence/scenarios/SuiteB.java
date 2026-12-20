package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

final class SuiteB {

    private static final long BASE_TS_NS = 1_700_000_000_000_000_000L;

    private SuiteB() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("B1", "B", "Hierarchy, Kinds, TraceState & Remote Parent", SuiteB::scenarioB1),
                ScenarioDescriptor.of("B2", "B", "Span Lifecycle Mutations", SuiteB::scenarioB2),
                ScenarioDescriptor.of("B3", "B", "SetStatus Precedence & Description Rules", SuiteB::scenarioB3),
                ScenarioDescriptor.of("B4", "B", "Post-End() Immutability", SuiteB::scenarioB4),
                ScenarioDescriptor.of("B5", "B", "Span Limits & dropped_*_count", SuiteB::scenarioB5),
                ScenarioDescriptor.of("B6_shared_sdk", "B", "Sampling Boundary (shared_sdk_config)", SuiteB::scenarioB6),
                ScenarioDescriptor.of(
                        "B6_post_sample_off", "B", "Sampling Boundary (post_sample always_off)", SuiteB::scenarioB6),
                ScenarioDescriptor.of(
                        "B6_post_sample_on", "B", "Sampling Boundary (post_sample always_on)", SuiteB::scenarioB6),
                ScenarioDescriptor.of("B7", "B", "Batch Processor & Shutdown Drain", SuiteB::scenarioB7));
    }

    // B1: Hierarchy, all 5 SpanKinds, TraceState, and remote parent SpanContext.
    private static void scenarioB1(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b1");

        TraceState ts = TraceState.builder()
                .put("vendor1", "a")
                .put("vendor2", "b")
                .build();
        SpanContext remoteParent = SpanContext.createFromRemoteParent(
                "0102030405060708090a0b0c0d0e0f10",
                "0102030405060708",
                TraceFlags.getSampled(),
                ts);
        Context parentCtx = Context.root().with(Span.wrap(remoteParent));

        Span rootSpan = tracer.spanBuilder("b1.server")
                .setParent(parentCtx)
                .setSpanKind(SpanKind.SERVER)
                .startSpan();
        Context rootCtx = parentCtx.with(rootSpan);

        record ChildSpec(String name, SpanKind kind) {}
        List<ChildSpec> children = List.of(
                new ChildSpec("b1.internal", SpanKind.INTERNAL),
                new ChildSpec("b1.client", SpanKind.CLIENT),
                new ChildSpec("b1.producer", SpanKind.PRODUCER),
                new ChildSpec("b1.consumer", SpanKind.CONSUMER));
        for (ChildSpec ch : children) {
            Span childSpan = tracer.spanBuilder(ch.name())
                    .setParent(rootCtx)
                    .setSpanKind(ch.kind())
                    .startSpan();
            childSpan.end();
        }
        rootSpan.end();
    }

    // B2: Span Lifecycle Mutations (updateName, setAttribute overwrite, addEvent, recordException, addLink).
    private static void scenarioB2(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b2");

        TraceState linkTs = TraceState.builder().put("linkvendor", "lv1").build();
        SpanContext linkSc = SpanContext.createFromRemoteParent(
                "101112131415161718191a1b1c1d1e1f",
                "2122232425262728",
                TraceFlags.getSampled(),
                linkTs);

        Span span = tracer.spanBuilder("b2.initial.name")
                .setStartTimestamp(BASE_TS_NS, TimeUnit.NANOSECONDS)
                .setAttribute("attr.overwrite", "initial")
                .setAttribute("attr.keep", "kept")
                .startSpan();
        span.updateName("b2.final.name");
        span.setAttribute("attr.overwrite", "updated");
        span.setAttribute("attr.added", 7L);
        span.addEvent(
                "b2.custom.event",
                Attributes.of(
                        AttributeKey.stringKey("ev.key"), "ev.val",
                        AttributeKey.longKey("ev.seq"), 1L),
                BASE_TS_NS + 100_000_000L,
                TimeUnit.NANOSECONDS);
        span.recordException(new RuntimeException("disk full"));
        span.addLink(linkSc, Attributes.of(AttributeKey.stringKey("link.kind"), "follow-up"));
        span.end(BASE_TS_NS + 500_000_000L, TimeUnit.NANOSECONDS);
    }

    // B3: SetStatus Precedence (Ok > Error > Unset) & Description Rules.
    private static void scenarioB3(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b3");

        // (a) Unset("ignored") -> stays Unset, ""
        Span s1 = tracer.spanBuilder("b3.unset_only").startSpan();
        s1.setStatus(StatusCode.UNSET, "ignored");
        s1.end();

        // (b)-(d) Error("db timeout") -> Error("retry failed") -> Unset("nope") -> stays Error, "retry failed"
        Span s2 = tracer.spanBuilder("b3.error_stays").startSpan();
        s2.setStatus(StatusCode.ERROR, "db timeout");
        s2.setStatus(StatusCode.ERROR, "retry failed");
        s2.setStatus(StatusCode.UNSET, "nope");
        s2.end();

        // Full (a)-(f) sequence: Unset -> Error -> Error -> Unset -> Ok("ignored msg") -> Error("too late")
        Span s3 = tracer.spanBuilder("b3.ok_precedence").startSpan();
        s3.setStatus(StatusCode.UNSET, "ignored");
        s3.setStatus(StatusCode.ERROR, "db timeout");
        s3.setStatus(StatusCode.ERROR, "retry failed");
        s3.setStatus(StatusCode.UNSET, "nope");
        s3.setStatus(StatusCode.OK, "ignored msg");
        s3.setStatus(StatusCode.ERROR, "too late");
        s3.end();
    }

    // B4: Post-End() Immutability.
    private static void scenarioB4(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b4");

        SpanContext linkSc = SpanContext.create(
                "440102030405060708090a0b0c0d0e0f",
                "4401020304050607",
                TraceFlags.getSampled(),
                TraceState.getDefault());

        Span span = tracer.spanBuilder("b4.immutable")
                .setAttribute("state", "before-end")
                .startSpan();
        span.end();

        // All post-End() calls MUST be strict no-ops.
        span.updateName("b4.mutated.after.end");
        span.setAttribute("state", "after-end");
        span.setAttribute("late.attr", "forbidden");
        span.addEvent("b4.late.event");
        span.addLink(linkSc);
        span.setStatus(StatusCode.ERROR, "late error");
        span.end();
    }

    // B5: Span Limits & dropped_*_count.
    private static void scenarioB5(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b5");

        SpanBuilder sb = tracer.spanBuilder("b5.limits.span")
                .setAttribute("a1.long", "0123456789ABCDEF")
                .setAttribute(AttributeKey.stringArrayKey("a2.arr"), List.of("abcdefghijkl", "short"))
                .setAttribute("a3.keep", 3L)
                .setAttribute("a4.drop", "dropped-4")
                .setAttribute("a5.drop", "dropped-5")
                .setAttribute("a6.drop", "dropped-6");

        for (int idx = 1; idx <= 4; idx++) {
            String hexIdx = String.format(Locale.ROOT, "%02x", idx);
            SpanContext sc = SpanContext.create(
                    "b5" + hexIdx + "0102030405060708090a0b0c0d0e",
                    "b5" + hexIdx + "010203040506",
                    TraceFlags.getSampled(),
                    TraceState.getDefault());
            Attributes linkAttrs = Attributes.builder()
                    .put("la1", "0123456789ABCDEF")
                    .put("la2", (long) idx)
                    .put("la3.drop", "drop-me-3")
                    .put("la4.drop", "drop-me-4")
                    .build();
            sb.addLink(sc, linkAttrs);
        }

        Span span = sb.startSpan();
        for (int i = 1; i <= 4; i++) {
            Attributes evAttrs = Attributes.builder()
                    .put("ea1", "1234567890123456")
                    .put("ea2", (long) i)
                    .put("ea3.drop", "dropped-3")
                    .put("ea4.drop", "dropped-4")
                    .build();
            span.addEvent(
                    "b5.ev." + i,
                    evAttrs,
                    BASE_TS_NS + i * 1_000_000L,
                    TimeUnit.NANOSECONDS);
        }
        span.end();
    }

    // B6: Sampling Boundary (shared_sdk_config, post_sample_off, post_sample_on).
    private static void scenarioB6(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b6");
        for (int i = 0; i < 5; i++) {
            Span span = tracer.spanBuilder("b6.span." + i)
                    .setAttribute("seq", (long) i)
                    .startSpan();
            span.end();
        }
    }

    // B7: Batch Processor & Shutdown Drain (50 spans with max_export_batch_size=16, schedule_delay=5000ms).
    private static void scenarioB7(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.b7");
        for (int i = 0; i < 50; i++) {
            Span span = tracer.spanBuilder(String.format(Locale.ROOT, "b7.batch.span.%02d", i))
                    .setAttribute("index", (long) i)
                    .startSpan();
            span.end();
        }
    }
}
