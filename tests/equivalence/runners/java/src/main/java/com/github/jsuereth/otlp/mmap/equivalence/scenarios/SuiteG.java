package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.KeyValue;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;

import java.util.List;
import java.util.concurrent.TimeUnit;

final class SuiteG {

    private static final long BASE_TS_NS = 1_700_000_000_000_000_000L;

    private SuiteG() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("G1", "G", "Full LogRecord Data Model & AnyValue Bodies", SuiteG::scenarioG1),
                ScenarioDescriptor.of("G2", "G", "Trace-Correlated Logs", SuiteG::scenarioG2),
                ScenarioDescriptor.of("G3", "G", "LoggerConfigurator Filtering", SuiteG::scenarioG3),
                ScenarioDescriptor.of("G4", "G", "Log Attribute Limits (Body Exempt)", SuiteG::scenarioG4));
    }

    // G1: Full LogRecord Data Model & every AnyValue body kind.
    private static void scenarioG1(OpenTelemetry otel, Runnable flush) {
        Logger logger = otel.getLogsBridge()
                .loggerBuilder("conformance.g1")
                .setInstrumentationVersion("1.0.0")
                .setSchemaUrl(ScenarioRegistry.DEFAULT_SCHEMA_URL)
                .build();

        record LogEntrySpec(Severity sev, String sevText, String eventName, Value<?> body) {}
        List<LogEntrySpec> entries = List.of(
                new LogEntrySpec(
                        Severity.UNDEFINED_SEVERITY_NUMBER, "", "g1.unspec", Value.of("unspecified severity")),
                new LogEntrySpec(Severity.TRACE, "TRACE", "g1.str", Value.of("hello log body")),
                new LogEntrySpec(Severity.DEBUG, "DEBUG", "g1.int", Value.of(123456789L)),
                new LogEntrySpec(Severity.INFO, "INFO", "g1.float", Value.of(3.14159d)),
                new LogEntrySpec(Severity.WARN, "WARN", "g1.bool", Value.of(true)),
                new LogEntrySpec(
                        Severity.ERROR,
                        "ERROR",
                        "g1.bytes",
                        Value.of(new byte[] {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF})),
                new LogEntrySpec(
                        Severity.FATAL,
                        "FATAL",
                        "g1.slice",
                        Value.of(
                                Value.of("elem1"),
                                Value.of(42L),
                                Value.of(Value.of(false)))),
                new LogEntrySpec(
                        Severity.INFO,
                        "INFO",
                        "g1.map",
                        Value.of(
                                KeyValue.of("msg", Value.of("nested map")),
                                KeyValue.of("tags", Value.of(Value.of("vip"), Value.of(7L))),
                                KeyValue.of("inner", Value.of(KeyValue.of("ok", Value.of(true)))))),
                new LogEntrySpec(Severity.INFO, "INFO", "g1.empty", null));

        for (int i = 0; i < entries.size(); i++) {
            LogEntrySpec e = entries.get(i);
            LogRecordBuilder rec = logger.logRecordBuilder()
                    .setTimestamp(BASE_TS_NS + i * 1_000_000L, TimeUnit.NANOSECONDS)
                    .setObservedTimestamp(BASE_TS_NS + i * 1_000_000L + 500_000L, TimeUnit.NANOSECONDS)
                    .setSeverity(e.sev())
                    .setEventName(e.eventName())
                    .setAttribute("entry.idx", (long) i);
            if (!e.sevText().isEmpty()) {
                rec.setSeverityText(e.sevText());
            }
            if (e.body() != null) {
                rec.setBody(e.body());
            }
            rec.emit();
        }
    }

    // G2: Trace-Correlated Logs (active sampled span, active unsampled span, root context).
    private static void scenarioG2(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.g2");
        Logger logger = otel.getLogsBridge().get("conformance.g2");

        // 1. Inside active sampled span
        Span span = tracer.spanBuilder("g2.sampled.span").startSpan();
        Context sampledCtx = Context.root().with(span);
        logger.logRecordBuilder()
                .setContext(sampledCtx)
                .setTimestamp(1_700_000_000_001_000_000L, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.INFO)
                .setEventName("g2.sampled")
                .setBody("inside sampled span")
                .emit();
        span.end();

        // 2. Inside active unsampled valid SpanContext
        SpanContext unsampledSc = SpanContext.create(
                "620102030405060708090a0b0c0d0e0f",
                "6201020304050607",
                TraceFlags.getDefault(),
                TraceState.getDefault());
        Context unsampledCtx = Context.root().with(Span.wrap(unsampledSc));
        logger.logRecordBuilder()
                .setContext(unsampledCtx)
                .setTimestamp(1_700_000_000_002_000_000L, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.WARN)
                .setEventName("g2.unsampled")
                .setBody("inside unsampled span")
                .emit();

        // 3. Outside any span (Context.root())
        logger.logRecordBuilder()
                .setContext(Context.root())
                .setTimestamp(1_700_000_000_003_000_000L, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.ERROR)
                .setEventName("g2.no_span")
                .setBody("outside span")
                .emit();
    }

    // G3: LoggerConfigurator Filtering:
    // default_config: { minimum_severity: info }
    // noisy.* -> enabled: false
    // audit.* -> minimum_severity: debug
    // sampled.* -> trace_based: true
    private static void scenarioG3(OpenTelemetry otel, Runnable flush) {
        Tracer tracer = otel.getTracerProvider().get("conformance.g3");

        Logger defLog = otel.getLogsBridge().get("app.default");
        Logger noisyLog = otel.getLogsBridge().get("noisy.worker");
        Logger auditLog = otel.getLogsBridge().get("audit.trail");
        Logger sampledLog = otel.getLogsBridge().get("sampled.api");

        // app.default (minimum_severity: info): DEBUG dropped; INFO, WARN, UNSPECIFIED(0) kept.
        emitG3(defLog, Context.root(), Severity.DEBUG, "g3.default.debug", "default debug dropped");
        emitG3(defLog, Context.root(), Severity.INFO, "g3.default.info", "default info kept");
        emitG3(defLog, Context.root(), Severity.WARN, "g3.default.warn", "default warn kept");
        emitG3(defLog, Context.root(), Severity.UNDEFINED_SEVERITY_NUMBER, "g3.default.unspec", "default unspec kept");

        // noisy.worker (enabled: false): all dropped.
        emitG3(noisyLog, Context.root(), Severity.INFO, "g3.noisy.info", "noisy info dropped");
        emitG3(noisyLog, Context.root(), Severity.ERROR, "g3.noisy.error", "noisy error dropped");
        emitG3(noisyLog, Context.root(), Severity.UNDEFINED_SEVERITY_NUMBER, "g3.noisy.unspec", "noisy unspec dropped");

        // audit.trail (minimum_severity: debug): DEBUG, INFO, UNSPECIFIED kept.
        emitG3(auditLog, Context.root(), Severity.DEBUG, "g3.audit.debug", "audit debug kept");
        emitG3(auditLog, Context.root(), Severity.INFO, "g3.audit.info", "audit info kept");
        emitG3(auditLog, Context.root(), Severity.UNDEFINED_SEVERITY_NUMBER, "g3.audit.unspec", "audit unspec kept");

        // sampled.api (trace_based: true): sampled-span & trace-less kept; unsampled-span dropped.
        Span span = tracer.spanBuilder("g3.sampled.span").startSpan();
        Context sampledCtx = Context.root().with(span);
        emitG3(sampledLog, sampledCtx, Severity.INFO, "g3.sampled.with_sampled_span", "sampled kept");
        span.end();

        SpanContext unsampledSc = SpanContext.create(
                "630102030405060708090a0b0c0d0e0f",
                "6301020304050607",
                TraceFlags.getDefault(),
                TraceState.getDefault());
        Context unsampledCtx = Context.root().with(Span.wrap(unsampledSc));
        emitG3(sampledLog, unsampledCtx, Severity.ERROR, "g3.sampled.with_unsampled_span", "unsampled dropped");
        emitG3(sampledLog, Context.root(), Severity.INFO, "g3.sampled.no_span", "no span kept");
    }

    private static void emitG3(Logger logger, Context ctx, Severity sev, String eventName, String body) {
        logger.logRecordBuilder()
                .setContext(ctx)
                .setTimestamp(BASE_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(sev)
                .setEventName(eventName)
                .setBody(body)
                .emit();
    }

    // G4: Log Attribute Limits (attribute_count_limit=2, attribute_value_length_limit=8; 200-char body exempt).
    private static void scenarioG4(OpenTelemetry otel, Runnable flush) {
        Logger logger = otel.getLogsBridge().get("conformance.g4");

        String longBody = "B".repeat(200);
        String longVal = "v".repeat(30);

        logger.logRecordBuilder()
                .setTimestamp(BASE_TS_NS, TimeUnit.NANOSECONDS)
                .setSeverity(Severity.WARN)
                .setSeverityText("WARN")
                .setEventName("g4.limits")
                .setBody(longBody)
                .setAttribute("k1", "11111111" + longVal)
                .setAttribute("k2", "22222222" + longVal)
                .setAttribute("k3.drop", "33333333" + longVal)
                .setAttribute("k4.drop", "44444444" + longVal)
                .setAttribute("k5.drop", "55555555" + longVal)
                .emit();
    }
}
