package com.github.jsuereth.otlp.mmap.demo;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import com.github.jsuereth.otlp.mmap.otel.MmapLoggerProvider;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Polyglot Demo Container producer honoring the OTLP-MMAP v2 E2E Demo Contract.
 */
public final class MmapDemoApp {

    private static final String LANG = "java";
    private static final AttributeKey<String> DEMO_LANG = AttributeKey.stringKey("demo.lang");
    private static final AttributeKey<Long> DEMO_SEQ = AttributeKey.longKey("demo.seq");
    private static final AttributeKey<String> HTTP_METHOD = AttributeKey.stringKey("http.method");

    private MmapDemoApp() {}

    public static void main(String[] args) throws Exception {
        String filePath = env("OTLP_MMAP_FILE", "/otlp/export/telemetry.otlp");
        String serviceName = env("OTLP_MMAP_DEMO_SERVICE", "demo-java");
        int numSpans = envInt("OTLP_MMAP_DEMO_SPANS", 50);
        int numMetrics = envInt("OTLP_MMAP_DEMO_METRICS", 100);
        int numLogs = envInt("OTLP_MMAP_DEMO_LOGS", 50);
        String mode = env("OTLP_MMAP_DEMO_MODE", "normal").toLowerCase(java.util.Locale.ROOT);
        int durationSecs = envInt("OTLP_MMAP_DEMO_DURATION_SECS", 10);
        String readyFile = System.getenv("OTLP_MMAP_DEMO_READY_FILE");

        MmapConfig config = MmapConfig.standard8MiB();
        MmapOpenTelemetry otel = MmapOpenTelemetry.builder(Path.of(filePath))
                .serviceName(serviceName)
                .config(config)
                .build();

        Tracer tracer = otel.getTracer("otlp.mmap.demo", "0.2.0");
        Meter meter = otel.getMeter("otlp.mmap.demo");
        MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("otlp.mmap.demo");

        LongCounter requestsCounter = meter.counterBuilder("demo.requests")
                .setDescription("Demo request counter")
                .setUnit("{req}")
                .build();
        DoubleHistogram latencyHistogram = meter.histogramBuilder("demo.latency_ms")
                .setDescription("Demo request latency")
                .setUnit("ms")
                .build();

        Attributes metricAttrs = Attributes.of(DEMO_LANG, LANG, HTTP_METHOD, "GET");

        switch (mode) {
            case "crash" -> {
                emitSpans(tracer, numSpans, 0);
                emitLogs(logger, numLogs, 0);
                emitMetrics(requestsCounter, latencyHistogram, metricAttrs, numMetrics, 0);
                // Traces and Logs are already crash-immediately committed via Codec 0x01;
                // nudge wakeup doorbell without transitioning producer_state to CLOSED
                otel.mmapFile().wakeup().forceNotify();
                if (readyFile != null && !readyFile.isEmpty()) {
                    Path rf = Path.of(readyFile);
                    Path parent = rf.toAbsolutePath().getParent();
                    if (parent != null) {
                        Files.createDirectories(parent);
                    }
                    Files.writeString(rf, "READY_FOR_SIGKILL\n");
                }
                System.out.println("READY_FOR_SIGKILL");
                System.out.flush();
                Thread.sleep(30_000L);
                otel.close();
            }
            case "sustained" -> {
                long deadlineNs = System.nanoTime() + durationSecs * 1_000_000_000L;
                long seq = 0L;
                while (System.nanoTime() < deadlineNs) {
                    long tickStart = System.nanoTime();
                    emitSingleSpan(tracer, seq);
                    emitSingleLog(logger, seq);
                    requestsCounter.add(1L, metricAttrs);
                    latencyHistogram.record(1.0d + (seq % 50L), metricAttrs);
                    seq++;
                    long elapsedMs = (System.nanoTime() - tickStart) / 1_000_000L;
                    long sleepMs = 10L - elapsedMs;
                    if (sleepMs > 0L) {
                        Thread.sleep(sleepMs);
                    }
                }
                otel.flush();
                otel.close();
                System.out.printf("SUSTAINED_DONE spans=%d metrics=%d logs=%d%n", seq, seq, seq);
                System.out.flush();
            }
            default -> {
                emitSpans(tracer, numSpans, 0);
                emitMetrics(requestsCounter, latencyHistogram, metricAttrs, numMetrics, 0);
                emitLogs(logger, numLogs, 0);
                otel.flush();
                otel.close();
                System.out.printf("DEMO_DONE service=%s spans=%d metrics=%d logs=%d%n",
                        serviceName, numSpans, numMetrics, numLogs);
                System.out.flush();
            }
        }
    }

    private static void emitSpans(Tracer tracer, int count, long startSeq) {
        for (int i = 0; i < count; i++) {
            emitSingleSpan(tracer, startSeq + i);
        }
    }

    private static void emitSingleSpan(Tracer tracer, long seq) {
        Span span = tracer.spanBuilder("span-" + seq)
                .setAttribute(DEMO_LANG, LANG)
                .setAttribute(DEMO_SEQ, seq)
                .startSpan();
        span.addEvent("work.done");
        span.setStatus(StatusCode.OK);
        span.end();
    }

    private static void emitMetrics(
            LongCounter counter, DoubleHistogram histogram, Attributes attrs, int count, long startSeq) {
        for (int i = 0; i < count; i++) {
            long idx = startSeq + i;
            counter.add(1L, attrs);
            histogram.record(1.0d + (idx % 50L), attrs);
        }
    }

    private static void emitLogs(MmapLoggerProvider.MmapLogger logger, int count, long startSeq) {
        for (int i = 0; i < count; i++) {
            emitSingleLog(logger, startSeq + i);
        }
    }

    private static void emitSingleLog(MmapLoggerProvider.MmapLogger logger, long seq) {
        logger.logRecordBuilder()
                .setEventName("demo.log")
                .setSeverity(Severity.INFO)
                .setSeverityText("INFO")
                .setBody("hello from " + LANG + " " + seq)
                .setAttribute(DEMO_LANG, LANG)
                .emit();
    }

    private static String env(String key, String defaultVal) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultVal : v;
    }

    private static int envInt(String key, int defaultVal) {
        String v = System.getenv(key);
        if (v == null || v.isEmpty()) {
            return defaultVal;
        }
        return Integer.parseInt(v.trim());
    }
}
