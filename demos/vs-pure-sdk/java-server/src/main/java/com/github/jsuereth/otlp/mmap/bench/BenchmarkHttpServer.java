package com.github.jsuereth.otlp.mmap.bench;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Logger;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.instrumentation.runtimetelemetry.RuntimeTelemetry;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Pure Java 25 HTTP server for head-to-head comparison of:
 *   - OTEL_MODE=pure : Traditional OpenTelemetry Java SDK (OTLP/gRPC batching)
 *   - OTEL_MODE=mmap : OTLP-MMAP v2 Pure Java FFM SDK + out-of-band collector sidecar
 *
 * Endpoints:
 *   - GET /health         : uninstrumented readiness probe
 *   - GET /hello          : lightweight greeting emitting Span + Counter + Histogram + Log
 *   - GET /fib?n=15       : recursive Fibonacci emitting Span + Counter + Histogram + Log
 *   - GET /fib/<n>        : path-param alias for /fib?n=<n>
 *   - GET/POST /flush     : triggers SDK forceFlush (for clean benchmark verification)
 */
public final class BenchmarkHttpServer {

    private static final AttributeKey<String> HTTP_METHOD = AttributeKey.stringKey("http.request.method");
    private static final AttributeKey<String> HTTP_ROUTE = AttributeKey.stringKey("http.route");
    private static final AttributeKey<Long> HTTP_STATUS = AttributeKey.longKey("http.response.status_code");
    private static final AttributeKey<Long> FIB_N = AttributeKey.longKey("fib.n");
    private static final AttributeKey<Long> FIB_RESULT = AttributeKey.longKey("fib.result");

    private static final Attributes HELLO_METRIC_ATTRS = Attributes.of(
            HTTP_METHOD, "GET",
            HTTP_ROUTE, "/hello",
            HTTP_STATUS, 200L);

    private static final Attributes FIB_METRIC_ATTRS = Attributes.of(
            HTTP_METHOD, "GET",
            HTTP_ROUTE, "/fib",
            HTTP_STATUS, 200L);

    private static final byte[] OK_BYTES = "ok\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] HELLO_BYTES = "Hello, World!\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FLUSHED_BYTES = "flushed\n".getBytes(StandardCharsets.UTF_8);

    private BenchmarkHttpServer() {}

    public static void main(String[] args) throws Exception {
        String mode = env("OTEL_MODE", "mmap").toLowerCase(Locale.ROOT);
        int port = envInt("HTTP_PORT", 8080);
        int threads = envInt("HTTP_THREADS", 16);
        String serviceName = env("OTEL_SERVICE_NAME", "bench-java-" + mode);
        String instanceId = env("HOSTNAME", "java-" + mode);
        long metricIntervalMs = envLong("OTEL_METRIC_EXPORT_INTERVAL_MS", 1000L);
        boolean enableRuntimeMetrics = envBool("OTLP_MMAP_ENABLE_RUNTIME_METRICS", true);

        OtelHandle handle;
        if ("pure".equals(mode)) {
            String endpoint = env("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317");
            long bspDelayMs = envLong("OTEL_BSP_SCHEDULE_DELAY_MS", 1000L);
            long blrpDelayMs = envLong("OTEL_BLRP_SCHEDULE_DELAY_MS", 1000L);
            System.out.printf("Starting Java Benchmark Server: mode=pure endpoint=%s port=%d threads=%d runtimeMetrics=%b%n",
                    endpoint, port, threads, enableRuntimeMetrics);
            handle = PureOtelFactory.create(
                    serviceName, instanceId, endpoint, bspDelayMs, metricIntervalMs, blrpDelayMs);
        } else if ("mmap".equals(mode)) {
            String mmapFile = env("OTLP_MMAP_FILE", "/otlp/export/java.otlp");
            String preset = env("OTLP_MMAP_PRESET", "standard");
            System.out.printf("Starting Java Benchmark Server: mode=mmap file=%s preset=%s port=%d threads=%d runtimeMetrics=%b%n",
                    mmapFile, preset, port, threads, enableRuntimeMetrics);
            handle = MmapOtelFactory.create(serviceName, instanceId, mmapFile, preset, metricIntervalMs);
        } else {
            throw new IllegalArgumentException("Unsupported OTEL_MODE=" + mode + " (expected 'pure' or 'mmap')");
        }

        OpenTelemetry otel = handle.openTelemetry();
        RuntimeTelemetry runtimeTelemetry = enableRuntimeMetrics ? RuntimeTelemetry.create(otel) : null;
        Tracer tracer = otel.getTracer("bench.http.server", "0.2.0");
        Meter meter = otel.getMeter("bench.http.server");
        Logger logger = otel.getLogsBridge().get("bench.http.server");

        LongCounter requestsCounter = meter.counterBuilder("http.server.requests")
                .setDescription("Total HTTP requests handled")
                .setUnit("{request}")
                .build();
        DoubleHistogram durationHistogram = meter.histogramBuilder("http.server.duration_ms")
                .setDescription("HTTP request handling duration in milliseconds")
                .setUnit("ms")
                .build();

        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 1024);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        server.setExecutor(executor);

        server.createContext("/health", exchange -> sendResponse(exchange, 200, OK_BYTES));

        server.createContext("/flush", exchange -> {
            handle.flush();
            sendResponse(exchange, 200, FLUSHED_BYTES);
        });

        server.createContext("/hello", exchange -> {
            long startNs = System.nanoTime();
            Span span = tracer.spanBuilder("GET /hello")
                    .setSpanKind(SpanKind.SERVER)
                    .setAttribute(HTTP_METHOD, "GET")
                    .setAttribute(HTTP_ROUTE, "/hello")
                    .setAttribute(HTTP_STATUS, 200L)
                    .startSpan();
            try (Scope _ = span.makeCurrent()) {
                span.addEvent("request.handled");
                span.setStatus(StatusCode.OK);
                logger.logRecordBuilder()
                        .setSeverity(Severity.INFO)
                        .setSeverityText("INFO")
                        .setBody("handled GET /hello")
                        .setAttribute(HTTP_ROUTE, "/hello")
                        .setAttribute(HTTP_STATUS, 200L)
                        .emit();
                sendResponse(exchange, 200, HELLO_BYTES);
            } finally {
                span.end();
                double durationMs = (System.nanoTime() - startNs) / 1_000_000.0;
                requestsCounter.add(1L, HELLO_METRIC_ATTRS);
                durationHistogram.record(durationMs, HELLO_METRIC_ATTRS);
            }
        });

        server.createContext("/fib", exchange -> {
            long startNs = System.nanoTime();
            int n = parseFibN(exchange);
            Span span = tracer.spanBuilder("GET /fib")
                    .setSpanKind(SpanKind.SERVER)
                    .setAttribute(HTTP_METHOD, "GET")
                    .setAttribute(HTTP_ROUTE, "/fib")
                    .setAttribute(HTTP_STATUS, 200L)
                    .setAttribute(FIB_N, (long) n)
                    .startSpan();
            try (Scope _ = span.makeCurrent()) {
                long result = fib(n);
                span.setAttribute(FIB_RESULT, result);
                span.addEvent("fib.computed");
                span.setStatus(StatusCode.OK);
                logger.logRecordBuilder()
                        .setSeverity(Severity.INFO)
                        .setSeverityText("INFO")
                        .setBody("computed fib(" + n + ")=" + result)
                        .setAttribute(HTTP_ROUTE, "/fib")
                        .setAttribute(HTTP_STATUS, 200L)
                        .setAttribute(FIB_N, (long) n)
                        .emit();
                byte[] body = ("Fibonacci(" + n + ") = " + result + "\n").getBytes(StandardCharsets.UTF_8);
                sendResponse(exchange, 200, body);
            } finally {
                span.end();
                double durationMs = (System.nanoTime() - startNs) / 1_000_000.0;
                requestsCounter.add(1L, FIB_METRIC_ATTRS);
                durationHistogram.record(durationMs, FIB_METRIC_ATTRS);
            }
        });

        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(1);
            executor.shutdown();
            if (runtimeTelemetry != null) {
                runtimeTelemetry.close();
            }
            handle.close();
            shutdownLatch.countDown();
        }, "shutdown-hook"));

        server.start();
        System.out.printf("Java Benchmark Server READY on :%d (mode=%s)%n", port, mode);
        System.out.flush();
        shutdownLatch.await();
    }

    private static int parseFibN(HttpExchange exchange) {
        int n = 15;
        String query = exchange.getRequestURI().getQuery();
        if (query != null && !query.isEmpty()) {
            for (String part : query.split("&")) {
                if (part.startsWith("n=")) {
                    try {
                        n = Integer.parseInt(part.substring(2));
                    } catch (NumberFormatException ignored) {
                        n = 15;
                    }
                    break;
                }
            }
        } else {
            String path = exchange.getRequestURI().getPath();
            if (path != null && path.startsWith("/fib/") && path.length() > 5) {
                try {
                    n = Integer.parseInt(path.substring(5));
                } catch (NumberFormatException ignored) {
                    n = 15;
                }
            }
        }
        return Math.max(0, Math.min(30, n));
    }

    private static long fib(int n) {
        if (n <= 1) {
            return n;
        }
        return fib(n - 1) + fib(n - 2);
    }

    private static void sendResponse(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
        }
    }

    private static String env(String key, String defaultVal) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultVal : v;
    }

    private static int envInt(String key, int defaultVal) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultVal : Integer.parseInt(v.trim());
    }

    private static long envLong(String key, long defaultVal) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? defaultVal : Long.parseLong(v.trim());
    }

    private static boolean envBool(String key, boolean defaultVal) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) {
            return defaultVal;
        }
        String norm = v.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(norm) || "1".equals(norm) || "yes".equals(norm)) {
            return true;
        }
        if ("false".equals(norm) || "0".equals(norm) || "no".equals(norm)) {
            return false;
        }
        return defaultVal;
    }
}
