package com.github.jsuereth.otlp.mmap.otel;

import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.OverflowConfig;
import com.github.jsuereth.otlp.mmap.transport.RateLimitedLogger;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

final class ErrorHandlerLoggingTest {

    private static final class CapturingHandler extends Handler {
        final List<LogRecord> records = new CopyOnWriteArrayList<>();

        @Override
        public void publish(LogRecord record) {
            if (record != null) {
                records.add(record);
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
    }

    @Test
    void asyncCallbackExceptionIsLoggedViaJulAndSiblingCallbacksRun(@TempDir Path tmpDir) throws Exception {
        Logger meterLogger = Logger.getLogger(MmapMeterProvider.class.getName());
        CapturingHandler handler = new CapturingHandler();
        boolean prevUseParent = meterLogger.getUseParentHandlers();
        meterLogger.setUseParentHandlers(false);
        meterLogger.addHandler(handler);

        Path mmapPath = tmpDir.resolve("java-err-hooks.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(mmapPath)
                .config(MmapConfig.edge2MiB())
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeterProvider().get("error-hook-test");
            AtomicBoolean healthyRan = new AtomicBoolean(false);

            try (var failingGauge = meter.gaugeBuilder("failing.gauge")
                    .ofLongs()
                    .buildWithCallback(obs -> {
                        throw new IllegalStateException("boom-java-async-callback");
                    });
                 var healthyGauge = meter.gaugeBuilder("healthy.gauge")
                         .ofLongs()
                         .buildWithCallback(obs -> {
                             healthyRan.set(true);
                             obs.record(7L);
                         })) {
                assertNotNull(failingGauge);
                assertNotNull(healthyGauge);
                otel.flush();
            }

            assertTrue(healthyRan.get(), "Sibling async callback must still execute after a throwing callback");
            assertTrue(
                    handler.records.stream().anyMatch(r ->
                            r.getLevel().intValue() >= Level.WARNING.intValue()
                                    && r.getThrown() instanceof IllegalStateException
                                    && "boom-java-async-callback".equals(r.getThrown().getMessage())),
                    "Expected JUL WARNING record capturing throwing async callback, got: " + handler.records);
        } finally {
            meterLogger.removeHandler(handler);
            meterLogger.setUseParentHandlers(prevUseParent);
        }
    }

    @Test
    void malformedEnvConfigLogsWarningsViaJul() {
        Logger resLogger = Logger.getLogger(ResourceDefaults.class.getName());
        Logger ovfLogger = Logger.getLogger(OverflowConfig.class.getName());
        CapturingHandler resHandler = new CapturingHandler();
        CapturingHandler ovfHandler = new CapturingHandler();
        boolean prevResParent = resLogger.getUseParentHandlers();
        boolean prevOvfParent = ovfLogger.getUseParentHandlers();
        resLogger.setUseParentHandlers(false);
        ovfLogger.setUseParentHandlers(false);
        resLogger.addHandler(resHandler);
        ovfLogger.addHandler(ovfHandler);
        try {
            Map<String, String> parsed = ResourceDefaults.parseOtelResourceAttributes("good=1,bad_no_eq,bad.pct=%ZZ");
            assertEquals(Map.of("good", "1"), parsed);
            assertEquals(2, resHandler.records.stream()
                    .filter(r -> r.getLevel().intValue() >= Level.WARNING.intValue())
                    .count(), "Expected 2 JUL WARNINGs for malformed OTEL_RESOURCE_ATTRIBUTES");

            Map<String, String> env = Map.of(
                    "OTLP_MMAP_OVERFLOW_PROFILE", "bogus_profile",
                    "OTLP_MMAP_OVERFLOW_TIMEOUT_MS", "not-a-number");
            OverflowConfig cfg = OverflowConfig.fromEnv(env::get);
            assertNotNull(cfg);
            assertEquals(2, ovfHandler.records.stream()
                    .filter(r -> r.getLevel().intValue() >= Level.WARNING.intValue())
                    .count(), "Expected 2 JUL WARNINGs for invalid overflow env config");
        } finally {
            resLogger.removeHandler(resHandler);
            ovfLogger.removeHandler(ovfHandler);
            resLogger.setUseParentHandlers(prevResParent);
            ovfLogger.setUseParentHandlers(prevOvfParent);
        }
    }

    @Test
    void normalRingSaturationDoesNotSpamJul(@TempDir Path tmpDir) throws Exception {
        Logger tracerLogger = Logger.getLogger(MmapTracerProvider.class.getName());
        CapturingHandler handler = new CapturingHandler();
        boolean prevUseParent = tracerLogger.getUseParentHandlers();
        tracerLogger.setUseParentHandlers(false);
        tracerLogger.addHandler(handler);

        Path mmapPath = tmpDir.resolve("java-ring-full.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .tracesMpscCap(4096L)
                .tracesMaxFrameSize(256)
                .overflowConfig(OverflowConfig.dropAll())
                .build();
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(mmapPath)
                .config(cfg)
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Tracer tracer = otel.getTracerProvider().get("ring-full-test");
            for (int i = 0; i < 300; i++) {
                Span s = tracer.spanBuilder("small-span").startSpan();
                s.end();
            }
            assertTrue(otel.mmapFile().totalDroppedFrames() > 0, "Expected ring saturation drops");
            assertTrue(handler.records.isEmpty(), "Ring saturation must not spam JUL logs: " + handler.records);
        } finally {
            tracerLogger.removeHandler(handler);
            tracerLogger.setUseParentHandlers(prevUseParent);
        }
    }

    @Test
    void repeatedAsyncCallbackExceptionsAreRateLimited(@TempDir Path tmpDir) throws Exception {
        Logger meterLogger = Logger.getLogger(MmapMeterProvider.class.getName());
        CapturingHandler handler = new CapturingHandler();
        boolean prevUseParent = meterLogger.getUseParentHandlers();
        meterLogger.setUseParentHandlers(false);
        meterLogger.addHandler(handler);

        Path mmapPath = tmpDir.resolve("java-rate-limit.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(mmapPath)
                .config(MmapConfig.edge2MiB())
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeterProvider().get("rate-limit-test");
            try (var failingGauge = meter.gaugeBuilder("failing.repeat.gauge")
                    .ofLongs()
                    .buildWithCallback(obs -> {
                        throw new IllegalStateException("repeat-boom");
                    })) {
                assertNotNull(failingGauge);
                for (int i = 0; i < 30; i++) {
                    otel.flush();
                }
            }
            assertEquals(
                    RateLimitedLogger.DEFAULT_RATE_LIMIT_BURST,
                    handler.records.size(),
                    "Expected repeated callback errors to be capped at burst limit, got: " + handler.records.size());
        } finally {
            meterLogger.removeHandler(handler);
            meterLogger.setUseParentHandlers(prevUseParent);
        }
    }

    @Test
    void rateLimitedLoggerReportsSuppressedCountAfterWindow() throws Exception {
        Logger logger = Logger.getLogger("com.github.jsuereth.otlp.mmap.test.RateLimitWindow");
        CapturingHandler handler = new CapturingHandler();
        boolean prevUseParent = logger.getUseParentHandlers();
        logger.setUseParentHandlers(false);
        logger.addHandler(handler);
        try {
            RateLimitedLogger rl = new RateLimitedLogger(logger, java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(25L), 2);
            for (int i = 0; i < 10; i++) {
                rl.logWarning("hot error", null);
            }
            assertEquals(2, handler.records.size(), "Only initial burst should pass within window");

            Thread.sleep(40L);
            rl.logWarning("hot error", null);
            assertEquals(3, handler.records.size(), "One error should pass after window elapses");
            assertTrue(
                    handler.records.get(2).getMessage().contains("suppressed 8 similar errors"),
                    "Expected suppressed count in resumed log message, got: " + handler.records.get(2).getMessage());
        } finally {
            logger.removeHandler(handler);
            logger.setUseParentHandlers(prevUseParent);
        }
    }
}
