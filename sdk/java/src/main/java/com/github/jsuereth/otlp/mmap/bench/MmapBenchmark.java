package com.github.jsuereth.otlp.mmap.bench;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import com.github.jsuereth.otlp.mmap.otel.MmapLoggerProvider;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Zero-dependency micro-benchmark measuring steady-state throughput (ops/sec) and JVM heap allocations
 * (bytes/op via {@code com.sun.management.ThreadMXBean}) across SPSC, MPSC, Codec 0x01/0x02,
 * OpenTelemetry API, and Java Virtual Threads.
 */
public final class MmapBenchmark {

    private MmapBenchmark() {}

    public static void main(String[] args) throws Exception {
        int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 1_000_000;
        Path dir = Files.createTempDirectory("otlp-mmap-bench");
        try {
            System.out.printf("=== OTLP-MMAP v2 Java 25 FFM Micro-Benchmarks (N = %,d) ===%n", iterations);
            benchRawSpscMeasurement01(dir.resolve("spsc01.otlp"), iterations);
            benchRawMpscMeasurement01(dir.resolve("mpsc01.otlp"), iterations);
            benchOtelCounterColumnar02(dir.resolve("otel-counter02.otlp"), iterations);
            benchOtelCounterDirect01(dir.resolve("otel-counter01.otlp"), iterations);
            benchOtelSpanLifecycle(dir.resolve("otel-span.otlp"), iterations / 5);
            benchOtelLogEmit(dir.resolve("otel-log.otlp"), iterations / 5);
            benchVirtualThreadsMpsc(dir.resolve("vthreads.otlp"), 16, iterations / 16);
            benchPlatformThreads16Counter02(dir.resolve("mt16-counter02.otlp"), 16, iterations / 4);
        } finally {
            try (var s = Files.list(dir)) {
                s.forEach(p -> { try { Files.deleteIfExists(p); } catch (Exception ignored) {} });
            }
            Files.deleteIfExists(dir);
        }
    }

    private static void benchRawSpscMeasurement01(Path path, int n) throws Exception {
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(4)
                .metricsSpscCap(1024 * 1024L)
                .metricsMpscCap(1024 * 1024L)
                .columnarMetrics(false)
                .build();
        try (MmapFile file = MmapFile.create(path, cfg)) {
            int metricRef = setupMetric(file);
            int attrSetRef = setupAttrSet(file);

            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(file, stop);
            try {
                // Warmup
                for (int i = 0; i < 100_000; i++) {
                    file.writeMeasurement01Fast(metricRef, 1_700_000_001_000_000_000L + i, false, 1L, attrSetRef, null);
                }
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) {
                    file.writeMeasurement01Fast(metricRef, 1_700_000_001_000_000_000L + i, false, 1L, attrSetRef, null);
                }
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("Raw SPSC Codec 0x01 Measurement (attr_set_ref)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchRawMpscMeasurement01(Path path, int n) throws Exception {
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(2 * 1024 * 1024L)
                .columnarMetrics(false)
                .build();
        try (MmapFile file = MmapFile.create(path, cfg)) {
            int metricRef = setupMetric(file);
            int attrSetRef = setupAttrSet(file);

            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(file, stop);
            try {
                for (int i = 0; i < 100_000; i++) {
                    file.writeMeasurement01Fast(metricRef, 1_700_000_001_000_000_000L + i, false, 1L, attrSetRef, null);
                }
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) {
                    file.writeMeasurement01Fast(metricRef, 1_700_000_001_000_000_000L + i, false, 1L, attrSetRef, null);
                }
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("Raw Aeron MPSC Codec 0x01 Measurement (S=0)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchOtelCounterColumnar02(Path path, int n) throws Exception {
        MmapConfig cfg = MmapConfig.standard8MiB();
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path).serviceName("bench").config(cfg).build()) {
            LongCounter counter = otel.getMeter("bench").counterBuilder("bench.req").build();
            Attributes attrs = Attributes.of(AttributeKey.stringKey("http.method"), "GET");
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(otel.mmapFile(), stop);
            try {
                for (int i = 0; i < 50_000; i++) counter.add(1L, attrs);
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) counter.add(1L, attrs);
                otel.flush();
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("OTel API LongCounter.add (Codec 0x02 SoA)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchOtelCounterDirect01(Path path, int n) throws Exception {
        MmapConfig cfg = MmapConfig.builder().columnarMetrics(false).build();
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path).serviceName("bench").config(cfg).build()) {
            LongCounter counter = otel.getMeter("bench").counterBuilder("bench.req").build();
            Attributes attrs = Attributes.of(AttributeKey.stringKey("http.method"), "GET");
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(otel.mmapFile(), stop);
            try {
                for (int i = 0; i < 50_000; i++) counter.add(1L, attrs);
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) counter.add(1L, attrs);
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("OTel API LongCounter.add (Codec 0x01 direct)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchOtelSpanLifecycle(Path path, int n) throws Exception {
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path).serviceName("bench").build()) {
            Tracer tracer = otel.getTracer("bench");
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startTracesDrainer(otel.mmapFile(), stop);
            try {
                for (int i = 0; i < 10_000; i++) {
                    Span s = tracer.spanBuilder("op").startSpan();
                    s.setStatus(StatusCode.OK);
                    s.end();
                }
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) {
                    Span s = tracer.spanBuilder("op").startSpan();
                    s.end();
                }
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("OTel API Span start+end (Codec 0x01)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchOtelLogEmit(Path path, int n) throws Exception {
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path).serviceName("bench").build()) {
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("bench");
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startLogsDrainer(otel.mmapFile(), stop);
            try {
                for (int i = 0; i < 10_000; i++) {
                    logger.logRecordBuilder().setSeverity(Severity.INFO).setBody("hello").emit();
                }
                long allocBefore = threadAllocatedBytes();
                long t0 = System.nanoTime();
                for (int i = 0; i < n; i++) {
                    logger.logRecordBuilder().setSeverity(Severity.INFO).setBody("hello").emit();
                }
                long elapsed = System.nanoTime() - t0;
                long allocAfter = threadAllocatedBytes();
                report("OTel API LogRecord emit (Codec 0x01)", n, elapsed, allocAfter - allocBefore);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchVirtualThreadsMpsc(Path path, int threads, int perThread) throws Exception {
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(4)
                .metricsMpscCap(4 * 1024 * 1024L)
                .columnarMetrics(false)
                .build();
        try (MmapFile file = MmapFile.create(path, cfg)) {
            int metricRef = setupMetric(file);
            int attrSetRef = setupAttrSet(file);
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(file, stop);
            try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
                CountDownLatch latch = new CountDownLatch(threads);
                long t0 = System.nanoTime();
                for (int t = 0; t < threads; t++) {
                    exec.submit(() -> {
                        try {
                            for (int i = 0; i < perThread; i++) {
                                file.writeMeasurement01Fast(metricRef, 1_700_000_001_000_000_000L + i, false, 1L, attrSetRef, null);
                            }
                        } finally {
                            latch.countDown();
                        }
                    });
                }
                latch.await();
                long elapsed = System.nanoTime() - t0;
                report("Virtual Threads (" + threads + " VT -> MPSC 0x01)", threads * perThread, elapsed, -1L);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static void benchPlatformThreads16Counter02(Path path, int threads, int perThread) throws Exception {
        MmapConfig cfg = MmapConfig.standard8MiB();
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path).serviceName("bench").config(cfg).build()) {
            LongCounter counter = otel.getMeter("bench").counterBuilder("bench.req").build();
            Attributes attrs = Attributes.of(AttributeKey.stringKey("http.method"), "GET");
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread drainer = startMetricsDrainer(otel.mmapFile(), stop);
            try {
                for (int i = 0; i < 50_000; i++) counter.add(1L, attrs);
                CountDownLatch start = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(threads);
                for (int t = 0; t < threads; t++) {
                    Thread.ofPlatform().daemon().start(() -> {
                        try {
                            start.await();
                            for (int i = 0; i < perThread; i++) {
                                counter.add(1L, attrs);
                            }
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        } finally {
                            done.countDown();
                        }
                    });
                }
                long t0 = System.nanoTime();
                start.countDown();
                done.await();
                otel.flush();
                long elapsed = System.nanoTime() - t0;
                report("16 Platform Threads Counter.add (Codec 0x02)", threads * perThread, elapsed, -1L);
            } finally {
                stop.set(true);
                drainer.join(2000L);
            }
        }
    }

    private static int setupMetric(MmapFile file) {
        var dict = file.dictionary();
        int res = dict.internResource(new DictionaryCodec.ResourceEntry(0, 0, List.of(), List.of()));
        int scope = dict.internScope(new DictionaryCodec.ScopeEntry(res, dict.internString("bench"), 0, 0, 0, List.of()));
        return dict.internMetric(new DictionaryCodec.MetricRefEntry(
                scope, dict.internString("bench.m"), 0, 0, 0L,
                TEMPORALITY_DELTA, AGG_FLAG_IS_MONOTONIC, DictionaryCodec.SumConfig.INSTANCE, new int[0], List.of()));
    }

    private static int setupAttrSet(MmapFile file) {
        var dict = file.dictionary();
        int k = dict.internString("http.method");
        return dict.internAttributeSet(List.of(new AnyValue.TlvAttr(k, AnyValue.ofString("GET"))));
    }

    private static Thread startMetricsDrainer(MmapFile file, AtomicBoolean stop) {
        return startLaneDrainer(file, file.layout().metricsLane(), stop);
    }

    private static Thread startTracesDrainer(MmapFile file, AtomicBoolean stop) {
        return startLaneDrainer(file, file.layout().tracesLane(), stop);
    }

    private static Thread startLogsDrainer(MmapFile file, AtomicBoolean stop) {
        return startLaneDrainer(file, file.layout().logsLane(), stop);
    }

    private static Thread startLaneDrainer(
            MmapFile file, com.github.jsuereth.otlp.mmap.transport.FileHeaderLayout.LaneDescriptorData desc, AtomicBoolean stop) {
        var seg = file.segment();
        SpscShard.Reader[] spsc = new SpscShard.Reader[desc.numSpscShards()];
        long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
        for (int i = 0; i < spsc.length; i++) {
            spsc[i] = new SpscShard.Reader(seg, desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
        }
        MpscShard.Reader mpsc = new MpscShard.Reader(seg, desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
        SpscShard.FrameHandler noop = (c, s, p) -> {};
        return Thread.ofPlatform().daemon().name("bench-drainer").start(() -> {
            while (!stop.get()) {
                int drained = 0;
                for (SpscShard.Reader r : spsc) {
                    drained += r.drain(noop, 256 * 1024L);
                }
                drained += mpsc.drain(noop, 256 * 1024L);
                if (drained == 0) {
                    Thread.onSpinWait();
                }
            }
        });
    }

    private static long threadAllocatedBytes() {
        var bean = ManagementFactory.getThreadMXBean();
        if (bean instanceof com.sun.management.ThreadMXBean sunBean && sunBean.isThreadAllocatedMemorySupported()) {
            return sunBean.getCurrentThreadAllocatedBytes();
        }
        return -1L;
    }

    private static void report(String label, int ops, long elapsedNs, long allocBytes) {
        double secs = elapsedNs / 1e9;
        double opsPerSec = ops / secs;
        double nsPerOp = (double) elapsedNs / ops;
        String allocStr = allocBytes >= 0 ? String.format("%.1f B/op", (double) allocBytes / ops) : "n/a";
        System.out.printf("  %-48s | %,12.0f ops/s | %6.1f ns/op | alloc: %s%n", label, opsPerSec, nsPerOp, allocStr);
    }
}
