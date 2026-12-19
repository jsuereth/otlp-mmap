package com.github.jsuereth.otlp.mmap.bench;

import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import io.opentelemetry.instrumentation.runtimetelemetry.RuntimeTelemetry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies the official OpenTelemetry Java {@link RuntimeTelemetry} instrumentation library
 * works end-to-end against {@link MmapOpenTelemetry} via the standard {@code OpenTelemetry} API.
 */
class RuntimeTelemetryIntegrationTest {

    @Test
    void officialRuntimeTelemetryEmitsStandardJvmMetricsIntoMmap(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("jvm_runtime_telemetry.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("jvm-runtime-test")
                .asyncMetricIntervalMs(60_000L)
                .build();
             RuntimeTelemetry runtimeTelemetry = RuntimeTelemetry.create(otel)) {

            assertNotNull(runtimeTelemetry);

            // Trigger GC so jvm.gc.duration histogram listener can observe a GC notification
            System.gc();

            // Collect 3 passes to exercise both initial observation and subsequent delta passes
            otel.flush();
            otel.flush();
            otel.flush();

            MmapFile mf = otel.mmapFile();
            Map<String, List<Codec02.MetricRow>> byName = groupByMetricName(mf, drainMetricRows(mf));

            // Verify core standard OTel JVM runtime metrics are emitted
            Set<String> expectedCore = Set.of(
                    "jvm.memory.used",
                    "jvm.memory.committed",
                    "jvm.memory.limit",
                    "jvm.thread.count",
                    "jvm.class.loaded",
                    "jvm.class.unloaded",
                    "jvm.class.count",
                    "jvm.cpu.time",
                    "jvm.cpu.count",
                    "jvm.cpu.recent_utilization"
            );
            for (String metricName : expectedCore) {
                assertTrue(
                        byName.containsKey(metricName) && !byName.get(metricName).isEmpty(),
                        "Expected official RuntimeTelemetry metric '" + metricName + "' in .otlp, got: " + byName.keySet());
            }

            // Multi-tick delta sum check: jvm.cpu.count is constant (availableProcessors()),
            // so across 3 collection passes the sum of emitted deltas must equal availableProcessors()
            // (not 3x availableProcessors()!).
            long cpuCountSum = byName.get("jvm.cpu.count").stream()
                    .mapToLong(Codec02.MetricRow::valueBits)
                    .sum();
            assertEquals(
                    Runtime.getRuntime().availableProcessors(),
                    cpuCountSum,
                    "jvm.cpu.count cumulative delta sum must not inflate across passes");

            // jvm.memory.used cumulative delta sum across all pools must remain positive
            long memUsedSum = byName.get("jvm.memory.used").stream()
                    .mapToLong(Codec02.MetricRow::valueBits)
                    .sum();
            assertTrue(memUsedSum > 0L, "jvm.memory.used total must be > 0, got " + memUsedSum);

            // Zero dropped frames
            assertEquals(0L, mf.totalDroppedFrames(), "expected zero dropped frames");
        }
    }

    @Test
    void officialRuntimeTelemetryPeriodicCollectionPublishesWithoutManualFlush(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("jvm_runtime_periodic.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("jvm-runtime-periodic-test")
                .asyncMetricIntervalMs(50L)
                .build();
             RuntimeTelemetry rt = RuntimeTelemetry.create(otel)) {
            assertNotNull(rt);

            // Wait for background async collector ticks without calling otel.flush()
            long deadline = System.nanoTime() + 3_000_000_000L;
            Map<String, List<Codec02.MetricRow>> byName = new HashMap<>();
            while (System.nanoTime() < deadline) {
                Thread.sleep(60L);
                MmapFile mf = otel.mmapFile();
                for (var entry : groupByMetricName(mf, drainMetricRows(mf)).entrySet()) {
                    byName.computeIfAbsent(entry.getKey(), _ -> new ArrayList<>()).addAll(entry.getValue());
                }
                if (byName.containsKey("jvm.memory.used") && byName.containsKey("jvm.thread.count")) {
                    break;
                }
            }

            assertTrue(
                    byName.containsKey("jvm.memory.used") && byName.containsKey("jvm.thread.count"),
                    "Expected periodic async collection to publish JVM metrics without manual flush, got: " + byName.keySet());
        }
    }

    private static Map<String, List<Codec02.MetricRow>> groupByMetricName(MmapFile mf, List<Codec02.MetricRow> rows) {
        Map<String, List<Codec02.MetricRow>> out = new HashMap<>();
        for (Codec02.MetricRow row : rows) {
            DictionaryCodec.MetricRefEntry meta = (DictionaryCodec.MetricRefEntry) mf.dictionary().readEntry(row.metricRef());
            String name = ((DictionaryCodec.StringEntry) mf.dictionary().readEntry(meta.nameRef())).value();
            out.computeIfAbsent(name, _ -> new ArrayList<>()).add(row);
        }
        return out;
    }

    private static List<Codec02.MetricRow> drainMetricRows(MmapFile mf) {
        List<Codec02.MetricRow> out = new ArrayList<>();
        var desc = mf.layout().metricsLane();
        long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
        SpscShard.FrameHandler handler = (c, s, p) -> {
            assertEquals(SIGNAL_METRICS, s);
            if (c == CODEC_COLUMNAR_SOA) {
                out.addAll(Codec02.decodeMetricsPayload(p, 0L, p.byteSize()));
            } else {
                Codec01.Measurement m = Codec01.decodeMeasurementPayload(p, 0L, p.byteSize());
                out.add(new Codec02.MetricRow(m.metricRef(), m.timeUnixNano(), m.isDouble(), m.valueBits(),
                        m.noRecordedValue(), m.attrSetRef(), m.spanContext(), m.attributes()));
            }
        };
        for (int i = 0; i < desc.numSpscShards(); i++) {
            var r = new SpscShard.Reader(mf.segment(), desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
            r.drain(handler, 1024 * 1024L);
        }
        var m = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
        m.drain(handler, 1024 * 1024L);
        return out;
    }
}
