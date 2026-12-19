package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.otel.MmapMeterProvider;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableDoubleCounter;
import io.opentelemetry.api.metrics.ObservableDoubleGauge;
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement;
import io.opentelemetry.api.metrics.ObservableDoubleUpDownCounter;
import io.opentelemetry.api.metrics.ObservableLongCounter;
import io.opentelemetry.api.metrics.ObservableLongGauge;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import io.opentelemetry.api.metrics.ObservableLongUpDownCounter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies cumulative-to-delta tracking for asynchronous Sum instruments
 * ({@code ObservableLongCounter}, {@code ObservableDoubleCounter},
 * {@code ObservableLongUpDownCounter}, {@code ObservableDoubleUpDownCounter}),
 * batch callbacks, multi-attribute-set tracking, bounded series caps, and
 * raw last-value passthrough for {@code Observable*Gauge}.
 */
class AsyncSumDeltaTrackingTest {

    private static final AttributeKey<String> POOL_KEY = AttributeKey.stringKey("pool");

    @Test
    void observableCountersEmitExactDeltasAndRejectRegressions(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_counters.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-counter-test")
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.test");

            long[] longSeq = {10L, 10L, 15L, 12L, -5L, 20L};
            AtomicInteger longIdx = new AtomicInteger(0);
            ObservableLongCounter longCounter = meter.counterBuilder("test.obs.long_counter")
                    .buildWithCallback(m -> {
                        int i = longIdx.getAndIncrement();
                        if (i < longSeq.length) {
                            m.record(longSeq[i]);
                        }
                    });

            double[] doubleSeq = {1.5d, 1.5d, 4.0d, 3.0d, Double.NaN, Double.POSITIVE_INFINITY, -1.0d, 6.25d};
            AtomicInteger doubleIdx = new AtomicInteger(0);
            ObservableDoubleCounter doubleCounter = meter.counterBuilder("test.obs.double_counter")
                    .ofDoubles()
                    .buildWithCallback(m -> {
                        int i = doubleIdx.getAndIncrement();
                        if (i < doubleSeq.length) {
                            m.record(doubleSeq[i]);
                        }
                    });

            int passes = Math.max(longSeq.length, doubleSeq.length);
            for (int i = 0; i < passes; i++) {
                otel.flush();
            }
            longCounter.close();
            doubleCounter.close();

            MmapFile mf = otel.mmapFile();
            Map<String, List<Codec02.MetricRow>> byName = groupByMetricName(mf, drainMetricRows(mf));

            List<Long> longDeltas = byName.get("test.obs.long_counter").stream()
                    .map(Codec02.MetricRow::valueBits)
                    .toList();
            assertEquals(List.of(10L, 0L, 5L, 5L), longDeltas);
            assertEquals(20L, longDeltas.stream().mapToLong(Long::longValue).sum());

            List<Double> doubleDeltas = byName.get("test.obs.double_counter").stream()
                    .map(r -> Double.longBitsToDouble(r.valueBits()))
                    .toList();
            assertEquals(List.of(1.5d, 0.0d, 2.5d, 2.25d), doubleDeltas);
            assertEquals(6.25d, doubleDeltas.stream().mapToDouble(Double::doubleValue).sum(), 1e-9);
        }
    }

    @Test
    void observableUpDownCountersEmitSignedDeltasForIncreasesAndDecreases(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_updown.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-updown-test")
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.test");

            long[] longSeq = {10L, 14L, 9L, 9L, -3L};
            AtomicInteger longIdx = new AtomicInteger(0);
            ObservableLongUpDownCounter longUpDown = meter.upDownCounterBuilder("test.obs.long_updown")
                    .buildWithCallback(m -> {
                        int i = longIdx.getAndIncrement();
                        if (i < longSeq.length) {
                            m.record(longSeq[i]);
                        }
                    });

            double[] doubleSeq = {10.0d, 14.5d, 9.25d, 9.25d, Double.NaN, Double.NEGATIVE_INFINITY, -2.0d};
            AtomicInteger doubleIdx = new AtomicInteger(0);
            ObservableDoubleUpDownCounter doubleUpDown = meter.upDownCounterBuilder("test.obs.double_updown")
                    .ofDoubles()
                    .buildWithCallback(m -> {
                        int i = doubleIdx.getAndIncrement();
                        if (i < doubleSeq.length) {
                            m.record(doubleSeq[i]);
                        }
                    });

            int passes = Math.max(longSeq.length, doubleSeq.length);
            for (int i = 0; i < passes; i++) {
                otel.flush();
            }
            longUpDown.close();
            doubleUpDown.close();

            MmapFile mf = otel.mmapFile();
            Map<String, List<Codec02.MetricRow>> byName = groupByMetricName(mf, drainMetricRows(mf));

            List<Long> longDeltas = byName.get("test.obs.long_updown").stream()
                    .map(Codec02.MetricRow::valueBits)
                    .toList();
            assertEquals(List.of(10L, 4L, -5L, 0L, -12L), longDeltas);
            assertEquals(-3L, longDeltas.stream().mapToLong(Long::longValue).sum());

            List<Double> doubleDeltas = byName.get("test.obs.double_updown").stream()
                    .map(r -> Double.longBitsToDouble(r.valueBits()))
                    .toList();
            assertEquals(List.of(10.0d, 4.5d, -5.25d, 0.0d, -11.25d), doubleDeltas);
            assertEquals(-2.0d, doubleDeltas.stream().mapToDouble(Double::doubleValue).sum(), 1e-9);
        }
    }

    @Test
    void multiAttributeSeriesBatchCallbackAndRawGauges(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_multi_batch_gauge.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-multi-test")
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.test");

            ObservableLongMeasurement batchCounter = meter.counterBuilder("test.batch.counter").buildObserver();
            ObservableLongMeasurement batchUpDown = meter.upDownCounterBuilder("test.batch.updown").buildObserver();
            ObservableLongMeasurement batchLongGauge = meter.gaugeBuilder("test.batch.long_gauge").ofLongs().buildObserver();
            ObservableDoubleMeasurement batchDoubleGauge = meter.gaugeBuilder("test.batch.double_gauge").buildObserver();

            Attributes poolA = Attributes.of(POOL_KEY, "a");
            Attributes poolB = Attributes.of(POOL_KEY, "b");

            AtomicInteger step = new AtomicInteger(0);
            BatchCallback batch = meter.batchCallback(() -> {
                int s = step.getAndIncrement();
                if (s == 0) {
                    batchCounter.record(100L, poolA);
                    batchCounter.record(50L, poolB);
                    batchUpDown.record(10L, poolA);
                    batchUpDown.record(20L, poolB);
                    batchLongGauge.record(10L, poolA);
                    batchDoubleGauge.record(1.5d, poolA);
                } else if (s == 1) {
                    batchCounter.record(100L, poolA);
                    batchCounter.record(75L, poolB);
                    batchUpDown.record(14L, poolA);
                    batchUpDown.record(15L, poolB);
                    batchLongGauge.record(14L, poolA);
                    batchDoubleGauge.record(2.5d, poolA);
                } else if (s == 2) {
                    batchCounter.record(120L, poolA);
                    batchCounter.record(70L, poolB); // monotonic regression on pool B -> rejected
                    batchUpDown.record(9L, poolA);
                    batchUpDown.record(15L, poolB);
                    batchLongGauge.record(9L, poolA);
                    batchDoubleGauge.record(0.75d, poolA);
                }
            }, batchCounter, batchUpDown, batchLongGauge, batchDoubleGauge);

            AtomicLong gaugeVal = new AtomicLong(10L);
            AtomicReference<Double> dGaugeVal = new AtomicReference<>(1.25d);
            ObservableLongGauge singleLongGauge = meter.gaugeBuilder("test.single.long_gauge")
                    .ofLongs()
                    .buildWithCallback(m -> m.record(gaugeVal.get()));
            ObservableDoubleGauge singleDoubleGauge = meter.gaugeBuilder("test.single.double_gauge")
                    .buildWithCallback(m -> m.record(dGaugeVal.get()));

            otel.flush();
            gaugeVal.set(14L);
            dGaugeVal.set(2.5d);
            otel.flush();
            gaugeVal.set(9L);
            dGaugeVal.set(0.5d);
            otel.flush();

            batch.close();
            singleLongGauge.close();
            singleDoubleGauge.close();

            MmapFile mf = otel.mmapFile();
            Map<String, List<Codec02.MetricRow>> byName = groupByMetricName(mf, drainMetricRows(mf));

            // Multi-attribute counter sums: pool A -> 100 + 0 + 20 = 120; pool B -> 50 + 25 = 75
            Map<String, Long> counterSums = sumLongByPool(mf, byName.get("test.batch.counter"));
            assertEquals(120L, counterSums.get("a"));
            assertEquals(75L, counterSums.get("b"));

            // Multi-attribute updown sums: pool A -> 10 + 4 - 5 = 9; pool B -> 20 - 5 + 0 = 15
            Map<String, Long> upDownSums = sumLongByPool(mf, byName.get("test.batch.updown"));
            assertEquals(9L, upDownSums.get("a"));
            assertEquals(15L, upDownSums.get("b"));

            // Gauges MUST emit raw values unchanged (NOT deltas!)
            assertEquals(List.of(10L, 14L, 9L), byName.get("test.batch.long_gauge").stream()
                    .map(Codec02.MetricRow::valueBits).toList());
            assertEquals(List.of(1.5d, 2.5d, 0.75d), byName.get("test.batch.double_gauge").stream()
                    .map(r -> Double.longBitsToDouble(r.valueBits())).toList());
            assertEquals(List.of(10L, 14L, 9L), byName.get("test.single.long_gauge").stream()
                    .map(Codec02.MetricRow::valueBits).toList());
            assertEquals(List.of(1.25d, 2.5d, 0.5d), byName.get("test.single.double_gauge").stream()
                    .map(r -> Double.longBitsToDouble(r.valueBits())).toList());
        }
    }

    @Test
    void boundedSeriesCapDropsOverflowWithoutOom(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_cap.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(1)
                .metricsSpscCap(262_144).metricsMpscCap(262_144).metricsMaxFrameSize(4096)
                .tracesSpscCap(4096).tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsSpscCap(4096).logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(65_536)
                .columnarMetrics(true)
                .attrSetDict(false)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-cap-test")
                .config(cfg)
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.cap");
            ObservableLongMeasurement obs = meter.counterBuilder("test.obs.bounded").buildObserver();

            int total = MmapMeterProvider.MAX_TRACKED_ASYNC_SERIES + 50;
            for (int i = 0; i < total; i++) {
                obs.record(1L, Attributes.of(POOL_KEY, "s-" + i));
                if ((i & 255) == 255) {
                    otel.mmapFile().flush();
                    drainMetricRows(otel.mmapFile());
                }
            }
            otel.mmapFile().flush();

            assertTrue(otel.mmapFile().totalDroppedFrames() >= 50L,
                    "Expected >= 50 dropped observations beyond MAX_TRACKED_ASYNC_SERIES, got "
                            + otel.mmapFile().totalDroppedFrames());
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

    private static Map<String, Long> sumLongByPool(MmapFile mf, List<Codec02.MetricRow> rows) {
        Map<String, Long> sums = new HashMap<>();
        for (Codec02.MetricRow row : rows) {
            String pool = extractPoolAttr(mf, row);
            sums.merge(pool, row.valueBits(), Long::sum);
        }
        return sums;
    }

    private static String extractPoolAttr(MmapFile mf, Codec02.MetricRow row) {
        List<com.github.jsuereth.otlp.mmap.wire.AnyValue.TlvAttr> attrs = row.attributes();
        if (attrs.isEmpty() && row.attrSetRef() != 0) {
            DictionaryCodec.AttributeSetEntry entry =
                    (DictionaryCodec.AttributeSetEntry) mf.dictionary().readEntry(row.attrSetRef());
            attrs = entry.attributes();
        }
        for (var attr : attrs) {
            var keyEntry = mf.dictionary().readEntry((int) attr.keyRef());
            if (keyEntry instanceof DictionaryCodec.StringEntry se && "pool".equals(se.value())
                    && attr.value() instanceof com.github.jsuereth.otlp.mmap.wire.AnyValue.Str s) {
                return s.value();
            }
        }
        return "";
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
