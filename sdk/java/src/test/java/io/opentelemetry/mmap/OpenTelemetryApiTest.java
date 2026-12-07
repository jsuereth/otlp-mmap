package io.opentelemetry.mmap;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.common.KeyValue;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleGauge;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableLongGauge;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.mmap.otel.MmapLoggerProvider;
import io.opentelemetry.mmap.otel.MmapOpenTelemetry;
import io.opentelemetry.mmap.transport.MmapConfig;
import io.opentelemetry.mmap.transport.MmapFile;
import io.opentelemetry.mmap.transport.MpscShard;
import io.opentelemetry.mmap.transport.SpscShard;
import io.opentelemetry.mmap.wire.AnyValue;
import io.opentelemetry.mmap.wire.Codec01;
import io.opentelemetry.mmap.wire.Codec02;
import io.opentelemetry.mmap.wire.DictionaryCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.opentelemetry.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for the OpenTelemetry Java API implementation ({@link MmapOpenTelemetry}):
 * Tracing, Sync+Async Metrics with AttributeSet interning & Exemplars, Logs with recursive Value,
 * Span attribute splitting on max_frame_size, and daemon-only background threads.
 */
class OpenTelemetryApiTest {

    @Test
    void fullTracesMetricsLogsRoundTrip(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("otel_full.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(2)
                .metricsSpscCap(16384).metricsMpscCap(16384).metricsMaxFrameSize(2048)
                .tracesSpscCap(16384).tracesMpscCap(16384).tracesMaxFrameSize(1024)
                .logsSpscCap(16384).logsMpscCap(16384).logsMaxFrameSize(1024)
                .initialDictCapacity(16384)
                .columnarMetrics(true)
                .attrSetDict(true)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("demo-java-test")
                .config(cfg)
                .build()) {

            // Verify every otlp-mmap background thread is a daemon thread
            for (Thread t : Thread.getAllStackTraces().keySet()) {
                if (t.getName().startsWith("otlp-mmap")) {
                    assertTrue(t.isDaemon(), "SDK thread must be daemon: " + t.getName());
                }
            }

            Tracer tracer = otel.getTracer("test.tracer", "1.2.3");
            Meter meter = otel.getMeter("test.meter");
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("test.logger");

            LongCounter counter = meter.counterBuilder("demo.requests").setUnit("{req}").build();
            LongUpDownCounter upDown = meter.upDownCounterBuilder("demo.inflight").build();
            DoubleHistogram hist = meter.histogramBuilder("demo.latency_ms").setUnit("ms").build();
            DoubleGauge gauge = meter.gaugeBuilder("demo.cpu").build();
            ObservableLongGauge asyncGauge = meter.gaugeBuilder("demo.mem").ofLongs()
                    .buildWithCallback(m -> m.record(4096L, Attributes.of(AttributeKey.stringKey("pool"), "heap")));

            Attributes metricAttrs = Attributes.of(
                    AttributeKey.stringKey("demo.lang"), "java",
                    AttributeKey.stringKey("http.method"), "GET");

            // Parent + child span with context propagation, events, links, metrics exemplar, and correlated log
            Span parent = tracer.spanBuilder("http.server")
                    .setSpanKind(SpanKind.SERVER)
                    .setAttribute("http.method", "GET")
                    .startSpan();
            try (Scope _ = parent.makeCurrent()) {
                Span child = tracer.spanBuilder("db.query")
                        .setSpanKind(SpanKind.CLIENT)
                        .addLink(parent.getSpanContext())
                        .startSpan();
                child.updateName("db.query.users");
                child.addEvent("rows.fetched", Attributes.of(AttributeKey.longKey("rows"), 10L));
                child.setStatus(StatusCode.OK);
                child.end();

                counter.add(1L, metricAttrs);
                counter.add(2L, metricAttrs);
                upDown.add(-1L, metricAttrs);
                hist.record(12.5d, metricAttrs);
                gauge.set(0.42d, metricAttrs);

                logger.logRecordBuilder()
                        .setEventName("demo.log")
                        .setSeverity(Severity.INFO)
                        .setSeverityText("INFO")
                        .setBody(Value.of(KeyValue.of("msg", Value.of("hello")), KeyValue.of("code", Value.of(200L))))
                        .setAttribute("demo.lang", "java")
                        .emit();
            }
            parent.setStatus(StatusCode.OK);
            parent.end();

            otel.flush();
            asyncGauge.close();

            // Drain and inspect all 3 lanes
            MmapFile mf = otel.mmapFile();
            List<Codec01.SpanEvent> spanEvents = drainSpanEvents(mf);
            List<Codec02.MetricRow> metricRows = drainMetricRows(mf);
            List<Codec01.LogEvent> logEvents = drainLogEvents(mf);

            // Traces: parent(Start, SetStatus, End) + child(Start, AddLink, ChangeName, AddEvent, SetStatus, End) = 9
            assertEquals(9, spanEvents.size());
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.name().equals("http.server")));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.parentSpanId() != null));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.AddLink));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.ChangeSpanName c && c.name().equals("db.query.users")));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.AddEvent ev && ev.name().equals("rows.fetched")));

            // Metrics: 2 counter + 1 upDown + 1 hist + 1 gauge + >=1 async gauge
            assertTrue(metricRows.size() >= 6, "Expected >= 6 metric rows, got " + metricRows.size());
            // Verify AttributeSet interning worked (attrSetRef != 0) and active span exemplar captured!
            Codec02.MetricRow firstCounter = metricRows.get(0);
            assertNotEquals(0, firstCounter.attrSetRef(), "Expected interned AttributeSet ref");
            assertNotNull(firstCounter.exemplar(), "Expected active span exemplar");
            assertTrue(mf.dictionary().readEntry(firstCounter.attrSetRef()) instanceof DictionaryCodec.AttributeSetEntry);

            // Logs: 1 structured KVLIST log correlated with parent span and event_name="demo.log"
            assertEquals(1, logEvents.size());
            Codec01.LogEvent log = logEvents.get(0);
            assertEquals(9, log.severityNumber());
            assertEquals("INFO", log.severityText());
            assertNotNull(log.spanContext());
            assertEquals(new DictionaryCodec.StringEntry("demo.log"), mf.dictionary().readEntry(log.eventNameRef()));
            assertTrue(log.body() instanceof AnyValue.KvList);
        }
    }

    @Test
    void spanAttributeSplittingRespectsMaxFrameSizeWithoutDictionarySpill(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("span_split.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(256)
                .tracesMpscCap(16384).tracesMaxFrameSize(256) // tight 256B frame cap
                .logsMpscCap(4096).logsMaxFrameSize(256)
                .initialDictCapacity(8192)
                .columnarMetrics(false)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("split-test").config(cfg).build()) {
            Tracer tracer = otel.getTracer("split");
            var sb = tracer.spanBuilder("big-span");
            AttributesBuilder ab = Attributes.builder();
            for (int i = 0; i < 15; i++) {
                ab.put("attr.k" + i, "value-payload-" + i + "-0123456789");
            }
            sb.setAllAttributes(ab.build());
            Span span = sb.startSpan();
            span.end();

            List<Codec01.SpanEvent> events = drainSpanEvents(otel.mmapFile());
            long startCount = events.stream().filter(e -> e instanceof Codec01.StartSpan).count();
            long updateCount = events.stream().filter(e -> e instanceof Codec01.UpdateAttributes).count();
            long endCount = events.stream().filter(e -> e instanceof Codec01.EndSpan).count();
            int totalAttrs = events.stream().mapToInt(e -> switch (e) {
                case Codec01.StartSpan s -> s.attributes().size();
                case Codec01.UpdateAttributes u -> u.attributes().size();
                default -> 0;
            }).sum();

            assertEquals(1, startCount);
            assertTrue(updateCount >= 2, "Expected attributes to split into multiple UpdateAttributes frames");
            assertEquals(1, endCount);
            assertEquals(15, totalAttrs, "All 15 attributes must arrive via split frames without drops");
            assertEquals(0L, otel.mmapFile().totalDroppedFrames());
        }
    }

    private static List<Codec01.SpanEvent> drainSpanEvents(MmapFile mf) {
        List<Codec01.SpanEvent> out = new ArrayList<>();
        drainLane(mf, mf.layout().tracesLane(), (c, s, p) -> {
            assertEquals(CODEC_BINARY, c);
            assertEquals(SIGNAL_TRACES, s);
            out.add(Codec01.decodeSpanEventPayload(p, 0L, p.byteSize()));
        });
        return out;
    }

    private static List<Codec02.MetricRow> drainMetricRows(MmapFile mf) {
        List<Codec02.MetricRow> out = new ArrayList<>();
        drainLane(mf, mf.layout().metricsLane(), (c, s, p) -> {
            assertEquals(SIGNAL_METRICS, s);
            if (c == CODEC_COLUMNAR_SOA) {
                out.addAll(Codec02.decodeMetricsPayload(p, 0L, p.byteSize()));
            } else {
                Codec01.Measurement m = Codec01.decodeMeasurementPayload(p, 0L, p.byteSize());
                out.add(new Codec02.MetricRow(m.metricRef(), m.timeUnixNano(), m.isDouble(), m.valueBits(),
                        m.noRecordedValue(), m.attrSetRef(), m.spanContext(), m.attributes()));
            }
        });
        return out;
    }

    private static List<Codec01.LogEvent> drainLogEvents(MmapFile mf) {
        List<Codec01.LogEvent> out = new ArrayList<>();
        drainLane(mf, mf.layout().logsLane(), (c, s, p) -> {
            assertEquals(CODEC_BINARY, c);
            assertEquals(SIGNAL_LOGS, s);
            out.add(Codec01.decodeLogEventPayload(p, 0L, p.byteSize()));
        });
        return out;
    }

    private static void drainLane(
            MmapFile mf, io.opentelemetry.mmap.transport.FileHeaderLayout.LaneDescriptorData desc,
            SpscShard.FrameHandler handler) {
        long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
        for (int i = 0; i < desc.numSpscShards(); i++) {
            var r = new SpscShard.Reader(mf.segment(), desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
            r.drain(handler, 1024 * 1024L);
        }
        var m = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
        m.drain(handler, 1024 * 1024L);
    }
}
