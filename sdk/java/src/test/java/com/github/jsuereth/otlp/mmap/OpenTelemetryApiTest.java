package com.github.jsuereth.otlp.mmap;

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
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import com.github.jsuereth.otlp.mmap.otel.MmapLoggerProvider;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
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

            // Traces: parent(Start, End[OK]) + child(Start, AddLink, ChangeName, AddEvent, End[OK]) = 7
            // (StatusCode.OK is coalesced into EndSpan; StatusCode.ERROR emits SetStatus immediately)
            assertEquals(7, spanEvents.size());
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.name().equals("http.server")));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.parentSpanId() != null));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.AddLink));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.ChangeSpanName c && c.name().equals("db.query.users")));
            assertTrue(spanEvents.stream().anyMatch(e -> e instanceof Codec01.AddEvent ev && ev.name().equals("rows.fetched")));
            assertEquals(2L, spanEvents.stream().filter(e -> e instanceof Codec01.EndSpan es && es.statusCode() == 1).count());
            assertEquals(0L, spanEvents.stream().filter(e -> e instanceof Codec01.SetStatus).count());

            // Metrics: 2 counter + 1 upDown + 1 hist + 1 gauge + >=1 async gauge
            assertTrue(metricRows.size() >= 6, "Expected >= 6 metric rows, got " + metricRows.size());
            // Verify AttributeSet interning worked (attrSetRef != 0) and active span exemplar captured on all 5 sync metrics!
            List<Codec02.MetricRow> exemplarRows = metricRows.stream().filter(r -> r.exemplar() != null).toList();
            assertEquals(5, exemplarRows.size(), "Expected active span exemplar on all 5 sync metric rows");
            for (Codec02.MetricRow row : exemplarRows) {
                assertNotEquals(0, row.attrSetRef(), "Expected interned AttributeSet ref");
                assertTrue(mf.dictionary().readEntry(row.attrSetRef()) instanceof DictionaryCodec.AttributeSetEntry);
            }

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

    @Test
    void errorStatusEmitsSetStatusImmediatelyForCrashDurability(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("error_status.otlp");
        MmapConfig cfg = MmapConfig.standard8MiB();
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("err-test").config(cfg).build()) {
            Tracer tracer = otel.getTracer("err");
            Span span = tracer.spanBuilder("failing.op")
                    .setAttribute("http.method", "POST")
                    .setAttribute("http.status", 500L)
                    .startSpan();
            span.setStatus(StatusCode.ERROR, "db timeout");
            // Even before span.end(), SetStatus must already be committed in the ring!
            List<Codec01.SpanEvent> beforeEnd = drainSpanEvents(otel.mmapFile());
            assertEquals(2, beforeEnd.size());
            assertTrue(beforeEnd.get(0) instanceof Codec01.StartSpan);
            assertTrue(beforeEnd.get(1) instanceof Codec01.SetStatus st
                    && st.statusCode() == 2 && "db timeout".equals(st.statusMessage()));
            span.end();
        }
    }

    @Test
    void interleavedSpanAndLogBuildersDoNotClobberState(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("interleaved.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("interleaved").build()) {
            Tracer tracer = otel.getTracer("t");
            var b1 = tracer.spanBuilder("span-one").setAttribute("k", "v1");
            var b2 = tracer.spanBuilder("span-two").setAttribute("k", "v2");
            Span s1 = b1.startSpan();
            Span s2 = b2.startSpan();
            s1.end();
            s2.end();

            var logger = otel.getLogsBridge().get("l");
            var lb1 = logger.logRecordBuilder().setSeverity(Severity.INFO).setBody("log-one");
            var lb2 = logger.logRecordBuilder().setSeverity(Severity.WARN).setBody("log-two");
            lb1.emit();
            lb2.emit();

            List<Codec01.SpanEvent> spans = drainSpanEvents(otel.mmapFile());
            List<Codec01.LogEvent> logs = drainLogEvents(otel.mmapFile());
            assertTrue(spans.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.name().equals("span-one")));
            assertTrue(spans.stream().anyMatch(e -> e instanceof Codec01.StartSpan s && s.name().equals("span-two")));
            assertEquals(2, logs.size());
            assertEquals(AnyValue.ofString("log-one"), logs.get(0).body());
            assertEquals(AnyValue.ofString("log-two"), logs.get(1).body());
        }
    }

    @Test
    void valueAttributesAndEmptyValueRoundTrip(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("value_attrs.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("value-attrs").build()) {
            AttributeKey<Value<?>> kvAttrKey = AttributeKey.valueKey("custom.kv");
            AttributeKey<Value<?>> emptyAttrKey = AttributeKey.valueKey("custom.empty");
            Value<?> nestedKv = Value.of(
                    KeyValue.of("nested", Value.of("ok")),
                    KeyValue.of("nil", Value.empty()));

            Span span = otel.getTracer("t")
                    .spanBuilder("value-span")
                    .setAttribute(kvAttrKey, nestedKv)
                    .setAttribute(emptyAttrKey, Value.empty())
                    .startSpan();
            span.end();

            otel.getLogsBridge().get("l")
                    .logRecordBuilder()
                    .setSeverity(Severity.INFO)
                    .setBody(Value.empty())
                    .setAttribute(kvAttrKey, nestedKv)
                    .setAttribute(emptyAttrKey, Value.empty())
                    .emit();

            List<Codec01.SpanEvent> spans = drainSpanEvents(otel.mmapFile());
            List<Codec01.LogEvent> logs = drainLogEvents(otel.mmapFile());

            Codec01.StartSpan start = spans.stream()
                    .filter(Codec01.StartSpan.class::isInstance)
                    .map(Codec01.StartSpan.class::cast)
                    .findFirst()
                    .orElseThrow();
            assertEquals(2, start.attributes().size());
            assertTrue(start.attributes().stream().anyMatch(a -> a.value() instanceof AnyValue.KvList));
            assertTrue(start.attributes().stream().anyMatch(a -> a.value() instanceof AnyValue.Empty));

            assertEquals(1, logs.size());
            assertEquals(AnyValue.Empty.INSTANCE, logs.get(0).body());
            assertEquals(2, logs.get(0).attributes().size());
            assertTrue(logs.get(0).attributes().stream().anyMatch(a -> a.value() instanceof AnyValue.KvList));
            assertTrue(logs.get(0).attributes().stream().anyMatch(a -> a.value() instanceof AnyValue.Empty));
        }
    }

    @Test
    void syncCountersUpDownCountersAndHistogramsDefaultToCumulativeTemporality(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("sync_cumulative.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("cum-test").build()) {
            Meter meter = otel.getMeter("temporality.test");
            meter.counterBuilder("sync.long.counter").build().add(1L);
            meter.counterBuilder("sync.double.counter").ofDoubles().build().add(1.5d);
            meter.upDownCounterBuilder("sync.long.updown").build().add(-2L);
            meter.upDownCounterBuilder("sync.double.updown").ofDoubles().build().add(-2.5d);
            meter.histogramBuilder("sync.long.hist").ofLongs().build().record(10L);
            meter.histogramBuilder("sync.double.hist").build().record(12.5d);
            otel.flush();

            MmapFile mf = otel.mmapFile();
            List<Codec02.MetricRow> rows = drainMetricRows(mf);
            assertEquals(6, rows.size());
            for (Codec02.MetricRow row : rows) {
                DictionaryCodec.MetricRefEntry ref =
                        (DictionaryCodec.MetricRefEntry) mf.dictionary().readEntry(row.metricRef());
                String name = ((DictionaryCodec.StringEntry) mf.dictionary().readEntry(ref.nameRef())).value();
                assertEquals(TEMPORALITY_CUMULATIVE, ref.temporality(),
                        "Expected CUMULATIVE default temporality for " + name);
            }
        }
    }

    @Test
    void remoteParentSetsIsRemoteSpanFlagOnFastAndSlowPaths(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("remote_parent_flags.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("flags-test").build()) {
            Tracer tracer = otel.getTracer("flags.test");

            SpanContext remoteParent = SpanContext.createFromRemoteParent(
                    "0102030405060708090a0b0c0d0e0f10",
                    "0102030405060708",
                    TraceFlags.getSampled(),
                    TraceState.builder().put("vendor", "v1").build());
            Context remoteCtx = Context.root().with(Span.wrap(remoteParent));

            // Fast inline path (<= 4 primitive attrs) with remote parent -> flags = 0x301 (769)
            Span remoteFast = tracer.spanBuilder("remote.fast")
                    .setParent(remoteCtx)
                    .setSpanKind(SpanKind.SERVER)
                    .startSpan();
            // Local child of remoteFast -> flags = 0x101 (257)
            Span localChild = tracer.spanBuilder("local.child")
                    .setParent(remoteCtx.with(remoteFast))
                    .startSpan();
            localChild.end();
            remoteFast.end();

            // Slow path (extra attrs) with remote parent -> flags = 0x301 (769)
            Span remoteSlow = tracer.spanBuilder("remote.slow")
                    .setParent(remoteCtx)
                    .setAttribute(AttributeKey.stringArrayKey("arr"), List.of("a", "b"))
                    .startSpan();
            remoteSlow.end();

            // Root span without parent -> flags = 0x103 (259 = HAS_IS_REMOTE | SAMPLED | RANDOM)
            Span root = tracer.spanBuilder("root.span").startSpan();
            root.end();

            List<Codec01.StartSpan> starts = drainSpanEvents(otel.mmapFile()).stream()
                    .filter(Codec01.StartSpan.class::isInstance)
                    .map(Codec01.StartSpan.class::cast)
                    .toList();
            assertEquals(4, starts.size());
            assertEquals(0x301, starts.stream().filter(s -> s.name().equals("remote.fast")).findFirst().orElseThrow().flags());
            assertEquals(0x301, starts.stream().filter(s -> s.name().equals("remote.slow")).findFirst().orElseThrow().flags());
            assertEquals(0x101, starts.stream().filter(s -> s.name().equals("local.child")).findFirst().orElseThrow().flags());
            assertEquals(0x103, starts.stream().filter(s -> s.name().equals("root.span")).findFirst().orElseThrow().flags());
        }
    }

    @Test
    void w3cTraceFlagsRandomRootAndParentPropagation(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("w3c_trace_flags.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("w3c-flags-test").build()) {
            Tracer tracer = otel.getTracer("w3c.flags.test");

            // 1. Root span (no parent, fast path) -> 0x03 (SAMPLED | RANDOM), wire 0x103
            Span root = tracer.spanBuilder("root.random").startSpan();
            assertEquals((byte) 0x03, root.getSpanContext().getTraceFlags().asByte());
            assertTrue(root.getSpanContext().isSampled());

            // Child of root (MmapSpan parent with 0x03) -> inherits 0x03, wire 0x103
            Span childOfRoot = tracer.spanBuilder("child.of.root.0x03")
                    .setParent(Context.root().with(root))
                    .startSpan();
            assertEquals((byte) 0x03, childOfRoot.getSpanContext().getTraceFlags().asByte());
            childOfRoot.end();

            // Log inside root span carries 8-bit W3C trace flags = 0x03
            otel.getLogsBridge().get("w3c.flags.logs").logRecordBuilder()
                    .setContext(Context.root().with(root))
                    .setBody("in-root")
                    .emit();
            root.end();

            // 2. Child of valid sampled local parent without RANDOM (0x01) -> 0x01, wire 0x101
            SpanContext sampled01 = SpanContext.create(
                    "01010101010101010101010101010101",
                    "0101010101010101",
                    TraceFlags.fromByte((byte) 0x01),
                    TraceState.getDefault());
            Span childLocal01 = tracer.spanBuilder("child.local.0x01")
                    .setParent(Context.root().with(Span.wrap(sampled01)))
                    .startSpan();
            assertEquals((byte) 0x01, childLocal01.getSpanContext().getTraceFlags().asByte());
            childLocal01.end();

            // 3. Child of valid sampled+random remote parent (0x03) -> 0x03, wire 0x303
            SpanContext remote03 = SpanContext.createFromRemoteParent(
                    "02020202020202020202020202020202",
                    "0202020202020202",
                    TraceFlags.fromByte((byte) 0x03),
                    TraceState.getDefault());
            Span childRemote03 = tracer.spanBuilder("child.remote.0x03")
                    .setParent(Context.root().with(Span.wrap(remote03)))
                    .startSpan();
            assertEquals((byte) 0x03, childRemote03.getSpanContext().getTraceFlags().asByte());
            childRemote03.end();

            // 4. Child of valid unsampled parents (0x00 and 0x02) -> MUST NOT force SAMPLED (0x01)
            SpanContext unsampledLocal00 = SpanContext.create(
                    "03030303030303030303030303030303",
                    "0303030303030303",
                    TraceFlags.fromByte((byte) 0x00),
                    TraceState.getDefault());
            Span childLocal00 = tracer.spanBuilder("child.local.0x00")
                    .setParent(Context.root().with(Span.wrap(unsampledLocal00)))
                    .startSpan();
            assertEquals((byte) 0x00, childLocal00.getSpanContext().getTraceFlags().asByte());
            assertFalse(childLocal00.getSpanContext().isSampled());
            otel.getLogsBridge().get("w3c.flags.logs").logRecordBuilder()
                    .setContext(Context.root().with(childLocal00))
                    .setBody("in-unsampled")
                    .emit();
            childLocal00.end();

            SpanContext unsampledRemote02 = SpanContext.createFromRemoteParent(
                    "04040404040404040404040404040404",
                    "0404040404040404",
                    TraceFlags.fromByte((byte) 0x02),
                    TraceState.getDefault());
            Span childRemote02 = tracer.spanBuilder("child.remote.0x02")
                    .setParent(Context.root().with(Span.wrap(unsampledRemote02)))
                    .startSpan();
            assertEquals((byte) 0x02, childRemote02.getSpanContext().getTraceFlags().asByte());
            assertFalse(childRemote02.getSpanContext().isSampled());
            childRemote02.end();

            // 5. Explicit setNoParent() ignores unsampled parent -> root 0x03, wire 0x103
            Span explicitRoot = tracer.spanBuilder("explicit.root")
                    .setParent(Context.root().with(Span.wrap(unsampledLocal00)))
                    .setNoParent()
                    .startSpan();
            assertEquals((byte) 0x03, explicitRoot.getSpanContext().getTraceFlags().asByte());
            explicitRoot.end();

            List<Codec01.StartSpan> starts = drainSpanEvents(otel.mmapFile()).stream()
                    .filter(Codec01.StartSpan.class::isInstance)
                    .map(Codec01.StartSpan.class::cast)
                    .toList();
            assertEquals(0x103, starts.stream().filter(s -> s.name().equals("root.random")).findFirst().orElseThrow().flags());
            assertEquals(0x103, starts.stream().filter(s -> s.name().equals("child.of.root.0x03")).findFirst().orElseThrow().flags());
            assertEquals(0x101, starts.stream().filter(s -> s.name().equals("child.local.0x01")).findFirst().orElseThrow().flags());
            assertEquals(0x303, starts.stream().filter(s -> s.name().equals("child.remote.0x03")).findFirst().orElseThrow().flags());
            assertEquals(0x100, starts.stream().filter(s -> s.name().equals("child.local.0x00")).findFirst().orElseThrow().flags());
            assertEquals(0x302, starts.stream().filter(s -> s.name().equals("child.remote.0x02")).findFirst().orElseThrow().flags());
            assertEquals(0x103, starts.stream().filter(s -> s.name().equals("explicit.root")).findFirst().orElseThrow().flags());

            List<Codec01.LogEvent> logs = drainLogEvents(otel.mmapFile());
            assertEquals(2, logs.size());
            assertEquals(0x03, logs.get(0).spanContext().flags());
            assertEquals(0x00, logs.get(1).spanContext().flags());
        }
    }

    @Test
    void observableInstrumentsSetIsAsynchronousAggFlagWhileSyncInstrumentsDoNot(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_instruments_flag.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-flag-test")
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.flag.test");
            meter.gaugeBuilder("sync.double.gauge").build().set(1.5d);
            meter.gaugeBuilder("sync.long.gauge").ofLongs().build().set(7L);
            meter.counterBuilder("sync.long.counter").build().add(1L);
            meter.counterBuilder("sync.double.counter").ofDoubles().build().add(1.5d);
            meter.upDownCounterBuilder("sync.long.updown").build().add(2L);
            meter.upDownCounterBuilder("sync.double.updown").ofDoubles().build().add(-2.5d);

            var asyncDoubleGauge = meter.gaugeBuilder("async.double.gauge").buildWithCallback(m -> m.record(2.5d));
            var asyncLongGauge = meter.gaugeBuilder("async.long.gauge").ofLongs().buildWithCallback(m -> m.record(9L));
            var asyncLongCounter = meter.counterBuilder("async.long.counter").buildWithCallback(m -> m.record(10L));
            var asyncDoubleCounter = meter.counterBuilder("async.double.counter").ofDoubles().buildWithCallback(m -> m.record(10.5d));
            var asyncLongUpDown = meter.upDownCounterBuilder("async.long.updown").buildWithCallback(m -> m.record(5L));
            var asyncDoubleUpDown = meter.upDownCounterBuilder("async.double.updown").ofDoubles().buildWithCallback(m -> m.record(-5.5d));

            otel.flush();
            asyncDoubleGauge.close();
            asyncLongGauge.close();
            asyncLongCounter.close();
            asyncDoubleCounter.close();
            asyncLongUpDown.close();
            asyncDoubleUpDown.close();

            MmapFile mf = otel.mmapFile();
            List<Codec02.MetricRow> rows = drainMetricRows(mf);
            assertEquals(12, rows.size());
            for (Codec02.MetricRow row : rows) {
                DictionaryCodec.MetricRefEntry ref =
                        (DictionaryCodec.MetricRefEntry) mf.dictionary().readEntry(row.metricRef());
                String name = ((DictionaryCodec.StringEntry) mf.dictionary().readEntry(ref.nameRef())).value();
                int expectedFlags = 0;
                if (name.endsWith(".counter")) {
                    expectedFlags |= AGG_FLAG_IS_MONOTONIC;
                }
                if (name.startsWith("async.")) {
                    expectedFlags |= AGG_FLAG_IS_ASYNCHRONOUS;
                }
                assertEquals(expectedFlags, ref.aggFlags(),
                        "Unexpected aggFlags for " + name);
            }
        }
    }

    @Test
    void spanAndLogBuildersPreserveInsertionOrderAcrossMixedAttributeTypes(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("attr_order.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("order-test").build()) {
            Span span = otel.getTracer("order.test")
                    .spanBuilder("b5.order.span")
                    .setAttribute("a1.long", "0123456789ABCDEF")
                    .setAttribute(AttributeKey.stringArrayKey("a2.arr"), List.of("abcdefghijkl", "short"))
                    .setAttribute("a3.keep", 3L)
                    .setAttribute("a4.drop", "dropped-4")
                    .setAttribute("a5.drop", "dropped-5")
                    .setAttribute("a6.drop", "dropped-6")
                    .startSpan();
            span.end();

            otel.getLogsBridge().get("order.test")
                    .logRecordBuilder()
                    .setSeverity(Severity.INFO)
                    .setBody("order-log")
                    .setAttribute("l1.str", "v1")
                    .setAttribute(AttributeKey.stringArrayKey("l2.arr"), List.of("x", "y"))
                    .setAttribute("l3.num", 3L)
                    .setAttribute("l4.str", "v4")
                    .emit();

            MmapFile mf = otel.mmapFile();
            Codec01.StartSpan start = drainSpanEvents(mf).stream()
                    .filter(Codec01.StartSpan.class::isInstance)
                    .map(Codec01.StartSpan.class::cast)
                    .findFirst()
                    .orElseThrow();
            List<String> spanKeys = start.attributes().stream()
                    .map(a -> ((DictionaryCodec.StringEntry) mf.dictionary().readEntry((int) a.keyRef())).value())
                    .toList();
            assertEquals(List.of("a1.long", "a2.arr", "a3.keep", "a4.drop", "a5.drop", "a6.drop"), spanKeys);

            Codec01.LogEvent log = drainLogEvents(mf).get(0);
            List<String> logKeys = log.attributes().stream()
                    .map(a -> ((DictionaryCodec.StringEntry) mf.dictionary().readEntry((int) a.keyRef())).value())
                    .toList();
            assertEquals(List.of("l1.str", "l2.arr", "l3.num", "l4.str"), logKeys);
        }
    }

    @Test
    void logRecordTimestampsConsistentAcrossAllFourCombinations(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("log_timestamps.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("log-ts-test").build()) {
            var logger = otel.getLogsBridge().get("log.ts.test");
            long explicitTs = 1_700_000_000_111_000_000L;
            long explicitObs = 1_700_000_000_222_000_000L;

            long before = MmapConfig.currentEpochNanos();

            // Fast path (no attrs, root context) — all 4 combinations
            logger.logRecordBuilder().setBody("fast-neither").emit();
            logger.logRecordBuilder().setTimestamp(explicitTs, TimeUnit.NANOSECONDS).setBody("fast-ts-only").emit();
            logger.logRecordBuilder().setObservedTimestamp(explicitObs, TimeUnit.NANOSECONDS).setBody("fast-obs-only").emit();
            logger.logRecordBuilder()
                    .setTimestamp(explicitTs, TimeUnit.NANOSECONDS)
                    .setObservedTimestamp(explicitObs, TimeUnit.NANOSECONDS)
                    .setBody("fast-both")
                    .emit();

            // General/inline path (with attribute) — all 4 combinations
            logger.logRecordBuilder().setBody("gen-neither").setAttribute("k", "v").emit();
            logger.logRecordBuilder().setTimestamp(explicitTs, TimeUnit.NANOSECONDS).setBody("gen-ts-only").setAttribute("k", "v").emit();
            logger.logRecordBuilder().setObservedTimestamp(explicitObs, TimeUnit.NANOSECONDS).setBody("gen-obs-only").setAttribute("k", "v").emit();
            logger.logRecordBuilder()
                    .setTimestamp(explicitTs, TimeUnit.NANOSECONDS)
                    .setObservedTimestamp(explicitObs, TimeUnit.NANOSECONDS)
                    .setBody("gen-both")
                    .setAttribute("k", "v")
                    .emit();

            long after = MmapConfig.currentEpochNanos();

            List<Codec01.LogEvent> logs = drainLogEvents(otel.mmapFile());
            assertEquals(8, logs.size());

            for (int base : new int[] {0, 4}) {
                // 1. Neither -> single now used for both (ts == obsTs in [before, after])
                Codec01.LogEvent neither = logs.get(base);
                assertTrue(neither.hasObservedTs());
                assertTrue(neither.timeUnixNano() >= before && neither.timeUnixNano() <= after);
                assertEquals(neither.timeUnixNano(), neither.observedTimeUnixNano());

                // 2. Timestamp only -> preserve ts, obsTs = now
                Codec01.LogEvent tsOnly = logs.get(base + 1);
                assertTrue(tsOnly.hasObservedTs());
                assertEquals(explicitTs, tsOnly.timeUnixNano());
                assertTrue(tsOnly.observedTimeUnixNano() >= before && tsOnly.observedTimeUnixNano() <= after);

                // 3. ObservedTimestamp only -> ts = now, preserve obsTs
                Codec01.LogEvent obsOnly = logs.get(base + 2);
                assertTrue(obsOnly.hasObservedTs());
                assertTrue(obsOnly.timeUnixNano() >= before && obsOnly.timeUnixNano() <= after);
                assertEquals(explicitObs, obsOnly.observedTimeUnixNano());

                // 4. Both -> preserve both
                Codec01.LogEvent both = logs.get(base + 3);
                assertTrue(both.hasObservedTs());
                assertEquals(explicitTs, both.timeUnixNano());
                assertEquals(explicitObs, both.observedTimeUnixNano());
            }
        }
    }

    @Test
    void metricsBatcherFallbackFlushWaitsForDaemonAndPreservesRecordTimestamps(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("batcher_fallback_flush.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(2)
                .metricsSpscCap(65536).metricsMpscCap(65536).metricsMaxFrameSize(4096)
                .tracesSpscCap(16384).tracesMpscCap(16384).tracesMaxFrameSize(1024)
                .logsSpscCap(4096).logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(16384)
                .metricsFlushIntervalMs(1L) // aggressive 1ms daemon flusher
                .columnarMetrics(true)
                .attrSetDict(true)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("fallback-flush-test")
                .config(cfg)
                .build()) {
            Tracer tracer = otel.getTracer("fallback.test");
            Meter meter = otel.getMeter("fallback.test");
            DoubleGauge gauge = meter.gaugeBuilder("fallback.gauge").build();

            Span span = tracer.spanBuilder("fallback.span").startSpan();
            Context ctx = Context.root().with(span);
            int total = 100;
            for (int i = 1; i <= total; i++) {
                gauge.set(i, Attributes.empty(), ctx);
                if (i % 10 == 0) {
                    Thread.sleep(2L); // let 1ms daemon flusher race with main thread
                }
            }
            span.end();

            // Immediately after flush(), all 100 exemplar-bearing rows MUST be committed to SPSC+MPSC rings
            otel.flush();
            List<Codec02.MetricRow> rows = drainMetricRows(otel.mmapFile());
            assertEquals(total, rows.size(), "All fallback rows must be visible immediately after flush()");

            // Verify record-time timestamps strictly identify the final sample (value == 100.0) as having the max timestamp
            Codec02.MetricRow maxTsRow = rows.stream()
                    .max((a, b) -> Long.compare(a.timeUnixNano(), b.timeUnixNano()))
                    .orElseThrow();
            assertEquals(100.0d, Double.longBitsToDouble(maxTsRow.valueBits()), 1e-9,
                    "Latest gauge value must carry the highest record-time timestamp");
        }
    }

    @Test
    void meterProviderCloseCollectsFinalAsyncObservationBeforeClosing(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("close_async_collect.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("close-async-test")
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("close.async");
            meter.gaugeBuilder("close.obs.gauge")
                    .ofLongs()
                    .buildWithCallback(m -> m.record(77L));

            // Close MeterProvider directly (before MmapFile is unmapped) without calling otel.flush() first.
            otel.getMeterProvider().close();

            List<Codec02.MetricRow> rows = drainMetricRows(otel.mmapFile());
            assertEquals(1, rows.size(), "MmapMeterProvider.close() must collect and commit final async observation");
            assertEquals(77L, rows.get(0).valueBits());
        }
    }

    @Test
    void asyncCallbackSnapshotIsNotTornByDaemonFlusher(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("async_atomic_batch.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(2)
                .metricsSpscCap(65536).metricsMpscCap(65536).metricsMaxFrameSize(4096)
                .tracesSpscCap(4096).tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsSpscCap(4096).logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(16384)
                .metricsFlushIntervalMs(1L) // aggressive 1ms daemon flusher
                .columnarMetrics(true)
                .attrSetDict(true)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("async-atomic-test")
                .config(cfg)
                .asyncMetricIntervalMs(60_000L)
                .build()) {
            Meter meter = otel.getMeter("async.atomic");
            Attributes hostA = Attributes.of(AttributeKey.stringKey("host"), "a");
            Attributes hostC = Attributes.of(AttributeKey.stringKey("host"), "c");
            ObservableLongGauge gauge = meter.gaugeBuilder("c7.atomic.gauge")
                    .ofLongs()
                    .buildWithCallback(m -> {
                        m.record(15L, hostA);
                        try {
                            // Deliberately pause > 1ms daemon interval between observations
                            Thread.sleep(10L);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        m.record(30L, hostC);
                    });

            otel.flush();
            gauge.close();

            // Both observations MUST have been emitted together in ONE single Codec 0x02 frame
            // (zero partial daemon flush to MPSC mid-callback).
            MmapFile mf = otel.mmapFile();
            var desc = mf.layout().metricsLane();
            long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
            List<Integer> frameSizes = new ArrayList<>();
            int[] mpscFrames = {0};
            for (int i = 0; i < desc.numSpscShards(); i++) {
                var r = new SpscShard.Reader(mf.segment(), desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
                r.drain((c, s, p) -> {
                    assertEquals(CODEC_COLUMNAR_SOA, c);
                    frameSizes.add(Codec02.decodeMetricsPayload(p, 0L, p.byteSize()).size());
                }, 1024 * 1024L);
            }
            var m = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
            m.drain((c, s, p) -> {
                mpscFrames[0]++;
                frameSizes.add(Codec02.decodeMetricsPayload(p, 0L, p.byteSize()).size());
            }, 1024 * 1024L);

            assertEquals(0, mpscFrames[0], "Daemon flusher must not steal async callback rows to MPSC mid-callback");
            assertEquals(List.of(2), frameSizes, "Both async observations must commit atomically in 1 Codec 0x02 frame");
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
            MmapFile mf, com.github.jsuereth.otlp.mmap.transport.FileHeaderLayout.LaneDescriptorData desc,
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
