package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.FileHeaderLayout;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.List;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Byte-for-byte conformance test suite verifying ALL 20 normative hex vectors
 * from {@code spec/CONFORMANCE_VECTORS.md} (both encode and decode).
 */
class ConformanceVectorsTest {

    private static final long START_TS = 1_700_000_000_000_000_000L;
    private static final long T1 = 1_700_000_001_000_000_000L;
    private static final long T2 = 1_700_000_001_000_500_000L;
    private static final long T3 = 1_700_000_001_001_000_000L;
    private static final byte[] TRACE_ID = hex("01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10");
    private static final byte[] SPAN_ID = hex("A1 A2 A3 A4 A5 A6 A7 A8");
    private static final byte[] PARENT_SPAN_ID = hex("B1 B2 B3 B4 B5 B6 B7 B8");

    // 1. Vector 1 — File Header (256 B)
    @Test
    void vector1_fileHeader() {
        byte[] expected = new byte[256];
        byte[] prefix = hex(
                "4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00"
                + "00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00"
                + "00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00"
                + "08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00"
                + "00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00");
        System.arraycopy(prefix, 0, expected, 0, prefix.length);

        MmapConfig cfg = MmapConfig.minimalPureMpsc();
        FileHeaderLayout.FileLayout layout = FileHeaderLayout.computeLayout(cfg);
        assertEquals(13_312L, layout.dictOffset());

        byte[] actual = new byte[256];
        MemorySegment seg = MemorySegment.ofArray(actual);
        FileHeaderLayout.FileHeaderData hdr = new FileHeaderLayout.FileHeaderData(
                PROTOCOL_VERSION,
                FEATURE_HAS_FUTEX_WAKEUP | FEATURE_HAS_COLUMNAR_SOA | FEATURE_HAS_ATTR_SET_DICT,
                START_TS,
                LANE_DIR_OFFSET,
                13_312L,
                DEFAULT_MAX_DICT_BYTES,
                0x0102_0304_0506_0708L,
                4242,
                START_TS,
                STATE_ACTIVE,
                0, 0L, 0L, 0L, 0, 0);
        FileHeaderLayout.writeFileHeader(seg, hdr);
        assertArrayEquals(expected, actual, "Vector 1 File Header mismatch");

        FileHeaderLayout.FileHeaderData decoded = FileHeaderLayout.readFileHeader(MemorySegment.ofArray(expected));
        assertEquals(hdr, decoded);
    }

    // 2. Vector 2 — Lane Descriptor (64 B, Metrics Lane)
    @Test
    void vector2_laneDescriptor() {
        byte[] expected = hex(
                "01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00"
                + "00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00"
                + "00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00"
                + "00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00");

        FileHeaderLayout.LaneDescriptorData lane = new FileHeaderLayout.LaneDescriptorData(
                SIGNAL_METRICS, 0, 0L, 0L, 448L, 4096L, 512, CODEC_COLUMNAR_SOA, 0L, 0L);

        byte[] actual = new byte[64];
        MemorySegment seg = MemorySegment.ofArray(actual);
        FileHeaderLayout.writeLaneDescriptor(seg, 0L, lane);
        assertArrayEquals(expected, actual, "Vector 2 LaneDescriptor mismatch");

        FileHeaderLayout.LaneDescriptorData decoded = FileHeaderLayout.readLaneDescriptor(MemorySegment.ofArray(expected), 0L);
        assertEquals(lane, decoded);
    }

    // 3..13. Vector 3a (7 strings), 3b (Resource), 3c (Scope), 3d (MetricRef), 3e (AttributeSet)
    @Test
    void vector3_all11DictionaryEntries() {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment seg = arena.allocate(4096, 64);
            DictionaryStore dict = new DictionaryStore(null, seg, 0L, 4096L, 1024, true);

            // 3a-1: "service.name" (ref=64)
            int rServiceName = dict.internString("service.name");
            assertEquals(64, rServiceName);
            assertSliceHex(seg, 64, 24,
                    "14 00 00 00 01 00 00 00 73 65 72 76 69 63 65 2E 6E 61 6D 65 00 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("service.name"), dict.readEntry(64));

            // 3a-2: "otlp.demo" (ref=88)
            int rOtlpDemo = dict.internString("otlp.demo");
            assertEquals(88, rOtlpDemo);
            assertSliceHex(seg, 88, 24,
                    "11 00 00 00 01 00 00 00 6F 74 6C 70 2E 64 65 6D 6F 00 00 00 00 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("otlp.demo"), dict.readEntry(88));

            // 3a-3: "1.0.0" (ref=112)
            int rVer = dict.internString("1.0.0");
            assertEquals(112, rVer);
            assertSliceHex(seg, 112, 16,
                    "0D 00 00 00 01 00 00 00 31 2E 30 2E 30 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("1.0.0"), dict.readEntry(112));

            // 3a-4: "http.req.count" (ref=128)
            int rMetricName = dict.internString("http.req.count");
            assertEquals(128, rMetricName);
            assertSliceHex(seg, 128, 24,
                    "16 00 00 00 01 00 00 00 68 74 74 70 2E 72 65 71 2E 63 6F 75 6E 74 00 00");
            assertEquals(new DictionaryCodec.StringEntry("http.req.count"), dict.readEntry(128));

            // 3a-5: "{req}" (ref=152)
            int rUnit = dict.internString("{req}");
            assertEquals(152, rUnit);
            assertSliceHex(seg, 152, 16,
                    "0D 00 00 00 01 00 00 00 7B 72 65 71 7D 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("{req}"), dict.readEntry(152));

            // 3a-6: "http.method" (ref=168)
            int rHttpMethod = dict.internString("http.method");
            assertEquals(168, rHttpMethod);
            assertSliceHex(seg, 168, 24,
                    "13 00 00 00 01 00 00 00 68 74 74 70 2E 6D 65 74 68 6F 64 00 00 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("http.method"), dict.readEntry(168));

            // 3a-7: "http.status" (ref=192)
            int rHttpStatus = dict.internString("http.status");
            assertEquals(192, rHttpStatus);
            assertSliceHex(seg, 192, 24,
                    "13 00 00 00 01 00 00 00 68 74 74 70 2E 73 74 61 74 75 73 00 00 00 00 00");
            assertEquals(new DictionaryCodec.StringEntry("http.status"), dict.readEntry(192));

            // 3b: Kind 2 — Resource (ref=216, entry_len=34, aligned=40)
            DictionaryCodec.ResourceEntry resource = new DictionaryCodec.ResourceEntry(
                    0, 0,
                    List.of(new AnyValue.TlvAttr(rServiceName, AnyValue.ofString("checkout"))),
                    List.of());
            int rResource = dict.internResource(resource);
            assertEquals(216, rResource);
            assertSliceHex(seg, 216, 40,
                    "22 00 00 00 02 00 00 00 00 00 00 00 00 00 00 00"
                    + "01 00 00 00 81 40 00 00 00 08 63 68 65 63 6B 6F"
                    + "75 74 00 00 00 00 00 00");
            assertEquals(resource, dict.readEntry(216));

            // 3c: Kind 3 — InstrumentationScope (ref=256, entry_len=32, aligned=32)
            DictionaryCodec.ScopeEntry scope = new DictionaryCodec.ScopeEntry(
                    rResource, rOtlpDemo, rVer, 0, 0, List.of());
            int rScope = dict.internScope(scope);
            assertEquals(256, rScope);
            assertSliceHex(seg, 256, 32,
                    "20 00 00 00 03 00 00 00 D8 00 00 00 58 00 00 00"
                    + "70 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00");
            assertEquals(scope, dict.readEntry(256));

            // 3d: Kind 4 — MetricRef (ref=288, entry_len=40, aligned=40)
            DictionaryCodec.MetricRefEntry metricRef = new DictionaryCodec.MetricRefEntry(
                    rScope, rMetricName, 0, rUnit, 0L,
                    TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC,
                    DictionaryCodec.SumConfig.INSTANCE,
                    new int[0], List.of());
            int rMetric = dict.internMetric(metricRef);
            assertEquals(288, rMetric);
            assertSliceHex(seg, 288, 40,
                    "28 00 00 00 04 00 00 00 00 01 00 00 80 00 00 00"
                    + "00 00 00 00 98 00 00 00 00 00 00 00 00 00 00 00"
                    + "02 02 01 00 00 00 00 00");
            assertEquals(metricRef, dict.readEntry(288));

            // 3e: Kind 5 — AttributeSet (ref=328, entry_len=30, aligned=32)
            List<AnyValue.TlvAttr> attrSetAttrs = List.of(
                    new AnyValue.TlvAttr(rHttpMethod, AnyValue.ofString("GET")),
                    new AnyValue.TlvAttr(rHttpStatus, AnyValue.ofLong(200)));
            int rAttrSet = dict.internAttributeSet(attrSetAttrs);
            assertEquals(328, rAttrSet);
            assertSliceHex(seg, 328, 32,
                    "1E 00 00 00 05 00 00 00 02 00 00 00 81 A8 00 00"
                    + "00 03 47 45 54 04 C0 00 00 00 C8 00 00 00 00 00");
            assertEquals(new DictionaryCodec.AttributeSetEntry(attrSetAttrs), dict.readEntry(328));

            assertEquals(360L, dict.endOffset());
            assertEquals(11L, dict.numEntries());
        }
    }

    // 14. Vector 4a — Codec 0x01 Measurement with attr_set_ref (40 B)
    @Test
    void vector4a_measurementAttrSetRef() {
        byte[] expected = hex(
                "24 00 00 00 01 01 00 00 04 00 00 00 20 01 00 00"
                + "00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00"
                + "48 01 00 00 00 00 00 00");

        Codec01.Measurement m = Codec01.Measurement.ofLong(288, T1, 42L, 328, null, List.of());
        byte[] actual = encodeCodec01MeasurementFrame(m);
        assertArrayEquals(expected, actual, "Vector 4a Measurement (attr_set_ref) mismatch");

        // Also test fast-path zero-alloc encoder
        byte[] fast = new byte[40];
        MemorySegment fastSeg = MemorySegment.ofArray(fast);
        int payloadLen = Codec01.encodeMeasurementFast(fastSeg, 8L, fast.length, 288, T1, false, 42L, false, 328, null);
        int aligned = Codec01.writeFrameEnvelopeAndPad(fastSeg, 0L, fast.length, CODEC_BINARY, SIGNAL_METRICS, payloadLen);
        assertEquals(40, aligned);
        assertArrayEquals(expected, fast, "Vector 4a fast path mismatch");

        Codec01.Measurement decoded = Codec01.decodeMeasurementPayload(MemorySegment.ofArray(expected), 8L, 36L);
        assertEquals(m, decoded);
    }

    // 15. Vector 4b — Codec 0x01 Measurement with double + 2 inline TLV attributes (56 B)
    @Test
    void vector4b_measurementDoubleInlineAttrs() {
        byte[] expected = hex(
                "32 00 00 00 01 01 00 00 01 02 00 00 20 01 00 00"
                + "00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40"
                + "81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00"
                + "00 00 00 00 00 00 00 00");

        Codec01.Measurement m = Codec01.Measurement.ofDouble(
                288, T1, 14.25d, 0, null,
                List.of(
                        new AnyValue.TlvAttr(168, AnyValue.ofString("GET")),
                        new AnyValue.TlvAttr(192, AnyValue.ofLong(200))));
        byte[] actual = encodeCodec01MeasurementFrame(m);
        assertArrayEquals(expected, actual, "Vector 4b Measurement (double + inline attrs) mismatch");

        Codec01.Measurement decoded = Codec01.decodeMeasurementPayload(MemorySegment.ofArray(expected), 8L, 50L);
        assertEquals(m, decoded);
    }

    // 16. Vector 5a — Codec 0x01 StartSpan (80 B)
    @Test
    void vector5a_startSpan() {
        byte[] expected = hex(
                "50 00 00 00 01 02 00 00 01 01 01 00 00 01 00 00"
                + "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
                + "A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17"
                + "02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8"
                + "05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54");

        Codec01.StartSpan startSpan = new Codec01.StartSpan(
                256, TRACE_ID, SPAN_ID, T1, 2, 1, PARENT_SPAN_ID, 0, "GET /", null,
                List.of(new AnyValue.TlvAttr(168, AnyValue.ofString("GET"))));
        byte[] actual = encodeCodec01SpanEventFrame(startSpan);
        assertArrayEquals(expected, actual, "Vector 5a StartSpan mismatch");

        Codec01.SpanEvent decoded = Codec01.decodeSpanEventPayload(MemorySegment.ofArray(expected), 8L, 80L);
        assertEquals(startSpan, decoded);
    }

    // 17. Vector 5b — Codec 0x01 AddEvent (64 B)
    @Test
    void vector5b_addEvent() {
        byte[] expected = hex(
                "40 00 00 00 01 02 00 00 07 00 01 00 00 01 00 00"
                + "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
                + "A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17"
                + "05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00");

        Codec01.AddEvent addEvent = new Codec01.AddEvent(
                256, TRACE_ID, SPAN_ID, T2, 0, "db.ok",
                List.of(new AnyValue.TlvAttr(192, AnyValue.ofLong(200))));
        byte[] actual = encodeCodec01SpanEventFrame(addEvent);
        assertArrayEquals(expected, actual, "Vector 5b AddEvent mismatch");

        Codec01.SpanEvent decoded = Codec01.decodeSpanEventPayload(MemorySegment.ofArray(expected), 8L, 64L);
        assertEquals(addEvent, decoded);
    }

    // 18. Vector 5c — Codec 0x01 EndSpan (56 B)
    @Test
    void vector5c_endSpan() {
        byte[] expected = hex(
                "34 00 00 00 01 02 00 00 02 00 00 00 00 01 00 00"
                + "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
                + "A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17"
                + "01 00 00 00 00 00 00 00");

        Codec01.EndSpan endSpan = new Codec01.EndSpan(
                256, TRACE_ID, SPAN_ID, T3, 1, false, 0, 0, 0, null);
        byte[] actual = encodeCodec01SpanEventFrame(endSpan);
        assertArrayEquals(expected, actual, "Vector 5c EndSpan mismatch");

        Codec01.SpanEvent decoded = Codec01.decodeSpanEventPayload(MemorySegment.ofArray(expected), 8L, 52L);
        assertEquals(endSpan, decoded);
    }

    // 19. Vector 6 — Codec 0x01 LogEvent (88 B)
    @Test
    void vector6_logEvent() {
        byte[] expected = hex(
                "52 00 00 00 01 03 00 00 1D 09 01 00 00 01 00 00"
                + "00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17"
                + "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
                + "A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E"
                + "46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00"
                + "00 00 00 00 00 00 00 00");

        Codec01.LogEvent logEvent = new Codec01.LogEvent(
                256, T1, 9, T1 + 100L, true, 0, 0,
                new SpanContextData(TRACE_ID, SPAN_ID, 1),
                "INFO",
                AnyValue.ofString("hello"),
                List.of(new AnyValue.TlvAttr(192, AnyValue.ofLong(200))));

        byte[] buf = new byte[256];
        MemorySegment seg = MemorySegment.ofArray(buf);
        int payloadLen = Codec01.encodeLogEventPayload(seg, 8L, buf.length, logEvent);
        int aligned = Codec01.writeFrameEnvelopeAndPad(seg, 0L, buf.length, CODEC_BINARY, SIGNAL_LOGS, payloadLen);
        byte[] actual = java.util.Arrays.copyOf(buf, aligned);
        assertArrayEquals(expected, actual, "Vector 6 LogEvent mismatch");

        Codec01.LogEvent decoded = Codec01.decodeLogEventPayload(MemorySegment.ofArray(expected), 8L, 82L);
        assertEquals(logEvent, decoded);
    }

    // 20. Vector 7 — Codec 0x02 Columnar SoA Metrics Batch (N=2, 120 B)
    @Test
    void vector7_columnarSoaMetricsBatch() {
        byte[] expected = hex(
                "71 00 00 00 02 01 00 00 02 00 03 00 20 01 00 00"
                + "00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00"
                + "00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00"
                + "00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00"
                + "00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00"
                + "C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00"
                + "C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45"
                + "54 00 00 00 00 00 00 00");

        List<Codec02.MetricRow> rows = List.of(
                Codec02.MetricRow.ofLong(288, T1, 10L, 0, null, List.of(
                        new AnyValue.TlvAttr(168, AnyValue.ofString("GET")),
                        new AnyValue.TlvAttr(192, AnyValue.ofLong(200)))),
                Codec02.MetricRow.ofDouble(288, T1 + 1000L, 2.5d, 0, null, List.of(
                        new AnyValue.TlvAttr(168, AnyValue.ofString("GET")),
                        new AnyValue.TlvAttr(192, AnyValue.ofLong(201)))));

        byte[] buf = new byte[512];
        MemorySegment seg = MemorySegment.ofArray(buf);
        int payloadLen = Codec02.encodeMetricsPayload(seg, 8L, buf.length, rows, 512);
        int aligned = Codec01.writeFrameEnvelopeAndPad(seg, 0L, buf.length, CODEC_COLUMNAR_SOA, SIGNAL_METRICS, payloadLen);
        assertEquals(113, FRAME_ENVELOPE_SIZE + payloadLen);
        assertEquals(120, aligned);
        byte[] actual = java.util.Arrays.copyOf(buf, aligned);
        assertArrayEquals(expected, actual, "Vector 7 Codec 0x02 SoA Metrics mismatch");

        List<Codec02.MetricRow> decoded = Codec02.decodeMetricsPayload(MemorySegment.ofArray(expected), 8L, 113L);
        assertEquals(rows, decoded);
    }

    private static byte[] encodeCodec01MeasurementFrame(Codec01.Measurement m) {
        byte[] buf = new byte[256];
        MemorySegment seg = MemorySegment.ofArray(buf);
        int payloadLen = Codec01.encodeMeasurementPayload(seg, 8L, buf.length, m);
        int aligned = Codec01.writeFrameEnvelopeAndPad(seg, 0L, buf.length, CODEC_BINARY, SIGNAL_METRICS, payloadLen);
        return java.util.Arrays.copyOf(buf, aligned);
    }

    private static byte[] encodeCodec01SpanEventFrame(Codec01.SpanEvent ev) {
        byte[] buf = new byte[256];
        MemorySegment seg = MemorySegment.ofArray(buf);
        int payloadLen = Codec01.encodeSpanEventPayload(seg, 8L, buf.length, ev);
        int aligned = Codec01.writeFrameEnvelopeAndPad(seg, 0L, buf.length, CODEC_BINARY, SIGNAL_TRACES, payloadLen);
        return java.util.Arrays.copyOf(buf, aligned);
    }

    private static void assertSliceHex(MemorySegment seg, int off, int len, String expectedHex) {
        byte[] actual = new byte[len];
        MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, off, actual, 0, len);
        byte[] expected = hex(expectedHex);
        assertArrayEquals(expected, actual, "Slice mismatch at offset " + off);
    }

    static byte[] hex(String s) {
        String clean = s.replaceAll("\\s+", "");
        byte[] out = new byte[clean.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(clean.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }
}
