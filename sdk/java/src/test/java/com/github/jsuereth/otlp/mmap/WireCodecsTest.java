package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;
import com.github.jsuereth.otlp.mmap.wire.TlvCodec;
import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for TLV, Dictionary v2 (all 5 kinds + all 5 metric aggs), Codec 0x01 (all 7 SpanEvents + Log + Meas),
 * Codec 0x02 (SoA Metrics + CSR + arenas + exemplars), depth-64 cap, and exhaustive prefix-truncation safety.
 */
class WireCodecsTest {

    private static final byte[] TRACE_ID = ConformanceVectorsTest.hex("0102030405060708090A0B0C0D0E0F10");
    private static final byte[] SPAN_ID = ConformanceVectorsTest.hex("A1A2A3A4A5A6A7A8");
    private static final byte[] PARENT_ID = ConformanceVectorsTest.hex("B1B2B3B4B5B6B7B8");

    @Test
    void tlvAnyValueRoundTripAllKindsAndKeyRef64() {
        String longStr = "x".repeat(300); // > 255 -> u16 length encoding
        byte[] longBytes = new byte[280];
        for (int i = 0; i < longBytes.length; i++) longBytes[i] = (byte) i;

        AnyValue complex = new AnyValue.KvList(List.of(
                new AnyValue.TlvAttr(64L, AnyValue.Empty.INSTANCE),
                new AnyValue.TlvAttr(72L, AnyValue.ofString("short")),
                new AnyValue.TlvAttr(80L, AnyValue.ofString(longStr)),
                new AnyValue.TlvAttr(88L, AnyValue.ofBoolean(false)),
                new AnyValue.TlvAttr(96L, AnyValue.ofBoolean(true)),
                new AnyValue.TlvAttr(104L, AnyValue.ofLong(42L)),
                new AnyValue.TlvAttr(112L, AnyValue.ofLong(Long.MAX_VALUE)),
                new AnyValue.TlvAttr(120L, AnyValue.ofDouble(-3.14159d)),
                new AnyValue.TlvAttr(128L, AnyValue.ofBytes(new byte[] {1, 2, 3})),
                new AnyValue.TlvAttr(136L, AnyValue.ofBytes(longBytes)),
                new AnyValue.TlvAttr(144L, new AnyValue.ValueRef(128L)),
                new AnyValue.TlvAttr(152L, new AnyValue.ValueRef(0x1_0000_0040L)), // VALUE_REF64
                new AnyValue.TlvAttr(0x1_0000_0080L, new AnyValue.Array(List.of(
                        AnyValue.ofString("nested"), AnyValue.ofLong(-100L), AnyValue.ofDouble(0.5d)))) // KEY_REF64
        ));

        byte[] buf = new byte[4096];
        MemorySegment seg = MemorySegment.ofArray(buf);
        long end = TlvCodec.writeAnyValue(seg, 0L, buf.length, complex);
        assertEquals(TlvCodec.encodedSize(complex), end);

        WireBuffer.Cursor cur = new WireBuffer.Cursor(0L, end);
        AnyValue decoded = TlvCodec.readAnyValue(seg, cur);
        assertEquals(end, cur.pos);
        assertEquals(complex, decoded);
    }

    @Test
    void tlvDepthCap64EnforcedOnEncodeAndDecode() {
        // Depth 64 succeeds
        AnyValue depth64 = AnyValue.ofLong(1L);
        for (int i = 0; i < MAX_TLV_DEPTH; i++) {
            depth64 = new AnyValue.Array(List.of(depth64));
        }
        byte[] buf = new byte[4096];
        MemorySegment seg = MemorySegment.ofArray(buf);
        long end = TlvCodec.writeAnyValue(seg, 0L, buf.length, depth64);
        WireBuffer.Cursor cur = new WireBuffer.Cursor(0L, end);
        assertEquals(depth64, TlvCodec.readAnyValue(seg, cur));

        // Depth 65 fails on encode
        AnyValue depth65 = new AnyValue.Array(List.of(depth64));
        WireException encEx = assertThrows(WireException.class,
                () -> TlvCodec.writeAnyValue(seg, 0L, buf.length, depth65));
        assertEquals(WireException.Code.MAX_DEPTH_EXCEEDED, encEx.code());

        // Craft raw depth-65 nested ARRAY payload and verify decoder rejects it cleanly
        byte[] bad = new byte[(MAX_TLV_DEPTH + 1) * 3 + 1];
        for (int i = 0; i <= MAX_TLV_DEPTH; i++) {
            bad[i * 3] = (byte) VAL_ARRAY;
            bad[i * 3 + 1] = 1;
            bad[i * 3 + 2] = 0;
        }
        bad[(MAX_TLV_DEPTH + 1) * 3] = (byte) VAL_EMPTY;
        WireException decEx = assertThrows(WireException.class,
                () -> TlvCodec.readAnyValue(MemorySegment.ofArray(bad), new WireBuffer.Cursor(0L, bad.length)));
        assertEquals(WireException.Code.MAX_DEPTH_EXCEEDED, decEx.code());
    }

    @Test
    void dictionaryAll5KindsAndAll5MetricAggregationsRoundTrip() {
        List<DictionaryCodec.Entry> entries = List.of(
                new DictionaryCodec.StringEntry("hello-utf8-🚀"),
                new DictionaryCodec.ResourceEntry(
                        64, 2,
                        List.of(new AnyValue.TlvAttr(64, AnyValue.ofString("svc"))),
                        List.of(new DictionaryCodec.EntityRef(64, 88, new int[] {64, 88}, new int[] {112}))),
                new DictionaryCodec.ScopeEntry(
                        216, 88, 112, 128, 1,
                        List.of(new AnyValue.TlvAttr(168, AnyValue.ofBoolean(true)))),
                new DictionaryCodec.MetricRefEntry(
                        256, 128, 152, 168, 1_700_000_000_000_000_000L,
                        TEMPORALITY_UNSPECIFIED, 0, DictionaryCodec.GaugeConfig.INSTANCE,
                        new int[] {168}, List.of(new AnyValue.TlvAttr(192, AnyValue.ofString("meta")))),
                new DictionaryCodec.MetricRefEntry(
                        256, 128, 0, 152, 0L,
                        TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC, DictionaryCodec.SumConfig.INSTANCE,
                        new int[0], List.of()),
                new DictionaryCodec.MetricRefEntry(
                        256, 128, 0, 152, 123456L,
                        TEMPORALITY_DELTA, AGG_FLAG_NO_MIN_MAX,
                        new DictionaryCodec.ExplicitHistogramConfig(new double[] {0.0, 5.0, 10.0, 50.0}),
                        new int[] {168, 192}, List.of()),
                new DictionaryCodec.MetricRefEntry(
                        256, 128, 0, 152, 0L,
                        TEMPORALITY_CUMULATIVE, 0,
                        new DictionaryCodec.ExponentialHistogramConfig(160, 20, 0.0001d),
                        new int[0], List.of()),
                new DictionaryCodec.MetricRefEntry(
                        256, 128, 0, 152, 0L,
                        TEMPORALITY_CUMULATIVE, 0,
                        new DictionaryCodec.SummaryConfig(new double[] {0.5, 0.9, 0.99}),
                        new int[0], List.of()),
                new DictionaryCodec.AttributeSetEntry(List.of(
                        new AnyValue.TlvAttr(168, AnyValue.ofString("POST")),
                        new AnyValue.TlvAttr(192, AnyValue.ofLong(201))))
        );

        byte[] buf = new byte[4096];
        MemorySegment seg = MemorySegment.ofArray(buf);
        for (DictionaryCodec.Entry entry : entries) {
            DictionaryCodec.EncodedEntry enc = DictionaryCodec.encodeEntry(seg, 0L, buf.length, entry);
            assertEquals(0, enc.alignedLen() % 8);
            assertEquals(entry, DictionaryCodec.decodeEntry(seg, 0L, enc.alignedLen()));

            // Exhaustive prefix truncation: every prefix shorter than entryLen must throw WireException (never crash)
            for (int trunc = 0; trunc < enc.entryLen(); trunc++) {
                int len = trunc;
                assertThrows(WireException.class, () -> DictionaryCodec.decodeEntry(seg, 0L, len),
                        "Expected WireException for dict entry truncated at " + len + "/" + enc.entryLen());
            }
        }
    }

    @Test
    void codec01All7SpanEventKindsAndLogAndMeasurementRoundTripAndTruncation() {
        List<Codec01.SpanEvent> spanEvents = List.of(
                new Codec01.StartSpan(
                        256, TRACE_ID, SPAN_ID, 1_700_000_001_000_000_000L, 2, 0x101,
                        PARENT_ID, 3, "GET /orders", "vendor=abc",
                        List.of(new AnyValue.TlvAttr(168, AnyValue.ofString("GET")))),
                new Codec01.EndSpan(
                        256, TRACE_ID, SPAN_ID, 1_700_000_002_000_000_000L, 2, true, 1, 2, 3, "timeout"),
                new Codec01.ChangeSpanName(256, TRACE_ID, SPAN_ID, "GET /orders/{id}"),
                new Codec01.UpdateAttributes(256, TRACE_ID, SPAN_ID, 1, List.of(
                        new AnyValue.TlvAttr(192, AnyValue.ofLong(504)))),
                new Codec01.AddLink(256, TRACE_ID, SPAN_ID, List.of(
                        new Codec01.LinkRecord(TRACE_ID, PARENT_ID, 1, 0, "k=v",
                                List.of(new AnyValue.TlvAttr(168, AnyValue.ofString("linked")))))),
                new Codec01.SetStatus(256, TRACE_ID, SPAN_ID, 2, "upstream error"),
                new Codec01.AddEvent(256, TRACE_ID, SPAN_ID, 1_700_000_001_500_000_000L, 1, "retry",
                        List.of(new AnyValue.TlvAttr(192, AnyValue.ofLong(2))))
        );

        byte[] buf = new byte[2048];
        MemorySegment seg = MemorySegment.ofArray(buf);
        for (Codec01.SpanEvent ev : spanEvents) {
            int len = Codec01.encodeSpanEventPayload(seg, 0L, buf.length, ev);
            assertEquals(ev, Codec01.decodeSpanEventPayload(seg, 0L, len));
            for (int trunc = 0; trunc < len; trunc++) {
                int t = trunc;
                assertThrows(WireException.class, () -> Codec01.decodeSpanEventPayload(seg, 0L, t));
            }
        }

        // LogEvent with ALL 6 presence flags set
        Codec01.LogEvent fullLog = new Codec01.LogEvent(
                256, 1_700_000_001_000_000_000L, 17, 1_700_000_001_000_000_500L, true,
                128, 2, new SpanContextData(TRACE_ID, SPAN_ID, 0x101), "ERROR",
                new AnyValue.KvList(List.of(new AnyValue.TlvAttr(168, AnyValue.ofString("boom")))),
                List.of(new AnyValue.TlvAttr(192, AnyValue.ofLong(500))));
        int logLen = Codec01.encodeLogEventPayload(seg, 0L, buf.length, fullLog);
        assertEquals(fullLog, Codec01.decodeLogEventPayload(seg, 0L, logLen));
        for (int trunc = 0; trunc < logLen; trunc++) {
            int t = trunc;
            assertThrows(WireException.class, () -> Codec01.decodeLogEventPayload(seg, 0L, t));
        }

        // Measurement with attr_set_ref + SpanContext + inline attrs + noRecordedValue
        Codec01.Measurement fullMeas = new Codec01.Measurement(
                288, 1_700_000_001_000_000_000L, true, Double.doubleToRawLongBits(99.5d),
                true, 328, new SpanContextData(TRACE_ID, SPAN_ID, 1),
                List.of(new AnyValue.TlvAttr(168, AnyValue.ofString("PUT"))));
        int measLen = Codec01.encodeMeasurementPayload(seg, 0L, buf.length, fullMeas);
        assertEquals(fullMeas, Codec01.decodeMeasurementPayload(seg, 0L, measLen));
        for (int trunc = 0; trunc < measLen; trunc++) {
            int t = trunc;
            assertThrows(WireException.class, () -> Codec01.decodeMeasurementPayload(seg, 0L, t));
        }
    }

    @Test
    void codec02SoaFullFeaturesAndValidation() {
        // Non-uniform metric_refs, wide timestamps (> u32 delta), attr_set_refs, exemplars,
        // wide_vals (i64, double, ValueRef64), bytes_arena (Bytes + Nested TLV), deduplicated strings
        long tBase = 1_700_000_000_000_000_000L;
        long tFar = tBase + 10_000_000_000L; // > 4.29s -> forces 64-bit timestamps!
        List<Codec02.MetricRow> rows = List.of(
                new Codec02.MetricRow(
                        288, tBase, false, 100L, false, 328,
                        new SpanContextData(TRACE_ID, SPAN_ID, 1),
                        List.of(
                                new AnyValue.TlvAttr(64, AnyValue.Empty.INSTANCE),
                                new AnyValue.TlvAttr(72, AnyValue.ofString("dup")),
                                new AnyValue.TlvAttr(80, AnyValue.ofBoolean(false)),
                                new AnyValue.TlvAttr(88, AnyValue.ofBoolean(true)),
                                new AnyValue.TlvAttr(96, AnyValue.ofLong(1234567890123L)), // wide i64
                                new AnyValue.TlvAttr(104, AnyValue.ofDouble(42.125d)))),
                new Codec02.MetricRow(
                        320, tFar, true, Double.doubleToRawLongBits(3.5d), true, 0, null,
                        List.of(
                                new AnyValue.TlvAttr(72, AnyValue.ofString("dup")),
                                new AnyValue.TlvAttr(112, AnyValue.ofBytes(new byte[] {9, 8, 7})),
                                new AnyValue.TlvAttr(120, new AnyValue.ValueRef(128L)),
                                new AnyValue.TlvAttr(128, new AnyValue.ValueRef(0x1_0000_0040L)),
                                new AnyValue.TlvAttr(136, new AnyValue.Array(List.of(AnyValue.ofLong(7), AnyValue.ofString("ok"))))))
        );

        byte[] buf = new byte[MAX_SOA_FRAME_SIZE];
        MemorySegment seg = MemorySegment.ofArray(buf);
        int payloadLen = Codec02.encodeMetricsPayload(seg, 0L, buf.length, rows, MAX_SOA_FRAME_SIZE);
        List<Codec02.MetricRow> decoded = Codec02.decodeMetricsPayload(seg, 0L, payloadLen);
        assertEquals(rows, decoded);

        // Exhaustive prefix truncation on Codec 0x02
        for (int trunc = 0; trunc < payloadLen; trunc++) {
            int t = trunc;
            assertThrows(WireException.class, () -> Codec02.decodeMetricsPayload(seg, 0L, t));
        }

        // Row count > 256 rejected
        List<Codec02.MetricRow> tooMany = new ArrayList<>();
        for (int i = 0; i < 257; i++) {
            tooMany.add(Codec02.MetricRow.ofLong(288, tBase + i, i, 0, null, List.of()));
        }
        assertThrows(WireException.class,
                () -> Codec02.encodeMetricsPayload(seg, 0L, buf.length, tooMany, MAX_SOA_FRAME_SIZE));
    }

    @Test
    void invalidUtf8RejectedCleanly() {
        byte[] badStrEntry = new byte[] {
                10, 0, 0, 0, DICT_KIND_STRING, 0, 0, 0, (byte) 0xFF, (byte) 0xFE, 0, 0, 0, 0, 0, 0
        };
        WireException ex = assertThrows(WireException.class,
                () -> DictionaryCodec.decodeEntry(MemorySegment.ofArray(badStrEntry), 0L, badStrEntry.length));
        assertEquals(WireException.Code.INVALID_UTF8, ex.code());
    }
}
