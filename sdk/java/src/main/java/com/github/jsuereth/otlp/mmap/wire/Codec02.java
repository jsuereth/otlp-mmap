package com.github.jsuereth.otlp.mmap.wire;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Codec {@code 0x02} (Columnar SoA Micro-Batch) encoder and decoder for Metrics ({@code signal_kind = 1}),
 * enforcing natural column alignment, intra-batch string deduplication, CSR validation,
 * single-pass UTF-8 validation on {@code string_arena}, and strict frame/row/attr caps.
 */
public final class Codec02 {

    private Codec02() {}

    public record MetricRow(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef,
            SpanContextData exemplar,
            List<AnyValue.TlvAttr> attributes) {
        public MetricRow {
            attributes = List.copyOf(attributes);
        }

        public static MetricRow ofLong(
                int metricRef,
                long timeUnixNano,
                long value,
                int attrSetRef,
                SpanContextData exemplar,
                List<AnyValue.TlvAttr> attributes) {
            return new MetricRow(metricRef, timeUnixNano, false, value, false, attrSetRef, exemplar, attributes);
        }

        public static MetricRow ofDouble(
                int metricRef,
                long timeUnixNano,
                double value,
                int attrSetRef,
                SpanContextData exemplar,
                List<AnyValue.TlvAttr> attributes) {
            return new MetricRow(
                    metricRef,
                    timeUnixNano,
                    true,
                    Double.doubleToRawLongBits(value),
                    false,
                    attrSetRef,
                    exemplar,
                    attributes);
        }

        public long longValue() {
            return valueBits;
        }

        public double doubleValue() {
            return Double.longBitsToDouble(valueBits);
        }
    }

    /**
     * Zero-allocation fast path for encoding a columnar Metrics SoA batch from primitive staging arrays
     * (no inline attributes and no exemplars).
     *
     * @return exact payload byte length (excluding the 8-byte frame envelope)
     */
    public static int encodePrimitiveMetricsPayload(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int[] metricRefs,
            long[] timestamps,
            long[] valueBits,
            int[] attrSetRefs,
            byte[] rowFlags,
            int rowCount,
            int maxFrameSize) {
        if (rowCount < 1 || rowCount > MAX_SOA_ROWS) {
            throw new WireException(WireException.Code.INVALID_FRAME, "SoA row_count out of range: " + rowCount);
        }
        int effectiveMax = Math.min(maxFrameSize, MAX_SOA_FRAME_SIZE);
        long maxPayload = effectiveMax - FRAME_ENVELOPE_SIZE;
        long effectiveLimit = Math.min(limit, payloadStart + maxPayload);

        int firstMetricRef = metricRefs[0];
        boolean uniformRef = true;
        long minTs = timestamps[0];
        long maxTs = minTs;
        boolean hasAttrSets = attrSetRefs[0] != 0;

        for (int i = 1; i < rowCount; i++) {
            if (metricRefs[i] != firstMetricRef) {
                uniformRef = false;
            }
            long ts = timestamps[i];
            if (Long.compareUnsigned(ts, minTs) < 0) minTs = ts;
            if (Long.compareUnsigned(ts, maxTs) > 0) maxTs = ts;
            if (attrSetRefs[i] != 0) hasAttrSets = true;
        }

        boolean deltaTs = Long.compareUnsigned(maxTs - minTs, 0xFFFF_FFFFL) <= 0;
        long baseTs = deltaTs ? minTs : 0L;

        int batchFlags = 0;
        if (deltaTs) batchFlags |= SOA_FLAG_DELTA_TS_U32;
        if (uniformRef) batchFlags |= SOA_FLAG_UNIFORM_REF;
        if (hasAttrSets) batchFlags |= SOA_FLAG_HAS_ATTR_SETS;

        WireBuffer.checkWritable(payloadStart, SOA_BATCH_HEADER_SIZE, effectiveLimit, "SoA.header");
        // Write 32-byte Columnar Batch Header
        WireBuffer.putU16(seg, payloadStart, rowCount);
        WireBuffer.putU16(seg, payloadStart + 2, batchFlags);
        WireBuffer.putI32(seg, payloadStart + 4, uniformRef ? firstMetricRef : 0);
        WireBuffer.putI64(seg, payloadStart + 8, baseTs);
        WireBuffer.putI64(seg, payloadStart + 16, 0L); // totalAttrs=0, wideValCount=0, stringArenaBytes=0, bytesArenaBytes=0
        WireBuffer.putI64(seg, payloadStart + 24, 0L); // auxSectionOffset=0, reserved=0

        int rel = SOA_BATCH_HEADER_SIZE; // 32 is already 8-byte aligned

        // 1. values[rowCount]: u64[] (bulk vectorized copy)
        long valBytes = 8L * rowCount;
        WireBuffer.checkWritable(payloadStart + rel, valBytes, effectiveLimit, "SoA.values");
        MemorySegment.copy(valueBits, 0, seg, WireBuffer.LE_LONG_UNALIGNED, payloadStart + rel, rowCount);
        rel += (int) valBytes;

        // 2. timestamps[rowCount]: u32[] if DELTA_TS_U32 else u64[] (rel is 8-byte aligned)
        if (deltaTs) {
            long tsBytes = 4L * rowCount;
            WireBuffer.checkWritable(payloadStart + rel, tsBytes, effectiveLimit, "SoA.timestamps32");
            long p = payloadStart + rel;
            for (int i = 0; i < rowCount; i++) {
                WireBuffer.putI32(seg, p, (int) (timestamps[i] - baseTs));
                p += 4;
            }
            rel += (int) tsBytes;
        } else {
            long tsBytes = 8L * rowCount;
            WireBuffer.checkWritable(payloadStart + rel, tsBytes, effectiveLimit, "SoA.timestamps64");
            MemorySegment.copy(timestamps, 0, seg, WireBuffer.LE_LONG_UNALIGNED, payloadStart + rel, rowCount);
            rel += (int) tsBytes;
        }

        // 3. metric_refs[rowCount]: u32[] (omitted if UNIFORM_REF; rel is already 4-byte aligned)
        if (!uniformRef) {
            long mrBytes = 4L * rowCount;
            WireBuffer.checkWritable(payloadStart + rel, mrBytes, effectiveLimit, "SoA.metric_refs");
            MemorySegment.copy(metricRefs, 0, seg, WireBuffer.LE_INT_UNALIGNED, payloadStart + rel, rowCount);
            rel += (int) mrBytes;
        }

        // 4. attr_set_refs[rowCount]: u32[] (omitted if !HAS_ATTR_SETS; rel is already 4-byte aligned)
        if (hasAttrSets) {
            long asBytes = 4L * rowCount;
            WireBuffer.checkWritable(payloadStart + rel, asBytes, effectiveLimit, "SoA.attr_set_refs");
            MemorySegment.copy(attrSetRefs, 0, seg, WireBuffer.LE_INT_UNALIGNED, payloadStart + rel, rowCount);
            rel += (int) asBytes;
        }

        // 5. row_flags[rowCount]: u8[] (align 1)
        WireBuffer.checkWritable(payloadStart + rel, rowCount, effectiveLimit, "SoA.row_flags");
        MemorySegment.copy(rowFlags, 0, seg, ValueLayout.JAVA_BYTE, payloadStart + rel, rowCount);
        rel += rowCount;

        int alignedFrameLen = alignUp(FRAME_ENVELOPE_SIZE + rel, 8);
        if (alignedFrameLen > effectiveMax) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE,
                    "SoA frame aligned size " + alignedFrameLen + " exceeds max " + effectiveMax);
        }
        return rel;
    }

    /**
     * Encodes a Metrics Columnar SoA batch payload into {@code seg} starting at {@code payloadStart},
     * enforcing {@code 1 <= rowCount <= 256}, {@code totalAttrs <= 4096}, and {@code 8 + payloadLen <= maxFrameSize <= 8192}.
     *
     * @return exact payload byte length (excluding the 8-byte frame envelope)
     */
    public static int encodeMetricsPayload(
            MemorySegment seg,
            long payloadStart,
            long limit,
            List<MetricRow> rows,
            int maxFrameSize) {
        int rowCount = rows.size();
        if (rowCount < 1 || rowCount > MAX_SOA_ROWS) {
            throw new WireException(WireException.Code.INVALID_FRAME, "SoA row_count out of range: " + rowCount);
        }
        int effectiveMax = Math.min(maxFrameSize, MAX_SOA_FRAME_SIZE);
        long maxPayload = effectiveMax - FRAME_ENVELOPE_SIZE;
        long effectiveLimit = Math.min(limit, payloadStart + maxPayload);

        // Analyze rows for flags: UNIFORM_REF, DELTA_TS_U32, HAS_ATTR_SETS, HAS_AUX
        int firstMetricRef = rows.get(0).metricRef();
        boolean uniformRef = true;
        long minTs = rows.get(0).timeUnixNano();
        long maxTs = minTs;
        boolean hasAttrSets = false;
        int exemplarCount = 0;
        int totalAttrs = 0;

        for (int i = 0; i < rowCount; i++) {
            MetricRow r = rows.get(i);
            if (r.metricRef() != firstMetricRef) {
                uniformRef = false;
            }
            long ts = r.timeUnixNano();
            if (Long.compareUnsigned(ts, minTs) < 0) minTs = ts;
            if (Long.compareUnsigned(ts, maxTs) > 0) maxTs = ts;
            if (r.attrSetRef() != 0) hasAttrSets = true;
            if (r.exemplar() != null) exemplarCount++;
            totalAttrs += r.attributes().size();
        }
        if (totalAttrs > MAX_SOA_TOTAL_ATTRS) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "SoA total_attrs > " + MAX_SOA_TOTAL_ATTRS);
        }

        // DELTA_TS_U32 if all timestamps fit in unsigned 32-bit delta from minTs
        boolean deltaTs = Long.compareUnsigned(maxTs - minTs, 0xFFFF_FFFFL) <= 0;
        long baseTs = deltaTs ? minTs : 0L;
        boolean hasAux = exemplarCount > 0;

        int batchFlags = 0;
        if (deltaTs) batchFlags |= SOA_FLAG_DELTA_TS_U32;
        if (uniformRef) batchFlags |= SOA_FLAG_UNIFORM_REF;
        if (hasAux) batchFlags |= SOA_FLAG_HAS_AUX;
        if (hasAttrSets) batchFlags |= SOA_FLAG_HAS_ATTR_SETS;

        // Build CSR attributes, wide_vals, string_arena (deduplicated), and bytes_arena
        int[] attrKeyRefs = totalAttrs > 0 ? new int[totalAttrs] : null;
        int[] attrValU32 = totalAttrs > 0 ? new int[totalAttrs] : null;
        short[] attrOffsets = totalAttrs > 0 ? new short[rowCount + 1] : null;
        byte[] attrValTags = totalAttrs > 0 ? new byte[totalAttrs] : null;

        long[] wideVals = new long[0];
        int wideValCount = 0;

        Map<String, Integer> stringDedup = totalAttrs > 0 ? new HashMap<>() : null;
        ByteBuilder stringArena = totalAttrs > 0 ? new ByteBuilder(128) : null;
        ByteBuilder bytesArena = totalAttrs > 0 ? new ByteBuilder(64) : null;

        if (totalAttrs > 0) {
            int attrIdx = 0;
            for (int r = 0; r < rowCount; r++) {
                attrOffsets[r] = (short) attrIdx;
                for (AnyValue.TlvAttr a : rows.get(r).attributes()) {
                    long kRef = a.keyRef();
                    if (kRef < 0 || kRef > 0xFFFF_FFFFL) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "SoA attr_key_ref exceeds u32");
                    }
                    attrKeyRefs[attrIdx] = (int) kRef;
                    AnyValue val = a.value();
                    switch (val) {
                        case AnyValue.Empty _ -> {
                            attrValTags[attrIdx] = SOA_TAG_EMPTY;
                            attrValU32[attrIdx] = 0;
                        }
                        case AnyValue.Str s -> {
                            int packed = internArenaString(s.value(), stringDedup, stringArena);
                            attrValTags[attrIdx] = SOA_TAG_STRING;
                            attrValU32[attrIdx] = packed;
                        }
                        case AnyValue.Bool b -> {
                            attrValTags[attrIdx] = (byte) (b.value() ? SOA_TAG_BOOL_TRUE : SOA_TAG_BOOL_FALSE);
                            attrValU32[attrIdx] = 0;
                        }
                        case AnyValue.Int iv -> {
                            long v = iv.value();
                            if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) {
                                attrValTags[attrIdx] = SOA_TAG_INT32;
                                attrValU32[attrIdx] = (int) v;
                            } else {
                                if (wideValCount == wideVals.length) {
                                    wideVals = growLongArray(wideVals);
                                }
                                attrValTags[attrIdx] = SOA_TAG_INT64_WIDE;
                                attrValU32[attrIdx] = wideValCount;
                                wideVals[wideValCount++] = v;
                            }
                        }
                        case AnyValue.DoubleVal dv -> {
                            if (wideValCount == wideVals.length) {
                                wideVals = growLongArray(wideVals);
                            }
                            attrValTags[attrIdx] = SOA_TAG_DOUBLE_WIDE;
                            attrValU32[attrIdx] = wideValCount;
                            wideVals[wideValCount++] = Double.doubleToRawLongBits(dv.value());
                        }
                        case AnyValue.Bytes b -> {
                            byte[] raw = b.rawBytes();
                            int off = bytesArena.size();
                            if (off + raw.length > 0xFFFF) {
                                throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "bytes_arena > 65535");
                            }
                            bytesArena.append(raw);
                            attrValTags[attrIdx] = SOA_TAG_BYTES;
                            attrValU32[attrIdx] = (off & 0xFFFF) | ((raw.length & 0xFFFF) << 16);
                        }
                        case AnyValue.ValueRef vr -> {
                            long ref = vr.dictOffset();
                            if (ref >= 0 && ref <= 0xFFFF_FFFFL) {
                                attrValTags[attrIdx] = SOA_TAG_VALUE_REF32;
                                attrValU32[attrIdx] = (int) ref;
                            } else {
                                if (wideValCount == wideVals.length) {
                                    wideVals = growLongArray(wideVals);
                                }
                                attrValTags[attrIdx] = SOA_TAG_VALUE_REF64_WIDE;
                                attrValU32[attrIdx] = wideValCount;
                                wideVals[wideValCount++] = ref;
                            }
                        }
                        case AnyValue.Array _, AnyValue.KvList _ -> {
                            int tlvSize = TlvCodec.encodedSize(val);
                            byte[] tmp = new byte[tlvSize];
                            MemorySegment tmpSeg = MemorySegment.ofArray(tmp);
                            long end = TlvCodec.writeAnyValue(tmpSeg, 0, tmp.length, val);
                            int len = (int) end;
                            int off = bytesArena.size();
                            if (off + len > 0xFFFF) {
                                throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "bytes_arena > 65535");
                            }
                            bytesArena.append(tmp, 0, len);
                            attrValTags[attrIdx] = SOA_TAG_NESTED_TLV;
                            attrValU32[attrIdx] = (off & 0xFFFF) | ((len & 0xFFFF) << 16);
                        }
                    }
                    attrIdx++;
                }
            }
            attrOffsets[rowCount] = (short) attrIdx;
        }

        int stringArenaBytes = stringArena == null ? 0 : stringArena.size();
        int bytesArenaBytes = bytesArena == null ? 0 : bytesArena.size();
        if (stringArenaBytes > 0xFFFF || bytesArenaBytes > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "SoA arena exceeds 65535 B");
        }

        // Write sections starting at relative cursor = 32
        WireBuffer.checkWritable(payloadStart, SOA_BATCH_HEADER_SIZE, effectiveLimit, "SoA.header");
        int rel = SOA_BATCH_HEADER_SIZE;

        // 1. values[rowCount]: u64[] (align 8)
        rel = alignWithZeroes(seg, payloadStart, rel, 8, effectiveLimit);
        WireBuffer.checkWritable(payloadStart + rel, 8L * rowCount, effectiveLimit, "SoA.values");
        for (int i = 0; i < rowCount; i++) {
            WireBuffer.putI64(seg, payloadStart + rel, rows.get(i).valueBits());
            rel += 8;
        }

        // 2. timestamps[rowCount]: u32[] if DELTA_TS_U32 else u64[]
        if (deltaTs) {
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 4L * rowCount, effectiveLimit, "SoA.timestamps32");
            for (int i = 0; i < rowCount; i++) {
                WireBuffer.putI32(seg, payloadStart + rel, (int) (rows.get(i).timeUnixNano() - baseTs));
                rel += 4;
            }
        } else {
            rel = alignWithZeroes(seg, payloadStart, rel, 8, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 8L * rowCount, effectiveLimit, "SoA.timestamps64");
            for (int i = 0; i < rowCount; i++) {
                WireBuffer.putI64(seg, payloadStart + rel, rows.get(i).timeUnixNano());
                rel += 8;
            }
        }

        // 3. metric_refs[rowCount]: u32[] (omitted if UNIFORM_REF)
        if (!uniformRef) {
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 4L * rowCount, effectiveLimit, "SoA.metric_refs");
            for (int i = 0; i < rowCount; i++) {
                WireBuffer.putI32(seg, payloadStart + rel, rows.get(i).metricRef());
                rel += 4;
            }
        }

        // 4. attr_set_refs[rowCount]: u32[] (omitted if !HAS_ATTR_SETS)
        if (hasAttrSets) {
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 4L * rowCount, effectiveLimit, "SoA.attr_set_refs");
            for (int i = 0; i < rowCount; i++) {
                WireBuffer.putI32(seg, payloadStart + rel, rows.get(i).attrSetRef());
                rel += 4;
            }
        }

        // 5. row_flags[rowCount]: u8[] (align 1)
        WireBuffer.checkWritable(payloadStart + rel, rowCount, effectiveLimit, "SoA.row_flags");
        for (int i = 0; i < rowCount; i++) {
            MetricRow r = rows.get(i);
            int rf = 0;
            if (r.isDouble()) rf |= SOA_METRIC_ROW_VAL_IS_DOUBLE;
            if (r.exemplar() != null) rf |= SOA_METRIC_ROW_HAS_EXEMPLAR;
            if (r.noRecordedValue()) rf |= SOA_METRIC_ROW_NO_RECORDED_VALUE;
            if (r.attrSetRef() != 0) rf |= SOA_METRIC_ROW_USES_ATTR_SET;
            WireBuffer.putU8(seg, payloadStart + rel, rf);
            rel += 1;
        }

        // 6. Shared CSR Attribute & Arena Section
        if (wideValCount > 0) {
            rel = alignWithZeroes(seg, payloadStart, rel, 8, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 8L * wideValCount, effectiveLimit, "SoA.wide_vals");
            for (int i = 0; i < wideValCount; i++) {
                WireBuffer.putI64(seg, payloadStart + rel, wideVals[i]);
                rel += 8;
            }
        }
        if (totalAttrs > 0) {
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 4L * totalAttrs, effectiveLimit, "SoA.attr_key_refs");
            for (int i = 0; i < totalAttrs; i++) {
                WireBuffer.putI32(seg, payloadStart + rel, attrKeyRefs[i]);
                rel += 4;
            }
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 4L * totalAttrs, effectiveLimit, "SoA.attr_val_u32");
            for (int i = 0; i < totalAttrs; i++) {
                WireBuffer.putI32(seg, payloadStart + rel, attrValU32[i]);
                rel += 4;
            }
            rel = alignWithZeroes(seg, payloadStart, rel, 2, effectiveLimit);
            WireBuffer.checkWritable(payloadStart + rel, 2L * (rowCount + 1), effectiveLimit, "SoA.attr_offsets");
            for (int i = 0; i <= rowCount; i++) {
                WireBuffer.putU16(seg, payloadStart + rel, Short.toUnsignedInt(attrOffsets[i]));
                rel += 2;
            }
            WireBuffer.checkWritable(payloadStart + rel, totalAttrs, effectiveLimit, "SoA.attr_val_tags");
            MemorySegment.copy(attrValTags, 0, seg, ValueLayout.JAVA_BYTE, payloadStart + rel, totalAttrs);
            rel += totalAttrs;
        }
        if (stringArenaBytes > 0) {
            WireBuffer.checkWritable(payloadStart + rel, stringArenaBytes, effectiveLimit, "SoA.string_arena");
            MemorySegment.copy(stringArena.buf, 0, seg, ValueLayout.JAVA_BYTE, payloadStart + rel, stringArenaBytes);
            rel += stringArenaBytes;
        }
        if (bytesArenaBytes > 0) {
            WireBuffer.checkWritable(payloadStart + rel, bytesArenaBytes, effectiveLimit, "SoA.bytes_arena");
            MemorySegment.copy(bytesArena.buf, 0, seg, ValueLayout.JAVA_BYTE, payloadStart + rel, bytesArenaBytes);
            rel += bytesArenaBytes;
        }

        // 7. Sparse Aux Section (Exemplars)
        int auxSectionOffset = 0;
        if (hasAux) {
            rel = alignWithZeroes(seg, payloadStart, rel, 4, effectiveLimit);
            auxSectionOffset = rel;
            WireBuffer.checkWritable(payloadStart + rel, 4L + 32L * exemplarCount, effectiveLimit, "SoA.aux");
            WireBuffer.putU16(seg, payloadStart + rel, exemplarCount);
            WireBuffer.putU16(seg, payloadStart + rel + 2, 0);
            rel += 4;
            for (int i = 0; i < rowCount; i++) {
                SpanContextData ex = rows.get(i).exemplar();
                if (ex != null) {
                    WireBuffer.putU16(seg, payloadStart + rel, i);
                    WireBuffer.putU16(seg, payloadStart + rel + 2, 0);
                    TlvCodec.writeSpanContext(seg, payloadStart + rel + 4, effectiveLimit, ex);
                    rel += 32;
                }
            }
        }

        // Final frame size check including 8-byte envelope & 8-byte alignment
        int alignedFrameLen = alignUp(FRAME_ENVELOPE_SIZE + rel, 8);
        if (alignedFrameLen > effectiveMax) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE,
                    "SoA frame aligned size " + alignedFrameLen + " exceeds max " + effectiveMax);
        }

        // Write 32-byte Columnar Batch Header
        WireBuffer.putU16(seg, payloadStart, rowCount);
        WireBuffer.putU16(seg, payloadStart + 2, batchFlags);
        WireBuffer.putI32(seg, payloadStart + 4, uniformRef ? firstMetricRef : 0);
        WireBuffer.putI64(seg, payloadStart + 8, baseTs);
        WireBuffer.putU16(seg, payloadStart + 16, totalAttrs);
        WireBuffer.putU16(seg, payloadStart + 18, wideValCount);
        WireBuffer.putU16(seg, payloadStart + 20, stringArenaBytes);
        WireBuffer.putU16(seg, payloadStart + 22, bytesArenaBytes);
        WireBuffer.putI32(seg, payloadStart + 24, auxSectionOffset);
        WireBuffer.putI32(seg, payloadStart + 28, 0);
        return rel;
    }

    /**
     * Decodes and validates a Codec {@code 0x02} Metrics payload in {@code [payloadStart, payloadEnd)}.
     */
    public static List<MetricRow> decodeMetricsPayload(MemorySegment seg, long payloadStart, long payloadEnd) {
        long payloadLen = payloadEnd - payloadStart;
        if (payloadLen < SOA_BATCH_HEADER_SIZE) {
            throw new WireException(WireException.Code.TRUNCATED, "SoA batch header truncated");
        }
        if (FRAME_ENVELOPE_SIZE + payloadLen > MAX_SOA_FRAME_SIZE) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "SoA frame exceeds 8192 B");
        }

        int rowCount = WireBuffer.getU16(seg, payloadStart);
        int batchFlags = WireBuffer.getU16(seg, payloadStart + 2);
        int uniformRef = WireBuffer.getI32(seg, payloadStart + 4);
        long baseTs = WireBuffer.getI64(seg, payloadStart + 8);
        int totalAttrs = WireBuffer.getU16(seg, payloadStart + 16);
        int wideValCount = WireBuffer.getU16(seg, payloadStart + 18);
        int stringArenaBytes = WireBuffer.getU16(seg, payloadStart + 20);
        int bytesArenaBytes = WireBuffer.getU16(seg, payloadStart + 22);
        int auxSectionOffset = WireBuffer.getI32(seg, payloadStart + 24);
        int reserved = WireBuffer.getI32(seg, payloadStart + 28);

        if (rowCount < 1 || rowCount > MAX_SOA_ROWS) {
            throw new WireException(WireException.Code.INVALID_FRAME, "SoA row_count out of bounds: " + rowCount);
        }
        if ((batchFlags & ~0x000F) != 0 || reserved != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "SoA unknown batch_flags or reserved != 0");
        }
        if (totalAttrs > MAX_SOA_TOTAL_ATTRS) {
            throw new WireException(WireException.Code.INVALID_CSR, "SoA total_attrs > 4096");
        }

        boolean deltaTs = (batchFlags & SOA_FLAG_DELTA_TS_U32) != 0;
        boolean hasUniformRef = (batchFlags & SOA_FLAG_UNIFORM_REF) != 0;
        boolean hasAux = (batchFlags & SOA_FLAG_HAS_AUX) != 0;
        boolean hasAttrSets = (batchFlags & SOA_FLAG_HAS_ATTR_SETS) != 0;
        if (!hasAux && auxSectionOffset != 0) {
            throw new WireException(WireException.Code.INVALID_FRAME, "aux_section_offset != 0 when HAS_AUX == 0");
        }

        int rel = SOA_BATCH_HEADER_SIZE;

        // 1. values[rowCount]: u64[]
        rel = alignRead(rel, 8, payloadLen, "values");
        WireBuffer.checkRemaining(rel, 8L * rowCount, payloadLen, "SoA.values");
        long[] values = new long[rowCount];
        for (int i = 0; i < rowCount; i++) {
            values[i] = WireBuffer.getI64(seg, payloadStart + rel);
            rel += 8;
        }

        // 2. timestamps[rowCount]
        long[] timestamps = new long[rowCount];
        if (deltaTs) {
            rel = alignRead(rel, 4, payloadLen, "timestamps32");
            WireBuffer.checkRemaining(rel, 4L * rowCount, payloadLen, "SoA.timestamps32");
            for (int i = 0; i < rowCount; i++) {
                timestamps[i] = baseTs + WireBuffer.getU32(seg, payloadStart + rel);
                rel += 4;
            }
        } else {
            rel = alignRead(rel, 8, payloadLen, "timestamps64");
            WireBuffer.checkRemaining(rel, 8L * rowCount, payloadLen, "SoA.timestamps64");
            for (int i = 0; i < rowCount; i++) {
                timestamps[i] = WireBuffer.getI64(seg, payloadStart + rel);
                rel += 8;
            }
        }

        // 3. metric_refs[rowCount]
        int[] metricRefs = new int[rowCount];
        if (hasUniformRef) {
            for (int i = 0; i < rowCount; i++) {
                metricRefs[i] = uniformRef;
            }
        } else {
            rel = alignRead(rel, 4, payloadLen, "metric_refs");
            WireBuffer.checkRemaining(rel, 4L * rowCount, payloadLen, "SoA.metric_refs");
            for (int i = 0; i < rowCount; i++) {
                metricRefs[i] = WireBuffer.getI32(seg, payloadStart + rel);
                rel += 4;
            }
        }

        // 4. attr_set_refs[rowCount]
        int[] attrSetRefs = new int[rowCount];
        if (hasAttrSets) {
            rel = alignRead(rel, 4, payloadLen, "attr_set_refs");
            WireBuffer.checkRemaining(rel, 4L * rowCount, payloadLen, "SoA.attr_set_refs");
            for (int i = 0; i < rowCount; i++) {
                attrSetRefs[i] = WireBuffer.getI32(seg, payloadStart + rel);
                rel += 4;
            }
        }

        // 5. row_flags[rowCount]
        WireBuffer.checkRemaining(rel, rowCount, payloadLen, "SoA.row_flags");
        int[] rowFlags = new int[rowCount];
        for (int i = 0; i < rowCount; i++) {
            int rf = WireBuffer.getU8(seg, payloadStart + rel);
            if ((rf & ~0x0F) != 0) {
                throw new WireException(WireException.Code.INVALID_FLAGS, "SoA unknown row_flags: 0x" + Integer.toHexString(rf));
            }
            rowFlags[i] = rf;
            rel += 1;
        }

        // 6. Shared CSR Attribute & Arena Section
        long[] wideVals = new long[wideValCount];
        if (wideValCount > 0) {
            rel = alignRead(rel, 8, payloadLen, "wide_vals");
            WireBuffer.checkRemaining(rel, 8L * wideValCount, payloadLen, "SoA.wide_vals");
            for (int i = 0; i < wideValCount; i++) {
                wideVals[i] = WireBuffer.getI64(seg, payloadStart + rel);
                rel += 8;
            }
        }

        int[] attrKeyRefs = new int[totalAttrs];
        int[] attrValU32 = new int[totalAttrs];
        int[] attrOffsets = totalAttrs > 0 ? new int[rowCount + 1] : null;
        int[] attrValTags = new int[totalAttrs];

        if (totalAttrs > 0) {
            rel = alignRead(rel, 4, payloadLen, "attr_key_refs");
            WireBuffer.checkRemaining(rel, 4L * totalAttrs, payloadLen, "SoA.attr_key_refs");
            for (int i = 0; i < totalAttrs; i++) {
                attrKeyRefs[i] = WireBuffer.getI32(seg, payloadStart + rel);
                rel += 4;
            }
            rel = alignRead(rel, 4, payloadLen, "attr_val_u32");
            WireBuffer.checkRemaining(rel, 4L * totalAttrs, payloadLen, "SoA.attr_val_u32");
            for (int i = 0; i < totalAttrs; i++) {
                attrValU32[i] = WireBuffer.getI32(seg, payloadStart + rel);
                rel += 4;
            }
            rel = alignRead(rel, 2, payloadLen, "attr_offsets");
            WireBuffer.checkRemaining(rel, 2L * (rowCount + 1), payloadLen, "SoA.attr_offsets");
            for (int i = 0; i <= rowCount; i++) {
                attrOffsets[i] = WireBuffer.getU16(seg, payloadStart + rel);
                rel += 2;
            }
            // Validate CSR invariants
            if (attrOffsets[0] != 0 || attrOffsets[rowCount] != totalAttrs) {
                throw new WireException(WireException.Code.INVALID_CSR, "Invalid CSR boundary offsets");
            }
            for (int i = 0; i < rowCount; i++) {
                if (attrOffsets[i] > attrOffsets[i + 1]) {
                    throw new WireException(WireException.Code.INVALID_CSR, "Non-monotonic CSR attr_offsets");
                }
            }
            WireBuffer.checkRemaining(rel, totalAttrs, payloadLen, "SoA.attr_val_tags");
            for (int i = 0; i < totalAttrs; i++) {
                attrValTags[i] = WireBuffer.getU8(seg, payloadStart + rel);
                rel += 1;
            }
        }

        long stringArenaOff = payloadStart + rel;
        if (stringArenaBytes > 0) {
            WireBuffer.checkRemaining(rel, stringArenaBytes, payloadLen, "SoA.string_arena");
            // Single-pass UTF-8 validation across entire string_arena
            WireBuffer.validateUtf8(seg, stringArenaOff, stringArenaBytes);
            rel += stringArenaBytes;
        }

        long bytesArenaOff = payloadStart + rel;
        if (bytesArenaBytes > 0) {
            WireBuffer.checkRemaining(rel, bytesArenaBytes, payloadLen, "SoA.bytes_arena");
            rel += bytesArenaBytes;
        }

        // 7. Sparse Aux Section (Exemplars)
        SpanContextData[] exemplars = new SpanContextData[rowCount];
        if (hasAux) {
            rel = alignRead(rel, 4, payloadLen, "aux");
            if (rel != auxSectionOffset) {
                throw new WireException(WireException.Code.INVALID_FRAME,
                        "aux_section_offset mismatch: header=" + auxSectionOffset + ", actual=" + rel);
            }
            WireBuffer.checkRemaining(rel, 4, payloadLen, "SoA.aux.header");
            int exCount = WireBuffer.getU16(seg, payloadStart + rel);
            int exRes = WireBuffer.getU16(seg, payloadStart + rel + 2);
            if (exRes != 0) {
                throw new WireException(WireException.Code.INVALID_FLAGS, "SoA aux reserved != 0");
            }
            rel += 4;
            WireBuffer.checkRemaining(rel, 32L * exCount, payloadLen, "SoA.aux.entries");
            for (int i = 0; i < exCount; i++) {
                int rIdx = WireBuffer.getU16(seg, payloadStart + rel);
                int rRes = WireBuffer.getU16(seg, payloadStart + rel + 2);
                if (rIdx >= rowCount || rRes != 0) {
                    throw new WireException(WireException.Code.INVALID_FRAME, "SoA exemplar row_idx/reserved invalid");
                }
                WireBuffer.Cursor exCur = new WireBuffer.Cursor(payloadStart + rel + 4, payloadStart + rel + 32);
                exemplars[rIdx] = TlvCodec.readSpanContext(seg, exCur);
                rel += 32;
            }
        }

        if (rel != payloadLen) {
            throw new WireException(WireException.Code.INVALID_FRAME, "Trailing bytes in SoA payload");
        }

        // Reconstruct MetricRow list
        List<MetricRow> out = new ArrayList<>(rowCount);
        for (int r = 0; r < rowCount; r++) {
            List<AnyValue.TlvAttr> rowAttrs;
            if (totalAttrs == 0) {
                rowAttrs = List.of();
            } else {
                int start = attrOffsets[r];
                int end = attrOffsets[r + 1];
                rowAttrs = new ArrayList<>(end - start);
                for (int i = start; i < end; i++) {
                    long keyRef = Integer.toUnsignedLong(attrKeyRefs[i]);
                    AnyValue val = decodeSoaValue(
                            seg, attrValTags[i], attrValU32[i], wideVals,
                            stringArenaOff, stringArenaBytes, bytesArenaOff, bytesArenaBytes);
                    rowAttrs.add(new AnyValue.TlvAttr(keyRef, val));
                }
            }
            int rf = rowFlags[r];
            out.add(new MetricRow(
                    metricRefs[r],
                    timestamps[r],
                    (rf & SOA_METRIC_ROW_VAL_IS_DOUBLE) != 0,
                    values[r],
                    (rf & SOA_METRIC_ROW_NO_RECORDED_VALUE) != 0,
                    attrSetRefs[r],
                    exemplars[r],
                    rowAttrs));
        }
        return out;
    }

    private static AnyValue decodeSoaValue(
            MemorySegment seg,
            int tag,
            int valU32,
            long[] wideVals,
            long stringArenaOff,
            int stringArenaBytes,
            long bytesArenaOff,
            int bytesArenaBytes) {
        return switch (tag) {
            case SOA_TAG_EMPTY -> AnyValue.Empty.INSTANCE;
            case SOA_TAG_STRING -> {
                int off = valU32 & 0xFFFF;
                int len = (valU32 >>> 16) & 0xFFFF;
                if (off + len > stringArenaBytes) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA string slice out of bounds");
                }
                yield new AnyValue.Str(WireBuffer.decodeUtf8(seg, stringArenaOff + off, len));
            }
            case SOA_TAG_BOOL_FALSE -> AnyValue.Bool.FALSE;
            case SOA_TAG_BOOL_TRUE -> AnyValue.Bool.TRUE;
            case SOA_TAG_INT32 -> new AnyValue.Int(valU32);
            case SOA_TAG_INT64_WIDE -> {
                int idx = valU32;
                if (idx < 0 || idx >= wideVals.length) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA wide_vals idx out of bounds");
                }
                yield new AnyValue.Int(wideVals[idx]);
            }
            case SOA_TAG_DOUBLE_WIDE -> {
                int idx = valU32;
                if (idx < 0 || idx >= wideVals.length) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA wide_vals idx out of bounds");
                }
                yield new AnyValue.DoubleVal(Double.longBitsToDouble(wideVals[idx]));
            }
            case SOA_TAG_BYTES -> {
                int off = valU32 & 0xFFFF;
                int len = (valU32 >>> 16) & 0xFFFF;
                if (off + len > bytesArenaBytes) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA bytes slice out of bounds");
                }
                yield new AnyValue.Bytes(WireBuffer.getBytes(seg, bytesArenaOff + off, len));
            }
            case SOA_TAG_VALUE_REF32 -> new AnyValue.ValueRef(Integer.toUnsignedLong(valU32));
            case SOA_TAG_VALUE_REF64_WIDE -> {
                int idx = valU32;
                if (idx < 0 || idx >= wideVals.length) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA wide_vals idx out of bounds");
                }
                yield new AnyValue.ValueRef(wideVals[idx]);
            }
            case SOA_TAG_NESTED_TLV -> {
                int off = valU32 & 0xFFFF;
                int len = (valU32 >>> 16) & 0xFFFF;
                if (off + len > bytesArenaBytes) {
                    throw new WireException(WireException.Code.INVALID_CSR, "SoA nested TLV slice out of bounds");
                }
                WireBuffer.Cursor cur = new WireBuffer.Cursor(bytesArenaOff + off, bytesArenaOff + off + len);
                AnyValue nested = TlvCodec.readAnyValue(seg, cur);
                if (cur.pos != cur.limit) {
                    throw new WireException(WireException.Code.INVALID_FRAME, "Trailing bytes in SoA nested TLV");
                }
                yield nested;
            }
            default -> throw new WireException(WireException.Code.INVALID_VALUE_TAG, "Unknown SoA attr_val_tag: " + tag);
        };
    }

    private static int internArenaString(String s, Map<String, Integer> dedup, ByteBuilder arena) {
        Integer existing = dedup.get(s);
        if (existing != null) {
            return existing;
        }
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        int off = arena.size();
        if (off + utf8.length > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "string_arena > 65535");
        }
        arena.append(utf8);
        int packed = (off & 0xFFFF) | ((utf8.length & 0xFFFF) << 16);
        dedup.put(s, packed);
        return packed;
    }

    private static int alignWithZeroes(MemorySegment seg, long base, int rel, int align, long limit) {
        int aligned = alignUp(rel, align);
        if (aligned > rel) {
            WireBuffer.checkWritable(base + rel, aligned - rel, limit, "SoA.pad");
            WireBuffer.putZeroes(seg, base + rel, aligned - rel);
        }
        return aligned;
    }

    private static int alignRead(int rel, int align, long payloadLen, String what) {
        int aligned = alignUp(rel, align);
        if (aligned > payloadLen) {
            throw new WireException(WireException.Code.TRUNCATED, "SoA alignment truncated before " + what);
        }
        return aligned;
    }

    private static long[] growLongArray(long[] arr) {
        long[] next = new long[arr.length == 0 ? 8 : arr.length * 2];
        System.arraycopy(arr, 0, next, 0, arr.length);
        return next;
    }

    private static final class ByteBuilder {
        byte[] buf;
        int len;

        ByteBuilder(int initialCap) {
            this.buf = new byte[initialCap];
        }

        int size() {
            return len;
        }

        void append(byte[] src) {
            append(src, 0, src.length);
        }

        void append(byte[] src, int off, int count) {
            if (len + count > buf.length) {
                int newCap = Math.max(buf.length * 2, len + count);
                byte[] next = new byte[newCap];
                System.arraycopy(buf, 0, next, 0, len);
                buf = next;
            }
            System.arraycopy(src, off, buf, len, count);
            len += count;
        }
    }
}
