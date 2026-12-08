package com.github.jsuereth.otlp.mmap.wire;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Codec {@code 0x01} (Single-Record Compact Binary — Crash-Immediate) encoder and decoder
 * for Measurements, all 7 SpanEvent kinds, and LogEvents.
 */
public final class Codec01 {

    private Codec01() {}

    // ---- Measurement (signal_kind = 1) ----

    public record Measurement(
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef,
            SpanContextData spanContext,
            List<AnyValue.TlvAttr> attributes) {
        public Measurement {
            attributes = List.copyOf(attributes);
        }

        public static Measurement ofLong(
                int metricRef,
                long timeUnixNano,
                long value,
                int attrSetRef,
                SpanContextData spanContext,
                List<AnyValue.TlvAttr> attributes) {
            return new Measurement(metricRef, timeUnixNano, false, value, false, attrSetRef, spanContext, attributes);
        }

        public static Measurement ofDouble(
                int metricRef,
                long timeUnixNano,
                double value,
                int attrSetRef,
                SpanContextData spanContext,
                List<AnyValue.TlvAttr> attributes) {
            return new Measurement(
                    metricRef,
                    timeUnixNano,
                    true,
                    Double.doubleToRawLongBits(value),
                    false,
                    attrSetRef,
                    spanContext,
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
     * Zero-allocation fast path for steady-state Measurement using {@code attr_set_ref} and no inline attributes.
     * Writes directly to {@code seg} at {@code payloadStart} and returns payload byte length (28 or 24 or 56).
     */
    public static int encodeMeasurementFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int metricRef,
            long timeUnixNano,
            boolean isDouble,
            long valueBits,
            boolean noRecordedValue,
            int attrSetRef,
            SpanContextData spanContext) {
        int flags = 0;
        if (isDouble) flags |= MEAS_FLAG_VAL_IS_DOUBLE;
        if (spanContext != null) flags |= MEAS_FLAG_HAS_SPAN_CTX;
        if (attrSetRef != 0) flags |= MEAS_FLAG_HAS_ATTR_SET_REF;
        if (noRecordedValue) flags |= MEAS_FLAG_NO_RECORDED_VALUE;

        int payloadLen = 24 + (attrSetRef != 0 ? 4 : 0) + (spanContext != null ? SpanContextData.WIRE_SIZE : 0);
        WireBuffer.checkWritable(payloadStart, payloadLen, limit, "Measurement.fast");
        WireBuffer.putU8(seg, payloadStart, flags);
        WireBuffer.putU8(seg, payloadStart + 1, 0);
        WireBuffer.putU16(seg, payloadStart + 2, 0);
        WireBuffer.putI32(seg, payloadStart + 4, metricRef);
        WireBuffer.putI64(seg, payloadStart + 8, timeUnixNano);
        WireBuffer.putI64(seg, payloadStart + 16, valueBits);
        long p = payloadStart + 24;
        if (attrSetRef != 0) {
            WireBuffer.putI32(seg, p, attrSetRef);
            p += 4;
        }
        if (spanContext != null) {
            p = TlvCodec.writeSpanContext(seg, p, limit, spanContext);
        }
        return (int) (p - payloadStart);
    }

    public static int encodeMeasurementPayload(MemorySegment seg, long payloadStart, long limit, Measurement m) {
        if (m.attributes().size() > 255) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Measurement attr_count > 255");
        }
        int flags = 0;
        if (m.isDouble()) flags |= MEAS_FLAG_VAL_IS_DOUBLE;
        if (m.spanContext() != null) flags |= MEAS_FLAG_HAS_SPAN_CTX;
        if (m.attrSetRef() != 0) flags |= MEAS_FLAG_HAS_ATTR_SET_REF;
        if (m.noRecordedValue()) flags |= MEAS_FLAG_NO_RECORDED_VALUE;

        WireBuffer.checkWritable(payloadStart, 24, limit, "Measurement.header");
        WireBuffer.putU8(seg, payloadStart, flags);
        WireBuffer.putU8(seg, payloadStart + 1, m.attributes().size());
        WireBuffer.putU16(seg, payloadStart + 2, 0);
        WireBuffer.putI32(seg, payloadStart + 4, m.metricRef());
        WireBuffer.putI64(seg, payloadStart + 8, m.timeUnixNano());
        WireBuffer.putI64(seg, payloadStart + 16, m.valueBits());
        long p = payloadStart + 24;
        if (m.attrSetRef() != 0) {
            WireBuffer.checkWritable(p, 4, limit, "Measurement.attr_set_ref");
            WireBuffer.putI32(seg, p, m.attrSetRef());
            p += 4;
        }
        if (m.spanContext() != null) {
            p = TlvCodec.writeSpanContext(seg, p, limit, m.spanContext());
        }
        for (AnyValue.TlvAttr attr : m.attributes()) {
            p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
        }
        return (int) (p - payloadStart);
    }

    public static Measurement decodeMeasurementPayload(MemorySegment seg, long payloadStart, long payloadEnd) {
        WireBuffer.Cursor cur = new WireBuffer.Cursor(payloadStart, payloadEnd);
        cur.require(24, "Measurement.header");
        int flags = WireBuffer.getU8(seg, cur.pos);
        if ((flags & ~0x0F) != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Unknown meas_flags: 0x" + Integer.toHexString(flags));
        }
        int attrCount = WireBuffer.getU8(seg, cur.pos + 1);
        int reserved = WireBuffer.getU16(seg, cur.pos + 2);
        if (reserved != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Measurement reserved != 0");
        }
        int metricRef = WireBuffer.getI32(seg, cur.pos + 4);
        long ts = WireBuffer.getI64(seg, cur.pos + 8);
        long valueBits = WireBuffer.getI64(seg, cur.pos + 16);
        cur.pos += 24;

        int attrSetRef = 0;
        if ((flags & MEAS_FLAG_HAS_ATTR_SET_REF) != 0) {
            cur.require(4, "Measurement.attr_set_ref");
            attrSetRef = WireBuffer.getI32(seg, cur.pos);
            cur.pos += 4;
        }
        SpanContextData spanCtx = null;
        if ((flags & MEAS_FLAG_HAS_SPAN_CTX) != 0) {
            spanCtx = TlvCodec.readSpanContext(seg, cur);
        }
        List<AnyValue.TlvAttr> attrs = new ArrayList<>(Math.min(attrCount, 16));
        for (int i = 0; i < attrCount; i++) {
            attrs.add(TlvCodec.readTlvAttr(seg, cur));
        }
        if (cur.pos != payloadEnd) {
            throw new WireException(WireException.Code.INVALID_FRAME, "Trailing bytes in Measurement payload");
        }
        return new Measurement(
                metricRef,
                ts,
                (flags & MEAS_FLAG_VAL_IS_DOUBLE) != 0,
                valueBits,
                (flags & MEAS_FLAG_NO_RECORDED_VALUE) != 0,
                attrSetRef,
                spanCtx,
                attrs);
    }

    // ---- SpanEvent (signal_kind = 2, all 7 kinds) ----

    public record LinkRecord(
            byte[] traceId,
            byte[] spanId,
            int flags,
            int droppedAttributesCount,
            String traceState,
            List<AnyValue.TlvAttr> attributes) {
        public LinkRecord {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
            traceState = traceState == null ? "" : traceState;
            attributes = List.copyOf(attributes);
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof LinkRecord other
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && flags == other.flags
                    && droppedAttributesCount == other.droppedAttributesCount
                    && traceState.equals(other.traceState)
                    && attributes.equals(other.attributes);
        }

        @Override
        public int hashCode() {
            int r = Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + flags;
            r = 31 * r + droppedAttributesCount;
            r = 31 * r + traceState.hashCode();
            r = 31 * r + attributes.hashCode();
            return r;
        }
    }

    public sealed interface SpanEvent {
        int eventKind();
        int scopeRef();
        byte[] traceId();
        byte[] spanId();
        long timestampNs();
    }

    public record StartSpan(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            long startTimeUnixNano,
            int spanKind,
            int flags,
            byte[] parentSpanId,
            int droppedAttributesCount,
            String name,
            String traceState,
            List<AnyValue.TlvAttr> attributes) implements SpanEvent {
        public StartSpan {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            if (parentSpanId != null && parentSpanId.length != 8) throw new IllegalArgumentException("parentSpanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
            parentSpanId = parentSpanId == null ? null : parentSpanId.clone();
            name = Objects.requireNonNull(name, "name");
            attributes = List.copyOf(attributes);
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_START;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public byte[] parentSpanId() {
            return parentSpanId == null ? null : parentSpanId.clone();
        }

        byte[] rawParentSpanId() {
            return parentSpanId;
        }

        @Override
        public long timestampNs() {
            return startTimeUnixNano;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof StartSpan other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && startTimeUnixNano == other.startTimeUnixNano
                    && spanKind == other.spanKind
                    && flags == other.flags
                    && Arrays.equals(parentSpanId, other.parentSpanId)
                    && droppedAttributesCount == other.droppedAttributesCount
                    && name.equals(other.name)
                    && Objects.equals(traceState, other.traceState)
                    && attributes.equals(other.attributes);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + Long.hashCode(startTimeUnixNano);
            r = 31 * r + spanKind;
            r = 31 * r + flags;
            r = 31 * r + Arrays.hashCode(parentSpanId);
            r = 31 * r + droppedAttributesCount;
            r = 31 * r + name.hashCode();
            r = 31 * r + Objects.hashCode(traceState);
            r = 31 * r + attributes.hashCode();
            return r;
        }
    }

    public record EndSpan(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            long endTimeUnixNano,
            int statusCode,
            boolean hasDroppedCounts,
            int droppedAttributesCount,
            int droppedEventsCount,
            int droppedLinksCount,
            String statusMessage) implements SpanEvent {
        public EndSpan {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_END;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return endTimeUnixNano;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof EndSpan other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && endTimeUnixNano == other.endTimeUnixNano
                    && statusCode == other.statusCode
                    && hasDroppedCounts == other.hasDroppedCounts
                    && droppedAttributesCount == other.droppedAttributesCount
                    && droppedEventsCount == other.droppedEventsCount
                    && droppedLinksCount == other.droppedLinksCount
                    && Objects.equals(statusMessage, other.statusMessage);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + Long.hashCode(endTimeUnixNano);
            r = 31 * r + statusCode;
            r = 31 * r + Boolean.hashCode(hasDroppedCounts);
            r = 31 * r + droppedAttributesCount;
            r = 31 * r + droppedEventsCount;
            r = 31 * r + droppedLinksCount;
            r = 31 * r + Objects.hashCode(statusMessage);
            return r;
        }
    }

    public record ChangeSpanName(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            String name) implements SpanEvent {
        public ChangeSpanName {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
            name = Objects.requireNonNull(name, "name");
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_CHANGE_NAME;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return 0L;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof ChangeSpanName other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && name.equals(other.name);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + name.hashCode();
            return r;
        }
    }

    public record UpdateAttributes(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            int droppedAttributesCount,
            List<AnyValue.TlvAttr> attributes) implements SpanEvent {
        public UpdateAttributes {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
            attributes = List.copyOf(attributes);
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_UPDATE_ATTRS;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return 0L;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof UpdateAttributes other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && droppedAttributesCount == other.droppedAttributesCount
                    && attributes.equals(other.attributes);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + droppedAttributesCount;
            r = 31 * r + attributes.hashCode();
            return r;
        }
    }

    public record AddLink(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            List<LinkRecord> links) implements SpanEvent {
        public AddLink {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            if (links == null || links.isEmpty()) throw new IllegalArgumentException("links must be non-empty");
            traceId = traceId.clone();
            spanId = spanId.clone();
            links = List.copyOf(links);
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_ADD_LINK;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return 0L;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof AddLink other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && links.equals(other.links);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + links.hashCode();
            return r;
        }
    }

    public record SetStatus(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            int statusCode,
            String statusMessage) implements SpanEvent {
        public SetStatus {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_SET_STATUS;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return 0L;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof SetStatus other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && statusCode == other.statusCode
                    && Objects.equals(statusMessage, other.statusMessage);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + statusCode;
            r = 31 * r + Objects.hashCode(statusMessage);
            return r;
        }
    }

    public record AddEvent(
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            long timeUnixNano,
            int droppedAttributesCount,
            String name,
            List<AnyValue.TlvAttr> attributes) implements SpanEvent {
        public AddEvent {
            if (traceId == null || traceId.length != 16) throw new IllegalArgumentException("traceId must be 16 B");
            if (spanId == null || spanId.length != 8) throw new IllegalArgumentException("spanId must be 8 B");
            traceId = traceId.clone();
            spanId = spanId.clone();
            name = Objects.requireNonNull(name, "name");
            attributes = List.copyOf(attributes);
        }

        @Override
        public int eventKind() {
            return SPAN_EVENT_ADD_EVENT;
        }

        @Override
        public byte[] traceId() {
            return traceId.clone();
        }

        byte[] rawTraceId() {
            return traceId;
        }

        @Override
        public byte[] spanId() {
            return spanId.clone();
        }

        byte[] rawSpanId() {
            return spanId;
        }

        @Override
        public long timestampNs() {
            return timeUnixNano;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof AddEvent other
                    && scopeRef == other.scopeRef
                    && Arrays.equals(traceId, other.traceId)
                    && Arrays.equals(spanId, other.spanId)
                    && timeUnixNano == other.timeUnixNano
                    && droppedAttributesCount == other.droppedAttributesCount
                    && name.equals(other.name)
                    && attributes.equals(other.attributes);
        }

        @Override
        public int hashCode() {
            int r = Integer.hashCode(scopeRef);
            r = 31 * r + Arrays.hashCode(traceId);
            r = 31 * r + Arrays.hashCode(spanId);
            r = 31 * r + Long.hashCode(timeUnixNano);
            r = 31 * r + droppedAttributesCount;
            r = 31 * r + name.hashCode();
            r = 31 * r + attributes.hashCode();
            return r;
        }
    }

    private static void checkU16Count(int count, String what) {
        if (count < 0 || count > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, what + " count exceeds 65535: " + count);
        }
    }

    private static void writeSpanCommonHeader(
            MemorySegment seg,
            long start,
            long limit,
            int eventKind,
            int presenceMask,
            int itemCount,
            int scopeRef,
            byte[] traceId,
            byte[] spanId,
            long timestampNs) {
        checkU16Count(itemCount, "SpanEvent.item_count");
        WireBuffer.checkWritable(start, 40, limit, "SpanEvent.header");
        WireBuffer.putU8(seg, start, eventKind);
        WireBuffer.putU8(seg, start + 1, presenceMask);
        WireBuffer.putU16(seg, start + 2, itemCount);
        WireBuffer.putI32(seg, start + 4, scopeRef);
        WireBuffer.putBytes(seg, start + 8, traceId);
        WireBuffer.putBytes(seg, start + 24, spanId);
        WireBuffer.putI64(seg, start + 32, timestampNs);
    }

    private static void writeSpanCommonHeaderFast(
            MemorySegment seg,
            long start,
            long limit,
            int eventKind,
            int presenceMask,
            int itemCount,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long timestampNs) {
        checkU16Count(itemCount, "SpanEvent.item_count");
        WireBuffer.checkWritable(start, 40, limit, "SpanEvent.header");
        WireBuffer.putI32(seg, start, (eventKind & 0xFF) | ((presenceMask & 0xFF) << 8) | ((itemCount & 0xFFFF) << 16));
        WireBuffer.putI32(seg, start + 4, scopeRef);
        WireBuffer.putBeI64(seg, start + 8, traceIdHi);
        WireBuffer.putBeI64(seg, start + 16, traceIdLo);
        WireBuffer.putBeI64(seg, start + 24, spanId);
        WireBuffer.putI64(seg, start + 32, timestampNs);
    }

    /**
     * Zero-allocation fast path for {@code StartSpan} with zero attributes.
     */
    public static int encodeStartSpanNoAttrsFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long startTimeUnixNano,
            int spanKind,
            int flags,
            boolean hasParentSpanId,
            long parentSpanId,
            String name,
            String traceState) {
        int mask = 0;
        if (hasParentSpanId) mask |= START_SPAN_HAS_PARENT_SPAN_ID;
        if (traceState != null && !traceState.isEmpty()) mask |= START_SPAN_HAS_TRACE_STATE;
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_START, mask, 0,
                scopeRef, traceIdHi, traceIdLo, spanId, startTimeUnixNano);
        long p = payloadStart + 40;
        WireBuffer.checkWritable(p, 8, limit, "StartSpan.fixed");
        WireBuffer.putI32(seg, p, spanKind & 0xFF);
        WireBuffer.putI32(seg, p + 4, flags);
        p += 8;
        if (hasParentSpanId) {
            WireBuffer.checkWritable(p, 8, limit, "StartSpan.parent_span_id");
            WireBuffer.putBeI64(seg, p, parentSpanId);
            p += 8;
        }
        p = TlvCodec.writeLpStr(seg, p, limit, name);
        if ((mask & START_SPAN_HAS_TRACE_STATE) != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, traceState);
        }
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code StartSpan} with 0..4 inline primitive/string attributes.
     */
    public static int encodeStartSpanInlineFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long startTimeUnixNano,
            int spanKind,
            int flags,
            boolean hasParentSpanId,
            long parentSpanId,
            String name,
            String traceState,
            int attrCount,
            int k0, byte t0, String o0, long v0,
            int k1, byte t1, String o1, long v1,
            int k2, byte t2, String o2, long v2,
            int k3, byte t3, String o3, long v3) {
        int mask = 0;
        if (hasParentSpanId) mask |= START_SPAN_HAS_PARENT_SPAN_ID;
        if (traceState != null && !traceState.isEmpty()) mask |= START_SPAN_HAS_TRACE_STATE;
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_START, mask, attrCount,
                scopeRef, traceIdHi, traceIdLo, spanId, startTimeUnixNano);
        long p = payloadStart + 40;
        WireBuffer.checkWritable(p, 8, limit, "StartSpan.fixed");
        WireBuffer.putI32(seg, p, spanKind & 0xFF);
        WireBuffer.putI32(seg, p + 4, flags);
        p += 8;
        if (hasParentSpanId) {
            WireBuffer.checkWritable(p, 8, limit, "StartSpan.parent_span_id");
            WireBuffer.putBeI64(seg, p, parentSpanId);
            p += 8;
        }
        p = TlvCodec.writeLpStr(seg, p, limit, name);
        if ((mask & START_SPAN_HAS_TRACE_STATE) != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, traceState);
        }
        if (attrCount > 0) {
            p = TlvCodec.writeInlineAttr(seg, p, limit, k0, t0, o0, v0);
            if (attrCount > 1) {
                p = TlvCodec.writeInlineAttr(seg, p, limit, k1, t1, o1, v1);
                if (attrCount > 2) {
                    p = TlvCodec.writeInlineAttr(seg, p, limit, k2, t2, o2, v2);
                    if (attrCount > 3) {
                        p = TlvCodec.writeInlineAttr(seg, p, limit, k3, t3, o3, v3);
                    }
                }
            }
        }
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code EndSpan} (without dropped counts).
     */
    public static int encodeEndSpanFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long endTimeUnixNano,
            int statusCode,
            String statusMessage) {
        int mask = (statusMessage != null && !statusMessage.isEmpty()) ? END_SPAN_HAS_STATUS_MSG : 0;
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_END, mask, 0,
                scopeRef, traceIdHi, traceIdLo, spanId, endTimeUnixNano);
        long p = payloadStart + 40;
        WireBuffer.checkWritable(p, 4, limit, "EndSpan.fixed");
        WireBuffer.putI32(seg, p, statusCode & 0xFF);
        p += 4;
        if (mask != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, statusMessage);
        }
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code SetStatus}.
     */
    public static int encodeSetStatusFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int statusCode,
            String statusMessage) {
        int mask = (statusMessage != null && !statusMessage.isEmpty()) ? SPAN_HAS_STATUS_MSG : 0;
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_SET_STATUS, mask, 0,
                scopeRef, traceIdHi, traceIdLo, spanId, 0L);
        long p = payloadStart + 40;
        WireBuffer.checkWritable(p, 4, limit, "SetStatus.fixed");
        WireBuffer.putI32(seg, p, statusCode & 0xFF);
        p += 4;
        if (mask != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, statusMessage);
        }
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code AddEvent} with zero attributes.
     */
    public static int encodeAddEventEmptyFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            long timeUnixNano,
            String name) {
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_ADD_EVENT, 0, 0,
                scopeRef, traceIdHi, traceIdLo, spanId, timeUnixNano);
        long p = TlvCodec.writeLpStr(seg, payloadStart + 40, limit, name);
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code UpdateAttributes} with a single inline primitive/string attribute.
     */
    public static int encodeUpdateSingleAttrFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int keyRef,
            byte attrType,
            String strVal,
            long longVal) {
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_UPDATE_ATTRS, 0, 1,
                scopeRef, traceIdHi, traceIdLo, spanId, 0L);
        long p = TlvCodec.writeInlineAttr(seg, payloadStart + 40, limit, keyRef, attrType, strVal, longVal);
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code ChangeSpanName}.
     */
    public static int encodeChangeSpanNameFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            String name) {
        writeSpanCommonHeaderFast(
                seg, payloadStart, limit, SPAN_EVENT_CHANGE_NAME, 0, 0,
                scopeRef, traceIdHi, traceIdLo, spanId, 0L);
        long p = TlvCodec.writeLpStr(seg, payloadStart + 40, limit, name);
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code LogEvent} with optional String body and zero attributes.
     */
    public static int encodeLogEventNoAttrsFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long timeUnixNano,
            int severityNumber,
            long observedTimeUnixNano,
            int eventNameRef,
            boolean hasSpanCtx,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int spanFlags,
            String severityText,
            String bodyString) {
        int mask = LOG_HAS_OBSERVED_TS;
        if (eventNameRef != 0) mask |= LOG_HAS_EVENT_NAME;
        if (severityText != null && !severityText.isEmpty()) mask |= LOG_HAS_SEVERITY_TEXT;
        if (hasSpanCtx) mask |= LOG_HAS_SPAN_CTX;
        if (bodyString != null) mask |= LOG_HAS_BODY;

        WireBuffer.checkWritable(payloadStart, 24, limit, "LogEvent.header");
        WireBuffer.putI32(seg, payloadStart, (mask & 0xFF) | ((severityNumber & 0xFF) << 8));
        WireBuffer.putI32(seg, payloadStart + 4, scopeRef);
        WireBuffer.putI64(seg, payloadStart + 8, timeUnixNano);
        WireBuffer.putI64(seg, payloadStart + 16, observedTimeUnixNano);
        long p = payloadStart + 24;

        if (eventNameRef != 0) {
            WireBuffer.checkWritable(p, 4, limit, "LogEvent.event_name_ref");
            WireBuffer.putI32(seg, p, eventNameRef);
            p += 4;
        }
        if (hasSpanCtx) {
            WireBuffer.checkWritable(p, SpanContextData.WIRE_SIZE, limit, "LogEvent.span_context");
            WireBuffer.putBeI64(seg, p, traceIdHi);
            WireBuffer.putBeI64(seg, p + 8, traceIdLo);
            WireBuffer.putBeI64(seg, p + 16, spanId);
            WireBuffer.putI32(seg, p + 24, spanFlags);
            p += SpanContextData.WIRE_SIZE;
        }
        if ((mask & LOG_HAS_SEVERITY_TEXT) != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, severityText);
        }
        if (bodyString != null) {
            p = TlvCodec.writeAnyValueString(seg, p, limit, bodyString);
        }
        return (int) (p - payloadStart);
    }

    /**
     * Zero-allocation fast path for {@code LogEvent} with optional String body and 0..4 inline primitive/string attributes.
     */
    public static int encodeLogEventInlineFast(
            MemorySegment seg,
            long payloadStart,
            long limit,
            int scopeRef,
            long timeUnixNano,
            int severityNumber,
            long observedTimeUnixNano,
            int eventNameRef,
            boolean hasSpanCtx,
            long traceIdHi,
            long traceIdLo,
            long spanId,
            int spanFlags,
            String severityText,
            String bodyString,
            int attrCount,
            int k0, byte t0, String o0, long v0,
            int k1, byte t1, String o1, long v1,
            int k2, byte t2, String o2, long v2,
            int k3, byte t3, String o3, long v3) {
        int mask = LOG_HAS_OBSERVED_TS;
        if (eventNameRef != 0) mask |= LOG_HAS_EVENT_NAME;
        if (severityText != null && !severityText.isEmpty()) mask |= LOG_HAS_SEVERITY_TEXT;
        if (hasSpanCtx) mask |= LOG_HAS_SPAN_CTX;
        if (bodyString != null) mask |= LOG_HAS_BODY;

        checkU16Count(attrCount, "LogEvent.attr_count");
        WireBuffer.checkWritable(payloadStart, 24, limit, "LogEvent.header");
        WireBuffer.putI32(seg, payloadStart, (mask & 0xFF) | ((severityNumber & 0xFF) << 8) | ((attrCount & 0xFFFF) << 16));
        WireBuffer.putI32(seg, payloadStart + 4, scopeRef);
        WireBuffer.putI64(seg, payloadStart + 8, timeUnixNano);
        WireBuffer.putI64(seg, payloadStart + 16, observedTimeUnixNano);
        long p = payloadStart + 24;

        if (eventNameRef != 0) {
            WireBuffer.checkWritable(p, 4, limit, "LogEvent.event_name_ref");
            WireBuffer.putI32(seg, p, eventNameRef);
            p += 4;
        }
        if (hasSpanCtx) {
            WireBuffer.checkWritable(p, SpanContextData.WIRE_SIZE, limit, "LogEvent.span_context");
            WireBuffer.putBeI64(seg, p, traceIdHi);
            WireBuffer.putBeI64(seg, p + 8, traceIdLo);
            WireBuffer.putBeI64(seg, p + 16, spanId);
            WireBuffer.putI32(seg, p + 24, spanFlags);
            p += SpanContextData.WIRE_SIZE;
        }
        if ((mask & LOG_HAS_SEVERITY_TEXT) != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, severityText);
        }
        if (bodyString != null) {
            p = TlvCodec.writeAnyValueString(seg, p, limit, bodyString);
        }
        if (attrCount > 0) {
            p = TlvCodec.writeInlineAttr(seg, p, limit, k0, t0, o0, v0);
            if (attrCount > 1) {
                p = TlvCodec.writeInlineAttr(seg, p, limit, k1, t1, o1, v1);
                if (attrCount > 2) {
                    p = TlvCodec.writeInlineAttr(seg, p, limit, k2, t2, o2, v2);
                    if (attrCount > 3) {
                        p = TlvCodec.writeInlineAttr(seg, p, limit, k3, t3, o3, v3);
                    }
                }
            }
        }
        return (int) (p - payloadStart);
    }

    public static int encodeSpanEventPayload(MemorySegment seg, long payloadStart, long limit, SpanEvent event) {
        long p = payloadStart + 40;
        switch (event) {
            case StartSpan s -> {
                int mask = 0;
                if (s.rawParentSpanId() != null) mask |= START_SPAN_HAS_PARENT_SPAN_ID;
                if (s.traceState() != null && !s.traceState().isEmpty()) mask |= START_SPAN_HAS_TRACE_STATE;
                if (s.droppedAttributesCount() != 0) mask |= START_SPAN_HAS_DROPPED_ATTRS;
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_START, mask, s.attributes().size(),
                        s.scopeRef(), s.rawTraceId(), s.rawSpanId(), s.startTimeUnixNano());
                WireBuffer.checkWritable(p, 8, limit, "StartSpan.fixed");
                WireBuffer.putU8(seg, p, s.spanKind());
                WireBuffer.putU8(seg, p + 1, 0);
                WireBuffer.putU16(seg, p + 2, 0);
                WireBuffer.putI32(seg, p + 4, s.flags());
                p += 8;
                if ((mask & START_SPAN_HAS_PARENT_SPAN_ID) != 0) {
                    WireBuffer.checkWritable(p, 8, limit, "StartSpan.parent_span_id");
                    WireBuffer.putBytes(seg, p, s.rawParentSpanId());
                    p += 8;
                }
                if ((mask & START_SPAN_HAS_DROPPED_ATTRS) != 0) {
                    WireBuffer.checkWritable(p, 4, limit, "StartSpan.dropped_attrs");
                    WireBuffer.putI32(seg, p, s.droppedAttributesCount());
                    p += 4;
                }
                p = TlvCodec.writeLpStr(seg, p, limit, s.name());
                if ((mask & START_SPAN_HAS_TRACE_STATE) != 0) {
                    p = TlvCodec.writeLpStr(seg, p, limit, s.traceState());
                }
                for (AnyValue.TlvAttr attr : s.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
            }
            case EndSpan e -> {
                int mask = 0;
                if (e.statusMessage() != null && !e.statusMessage().isEmpty()) mask |= END_SPAN_HAS_STATUS_MSG;
                boolean hasDropped = e.hasDroppedCounts()
                        || e.droppedAttributesCount() != 0
                        || e.droppedEventsCount() != 0
                        || e.droppedLinksCount() != 0;
                if (hasDropped) mask |= END_SPAN_HAS_DROPPED_COUNTS;
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_END, mask, 0,
                        e.scopeRef(), e.rawTraceId(), e.rawSpanId(), e.endTimeUnixNano());
                WireBuffer.checkWritable(p, 4, limit, "EndSpan.fixed");
                WireBuffer.putU8(seg, p, e.statusCode());
                WireBuffer.putU8(seg, p + 1, 0);
                WireBuffer.putU16(seg, p + 2, 0);
                p += 4;
                if (hasDropped) {
                    WireBuffer.checkWritable(p, 12, limit, "EndSpan.dropped");
                    WireBuffer.putI32(seg, p, e.droppedAttributesCount());
                    WireBuffer.putI32(seg, p + 4, e.droppedEventsCount());
                    WireBuffer.putI32(seg, p + 8, e.droppedLinksCount());
                    p += 12;
                }
                if ((mask & END_SPAN_HAS_STATUS_MSG) != 0) {
                    p = TlvCodec.writeLpStr(seg, p, limit, e.statusMessage());
                }
            }
            case ChangeSpanName c -> {
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_CHANGE_NAME, 0, 0,
                        c.scopeRef(), c.rawTraceId(), c.rawSpanId(), 0L);
                p = TlvCodec.writeLpStr(seg, p, limit, c.name());
            }
            case UpdateAttributes u -> {
                int mask = u.droppedAttributesCount() != 0 ? SPAN_HAS_DROPPED_ATTRS : 0;
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_UPDATE_ATTRS, mask, u.attributes().size(),
                        u.scopeRef(), u.rawTraceId(), u.rawSpanId(), 0L);
                if (mask != 0) {
                    WireBuffer.checkWritable(p, 4, limit, "UpdateAttributes.dropped");
                    WireBuffer.putI32(seg, p, u.droppedAttributesCount());
                    p += 4;
                }
                for (AnyValue.TlvAttr attr : u.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
            }
            case AddLink a -> {
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_ADD_LINK, 0, a.links().size(),
                        a.scopeRef(), a.rawTraceId(), a.rawSpanId(), 0L);
                for (LinkRecord lr : a.links()) {
                    checkU16Count(lr.attributes().size(), "LinkRecord.attributes");
                    int tsLen = WireBuffer.utf8Length(lr.traceState());
                    if (tsLen > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Link traceState > 65535 B");
                    }
                    WireBuffer.checkWritable(p, 36L + tsLen, limit, "LinkRecord");
                    WireBuffer.putBytes(seg, p, lr.rawTraceId());
                    WireBuffer.putBytes(seg, p + 16, lr.rawSpanId());
                    WireBuffer.putI32(seg, p + 24, lr.flags());
                    WireBuffer.putI32(seg, p + 28, lr.droppedAttributesCount());
                    WireBuffer.putU16(seg, p + 32, lr.attributes().size());
                    WireBuffer.putU16(seg, p + 34, tsLen);
                    WireBuffer.writeUtf8(seg, p + 36, limit, lr.traceState());
                    p += 36L + tsLen;
                    for (AnyValue.TlvAttr attr : lr.attributes()) {
                        p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                    }
                }
            }
            case SetStatus st -> {
                int mask = (st.statusMessage() != null && !st.statusMessage().isEmpty()) ? SPAN_HAS_STATUS_MSG : 0;
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_SET_STATUS, mask, 0,
                        st.scopeRef(), st.rawTraceId(), st.rawSpanId(), 0L);
                WireBuffer.checkWritable(p, 4, limit, "SetStatus.fixed");
                WireBuffer.putU8(seg, p, st.statusCode());
                WireBuffer.putU8(seg, p + 1, 0);
                WireBuffer.putU16(seg, p + 2, 0);
                p += 4;
                if (mask != 0) {
                    p = TlvCodec.writeLpStr(seg, p, limit, st.statusMessage());
                }
            }
            case AddEvent ev -> {
                int mask = ev.droppedAttributesCount() != 0 ? SPAN_HAS_DROPPED_ATTRS : 0;
                writeSpanCommonHeader(
                        seg, payloadStart, limit, SPAN_EVENT_ADD_EVENT, mask, ev.attributes().size(),
                        ev.scopeRef(), ev.rawTraceId(), ev.rawSpanId(), ev.timeUnixNano());
                if (mask != 0) {
                    WireBuffer.checkWritable(p, 4, limit, "AddEvent.dropped");
                    WireBuffer.putI32(seg, p, ev.droppedAttributesCount());
                    p += 4;
                }
                p = TlvCodec.writeLpStr(seg, p, limit, ev.name());
                for (AnyValue.TlvAttr attr : ev.attributes()) {
                    p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
                }
            }
        }
        return (int) (p - payloadStart);
    }

    public static SpanEvent decodeSpanEventPayload(MemorySegment seg, long payloadStart, long payloadEnd) {
        WireBuffer.Cursor cur = new WireBuffer.Cursor(payloadStart, payloadEnd);
        cur.require(40, "SpanEvent.header");
        int eventKind = WireBuffer.getU8(seg, cur.pos);
        int presenceMask = WireBuffer.getU8(seg, cur.pos + 1);
        int itemCount = WireBuffer.getU16(seg, cur.pos + 2);
        int scopeRef = WireBuffer.getI32(seg, cur.pos + 4);
        byte[] traceId = WireBuffer.getBytes(seg, cur.pos + 8, 16);
        byte[] spanId = WireBuffer.getBytes(seg, cur.pos + 24, 8);
        long timestampNs = WireBuffer.getI64(seg, cur.pos + 32);
        cur.pos += 40;

        SpanEvent ev = switch (eventKind) {
            case SPAN_EVENT_START -> {
                if ((presenceMask & ~0x07) != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid StartSpan presence_mask");
                }
                cur.require(8, "StartSpan.fixed");
                int spanKind = WireBuffer.getU8(seg, cur.pos);
                int r1 = WireBuffer.getU8(seg, cur.pos + 1);
                int r2 = WireBuffer.getU16(seg, cur.pos + 2);
                if (r1 != 0 || r2 != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "StartSpan reserved != 0");
                }
                int flags = WireBuffer.getI32(seg, cur.pos + 4);
                cur.pos += 8;
                byte[] parentSpanId = null;
                if ((presenceMask & START_SPAN_HAS_PARENT_SPAN_ID) != 0) {
                    cur.require(8, "StartSpan.parent_span_id");
                    parentSpanId = WireBuffer.getBytes(seg, cur.pos, 8);
                    cur.pos += 8;
                }
                int droppedAttrs = 0;
                if ((presenceMask & START_SPAN_HAS_DROPPED_ATTRS) != 0) {
                    cur.require(4, "StartSpan.dropped_attrs");
                    droppedAttrs = WireBuffer.getI32(seg, cur.pos);
                    cur.pos += 4;
                }
                String name = TlvCodec.readLpStr(seg, cur);
                String traceState = null;
                if ((presenceMask & START_SPAN_HAS_TRACE_STATE) != 0) {
                    traceState = TlvCodec.readLpStr(seg, cur);
                }
                List<AnyValue.TlvAttr> attrs = readAttrs(seg, cur, itemCount);
                yield new StartSpan(scopeRef, traceId, spanId, timestampNs, spanKind, flags, parentSpanId, droppedAttrs, name, traceState, attrs);
            }
            case SPAN_EVENT_END -> {
                if ((presenceMask & ~0x03) != 0 || itemCount != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid EndSpan presence_mask/item_count");
                }
                cur.require(4, "EndSpan.fixed");
                int statusCode = WireBuffer.getU8(seg, cur.pos);
                int r1 = WireBuffer.getU8(seg, cur.pos + 1);
                int r2 = WireBuffer.getU16(seg, cur.pos + 2);
                if (r1 != 0 || r2 != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "EndSpan reserved != 0");
                }
                cur.pos += 4;
                boolean hasDropped = (presenceMask & END_SPAN_HAS_DROPPED_COUNTS) != 0;
                int dAttrs = 0, dEvents = 0, dLinks = 0;
                if (hasDropped) {
                    cur.require(12, "EndSpan.dropped");
                    dAttrs = WireBuffer.getI32(seg, cur.pos);
                    dEvents = WireBuffer.getI32(seg, cur.pos + 4);
                    dLinks = WireBuffer.getI32(seg, cur.pos + 8);
                    cur.pos += 12;
                }
                String statusMsg = null;
                if ((presenceMask & END_SPAN_HAS_STATUS_MSG) != 0) {
                    statusMsg = TlvCodec.readLpStr(seg, cur);
                }
                yield new EndSpan(scopeRef, traceId, spanId, timestampNs, statusCode, hasDropped, dAttrs, dEvents, dLinks, statusMsg);
            }
            case SPAN_EVENT_CHANGE_NAME -> {
                if (presenceMask != 0 || itemCount != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid ChangeSpanName mask/count");
                }
                String name = TlvCodec.readLpStr(seg, cur);
                yield new ChangeSpanName(scopeRef, traceId, spanId, name);
            }
            case SPAN_EVENT_UPDATE_ATTRS -> {
                if ((presenceMask & ~0x01) != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid UpdateAttributes mask");
                }
                int dropped = 0;
                if ((presenceMask & SPAN_HAS_DROPPED_ATTRS) != 0) {
                    cur.require(4, "UpdateAttributes.dropped");
                    dropped = WireBuffer.getI32(seg, cur.pos);
                    cur.pos += 4;
                }
                List<AnyValue.TlvAttr> attrs = readAttrs(seg, cur, itemCount);
                yield new UpdateAttributes(scopeRef, traceId, spanId, dropped, attrs);
            }
            case SPAN_EVENT_ADD_LINK -> {
                if (presenceMask != 0 || itemCount < 1) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid AddLink mask/count");
                }
                List<LinkRecord> links = new ArrayList<>(Math.min(itemCount, 16));
                for (int i = 0; i < itemCount; i++) {
                    cur.require(36, "LinkRecord.header");
                    byte[] lTraceId = WireBuffer.getBytes(seg, cur.pos, 16);
                    byte[] lSpanId = WireBuffer.getBytes(seg, cur.pos + 16, 8);
                    int lFlags = WireBuffer.getI32(seg, cur.pos + 24);
                    int lDropped = WireBuffer.getI32(seg, cur.pos + 28);
                    int lAttrCount = WireBuffer.getU16(seg, cur.pos + 32);
                    int tsLen = WireBuffer.getU16(seg, cur.pos + 34);
                    cur.pos += 36;
                    cur.require(tsLen, "LinkRecord.traceState");
                    String ts = WireBuffer.decodeUtf8(seg, cur.pos, tsLen);
                    cur.pos += tsLen;
                    List<AnyValue.TlvAttr> lAttrs = readAttrs(seg, cur, lAttrCount);
                    links.add(new LinkRecord(lTraceId, lSpanId, lFlags, lDropped, ts, lAttrs));
                }
                yield new AddLink(scopeRef, traceId, spanId, links);
            }
            case SPAN_EVENT_SET_STATUS -> {
                if ((presenceMask & ~0x01) != 0 || itemCount != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid SetStatus mask/count");
                }
                cur.require(4, "SetStatus.fixed");
                int statusCode = WireBuffer.getU8(seg, cur.pos);
                int r1 = WireBuffer.getU8(seg, cur.pos + 1);
                int r2 = WireBuffer.getU16(seg, cur.pos + 2);
                if (r1 != 0 || r2 != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "SetStatus reserved != 0");
                }
                cur.pos += 4;
                String msg = null;
                if ((presenceMask & SPAN_HAS_STATUS_MSG) != 0) {
                    msg = TlvCodec.readLpStr(seg, cur);
                }
                yield new SetStatus(scopeRef, traceId, spanId, statusCode, msg);
            }
            case SPAN_EVENT_ADD_EVENT -> {
                if ((presenceMask & ~0x01) != 0) {
                    throw new WireException(WireException.Code.INVALID_FLAGS, "Invalid AddEvent mask");
                }
                int dropped = 0;
                if ((presenceMask & SPAN_HAS_DROPPED_ATTRS) != 0) {
                    cur.require(4, "AddEvent.dropped");
                    dropped = WireBuffer.getI32(seg, cur.pos);
                    cur.pos += 4;
                }
                String name = TlvCodec.readLpStr(seg, cur);
                List<AnyValue.TlvAttr> attrs = readAttrs(seg, cur, itemCount);
                yield new AddEvent(scopeRef, traceId, spanId, timestampNs, dropped, name, attrs);
            }
            default -> throw new WireException(WireException.Code.INVALID_FRAME, "Unknown SpanEvent kind: " + eventKind);
        };

        if (cur.pos != payloadEnd) {
            throw new WireException(WireException.Code.INVALID_FRAME, "Trailing bytes in SpanEvent payload");
        }
        return ev;
    }

    // ---- LogEvent (signal_kind = 3) ----

    public record LogEvent(
            int scopeRef,
            long timeUnixNano,
            int severityNumber,
            long observedTimeUnixNano,
            boolean hasObservedTs,
            int eventNameRef,
            int droppedAttributesCount,
            SpanContextData spanContext,
            String severityText,
            AnyValue body,
            List<AnyValue.TlvAttr> attributes) {
        public LogEvent {
            attributes = List.copyOf(attributes);
        }
    }

    public static int encodeLogEventPayload(MemorySegment seg, long payloadStart, long limit, LogEvent log) {
        int mask = 0;
        if (log.hasObservedTs() || log.observedTimeUnixNano() != 0L) mask |= LOG_HAS_OBSERVED_TS;
        if (log.eventNameRef() != 0) mask |= LOG_HAS_EVENT_NAME;
        if (log.severityText() != null && !log.severityText().isEmpty()) mask |= LOG_HAS_SEVERITY_TEXT;
        if (log.spanContext() != null) mask |= LOG_HAS_SPAN_CTX;
        if (log.body() != null) mask |= LOG_HAS_BODY;
        if (log.droppedAttributesCount() != 0) mask |= LOG_HAS_DROPPED_ATTRS;

        checkU16Count(log.attributes().size(), "LogEvent.attributes");
        WireBuffer.checkWritable(payloadStart, 16, limit, "LogEvent.header");
        WireBuffer.putU8(seg, payloadStart, mask);
        WireBuffer.putU8(seg, payloadStart + 1, log.severityNumber());
        WireBuffer.putU16(seg, payloadStart + 2, log.attributes().size());
        WireBuffer.putI32(seg, payloadStart + 4, log.scopeRef());
        WireBuffer.putI64(seg, payloadStart + 8, log.timeUnixNano());
        long p = payloadStart + 16;

        // Strict trailer order per spec Section 8.1.C:
        // 1. observed_time_unix_nano (0x01)
        if ((mask & LOG_HAS_OBSERVED_TS) != 0) {
            WireBuffer.checkWritable(p, 8, limit, "LogEvent.observed_ts");
            WireBuffer.putI64(seg, p, log.observedTimeUnixNano());
            p += 8;
        }
        // 2. event_name_ref (0x02)
        if ((mask & LOG_HAS_EVENT_NAME) != 0) {
            WireBuffer.checkWritable(p, 4, limit, "LogEvent.event_name_ref");
            WireBuffer.putI32(seg, p, log.eventNameRef());
            p += 4;
        }
        // 3. dropped_attributes_count (0x20)
        if ((mask & LOG_HAS_DROPPED_ATTRS) != 0) {
            WireBuffer.checkWritable(p, 4, limit, "LogEvent.dropped_attrs");
            WireBuffer.putI32(seg, p, log.droppedAttributesCount());
            p += 4;
        }
        // 4. span_context (0x08)
        if ((mask & LOG_HAS_SPAN_CTX) != 0) {
            p = TlvCodec.writeSpanContext(seg, p, limit, log.spanContext());
        }
        // 5. severity_text (0x04)
        if ((mask & LOG_HAS_SEVERITY_TEXT) != 0) {
            p = TlvCodec.writeLpStr(seg, p, limit, log.severityText());
        }
        // 6. body (0x10)
        if ((mask & LOG_HAS_BODY) != 0) {
            p = TlvCodec.writeAnyValue(seg, p, limit, log.body());
        }
        // 7. attr_count * TlvAttr
        for (AnyValue.TlvAttr attr : log.attributes()) {
            p = TlvCodec.writeTlvAttr(seg, p, limit, attr);
        }
        return (int) (p - payloadStart);
    }

    public static LogEvent decodeLogEventPayload(MemorySegment seg, long payloadStart, long payloadEnd) {
        WireBuffer.Cursor cur = new WireBuffer.Cursor(payloadStart, payloadEnd);
        cur.require(16, "LogEvent.header");
        int mask = WireBuffer.getU8(seg, cur.pos);
        if ((mask & ~0x3F) != 0) {
            throw new WireException(WireException.Code.INVALID_FLAGS, "Unknown LogEvent presence_mask: 0x" + Integer.toHexString(mask));
        }
        int severityNumber = WireBuffer.getU8(seg, cur.pos + 1);
        int attrCount = WireBuffer.getU16(seg, cur.pos + 2);
        int scopeRef = WireBuffer.getI32(seg, cur.pos + 4);
        long timeUnixNano = WireBuffer.getI64(seg, cur.pos + 8);
        cur.pos += 16;

        boolean hasObserved = (mask & LOG_HAS_OBSERVED_TS) != 0;
        long observedTs = 0L;
        if (hasObserved) {
            cur.require(8, "LogEvent.observed_ts");
            observedTs = WireBuffer.getI64(seg, cur.pos);
            cur.pos += 8;
        }
        int eventNameRef = 0;
        if ((mask & LOG_HAS_EVENT_NAME) != 0) {
            cur.require(4, "LogEvent.event_name_ref");
            eventNameRef = WireBuffer.getI32(seg, cur.pos);
            cur.pos += 4;
        }
        int droppedAttrs = 0;
        if ((mask & LOG_HAS_DROPPED_ATTRS) != 0) {
            cur.require(4, "LogEvent.dropped_attrs");
            droppedAttrs = WireBuffer.getI32(seg, cur.pos);
            cur.pos += 4;
        }
        SpanContextData spanCtx = null;
        if ((mask & LOG_HAS_SPAN_CTX) != 0) {
            spanCtx = TlvCodec.readSpanContext(seg, cur);
        }
        String severityText = null;
        if ((mask & LOG_HAS_SEVERITY_TEXT) != 0) {
            severityText = TlvCodec.readLpStr(seg, cur);
        }
        AnyValue body = null;
        if ((mask & LOG_HAS_BODY) != 0) {
            body = TlvCodec.readAnyValue(seg, cur);
        }
        List<AnyValue.TlvAttr> attrs = readAttrs(seg, cur, attrCount);
        if (cur.pos != payloadEnd) {
            throw new WireException(WireException.Code.INVALID_FRAME, "Trailing bytes in LogEvent payload");
        }
        return new LogEvent(
                scopeRef, timeUnixNano, severityNumber, observedTs, hasObserved,
                eventNameRef, droppedAttrs, spanCtx, severityText, body, attrs);
    }

    // ---- Frame Envelope Helpers (for standalone conformance & buffer encoding) ----

    public static int writeFrameEnvelopeAndPad(
            MemorySegment seg, long frameStart, long limit, int codecId, int signalKind, int payloadLen) {
        if (payloadLen < 0 || payloadLen > Integer.MAX_VALUE - FRAME_ENVELOPE_SIZE - 7) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Invalid payloadLen: " + payloadLen);
        }
        int frameLen = FRAME_ENVELOPE_SIZE + payloadLen;
        int alignedLen = alignUp(frameLen, 8);
        WireBuffer.checkWritable(frameStart, alignedLen, limit, "Frame.envelope");
        WireBuffer.putI32(seg, frameStart, frameLen);
        WireBuffer.putU8(seg, frameStart + 4, codecId);
        WireBuffer.putU8(seg, frameStart + 5, signalKind);
        WireBuffer.putU16(seg, frameStart + 6, 0);
        WireBuffer.putZeroes(seg, frameStart + frameLen, alignedLen - frameLen);
        return alignedLen;
    }

    private static List<AnyValue.TlvAttr> readAttrs(MemorySegment seg, WireBuffer.Cursor cur, int count) {
        List<AnyValue.TlvAttr> list = new ArrayList<>(Math.min(count, 32));
        for (int i = 0; i < count; i++) {
            list.add(TlvCodec.readTlvAttr(seg, cur));
        }
        return list;
    }
}
