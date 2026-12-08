package com.github.jsuereth.otlp.mmap.wire;

import java.util.Arrays;

/**
 * Fixed 28-byte wire {@code SpanContext} (16 B trace_id, 8 B span_id, 4 B flags).
 */
public final class SpanContextData {
    public static final int WIRE_SIZE = 28;
    public static final int TRACE_ID_LEN = 16;
    public static final int SPAN_ID_LEN = 8;

    private final byte[] traceId;
    private final byte[] spanId;
    private final int flags;

    public SpanContextData(byte[] traceId, byte[] spanId, int flags) {
        if (traceId == null || traceId.length != TRACE_ID_LEN) {
            throw new IllegalArgumentException("traceId must be 16 bytes");
        }
        if (spanId == null || spanId.length != SPAN_ID_LEN) {
            throw new IllegalArgumentException("spanId must be 8 bytes");
        }
        this.traceId = traceId.clone();
        this.spanId = spanId.clone();
        this.flags = flags;
    }

    public byte[] traceId() {
        return traceId.clone();
    }

    byte[] rawTraceId() {
        return traceId;
    }

    public byte[] spanId() {
        return spanId.clone();
    }

    byte[] rawSpanId() {
        return spanId;
    }

    public int flags() {
        return flags;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SpanContextData other
                && this.flags == other.flags
                && Arrays.equals(this.traceId, other.traceId)
                && Arrays.equals(this.spanId, other.spanId);
    }

    @Override
    public int hashCode() {
        int result = Arrays.hashCode(traceId);
        result = 31 * result + Arrays.hashCode(spanId);
        result = 31 * result + flags;
        return result;
    }

    @Override
    public String toString() {
        return "SpanContextData[flags=" + flags + "]";
    }
}
