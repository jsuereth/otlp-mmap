package com.github.jsuereth.otlp.mmap.otel;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.KeyValue;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.ProtocolConstants;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;
import com.github.jsuereth.otlp.mmap.wire.TlvCodec;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Conversion helpers between OpenTelemetry Java API types and OTLP-MMAP v2 wire primitives.
 */
final class OtelConverters {

    private static final char[] HEX_LOWER = "0123456789abcdef".toCharArray();
    static final int TRACE_FLAG_SAMPLED = 0x01;
    static final int TRACE_FLAG_RANDOM = 0x02;
    static final int TRACE_FLAGS_W3C_MASK = TRACE_FLAG_SAMPLED | TRACE_FLAG_RANDOM;
    static final byte TRACE_FLAGS_ROOT = (byte) TRACE_FLAGS_W3C_MASK;
    static final int SPAN_FLAG_HAS_IS_REMOTE = 0x100;
    static final int SPAN_FLAG_IS_REMOTE = 0x200;
    static final int SPAN_FLAG_ROOT_LOCAL = TRACE_FLAGS_W3C_MASK | SPAN_FLAG_HAS_IS_REMOTE;

    private OtelConverters() {}

    static byte[] randomTraceId() {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        long hi = rng.nextLong();
        long lo = rng.nextLong();
        while (hi == 0L && lo == 0L) {
            lo = rng.nextLong();
        }
        byte[] out = new byte[16];
        putBigEndianLong(out, 0, hi);
        putBigEndianLong(out, 8, lo);
        return out;
    }

    static byte[] randomSpanId() {
        ThreadLocalRandom rng = ThreadLocalRandom.current();
        long id = rng.nextLong();
        while (id == 0L) {
            id = rng.nextLong();
        }
        byte[] out = new byte[8];
        putBigEndianLong(out, 0, id);
        return out;
    }

    static void putBigEndianLong(byte[] dst, int off, long v) {
        dst[off] = (byte) (v >>> 56);
        dst[off + 1] = (byte) (v >>> 48);
        dst[off + 2] = (byte) (v >>> 40);
        dst[off + 3] = (byte) (v >>> 32);
        dst[off + 4] = (byte) (v >>> 24);
        dst[off + 5] = (byte) (v >>> 16);
        dst[off + 6] = (byte) (v >>> 8);
        dst[off + 7] = (byte) v;
    }

    static long getBigEndianLong(byte[] src, int off) {
        return ((long) (src[off] & 0xFF) << 56)
                | ((long) (src[off + 1] & 0xFF) << 48)
                | ((long) (src[off + 2] & 0xFF) << 40)
                | ((long) (src[off + 3] & 0xFF) << 32)
                | ((long) (src[off + 4] & 0xFF) << 24)
                | ((long) (src[off + 5] & 0xFF) << 16)
                | ((long) (src[off + 6] & 0xFF) << 8)
                | (long) (src[off + 7] & 0xFF);
    }

    static String traceIdToHex(long hi, long lo) {
        char[] chars = new char[32];
        writeLongHex(chars, 0, hi);
        writeLongHex(chars, 16, lo);
        return new String(chars);
    }

    static String spanIdToHex(long id) {
        char[] chars = new char[16];
        writeLongHex(chars, 0, id);
        return new String(chars);
    }

    private static void writeLongHex(char[] dst, int off, long v) {
        for (int i = 15; i >= 0; i--) {
            dst[off + i] = HEX_LOWER[(int) (v & 0xFL)];
            v >>>= 4;
        }
    }

    static String toHex(byte[] bytes) {
        char[] chars = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int b = bytes[i] & 0xFF;
            chars[i * 2] = HEX_LOWER[b >>> 4];
            chars[i * 2 + 1] = HEX_LOWER[b & 0x0F];
        }
        return new String(chars);
    }

    static byte[] fromHex(String hex, int expectedLen) {
        if (hex == null || hex.length() != expectedLen * 2) {
            throw new IllegalArgumentException(
                    "Invalid hex string length: expected " + (expectedLen * 2)
                            + ", got " + (hex == null ? "null" : hex.length()));
        }
        byte[] out = new byte[expectedLen];
        for (int i = 0; i < expectedLen; i++) {
            int hi = Character.digit(hex.charAt(i * 2), 16);
            int lo = Character.digit(hex.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) {
                throw new IllegalArgumentException("Invalid hex character at byte index " + i);
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    /**
     * Converts an {@link Instant} to signed epoch nanoseconds with saturation clamping on overflow.
     */
    static long instantToEpochNanos(Instant instant) {
        long sec = instant.getEpochSecond();
        int nano = instant.getNano();
        if (sec >= -9_223_372_036L && sec <= 9_223_372_035L) {
            return sec * 1_000_000_000L + nano;
        }
        try {
            return Math.addExact(Math.multiplyExact(sec, 1_000_000_000L), (long) nano);
        } catch (ArithmeticException overflow) {
            return sec >= 0L ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
    }

    static SpanContextData toSpanContextData(SpanContext ctx) {
        if (ctx == null || !ctx.isValid()) {
            return null;
        }
        int flags = Byte.toUnsignedInt(ctx.getTraceFlags().asByte()) | SPAN_FLAG_HAS_IS_REMOTE;
        if (ctx.isRemote()) {
            flags |= SPAN_FLAG_IS_REMOTE;
        }
        return new SpanContextData(ctx.getTraceIdBytes(), ctx.getSpanIdBytes(), flags);
    }

    static int toWireSpanKind(SpanKind kind) {
        if (kind == null) return 1; // INTERNAL
        return switch (kind) {
            case INTERNAL -> 1;
            case SERVER -> 2;
            case CLIENT -> 3;
            case PRODUCER -> 4;
            case CONSUMER -> 5;
        };
    }

    static int toWireStatusCode(StatusCode code) {
        if (code == null) return 0;
        return switch (code) {
            case UNSET -> 0;
            case OK -> 1;
            case ERROR -> 2;
        };
    }

    static List<AnyValue.TlvAttr> toTlvAttrs(DictionaryStore dict, Attributes attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return List.of();
        }
        List<AnyValue.TlvAttr> out = new ArrayList<>(attributes.size());
        attributes.forEach((key, val) -> {
            if (key != null && !key.getKey().isEmpty() && val != null) {
                int keyRef = dict.internString(key.getKey());
                out.add(new AnyValue.TlvAttr(Integer.toUnsignedLong(keyRef), attributeToAnyValue(dict, key, val)));
            }
        });
        return out;
    }

    @SuppressWarnings("unchecked")
    static AnyValue attributeToAnyValue(DictionaryStore dict, AttributeKey<?> key, Object val) {
        return switch (key.getType()) {
            case STRING -> AnyValue.ofString((String) val);
            case BOOLEAN -> AnyValue.ofBoolean((Boolean) val);
            case LONG -> AnyValue.ofLong((Long) val);
            case DOUBLE -> AnyValue.ofDouble((Double) val);
            case STRING_ARRAY -> {
                List<String> src = (List<String>) val;
                List<AnyValue> elems = new ArrayList<>(src.size());
                for (String s : src) {
                    elems.add(s == null ? AnyValue.Empty.INSTANCE : AnyValue.ofString(s));
                }
                yield new AnyValue.Array(elems);
            }
            case BOOLEAN_ARRAY -> {
                List<Boolean> src = (List<Boolean>) val;
                List<AnyValue> elems = new ArrayList<>(src.size());
                for (Boolean b : src) {
                    elems.add(b == null ? AnyValue.Empty.INSTANCE : AnyValue.ofBoolean(b));
                }
                yield new AnyValue.Array(elems);
            }
            case LONG_ARRAY -> {
                List<Long> src = (List<Long>) val;
                List<AnyValue> elems = new ArrayList<>(src.size());
                for (Long l : src) {
                    elems.add(l == null ? AnyValue.Empty.INSTANCE : AnyValue.ofLong(l));
                }
                yield new AnyValue.Array(elems);
            }
            case DOUBLE_ARRAY -> {
                List<Double> src = (List<Double>) val;
                List<AnyValue> elems = new ArrayList<>(src.size());
                for (Double d : src) {
                    elems.add(d == null ? AnyValue.Empty.INSTANCE : AnyValue.ofDouble(d));
                }
                yield new AnyValue.Array(elems);
            }
            case VALUE -> valueToAnyValue(dict, (Value<?>) val);
        };
    }

    static AnyValue valueToAnyValue(DictionaryStore dict, Value<?> value) {
        return valueToAnyValue(dict, value, 0);
    }

    @SuppressWarnings("unchecked")
    private static AnyValue valueToAnyValue(DictionaryStore dict, Value<?> value, int depth) {
        if (value == null) {
            return AnyValue.Empty.INSTANCE;
        }
        if (depth > ProtocolConstants.MAX_TLV_DEPTH) {
            return AnyValue.ofString(value.asString());
        }
        return switch (value.getType()) {
            case STRING -> AnyValue.ofString((String) value.getValue());
            case BOOLEAN -> AnyValue.ofBoolean((Boolean) value.getValue());
            case LONG -> AnyValue.ofLong((Long) value.getValue());
            case DOUBLE -> AnyValue.ofDouble((Double) value.getValue());
            case BYTES -> {
                ByteBuffer bb = ((ByteBuffer) value.getValue()).duplicate();
                byte[] b = new byte[bb.remaining()];
                bb.get(b);
                yield AnyValue.ofBytes(b);
            }
            case ARRAY -> {
                List<Value<?>> src = (List<Value<?>>) value.getValue();
                List<AnyValue> out = new ArrayList<>(src.size());
                for (Value<?> elem : src) {
                    out.add(valueToAnyValue(dict, elem, depth + 1));
                }
                yield new AnyValue.Array(out);
            }
            case KEY_VALUE_LIST -> {
                if (dict == null) {
                    yield AnyValue.ofString(value.asString());
                }
                List<KeyValue> src = (List<KeyValue>) value.getValue();
                List<AnyValue.TlvAttr> out = new ArrayList<>(src.size());
                for (KeyValue kv : src) {
                    int kRef = dict.internString(kv.getKey());
                    out.add(new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kRef),
                            valueToAnyValue(dict, kv.getValue(), depth + 1)));
                }
                yield new AnyValue.KvList(out);
            }
            case EMPTY -> AnyValue.Empty.INSTANCE;
        };
    }

    static int estimateAttributeSize(AttributeKey<?> key, Object val) {
        return switch (key.getType()) {
            case STRING -> TlvCodec.encodedInlineAttrSize(TlvCodec.INLINE_STRING, (String) val, 0L);
            case BOOLEAN -> 5;
            case LONG -> TlvCodec.encodedInlineAttrSize(TlvCodec.INLINE_LONG, null, ((Long) val).longValue());
            case DOUBLE -> 13;
            case VALUE -> {
                try {
                    yield Math.addExact(4, estimateValueSize((Value<?>) val));
                } catch (ArithmeticException overflow) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Attribute size overflow");
                }
            }
            default -> TlvCodec.encodedAttrSizeKeyRef32(attributeToAnyValue(null, key, val));
        };
    }

    static int estimateTlvAttrsSize(Attributes attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return 0;
        }
        int[] total = {0};
        attributes.forEach((key, val) -> {
            if (key != null && !key.getKey().isEmpty() && val != null) {
                int sz = estimateAttributeSize(key, val);
                try {
                    total[0] = Math.addExact(total[0], sz);
                } catch (ArithmeticException overflow) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Attributes size overflow");
                }
            }
        });
        return total[0];
    }

    static int estimateValueSize(Value<?> value) {
        return estimateValueSize(value, 0);
    }

    @SuppressWarnings("unchecked")
    private static int estimateValueSize(Value<?> value, int depth) {
        if (value == null) {
            return 1;
        }
        if (depth > ProtocolConstants.MAX_TLV_DEPTH) {
            return TlvCodec.encodedStringAnyValueSize(value.asString());
        }
        try {
            return switch (value.getType()) {
                case STRING -> TlvCodec.encodedStringAnyValueSize((String) value.getValue());
                case BOOLEAN -> 1;
                case LONG -> {
                    long v = ((Long) value.getValue()).longValue();
                    yield (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) ? 5 : 9;
                }
                case DOUBLE -> 9;
                case BYTES -> {
                    int len = ((ByteBuffer) value.getValue()).remaining();
                    yield Math.addExact(len <= 255 ? 2 : 3, len);
                }
                case ARRAY -> {
                    List<Value<?>> src = (List<Value<?>>) value.getValue();
                    if (src.size() > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Array count > 65535");
                    }
                    int sum = 3;
                    for (Value<?> elem : src) {
                        sum = Math.addExact(sum, estimateValueSize(elem, depth + 1));
                    }
                    yield sum;
                }
                case KEY_VALUE_LIST -> {
                    List<KeyValue> src = (List<KeyValue>) value.getValue();
                    if (src.size() > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "KvList count > 65535");
                    }
                    int sum = 3;
                    for (KeyValue kv : src) {
                        // TlvAttr = 1(tag) + 4(keyRef32) + payload = 4 + AnyValueSize
                        sum = Math.addExact(sum, Math.addExact(4, estimateValueSize(kv.getValue(), depth + 1)));
                    }
                    yield sum;
                }
                case EMPTY -> 1;
            };
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Value size overflow");
        }
    }

    static String formatTraceState(io.opentelemetry.api.trace.TraceState ts) {
        if (ts == null || ts.isEmpty()) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        ts.forEach((k, v) -> {
            if (sb.length() > 0) sb.append(',');
            sb.append(k).append('=').append(v);
        });
        return sb.toString();
    }
}
