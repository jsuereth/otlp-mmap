package com.github.jsuereth.otlp.mmap.wire;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * Encoder and decoder for OTLP-MMAP v2 shared primitives: {@code LpStr}, {@code SpanContext},
 * recursive {@code AnyValue} (max depth 64), and {@code TlvAttr}.
 */
public final class TlvCodec {

    public static final byte INLINE_STRING = 1;
    public static final byte INLINE_LONG = 2;
    public static final byte INLINE_DOUBLE = 3;
    public static final byte INLINE_BOOL = 4;

    private TlvCodec() {}

    // ---- LpStr ----

    public static long writeLpStr(MemorySegment seg, long pos, long limit, String value) {
        int byteLen = WireBuffer.utf8Length(value);
        if (byteLen > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "LpStr exceeds 65535 bytes: " + byteLen);
        }
        WireBuffer.checkWritable(pos, 2L + byteLen, limit, "LpStr");
        WireBuffer.putU16(seg, pos, byteLen);
        WireBuffer.writeUtf8Unchecked(seg, pos + 2, value, byteLen);
        return pos + 2L + byteLen;
    }

    /**
     * Zero-allocation encoder for a standalone String {@link AnyValue}.
     */
    public static long writeAnyValueString(MemorySegment seg, long pos, long limit, String value) {
        int len = WireBuffer.utf8Length(value);
        if (len <= 255) {
            WireBuffer.checkWritable(pos, 2L + len, limit, "AnyValue.STRING");
            WireBuffer.putU8(seg, pos, VAL_STRING | TLV_SHORT_LEN_BIT);
            WireBuffer.putU8(seg, pos + 1, len);
            WireBuffer.writeUtf8Unchecked(seg, pos + 2, value, len);
            return pos + 2L + len;
        }
        if (len > 0xFFFF) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "String > 65535 bytes");
        }
        WireBuffer.checkWritable(pos, 3L + len, limit, "AnyValue.STRING");
        WireBuffer.putU8(seg, pos, VAL_STRING);
        WireBuffer.putU16(seg, pos + 1, len);
        WireBuffer.writeUtf8Unchecked(seg, pos + 3, value, len);
        return pos + 3L + len;
    }

    public static int encodedStringAnyValueSize(String value) {
        int len = WireBuffer.utf8Length(value);
        try {
            return Math.addExact(len <= 255 ? 2 : 3, len);
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Encoded string size overflow");
        }
    }

    /**
     * Exact wire byte size of a primitive/string inline attribute with 32-bit dictionary {@code keyRef}.
     */
    public static int encodedInlineAttrSize(byte attrType, String strVal, long longVal) {
        return switch (attrType) {
            case INLINE_STRING -> {
                int len = WireBuffer.utf8Length(strVal);
                try {
                    yield Math.addExact(5 + (len <= 255 ? 1 : 2), len);
                } catch (ArithmeticException overflow) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Encoded inline attr size overflow");
                }
            }
            case INLINE_LONG -> (longVal >= Integer.MIN_VALUE && longVal <= Integer.MAX_VALUE) ? 9 : 13;
            case INLINE_DOUBLE -> 13;
            case INLINE_BOOL -> 5;
            default -> throw new IllegalArgumentException("Unknown inline attrType: " + attrType);
        };
    }

    /**
     * Zero-allocation encoder for a primitive/string {@code TlvAttr} with 32-bit dictionary {@code keyRef}.
     */
    public static long writeInlineAttr(
            MemorySegment seg, long pos, long limit, int keyRef, byte attrType, String strVal, long longVal) {
        return switch (attrType) {
            case INLINE_STRING -> {
                int len = WireBuffer.utf8Length(strVal);
                if (len <= 255) {
                    WireBuffer.checkWritable(pos, 6L + len, limit, "TlvAttr.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING | TLV_SHORT_LEN_BIT);
                    WireBuffer.putI32(seg, pos + 1, keyRef);
                    WireBuffer.putU8(seg, pos + 5, len);
                    WireBuffer.writeUtf8Unchecked(seg, pos + 6, strVal, len);
                    yield pos + 6L + len;
                } else {
                    if (len > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "String > 65535 bytes");
                    }
                    WireBuffer.checkWritable(pos, 7L + len, limit, "TlvAttr.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING);
                    WireBuffer.putI32(seg, pos + 1, keyRef);
                    WireBuffer.putU16(seg, pos + 5, len);
                    WireBuffer.writeUtf8Unchecked(seg, pos + 7, strVal, len);
                    yield pos + 7L + len;
                }
            }
            case INLINE_LONG -> {
                if (longVal >= Integer.MIN_VALUE && longVal <= Integer.MAX_VALUE) {
                    WireBuffer.checkWritable(pos, 9L, limit, "TlvAttr.INT32");
                    WireBuffer.putU8(seg, pos, VAL_INT32);
                    WireBuffer.putI32(seg, pos + 1, keyRef);
                    WireBuffer.putI32(seg, pos + 5, (int) longVal);
                    yield pos + 9L;
                } else {
                    WireBuffer.checkWritable(pos, 13L, limit, "TlvAttr.INT64");
                    WireBuffer.putU8(seg, pos, VAL_INT64);
                    WireBuffer.putI32(seg, pos + 1, keyRef);
                    WireBuffer.putI64(seg, pos + 5, longVal);
                    yield pos + 13L;
                }
            }
            case INLINE_DOUBLE -> {
                WireBuffer.checkWritable(pos, 13L, limit, "TlvAttr.DOUBLE");
                WireBuffer.putU8(seg, pos, VAL_DOUBLE);
                WireBuffer.putI32(seg, pos + 1, keyRef);
                WireBuffer.putI64(seg, pos + 5, longVal);
                yield pos + 13L;
            }
            case INLINE_BOOL -> {
                WireBuffer.checkWritable(pos, 5L, limit, "TlvAttr.BOOL");
                WireBuffer.putU8(seg, pos, longVal != 0L ? VAL_BOOL_TRUE : VAL_BOOL_FALSE);
                WireBuffer.putI32(seg, pos + 1, keyRef);
                yield pos + 5L;
            }
            default -> throw new IllegalArgumentException("Unknown inline attrType: " + attrType);
        };
    }

    public static String readLpStr(MemorySegment seg, WireBuffer.Cursor cur) {
        cur.require(2, "LpStr.len");
        int len = WireBuffer.getU16(seg, cur.pos);
        cur.pos += 2;
        cur.require(len, "LpStr.bytes");
        String s = WireBuffer.decodeUtf8(seg, cur.pos, len);
        cur.pos += len;
        return s;
    }

    // ---- SpanContext (28 B) ----

    public static long writeSpanContext(MemorySegment seg, long pos, long limit, SpanContextData ctx) {
        WireBuffer.checkWritable(pos, SpanContextData.WIRE_SIZE, limit, "SpanContext");
        WireBuffer.putBytes(seg, pos, ctx.rawTraceId());
        WireBuffer.putBytes(seg, pos + 16, ctx.rawSpanId());
        WireBuffer.putI32(seg, pos + 24, ctx.flags());
        return pos + SpanContextData.WIRE_SIZE;
    }

    public static SpanContextData readSpanContext(MemorySegment seg, WireBuffer.Cursor cur) {
        cur.require(SpanContextData.WIRE_SIZE, "SpanContext");
        byte[] traceId = WireBuffer.getBytes(seg, cur.pos, 16);
        byte[] spanId = WireBuffer.getBytes(seg, cur.pos + 16, 8);
        int flags = WireBuffer.getI32(seg, cur.pos + 24);
        cur.pos += SpanContextData.WIRE_SIZE;
        return new SpanContextData(traceId, spanId, flags);
    }

    // ---- Standalone AnyValue ----

    public static long writeAnyValue(MemorySegment seg, long pos, long limit, AnyValue value) {
        return writeAnyValue(seg, pos, limit, value, 0);
    }

    public static long writeAnyValue(MemorySegment seg, long pos, long limit, AnyValue value, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "AnyValue nesting exceeds " + MAX_TLV_DEPTH);
        }
        switch (value) {
            case AnyValue.Empty _ -> {
                WireBuffer.checkWritable(pos, 1, limit, "AnyValue.EMPTY");
                WireBuffer.putU8(seg, pos, VAL_EMPTY);
                return pos + 1;
            }
            case AnyValue.Str s -> {
                int len = WireBuffer.utf8Length(s.value());
                if (len <= 255) {
                    WireBuffer.checkWritable(pos, 2L + len, limit, "AnyValue.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING | TLV_SHORT_LEN_BIT);
                    WireBuffer.putU8(seg, pos + 1, len);
                    WireBuffer.writeUtf8(seg, pos + 2, limit, s.value());
                    return pos + 2L + len;
                } else {
                    if (len > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "String > 65535 bytes");
                    }
                    WireBuffer.checkWritable(pos, 3L + len, limit, "AnyValue.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING);
                    WireBuffer.putU16(seg, pos + 1, len);
                    WireBuffer.writeUtf8(seg, pos + 3, limit, s.value());
                    return pos + 3L + len;
                }
            }
            case AnyValue.Bool b -> {
                WireBuffer.checkWritable(pos, 1, limit, "AnyValue.BOOL");
                WireBuffer.putU8(seg, pos, b.value() ? VAL_BOOL_TRUE : VAL_BOOL_FALSE);
                return pos + 1;
            }
            case AnyValue.Int iv -> {
                long v = iv.value();
                if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) {
                    WireBuffer.checkWritable(pos, 5, limit, "AnyValue.INT32");
                    WireBuffer.putU8(seg, pos, VAL_INT32);
                    WireBuffer.putI32(seg, pos + 1, (int) v);
                    return pos + 5;
                } else {
                    WireBuffer.checkWritable(pos, 9, limit, "AnyValue.INT64");
                    WireBuffer.putU8(seg, pos, VAL_INT64);
                    WireBuffer.putI64(seg, pos + 1, v);
                    return pos + 9;
                }
            }
            case AnyValue.DoubleVal dv -> {
                WireBuffer.checkWritable(pos, 9, limit, "AnyValue.DOUBLE");
                WireBuffer.putU8(seg, pos, VAL_DOUBLE);
                WireBuffer.putF64(seg, pos + 1, dv.value());
                return pos + 9;
            }
            case AnyValue.Bytes b -> {
                byte[] raw = b.rawBytes();
                int len = raw.length;
                if (len <= 255) {
                    WireBuffer.checkWritable(pos, 2L + len, limit, "AnyValue.BYTES");
                    WireBuffer.putU8(seg, pos, VAL_BYTES | TLV_SHORT_LEN_BIT);
                    WireBuffer.putU8(seg, pos + 1, len);
                    WireBuffer.putBytes(seg, pos + 2, raw);
                    return pos + 2L + len;
                } else {
                    if (len > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Bytes > 65535 bytes");
                    }
                    WireBuffer.checkWritable(pos, 3L + len, limit, "AnyValue.BYTES");
                    WireBuffer.putU8(seg, pos, VAL_BYTES);
                    WireBuffer.putU16(seg, pos + 1, len);
                    WireBuffer.putBytes(seg, pos + 3, raw);
                    return pos + 3L + len;
                }
            }
            case AnyValue.ValueRef vr -> {
                long ref = vr.dictOffset();
                if (ref >= 0 && ref <= 0xFFFF_FFFFL) {
                    WireBuffer.checkWritable(pos, 5, limit, "AnyValue.VALUE_REF32");
                    WireBuffer.putU8(seg, pos, VAL_VALUE_REF32);
                    WireBuffer.putI32(seg, pos + 1, (int) ref);
                    return pos + 5;
                } else {
                    WireBuffer.checkWritable(pos, 9, limit, "AnyValue.VALUE_REF64");
                    WireBuffer.putU8(seg, pos, VAL_VALUE_REF64);
                    WireBuffer.putI64(seg, pos + 1, ref);
                    return pos + 9;
                }
            }
            case AnyValue.Array arr -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "Array depth exceeds " + MAX_TLV_DEPTH);
                }
                List<AnyValue> elems = arr.values();
                if (elems.size() > 0xFFFF) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Array count > 65535");
                }
                WireBuffer.checkWritable(pos, 3, limit, "AnyValue.ARRAY");
                WireBuffer.putU8(seg, pos, VAL_ARRAY);
                WireBuffer.putU16(seg, pos + 1, elems.size());
                long p = pos + 3;
                for (AnyValue elem : elems) {
                    p = writeAnyValue(seg, p, limit, elem, depth + 1);
                }
                return p;
            }
            case AnyValue.KvList kv -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "KvList depth exceeds " + MAX_TLV_DEPTH);
                }
                List<AnyValue.TlvAttr> attrs = kv.attributes();
                if (attrs.size() > 0xFFFF) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "KvList count > 65535");
                }
                WireBuffer.checkWritable(pos, 3, limit, "AnyValue.KVLIST");
                WireBuffer.putU8(seg, pos, VAL_KVLIST);
                WireBuffer.putU16(seg, pos + 1, attrs.size());
                long p = pos + 3;
                for (AnyValue.TlvAttr attr : attrs) {
                    p = writeTlvAttr(seg, p, limit, attr, depth + 1);
                }
                return p;
            }
        }
    }

    public static AnyValue readAnyValue(MemorySegment seg, WireBuffer.Cursor cur) {
        return readAnyValue(seg, cur, 0);
    }

    public static AnyValue readAnyValue(MemorySegment seg, WireBuffer.Cursor cur, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "AnyValue depth exceeds " + MAX_TLV_DEPTH);
        }
        cur.require(1, "AnyValue.tag");
        int tag = WireBuffer.getU8(seg, cur.pos++);
        if ((tag & 0x70) != 0) {
            throw new WireException(WireException.Code.INVALID_VALUE_TAG, "Reserved bits set in AnyValue tag: 0x" + Integer.toHexString(tag));
        }
        int kind = tag & TLV_KIND_MASK;
        boolean shortLen = (tag & TLV_SHORT_LEN_BIT) != 0;
        return readAnyValuePayload(seg, cur, kind, shortLen, depth);
    }

    private static AnyValue readAnyValuePayload(MemorySegment seg, WireBuffer.Cursor cur, int kind, boolean shortLen, int depth) {
        if (shortLen && kind != VAL_STRING && kind != VAL_BYTES) {
            throw new WireException(WireException.Code.INVALID_VALUE_TAG, "SHORT_LEN set for non-string/bytes kind: " + kind);
        }
        return switch (kind) {
            case VAL_EMPTY -> AnyValue.Empty.INSTANCE;
            case VAL_STRING -> {
                int len;
                if (shortLen) {
                    cur.require(1, "STRING.short_len");
                    len = WireBuffer.getU8(seg, cur.pos++);
                } else {
                    cur.require(2, "STRING.len");
                    len = WireBuffer.getU16(seg, cur.pos);
                    cur.pos += 2;
                }
                cur.require(len, "STRING.bytes");
                String s = WireBuffer.decodeUtf8(seg, cur.pos, len);
                cur.pos += len;
                yield new AnyValue.Str(s);
            }
            case VAL_BOOL_FALSE -> AnyValue.Bool.FALSE;
            case VAL_BOOL_TRUE -> AnyValue.Bool.TRUE;
            case VAL_INT32 -> {
                cur.require(4, "INT32");
                int v = WireBuffer.getI32(seg, cur.pos);
                cur.pos += 4;
                yield new AnyValue.Int(v);
            }
            case VAL_INT64 -> {
                cur.require(8, "INT64");
                long v = WireBuffer.getI64(seg, cur.pos);
                cur.pos += 8;
                yield new AnyValue.Int(v);
            }
            case VAL_DOUBLE -> {
                cur.require(8, "DOUBLE");
                double v = WireBuffer.getF64(seg, cur.pos);
                cur.pos += 8;
                yield new AnyValue.DoubleVal(v);
            }
            case VAL_BYTES -> {
                int len;
                if (shortLen) {
                    cur.require(1, "BYTES.short_len");
                    len = WireBuffer.getU8(seg, cur.pos++);
                } else {
                    cur.require(2, "BYTES.len");
                    len = WireBuffer.getU16(seg, cur.pos);
                    cur.pos += 2;
                }
                cur.require(len, "BYTES.data");
                byte[] b = WireBuffer.getBytes(seg, cur.pos, len);
                cur.pos += len;
                yield new AnyValue.Bytes(b);
            }
            case VAL_VALUE_REF32 -> {
                cur.require(4, "VALUE_REF32");
                long ref = WireBuffer.getU32(seg, cur.pos);
                cur.pos += 4;
                yield new AnyValue.ValueRef(ref);
            }
            case VAL_VALUE_REF64 -> {
                cur.require(8, "VALUE_REF64");
                long ref = WireBuffer.getI64(seg, cur.pos);
                cur.pos += 8;
                yield new AnyValue.ValueRef(ref);
            }
            case VAL_ARRAY -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "Array depth exceeds " + MAX_TLV_DEPTH);
                }
                cur.require(2, "ARRAY.count");
                int count = WireBuffer.getU16(seg, cur.pos);
                cur.pos += 2;
                List<AnyValue> list = new ArrayList<>(Math.min(count, 64));
                for (int i = 0; i < count; i++) {
                    list.add(readAnyValue(seg, cur, depth + 1));
                }
                yield new AnyValue.Array(list);
            }
            case VAL_KVLIST -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "KvList depth exceeds " + MAX_TLV_DEPTH);
                }
                cur.require(2, "KVLIST.count");
                int count = WireBuffer.getU16(seg, cur.pos);
                cur.pos += 2;
                List<AnyValue.TlvAttr> list = new ArrayList<>(Math.min(count, 64));
                for (int i = 0; i < count; i++) {
                    list.add(readTlvAttr(seg, cur, depth + 1));
                }
                yield new AnyValue.KvList(list);
            }
            default -> throw new WireException(WireException.Code.INVALID_VALUE_TAG, "Unknown AnyValue kind: " + kind);
        };
    }

    // ---- TlvAttr ----

    public static long writeTlvAttr(MemorySegment seg, long pos, long limit, AnyValue.TlvAttr attr) {
        return writeTlvAttr(seg, pos, limit, attr, 0);
    }

    public static long writeTlvAttr(MemorySegment seg, long pos, long limit, AnyValue.TlvAttr attr, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "TlvAttr depth exceeds " + MAX_TLV_DEPTH);
        }
        long keyRef = attr.keyRef();
        boolean keyRef64 = keyRef < 0 || keyRef > 0xFFFF_FFFFL;
        int keyFlags = keyRef64 ? TLV_KEY_REF64_BIT : 0;
        int keyBytes = keyRef64 ? 8 : 4;
        AnyValue val = attr.value();

        switch (val) {
            case AnyValue.Empty _ -> {
                WireBuffer.checkWritable(pos, 1L + keyBytes, limit, "TlvAttr.EMPTY");
                WireBuffer.putU8(seg, pos, VAL_EMPTY | keyFlags);
                long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                return p;
            }
            case AnyValue.Str s -> {
                int len = WireBuffer.utf8Length(s.value());
                if (len <= 255) {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 1L + len, limit, "TlvAttr.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING | keyFlags | TLV_SHORT_LEN_BIT);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putU8(seg, p, len);
                    WireBuffer.writeUtf8(seg, p + 1, limit, s.value());
                    return p + 1L + len;
                } else {
                    if (len > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "String > 65535 bytes");
                    }
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 2L + len, limit, "TlvAttr.STRING");
                    WireBuffer.putU8(seg, pos, VAL_STRING | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putU16(seg, p, len);
                    WireBuffer.writeUtf8(seg, p + 2, limit, s.value());
                    return p + 2L + len;
                }
            }
            case AnyValue.Bool b -> {
                WireBuffer.checkWritable(pos, 1L + keyBytes, limit, "TlvAttr.BOOL");
                WireBuffer.putU8(seg, pos, (b.value() ? VAL_BOOL_TRUE : VAL_BOOL_FALSE) | keyFlags);
                return putKeyRef(seg, pos + 1, keyRef, keyRef64);
            }
            case AnyValue.Int iv -> {
                long v = iv.value();
                if (v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE) {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 4L, limit, "TlvAttr.INT32");
                    WireBuffer.putU8(seg, pos, VAL_INT32 | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putI32(seg, p, (int) v);
                    return p + 4L;
                } else {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 8L, limit, "TlvAttr.INT64");
                    WireBuffer.putU8(seg, pos, VAL_INT64 | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putI64(seg, p, v);
                    return p + 8L;
                }
            }
            case AnyValue.DoubleVal dv -> {
                WireBuffer.checkWritable(pos, 1L + keyBytes + 8L, limit, "TlvAttr.DOUBLE");
                WireBuffer.putU8(seg, pos, VAL_DOUBLE | keyFlags);
                long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                WireBuffer.putF64(seg, p, dv.value());
                return p + 8L;
            }
            case AnyValue.Bytes b -> {
                byte[] raw = b.rawBytes();
                int len = raw.length;
                if (len <= 255) {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 1L + len, limit, "TlvAttr.BYTES");
                    WireBuffer.putU8(seg, pos, VAL_BYTES | keyFlags | TLV_SHORT_LEN_BIT);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putU8(seg, p, len);
                    WireBuffer.putBytes(seg, p + 1, raw);
                    return p + 1L + len;
                } else {
                    if (len > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Bytes > 65535 bytes");
                    }
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 2L + len, limit, "TlvAttr.BYTES");
                    WireBuffer.putU8(seg, pos, VAL_BYTES | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putU16(seg, p, len);
                    WireBuffer.putBytes(seg, p + 2, raw);
                    return p + 2L + len;
                }
            }
            case AnyValue.ValueRef vr -> {
                long ref = vr.dictOffset();
                if (ref >= 0 && ref <= 0xFFFF_FFFFL) {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 4L, limit, "TlvAttr.VALUE_REF32");
                    WireBuffer.putU8(seg, pos, VAL_VALUE_REF32 | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putI32(seg, p, (int) ref);
                    return p + 4L;
                } else {
                    WireBuffer.checkWritable(pos, 1L + keyBytes + 8L, limit, "TlvAttr.VALUE_REF64");
                    WireBuffer.putU8(seg, pos, VAL_VALUE_REF64 | keyFlags);
                    long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                    WireBuffer.putI64(seg, p, ref);
                    return p + 8L;
                }
            }
            case AnyValue.Array arr -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "Array depth exceeds " + MAX_TLV_DEPTH);
                }
                List<AnyValue> elems = arr.values();
                if (elems.size() > 0xFFFF) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Array count > 65535");
                }
                WireBuffer.checkWritable(pos, 1L + keyBytes + 2L, limit, "TlvAttr.ARRAY");
                WireBuffer.putU8(seg, pos, VAL_ARRAY | keyFlags);
                long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                WireBuffer.putU16(seg, p, elems.size());
                p += 2;
                for (AnyValue elem : elems) {
                    p = writeAnyValue(seg, p, limit, elem, depth + 1);
                }
                return p;
            }
            case AnyValue.KvList kv -> {
                if (depth + 1 > MAX_TLV_DEPTH) {
                    throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "KvList depth exceeds " + MAX_TLV_DEPTH);
                }
                List<AnyValue.TlvAttr> attrs = kv.attributes();
                if (attrs.size() > 0xFFFF) {
                    throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "KvList count > 65535");
                }
                WireBuffer.checkWritable(pos, 1L + keyBytes + 2L, limit, "TlvAttr.KVLIST");
                WireBuffer.putU8(seg, pos, VAL_KVLIST | keyFlags);
                long p = putKeyRef(seg, pos + 1, keyRef, keyRef64);
                WireBuffer.putU16(seg, p, attrs.size());
                p += 2;
                for (AnyValue.TlvAttr sub : attrs) {
                    p = writeTlvAttr(seg, p, limit, sub, depth + 1);
                }
                return p;
            }
        }
    }

    private static long putKeyRef(MemorySegment seg, long pos, long keyRef, boolean keyRef64) {
        if (keyRef64) {
            WireBuffer.putI64(seg, pos, keyRef);
            return pos + 8;
        } else {
            WireBuffer.putI32(seg, pos, (int) keyRef);
            return pos + 4;
        }
    }

    public static AnyValue.TlvAttr readTlvAttr(MemorySegment seg, WireBuffer.Cursor cur) {
        return readTlvAttr(seg, cur, 0);
    }

    public static AnyValue.TlvAttr readTlvAttr(MemorySegment seg, WireBuffer.Cursor cur, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "TlvAttr depth exceeds " + MAX_TLV_DEPTH);
        }
        cur.require(1, "TlvAttr.tag");
        int tag = WireBuffer.getU8(seg, cur.pos++);
        if ((tag & 0x30) != 0) {
            throw new WireException(WireException.Code.INVALID_VALUE_TAG, "Reserved bits set in TlvAttr tag: 0x" + Integer.toHexString(tag));
        }
        int kind = tag & TLV_KIND_MASK;
        boolean keyRef64 = (tag & TLV_KEY_REF64_BIT) != 0;
        boolean shortLen = (tag & TLV_SHORT_LEN_BIT) != 0;
        long keyRef;
        if (keyRef64) {
            cur.require(8, "TlvAttr.key_ref64");
            keyRef = WireBuffer.getI64(seg, cur.pos);
            cur.pos += 8;
        } else {
            cur.require(4, "TlvAttr.key_ref32");
            keyRef = WireBuffer.getU32(seg, cur.pos);
            cur.pos += 4;
        }
        AnyValue val = readAnyValuePayload(seg, cur, kind, shortLen, depth);
        return new AnyValue.TlvAttr(keyRef, val);
    }

    /**
     * Exact wire byte size of a {@link AnyValue.TlvAttr} without writing it.
     */
    public static int encodedSize(AnyValue.TlvAttr attr) {
        return encodedSize(attr, 0);
    }

    public static int encodedSize(AnyValue.TlvAttr attr, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "TlvAttr depth exceeds " + MAX_TLV_DEPTH);
        }
        int keyBytes = (attr.keyRef() < 0 || attr.keyRef() > 0xFFFF_FFFFL) ? 8 : 4;
        try {
            return Math.addExact(1 + keyBytes, encodedPayloadSize(attr.value(), depth));
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "TlvAttr encoded size overflow");
        }
    }

    public static int encodedSize(AnyValue value) {
        try {
            return Math.addExact(1, encodedPayloadSize(value, 0));
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "AnyValue encoded size overflow");
        }
    }

    /**
     * Exact wire byte size of a {@code TlvAttr} with a 32-bit dictionary key reference and the given value,
     * without requiring the key string to be interned yet.
     */
    public static int encodedAttrSizeKeyRef32(AnyValue value) {
        try {
            return Math.addExact(5, encodedPayloadSize(value, 0));
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "TlvAttr encoded size overflow");
        }
    }

    private static int encodedPayloadSize(AnyValue value, int depth) {
        if (depth > MAX_TLV_DEPTH) {
            throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "AnyValue depth exceeds " + MAX_TLV_DEPTH);
        }
        try {
            return switch (value) {
                case AnyValue.Empty _, AnyValue.Bool _ -> 0;
                case AnyValue.Str s -> {
                    int len = WireBuffer.utf8Length(s.value());
                    yield Math.addExact(len <= 255 ? 1 : 2, len);
                }
                case AnyValue.Int iv -> (iv.value() >= Integer.MIN_VALUE && iv.value() <= Integer.MAX_VALUE) ? 4 : 8;
                case AnyValue.DoubleVal _ -> 8;
                case AnyValue.Bytes b -> {
                    int len = b.rawBytes().length;
                    yield Math.addExact(len <= 255 ? 1 : 2, len);
                }
                case AnyValue.ValueRef vr -> (vr.dictOffset() >= 0 && vr.dictOffset() <= 0xFFFF_FFFFL) ? 4 : 8;
                case AnyValue.Array arr -> {
                    if (depth + 1 > MAX_TLV_DEPTH) {
                        throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "Array depth exceeds " + MAX_TLV_DEPTH);
                    }
                    List<AnyValue> elems = arr.values();
                    if (elems.size() > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "Array count > 65535");
                    }
                    int sum = 2;
                    for (AnyValue e : elems) {
                        sum = Math.addExact(sum, Math.addExact(1, encodedPayloadSize(e, depth + 1)));
                    }
                    yield sum;
                }
                case AnyValue.KvList kv -> {
                    if (depth + 1 > MAX_TLV_DEPTH) {
                        throw new WireException(WireException.Code.MAX_DEPTH_EXCEEDED, "KvList depth exceeds " + MAX_TLV_DEPTH);
                    }
                    List<AnyValue.TlvAttr> attrs = kv.attributes();
                    if (attrs.size() > 0xFFFF) {
                        throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "KvList count > 65535");
                    }
                    int sum = 2;
                    for (AnyValue.TlvAttr a : attrs) {
                        sum = Math.addExact(sum, encodedSize(a, depth + 1));
                    }
                    yield sum;
                }
            };
        } catch (ArithmeticException overflow) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "AnyValue payload size overflow");
        }
    }
}
