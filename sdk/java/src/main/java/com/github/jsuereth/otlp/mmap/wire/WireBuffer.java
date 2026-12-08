package com.github.jsuereth.otlp.mmap.wire;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Little-endian unaligned binary read/write utilities over {@link MemorySegment}.
 */
public final class WireBuffer {

    public static final ValueLayout.OfShort LE_SHORT_UNALIGNED =
            ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    public static final ValueLayout.OfInt LE_INT_UNALIGNED =
            ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    public static final ValueLayout.OfLong LE_LONG_UNALIGNED =
            ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    public static final ValueLayout.OfLong BE_LONG_UNALIGNED =
            ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);
    public static final ValueLayout.OfDouble LE_DOUBLE_UNALIGNED =
            ValueLayout.JAVA_DOUBLE_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

    private static final ThreadLocal<CharsetDecoder> STRICT_UTF8_DECODER =
            ThreadLocal.withInitial(() -> StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT));

    private WireBuffer() {}

    public static void checkRemaining(long pos, long needed, long limit, String what) {
        if (needed < 0 || pos < 0 || pos > limit || needed > limit - pos) {
            throw new WireException(
                    WireException.Code.TRUNCATED,
                    what + " requires " + needed + " bytes at offset " + pos + ", limit " + limit);
        }
    }

    public static void checkWritable(long pos, long needed, long limit, String what) {
        if (needed < 0 || pos < 0 || pos > limit || needed > limit - pos) {
            throw new WireException(
                    WireException.Code.MESSAGE_TOO_LARGE,
                    what + " requires " + needed + " bytes at offset " + pos + ", capacity " + limit);
        }
    }

    public static void putU8(MemorySegment seg, long off, int v) {
        seg.set(ValueLayout.JAVA_BYTE, off, (byte) v);
    }

    public static void putU16(MemorySegment seg, long off, int v) {
        seg.set(LE_SHORT_UNALIGNED, off, (short) v);
    }

    public static void putI32(MemorySegment seg, long off, int v) {
        seg.set(LE_INT_UNALIGNED, off, v);
    }

    public static void putI64(MemorySegment seg, long off, long v) {
        seg.set(LE_LONG_UNALIGNED, off, v);
    }

    public static void putBeI64(MemorySegment seg, long off, long v) {
        seg.set(BE_LONG_UNALIGNED, off, v);
    }

    public static void putF64(MemorySegment seg, long off, double v) {
        seg.set(LE_DOUBLE_UNALIGNED, off, v);
    }

    public static void putBytes(MemorySegment seg, long off, byte[] bytes) {
        if (bytes.length > 0) {
            MemorySegment.copy(bytes, 0, seg, ValueLayout.JAVA_BYTE, off, bytes.length);
        }
    }

    public static void putZeroes(MemorySegment seg, long off, long len) {
        if (len <= 0) {
            return;
        }
        if (len <= 8) {
            for (long i = 0; i < len; i++) {
                seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) 0);
            }
            return;
        }
        seg.asSlice(off, len).fill((byte) 0);
    }

    public static int getU8(MemorySegment seg, long off) {
        return Byte.toUnsignedInt(seg.get(ValueLayout.JAVA_BYTE, off));
    }

    public static int getU16(MemorySegment seg, long off) {
        return Short.toUnsignedInt(seg.get(LE_SHORT_UNALIGNED, off));
    }

    public static int getI32(MemorySegment seg, long off) {
        return seg.get(LE_INT_UNALIGNED, off);
    }

    public static long getU32(MemorySegment seg, long off) {
        return Integer.toUnsignedLong(seg.get(LE_INT_UNALIGNED, off));
    }

    public static long getI64(MemorySegment seg, long off) {
        return seg.get(LE_LONG_UNALIGNED, off);
    }

    public static double getF64(MemorySegment seg, long off) {
        return seg.get(LE_DOUBLE_UNALIGNED, off);
    }

    public static byte[] getBytes(MemorySegment seg, long off, int len) {
        byte[] out = new byte[len];
        if (len > 0) {
            MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, off, out, 0, len);
        }
        return out;
    }

    /**
     * Validates that the slice {@code [off, off + len)} contains strictly valid UTF-8.
     */
    public static void validateUtf8(MemorySegment seg, long off, int len) {
        if (len == 0) {
            return;
        }
        ByteBuffer bb = seg.asSlice(off, len).asByteBuffer();
        CharsetDecoder decoder = STRICT_UTF8_DECODER.get();
        decoder.reset();
        try {
            decoder.decode(bb);
        } catch (CharacterCodingException e) {
            throw new WireException(WireException.Code.INVALID_UTF8, "Invalid UTF-8 bytes", e);
        }
    }

    /**
     * Decodes strictly validated UTF-8 from {@code seg[off .. off + len)}.
     */
    public static String decodeUtf8(MemorySegment seg, long off, int len) {
        if (len == 0) {
            return "";
        }
        ByteBuffer bb = seg.asSlice(off, len).asByteBuffer();
        CharsetDecoder decoder = STRICT_UTF8_DECODER.get();
        decoder.reset();
        try {
            CharBuffer cb = decoder.decode(bb);
            return cb.toString();
        } catch (CharacterCodingException e) {
            throw new WireException(WireException.Code.INVALID_UTF8, "Invalid UTF-8 string", e);
        }
    }

    /**
     * Computes exact UTF-8 encoded byte length of a Java String without allocating a byte[].
     */
    public static int utf8Length(String s) {
        int len = s.length();
        long bytes = 0L;
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                bytes += 1L;
            } else if (c < 0x800) {
                bytes += 2L;
            } else if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(s.charAt(i + 1))) {
                bytes += 4L;
                i++;
            } else {
                bytes += 3L;
            }
        }
        if (bytes > Integer.MAX_VALUE) {
            throw new WireException(WireException.Code.MESSAGE_TOO_LARGE, "UTF-8 byte length overflows int: " + bytes);
        }
        return (int) bytes;
    }

    /**
     * Writes UTF-8 bytes of {@code s} directly into {@code seg} at {@code off} when the caller has
     * already verified {@code byteLen == utf8Length(s)} and {@code off + byteLen <= limit}.
     */
    public static void writeUtf8Unchecked(MemorySegment seg, long off, String s, int byteLen) {
        int strLen = s.length();
        if (byteLen == strLen) {
            for (int i = 0; i < strLen; i++) {
                seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) s.charAt(i));
            }
            return;
        }
        long pos = off;
        for (int i = 0; i < strLen; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) c);
            } else if (c < 0x800) {
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xC0 | (c >> 6)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (c & 0x3F)));
            } else if (Character.isHighSurrogate(c) && i + 1 < strLen && Character.isLowSurrogate(s.charAt(i + 1))) {
                int cp = Character.toCodePoint(c, s.charAt(++i));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xF0 | (cp >> 18)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 12) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (cp & 0x3F)));
            } else {
                int cp = Character.isSurrogate(c) ? 0xFFFD : c;
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xE0 | (cp >> 12)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (cp & 0x3F)));
            }
        }
    }

    /**
     * Writes UTF-8 bytes of {@code s} directly into {@code seg} at {@code off} with zero intermediate allocation
     * for ASCII strings (and fast direct UTF-8 encoding for all BMP/surrogate characters).
     *
     * @return number of bytes written
     */
    public static int writeUtf8(MemorySegment seg, long off, long limit, String s) {
        int strLen = s.length();
        long pos = off;
        for (int i = 0; i < strLen; i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                checkWritable(pos, 1, limit, "utf8");
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) c);
            } else if (c < 0x800) {
                checkWritable(pos, 2, limit, "utf8");
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xC0 | (c >> 6)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (c & 0x3F)));
            } else if (Character.isHighSurrogate(c) && i + 1 < strLen && Character.isLowSurrogate(s.charAt(i + 1))) {
                int cp = Character.toCodePoint(c, s.charAt(++i));
                checkWritable(pos, 4, limit, "utf8");
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xF0 | (cp >> 18)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 12) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (cp & 0x3F)));
            } else {
                // Lone surrogate -> replacement char U+FFFD (EF BF BD) matching StandardCharsets.UTF_8
                int cp = Character.isSurrogate(c) ? 0xFFFD : c;
                checkWritable(pos, 3, limit, "utf8");
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0xE0 | (cp >> 12)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | ((cp >> 6) & 0x3F)));
                seg.set(ValueLayout.JAVA_BYTE, pos++, (byte) (0x80 | (cp & 0x3F)));
            }
        }
        return (int) (pos - off);
    }

    /**
     * Mutable cursor for sequential decoding without allocating intermediate result wrappers.
     */
    public static final class Cursor {
        public long pos;
        public final long limit;

        public Cursor(long start, long limit) {
            this.pos = start;
            this.limit = limit;
        }

        public long remaining() {
            return limit - pos;
        }

        public void require(long needed, String what) {
            checkRemaining(pos, needed, limit, what);
        }
    }
}
