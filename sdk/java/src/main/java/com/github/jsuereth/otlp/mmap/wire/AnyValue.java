package com.github.jsuereth.otlp.mmap.wire;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Recursive OTLP-MMAP v2 TLV {@code AnyValue} model supporting all kinds 0..11.
 */
public sealed interface AnyValue {

    record Empty() implements AnyValue {
        public static final Empty INSTANCE = new Empty();
    }

    record Str(String value) implements AnyValue {
        public Str {
            Objects.requireNonNull(value, "value");
        }
    }

    record Bool(boolean value) implements AnyValue {
        public static final Bool TRUE = new Bool(true);
        public static final Bool FALSE = new Bool(false);

        public static Bool of(boolean b) {
            return b ? TRUE : FALSE;
        }
    }

    record Int(long value) implements AnyValue {}

    record DoubleVal(double value) implements AnyValue {}

    record Bytes(byte[] value) implements AnyValue {
        public Bytes {
            Objects.requireNonNull(value, "value");
            value = value.clone();
        }

        @Override
        public byte[] value() {
            return value.clone();
        }

        byte[] rawBytes() {
            return value;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Bytes other && Arrays.equals(this.value, other.value);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(value);
        }

        @Override
        public String toString() {
            return "Bytes[len=" + value.length + "]";
        }
    }

    record ValueRef(long dictOffset) implements AnyValue {}

    record Array(List<AnyValue> values) implements AnyValue {
        public Array {
            values = List.copyOf(values);
        }
    }

    record KvList(List<TlvAttr> attributes) implements AnyValue {
        public KvList {
            attributes = List.copyOf(attributes);
        }
    }

    /**
     * TLV key-value attribute referencing a Dictionary v2 String key offset.
     */
    record TlvAttr(long keyRef, AnyValue value) {
        public TlvAttr {
            Objects.requireNonNull(value, "value");
        }
    }

    static AnyValue ofString(String s) {
        return new Str(s);
    }

    static AnyValue ofBoolean(boolean b) {
        return Bool.of(b);
    }

    static AnyValue ofLong(long v) {
        return new Int(v);
    }

    static AnyValue ofDouble(double d) {
        return new DoubleVal(d);
    }

    static AnyValue ofBytes(byte[] b) {
        return new Bytes(b);
    }
}
