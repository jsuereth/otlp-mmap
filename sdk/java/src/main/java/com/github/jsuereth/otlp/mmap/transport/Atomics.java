package com.github.jsuereth.otlp.mmap.transport;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * Naturally aligned little-endian {@link VarHandle} atomic accessors over {@link MemorySegment}.
 */
public final class Atomics {

    public static final VarHandle INT_LE =
            ValueLayout.JAVA_INT.withOrder(ByteOrder.LITTLE_ENDIAN).varHandle();
    public static final VarHandle LONG_LE =
            ValueLayout.JAVA_LONG.withOrder(ByteOrder.LITTLE_ENDIAN).varHandle();

    private Atomics() {}

    public static int getIntOpaque(MemorySegment seg, long offset) {
        return (int) INT_LE.getOpaque(seg, offset);
    }

    public static void setIntOpaque(MemorySegment seg, long offset, int value) {
        INT_LE.setOpaque(seg, offset, value);
    }

    public static int getIntAcquire(MemorySegment seg, long offset) {
        return (int) INT_LE.getAcquire(seg, offset);
    }

    public static void setIntRelease(MemorySegment seg, long offset, int value) {
        INT_LE.setRelease(seg, offset, value);
    }

    public static void setIntVolatile(MemorySegment seg, long offset, int value) {
        INT_LE.setVolatile(seg, offset, value);
    }

    public static boolean casInt(MemorySegment seg, long offset, int expected, int update) {
        return INT_LE.compareAndSet(seg, offset, expected, update);
    }

    public static int addInt(MemorySegment seg, long offset, int delta) {
        return (int) INT_LE.getAndAdd(seg, offset, delta);
    }

    public static long getLongOpaque(MemorySegment seg, long offset) {
        return (long) LONG_LE.getOpaque(seg, offset);
    }

    public static void setLongOpaque(MemorySegment seg, long offset, long value) {
        LONG_LE.setOpaque(seg, offset, value);
    }

    public static long getLongAcquire(MemorySegment seg, long offset) {
        return (long) LONG_LE.getAcquire(seg, offset);
    }

    public static void setLongRelease(MemorySegment seg, long offset, long value) {
        LONG_LE.setRelease(seg, offset, value);
    }

    public static boolean casLong(MemorySegment seg, long offset, long expected, long update) {
        return LONG_LE.compareAndSet(seg, offset, expected, update);
    }

    public static long caeLong(MemorySegment seg, long offset, long expected, long update) {
        return (long) LONG_LE.compareAndExchange(seg, offset, expected, update);
    }

    public static long addLong(MemorySegment seg, long offset, long delta) {
        return (long) LONG_LE.getAndAdd(seg, offset, delta);
    }

    public static long andLongRelease(MemorySegment seg, long offset, long mask) {
        return (long) LONG_LE.getAndBitwiseAndRelease(seg, offset, mask);
    }
}
