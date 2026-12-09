package com.github.jsuereth.otlp.mmap.otel;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Package-private unit tests for {@link OtelConverters} security invariants (J-09).
 */
class OtelSecurityInternalsTest {

    @Test
    void j09_fromHexRejectsInvalidDigitsAndLengths() {
        assertArrayEquals(new byte[] {0x01, (byte) 0xAB, (byte) 0xEF}, OtelConverters.fromHex("01abEF", 3));

        assertThrows(IllegalArgumentException.class, () -> OtelConverters.fromHex(null, 4));
        assertThrows(IllegalArgumentException.class, () -> OtelConverters.fromHex("0102", 4));
        assertThrows(IllegalArgumentException.class, () -> OtelConverters.fromHex("zzzz", 2));
        assertThrows(IllegalArgumentException.class, () -> OtelConverters.fromHex("010g", 2));
        assertThrows(IllegalArgumentException.class, () -> OtelConverters.fromHex("01-2", 2));
    }

    @Test
    void j09_instantToEpochNanosSaturatesWithoutOverflow() {
        assertEquals(Long.MAX_VALUE, OtelConverters.instantToEpochNanos(Instant.MAX));
        assertEquals(Long.MIN_VALUE, OtelConverters.instantToEpochNanos(Instant.MIN));
        assertEquals(0L, OtelConverters.instantToEpochNanos(Instant.EPOCH));
        assertEquals(1_700_000_000_123_456_789L,
                OtelConverters.instantToEpochNanos(Instant.ofEpochSecond(1_700_000_000L, 123_456_789L)));
        assertEquals(Long.MAX_VALUE,
                OtelConverters.instantToEpochNanos(Instant.ofEpochSecond(9_223_372_037L, 0)));
        assertEquals(Long.MIN_VALUE,
                OtelConverters.instantToEpochNanos(Instant.ofEpochSecond(-9_223_372_038L, 0)));
    }
}
