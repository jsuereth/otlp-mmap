package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.transport.Atomics;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.OverflowConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ADR-010 configurable overflow backpressure.
 */
class OverflowPolicyTest {

    private static MmapConfig tinyConfig(OverflowConfig overflow) {
        return MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(512)
                .tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(4096)
                .columnarMetrics(false)
                .overflowConfig(overflow)
                .build();
    }

    @Test
    void blockModeZeroDropsWithConcurrentDrain(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("block-zero-drops.otlp");
        OverflowConfig ov = OverflowConfig.builder()
                .allLanes(OverflowConfig.OverflowMode.BLOCK)
                .deadCollectorMs(5_000)
                .build();

        try (MmapFile mf = MmapFile.create(file, tinyConfig(ov))) {
            Atomics.setIntRelease(mf.segment(), HDR_COLLECTOR_PID_OFF, 12345);
            Atomics.setLongRelease(mf.segment(), HDR_COLLECTOR_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
            AtomicBoolean stop = new AtomicBoolean(false);
            long mpscOff = mf.layout().tracesLane().mpscOffset();
            Thread consumer = Thread.ofPlatform().daemon().start(() -> {
                while (!stop.get()) {
                    Atomics.setLongRelease(mf.segment(), HDR_COLLECTOR_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
                    long tail = Atomics.getLongAcquire(mf.segment(), mpscOff + MPSC_TAIL_OFF);
                    long head = Atomics.getLongAcquire(mf.segment(), mpscOff + MPSC_HEAD_OFF);
                    if (tail > head) {
                        Atomics.setLongRelease(mf.segment(), mpscOff + MPSC_HEAD_OFF, tail);
                    }
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException ignored) {
                        return;
                    }
                }
            });

            MemorySegment payload = MemorySegment.ofArray(new byte[256]);
            int total = 120; // > 7x the 4096-byte ring
            for (int i = 0; i < total; i++) {
                assertTrue(mf.tracesLane().writeEncoded(CODEC_BINARY, payload, 0L, 256),
                        "frame " + i + " should succeed in BLOCK mode");
            }
            stop.set(true);
            consumer.join(2_000);

            assertEquals(0L, mf.totalDroppedFrames());
            assertTrue(mf.backpressureWaits() > 0L, "expected at least one backpressure wait");
        }
    }

    @Test
    void blockTimeoutFailsOpenWithinDeadline(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("block-timeout.otlp");
        OverflowConfig ov = OverflowConfig.builder()
                .allLanes(OverflowConfig.OverflowMode.BLOCK_TIMEOUT)
                .timeoutMs(25)
                .deadCollectorMs(5_000)
                .build();

        try (MmapFile mf = MmapFile.create(file, tinyConfig(ov))) {
            Atomics.setIntRelease(mf.segment(), HDR_COLLECTOR_PID_OFF, 12345);
            Atomics.setLongRelease(mf.segment(), HDR_COLLECTOR_HEARTBEAT_NS_OFF, MmapConfig.currentEpochNanos());
            MemorySegment payload = MemorySegment.ofArray(new byte[256]);

            long startNs = System.nanoTime();
            boolean sawDrop = false;
            for (int i = 0; i < 64; i++) {
                if (!mf.tracesLane().writeEncoded(CODEC_BINARY, payload, 0L, 256)) {
                    sawDrop = true;
                    break;
                }
            }
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            assertTrue(sawDrop, "expected ring full drop after timeout");
            assertTrue(elapsedMs >= 15L && elapsedMs < 2_000L, "elapsedMs=" + elapsedMs);
            assertTrue(mf.backpressureWaits() >= 1L);
            assertEquals(1L, mf.totalDroppedFrames());
        }
    }

    @Test
    void blockModeFailsOpenWhenCollectorHeartbeatStale(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("stale-collector.otlp");
        OverflowConfig ov = OverflowConfig.builder()
                .allLanes(OverflowConfig.OverflowMode.BLOCK)
                .deadCollectorMs(500)
                .build();

        try (MmapFile mf = MmapFile.create(file, tinyConfig(ov))) {
            // Collector attached, but heartbeat 10 seconds in the past
            Atomics.setIntRelease(mf.segment(), HDR_COLLECTOR_PID_OFF, 12345);
            Atomics.setLongRelease(mf.segment(), HDR_COLLECTOR_HEARTBEAT_NS_OFF,
                    MmapConfig.currentEpochNanos() - 10_000_000_000L);
            MemorySegment payload = MemorySegment.ofArray(new byte[256]);

            long startNs = System.nanoTime();
            boolean sawDrop = false;
            for (int i = 0; i < 64; i++) {
                if (!mf.tracesLane().writeEncoded(CODEC_BINARY, payload, 0L, 256)) {
                    sawDrop = true;
                    break;
                }
            }
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            assertTrue(sawDrop, "expected immediate fail-open drop when collector is stale");
            assertTrue(elapsedMs < 200L, "stale collector must not block, elapsedMs=" + elapsedMs);
            assertEquals(0L, mf.backpressureWaits(), "must not enter backpressure wait when collector is dead");
            assertEquals(1L, mf.totalDroppedFrames());
        }
    }

    @Test
    void overflowModeParseRejectsLegacyShedAndHeaderSlotDefaultsZero(@TempDir Path tempDir) throws Exception {
        assertEquals(OverflowConfig.OverflowMode.DROP,
                OverflowConfig.OverflowMode.parse("drop", OverflowConfig.OverflowMode.BLOCK));
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT,
                OverflowConfig.OverflowMode.parse("block_timeout", OverflowConfig.OverflowMode.DROP));
        assertEquals(OverflowConfig.OverflowMode.BLOCK,
                OverflowConfig.OverflowMode.parse("block", OverflowConfig.OverflowMode.DROP));
        assertEquals(OverflowConfig.OverflowMode.BLOCK,
                OverflowConfig.OverflowMode.parse("shed", OverflowConfig.OverflowMode.BLOCK));

        Path file = tempDir.resolve("reserved-shed-slot.otlp");
        try (MmapFile mf = MmapFile.create(file, tinyConfig(OverflowConfig.dropAll()))) {
            assertEquals(0L, mf.shedFrames());
        }
    }

    @Test
    void overflowProfilesDefaultsAndEnvPrecedence() {
        OverflowConfig prod = OverflowConfig.production();
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT, prod.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT, prod.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, prod.logsMode());
        assertEquals(2L, prod.timeoutMs());
        assertEquals(5_000L, prod.deadCollectorMs());
        assertTrue(prod.usesBlocking());

        OverflowConfig crit = OverflowConfig.critical();
        assertEquals(OverflowConfig.OverflowMode.BLOCK, crit.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.BLOCK, crit.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.BLOCK, crit.logsMode());
        assertEquals(5_000L, crit.deadCollectorMs());

        OverflowConfig dropAll = OverflowConfig.dropAll();
        assertEquals(OverflowConfig.OverflowMode.DROP, dropAll.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, dropAll.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, dropAll.logsMode());
        assertFalse(dropAll.usesBlocking());

        // Empty env -> Production
        OverflowConfig fromEmpty = OverflowConfig.fromEnv(k -> null);
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT, fromEmpty.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT, fromEmpty.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, fromEmpty.logsMode());
        assertEquals(2L, fromEmpty.timeoutMs());
        assertEquals(5_000L, fromEmpty.deadCollectorMs());

        // Profile=critical overridden by logs=drop and timings
        Map<String, String> env1 = Map.of(
                "OTLP_MMAP_OVERFLOW_PROFILE", "critical",
                "OTLP_MMAP_LOGS_OVERFLOW_POLICY", "drop",
                "OTLP_MMAP_OVERFLOW_TIMEOUT_MS", "15",
                "OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS", "0"
        );
        OverflowConfig fromCrit = OverflowConfig.fromEnv(env1::get);
        assertEquals(OverflowConfig.OverflowMode.BLOCK, fromCrit.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.BLOCK, fromCrit.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, fromCrit.logsMode());
        assertEquals(15L, fromCrit.timeoutMs());
        assertEquals(0L, fromCrit.deadCollectorMs());

        // Global POLICY overrides PROFILE; per-lane overrides global POLICY
        Map<String, String> env2 = Map.of(
                "OTLP_MMAP_OVERFLOW_PROFILE", "critical",
                "OTLP_MMAP_OVERFLOW_POLICY", "drop",
                "OTLP_MMAP_METRICS_OVERFLOW_POLICY", "block_timeout"
        );
        OverflowConfig fromPol = OverflowConfig.fromEnv(env2::get);
        assertEquals(OverflowConfig.OverflowMode.BLOCK_TIMEOUT, fromPol.metricsMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, fromPol.tracesMode());
        assertEquals(OverflowConfig.OverflowMode.DROP, fromPol.logsMode());
    }

    @Test
    void unattachedCollectorPidZeroFailsOpenImmediately(@TempDir Path tempDir) throws Exception {
        for (OverflowConfig ov : new OverflowConfig[]{
                OverflowConfig.builder().profile(OverflowConfig.OverflowProfile.PRODUCTION).timeoutMs(500).build(),
                OverflowConfig.critical()
        }) {
            Path file = tempDir.resolve("no-collector-" + ov.tracesMode() + ".otlp");
            try (MmapFile mf = MmapFile.create(file, tinyConfig(ov))) {
                assertEquals(0, Atomics.getIntAcquire(mf.segment(), HDR_COLLECTOR_PID_OFF));
                MemorySegment payload = MemorySegment.ofArray(new byte[256]);
                long startNs = System.nanoTime();
                boolean sawDrop = false;
                for (int i = 0; i < 64; i++) {
                    if (!mf.tracesLane().writeEncoded(CODEC_BINARY, payload, 0L, 256)) {
                        sawDrop = true;
                        break;
                    }
                }
                long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
                assertTrue(sawDrop, "expected immediate fail-open when collector_pid == 0");
                assertTrue(elapsedMs < 100L, "collector_pid == 0 must not block, elapsedMs=" + elapsedMs);
                assertEquals(0L, mf.backpressureWaits());
                assertEquals(1L, mf.totalDroppedFrames());
            }
        }
    }
}
