package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.Atomics;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.OverflowConfig;
import io.opentelemetry.api.logs.Severity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for ADR-010 configurable overflow backpressure and adaptive watermark shedding.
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
            // Collector heartbeat 10 seconds in the past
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
    void watermarkSheddingShedsLowSeverityLogs(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("shed-logs.otlp");
        OverflowConfig ov = OverflowConfig.builder()
                .allLanes(OverflowConfig.OverflowMode.DROP)
                .shedWatermarkPct(50)
                .shedMinLogSeverity(13) // WARN
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("test-svc")
                .config(tinyConfig(ov))
                .build()) {
            MmapFile mf = otel.mmapFile();
            // Fill logs MPSC lane past 50% (> 2048 of 4096 bytes)
            MemorySegment filler = MemorySegment.ofArray(new byte[256]);
            for (int i = 0; i < 10; i++) {
                assertTrue(mf.logsLane().writeEncoded(CODEC_BINARY, filler, 0L, 256));
            }
            assertTrue(mf.logsLane().isAboveShedWatermark());

            var logger = otel.getLogsBridge().get("test-logger");
            logger.logRecordBuilder().setSeverity(Severity.INFO).setBody("drop me").emit();
            assertEquals(1L, mf.shedFrames());
            assertEquals(1L, mf.totalDroppedFrames());

            // ERROR (17 >= 13) must bypass watermark shedding and write cleanly
            logger.logRecordBuilder().setSeverity(Severity.ERROR).setBody("keep me").emit();
            assertEquals(1L, mf.shedFrames());
            assertEquals(1L, mf.totalDroppedFrames());
        }
    }
}
