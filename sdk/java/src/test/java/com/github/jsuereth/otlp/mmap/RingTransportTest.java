package com.github.jsuereth.otlp.mmap;

import com.github.jsuereth.otlp.mmap.transport.Atomics;
import com.github.jsuereth.otlp.mmap.transport.FileHeaderLayout;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.WireBuffer;
import com.github.jsuereth.otlp.mmap.wire.WireException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for FFM single-mapping transport, SPSC/MPSC rings, wraparound, full-shard spill,
 * tombstone recovery, L1-hot batch zeroing, Virtual Thread MPSC routing, security drop bounds,
 * dynamic dictionary growth, wakeup doorbell, and Codec 0x02 MetricsBatcher.
 */
class RingTransportTest {

    @Test
    void lifecycleAndSingleMappingAlignment(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("lifecycle.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(2)
                .metricsSpscCap(8192).metricsMpscCap(8192).metricsMaxFrameSize(1024)
                .tracesSpscCap(8192).tracesMpscCap(8192).tracesMaxFrameSize(1024)
                .logsSpscCap(8192).logsMpscCap(8192).logsMaxFrameSize(1024)
                .initialDictCapacity(4096)
                .columnarMetrics(false)
                .build();

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            assertEquals(STATE_ACTIVE, mf.producerState());
            FileHeaderLayout.FileHeaderData hdr = FileHeaderLayout.readFileHeader(mf.segment());
            assertEquals(PROTOCOL_VERSION, hdr.version());
            assertEquals(LANE_DIR_OFFSET, hdr.laneDirOffset());
            assertEquals(0L, hdr.dictOffset() % CACHE_LINE_SIZE);
            assertEquals(STATE_ACTIVE, hdr.producerState());

            for (int sig = 1; sig <= 3; sig++) {
                var ld = FileHeaderLayout.readLaneDescriptor(mf.segment(), FileHeaderLayout.laneDescriptorOffset(sig));
                assertEquals(sig, ld.signalKind());
                assertEquals(2, ld.numSpscShards());
                assertEquals(0L, ld.spscBaseOffset() % CACHE_LINE_SIZE);
                assertEquals(0L, ld.mpscOffset() % CACHE_LINE_SIZE);
            }
        }
        // Verify CLOSED persisted on disk
        byte[] raw = java.nio.file.Files.readAllBytes(file);
        var persisted = FileHeaderLayout.readFileHeader(MemorySegment.ofArray(raw));
        assertEquals(STATE_CLOSED, persisted.producerState());
    }

    @Test
    void spscWraparoundAndFullShardSpillToMpsc(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("spill.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(1)
                .metricsSpscCap(4096).metricsMpscCap(8192).metricsMaxFrameSize(512)
                .tracesSpscCap(4096).tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsSpscCap(4096).logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(4096)
                .columnarMetrics(false)
                .build();

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            // Write enough 40B frames (250 * 40 = 10,000 B) to overflow 4096B SPSC and spill into 8192B MPSC
            int written = 0;
            for (int i = 0; i < 250; i++) {
                if (mf.writeMeasurement01Fast(288, 1_700_000_000_000_000_000L + i, false, i, 328, null)) {
                    written++;
                }
            }
            assertEquals(250, written, "All 250 frames should fit across SPSC (4 KiB) + MPSC overflow (8 KiB)");
            assertEquals(0L, mf.totalDroppedFrames());

            var desc = mf.layout().metricsLane();
            var spscReader = new SpscShard.Reader(mf.segment(), desc.spscBaseOffset(), desc.spscShardCapacity(), desc.maxFrameSize());
            var mpscReader = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);

            List<Long> spscVals = new ArrayList<>();
            List<Long> mpscVals = new ArrayList<>();
            int spscCount = spscReader.drain((codec, sig, payload) -> {
                assertEquals(CODEC_BINARY, codec);
                assertEquals(SIGNAL_METRICS, sig);
                spscVals.add(Codec01.decodeMeasurementPayload(payload, 0L, payload.byteSize()).longValue());
            }, 64 * 1024L);
            int mpscCount = mpscReader.drain((codec, sig, payload) -> {
                mpscVals.add(Codec01.decodeMeasurementPayload(payload, 0L, payload.byteSize()).longValue());
            }, 64 * 1024L);

            assertTrue(spscCount > 0, "Expected frames in SPSC shard");
            assertTrue(mpscCount > 0, "Expected overflow spill frames in MPSC shard");
            assertEquals(250, spscCount + mpscCount);

            // Now force multiple wraparounds in SPSC shard
            int wrapCount = 0;
            for (int lap = 0; lap < 5; lap++) {
                for (int i = 0; i < 80; i++) {
                    assertTrue(mf.writeMeasurement01Fast(288, 1_700_000_001_000_000_000L + i, false, lap * 1000L + i, 328, null));
                }
                wrapCount += spscReader.drain((c, s, p) -> {}, 64 * 1024L);
                wrapCount += mpscReader.drain((c, s, p) -> {}, 64 * 1024L);
            }
            assertEquals(400, wrapCount);
        }
    }

    @Test
    void mpscPureModeWraparoundZeroingAndTombstoneRecovery(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("mpsc_tombstone.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0) // pure Aeron MPSC mode
                .metricsMpscCap(4096).metricsMaxFrameSize(512)
                .tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(4096)
                .tombstoneTimeoutMs(15)
                .columnarMetrics(false)
                .build();

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            var desc = mf.layout().metricsLane();
            var mpscReader = new MpscShard.Reader(
                    mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 15);
            MemorySegment mpscData = mf.segment().asSlice(desc.mpscOffset() + MPSC_HEADER_SIZE, desc.mpscCapacity());

            // Multiple wraparounds + verify mandatory L1-hot batch zeroing
            int totalDrained = 0;
            for (int round = 0; round < 4; round++) {
                for (int i = 0; i < 70; i++) {
                    assertTrue(mf.writeMeasurement01Fast(288, 1_700_000_000_000_000_000L + i, false, i, 328, null));
                }
                totalDrained += mpscReader.drain((c, s, p) -> {}, 64 * 1024L);
                // Entire buffer must be zeroed after draining all committed frames
                for (long off = 0; off < desc.mpscCapacity(); off += 8) {
                    assertEquals(0L, WireBuffer.getI64(mpscData, off), "MPSC buffer not zeroed at offset " + off);
                }
            }
            assertEquals(280, totalDrained);

            // Simulate a crashed producer thread leaving a negative-length reservation (-40) before a valid frame!
            long headBefore = Atomics.getLongAcquire(mf.segment(), desc.mpscOffset() + MPSC_HEAD_OFF);
            long tailBefore = Atomics.getLongAcquire(mf.segment(), desc.mpscOffset() + MPSC_TAIL_OFF);
            assertEquals(headBefore, tailBefore);

            // Reserve 40 bytes manually and write negative reservation (-40) without committing
            long stallOff = tailBefore & (desc.mpscCapacity() - 1L);
            Atomics.setLongRelease(mf.segment(), desc.mpscOffset() + MPSC_TAIL_OFF, tailBefore + 40L);
            Atomics.setIntRelease(mpscData, stallOff, -40);

            // Now a healthy thread commits a valid frame right after the stalled slot
            assertTrue(mf.writeMeasurement01Fast(288, 1_700_000_009_000_000_000L, false, 777L, 328, null));

            // Immediately draining before timeout should yield 0 (still waiting for in-flight writer)
            List<Long> recovered = new ArrayList<>();
            assertEquals(0, mpscReader.drain((c, s, p) ->
                    recovered.add(Codec01.decodeMeasurementPayload(p, 0L, p.byteSize()).longValue()), 64 * 1024L));

            // Wait past tombstone_timeout_ms (15 ms) and drain again -> skips tombstone, recovers frame 777!
            Thread.sleep(25L);
            int n = mpscReader.drain((c, s, p) ->
                    recovered.add(Codec01.decodeMeasurementPayload(p, 0L, p.byteSize()).longValue()), 64 * 1024L);
            assertEquals(1, n);
            assertEquals(List.of(777L), recovered);
        }
    }

    @Test
    void virtualThreadsRouteToMpscWithoutLeakingSpscShards(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("vthreads.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(4)
                .metricsSpscCap(16384).metricsMpscCap(256 * 1024L).metricsMaxFrameSize(1024)
                .tracesSpscCap(16384).tracesMpscCap(64 * 1024L).tracesMaxFrameSize(1024)
                .logsSpscCap(16384).logsMpscCap(64 * 1024L).logsMaxFrameSize(1024)
                .initialDictCapacity(8192)
                .columnarMetrics(false)
                .build();

        int numVirtualThreads = 64;
        int perThread = 200;
        int expectedTotal = numVirtualThreads * perThread;

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            var desc = mf.layout().metricsLane();
            var mpscReader = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);

            AtomicInteger drained = new AtomicInteger(0);
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread consumer = Thread.ofPlatform().daemon().start(() -> {
                while (!stop.get()) {
                    int n = mpscReader.drain((c, s, p) -> {
                        Codec01.decodeMeasurementPayload(p, 0L, p.byteSize());
                        drained.incrementAndGet();
                    }, 128 * 1024L);
                    if (n == 0) Thread.onSpinWait();
                }
            });

            try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
                CountDownLatch latch = new CountDownLatch(numVirtualThreads);
                for (int t = 0; t < numVirtualThreads; t++) {
                    int tid = t;
                    exec.submit(() -> {
                        try {
                            assertTrue(Thread.currentThread().isVirtual());
                            for (int i = 0; i < perThread; i++) {
                                while (!mf.writeMeasurement01Fast(288, 1_700_000_000_000_000_000L + i, false, tid * 1000L + i, 328, null)) {
                                    Thread.yield();
                                }
                            }
                        } finally {
                            latch.countDown();
                        }
                    });
                }
                latch.await();
            }

            // Virtual threads MUST NOT claim any SPSC shards
            assertEquals(0L, mf.metricsLane().claimedSpscMask(), "Virtual threads must not claim SPSC shards!");

            long deadline = System.nanoTime() + 5_000_000_000L;
            while (drained.get() < expectedTotal && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            stop.set(true);
            consumer.join(2000L);
            drained.addAndGet(mpscReader.drain((c, s, p) -> Codec01.decodeMeasurementPayload(p, 0L, p.byteSize()), 256 * 1024L));
            assertEquals(expectedTotal, drained.get());
        }
    }

    @Test
    void multiThreadedPlatformThreadsStress(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("platform_stress.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(4)
                .metricsSpscCap(32768).metricsMpscCap(128 * 1024L).metricsMaxFrameSize(1024)
                .tracesSpscCap(16384).tracesMpscCap(32768).tracesMaxFrameSize(1024)
                .logsSpscCap(16384).logsMpscCap(32768).logsMaxFrameSize(1024)
                .initialDictCapacity(8192)
                .columnarMetrics(false)
                .build();

        int numThreads = 8; // 4 claim SPSC shards, 4 route to MPSC overflow
        int perThread = 500;
        int expectedTotal = numThreads * perThread;

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            var desc = mf.layout().metricsLane();
            SpscShard.Reader[] spscReaders = new SpscShard.Reader[desc.numSpscShards()];
            long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
            for (int i = 0; i < spscReaders.length; i++) {
                spscReaders[i] = new SpscShard.Reader(mf.segment(), desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
            }
            var mpscReader = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);

            AtomicInteger drained = new AtomicInteger(0);
            AtomicBoolean stop = new AtomicBoolean(false);
            Thread consumer = Thread.ofPlatform().daemon().start(() -> {
                while (!stop.get()) {
                    int n = 0;
                    for (var r : spscReaders) {
                        n += r.drain((c, s, p) -> {
                            Codec01.decodeMeasurementPayload(p, 0L, p.byteSize());
                            drained.incrementAndGet();
                        }, 64 * 1024L);
                    }
                    n += mpscReader.drain((c, s, p) -> {
                        Codec01.decodeMeasurementPayload(p, 0L, p.byteSize());
                        drained.incrementAndGet();
                    }, 64 * 1024L);
                    if (n == 0) Thread.onSpinWait();
                }
            });

            CountDownLatch latch = new CountDownLatch(numThreads);
            for (int t = 0; t < numThreads; t++) {
                int tid = t;
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        for (int i = 0; i < perThread; i++) {
                            while (!mf.writeMeasurement01Fast(288, 1_700_000_000_000_000L + i, false, tid * 10_000L + i, 328, null)) {
                                Thread.yield();
                            }
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
            assertEquals(0x0FL, mf.metricsLane().claimedSpscMask(), "All 4 SPSC shards should be claimed by platform threads");

            long deadline = System.nanoTime() + 5_000_000_000L;
            while (drained.get() < expectedTotal && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            stop.set(true);
            consumer.join(2000L);
            for (var r : spscReaders) {
                drained.addAndGet(r.drain((c, s, p) -> Codec01.decodeMeasurementPayload(p, 0L, p.byteSize()), 64 * 1024L));
            }
            drained.addAndGet(mpscReader.drain((c, s, p) -> Codec01.decodeMeasurementPayload(p, 0L, p.byteSize()), 64 * 1024L));
            assertEquals(expectedTotal, drained.get());
        }
    }

    @Test
    void securityBoundariesDropsAndDictionaryGrowth(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("security.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(256)
                .tracesMpscCap(4096).tracesMaxFrameSize(256)
                .logsMpscCap(4096).logsMaxFrameSize(256)
                .initialDictCapacity(4096)
                .maxDictBytes(12288) // Allows growth from 4 KiB -> 12 KiB, then rejects
                .columnarMetrics(false)
                .build();

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            // 1. Oversized payload > maxFrameSize (256) must drop and increment drop counters
            byte[] oversized = new byte[300];
            assertFalse(mf.metricsLane().writeEncoded(CODEC_BINARY, MemorySegment.ofArray(oversized), 0L, oversized.length));
            assertEquals(1L, mf.metricsLane().laneDroppedFrames());
            assertEquals(1L, mf.totalDroppedFrames());
            assertEquals(300L, mf.totalDroppedBytes());

            // 2. Ring full tail-drop increments counters cleanly without blocking
            int ok = 0;
            int dropped = 0;
            for (int i = 0; i < 200; i++) {
                if (mf.writeMeasurement01Fast(288, 1_700_000_000_000_000L + i, false, i, 328, null)) {
                    ok++;
                } else {
                    dropped++;
                }
            }
            assertTrue(ok > 0 && dropped > 0);
            assertEquals(1L + dropped, mf.metricsLane().laneDroppedFrames());

            // 3. Dictionary grows dynamically past 4 KiB up to 12 KiB, then throws DICTIONARY_FULL
            int firstRef = mf.dictionary().internString("grow-test-0");
            int lastRef = firstRef;
            for (int i = 1; i < 120; i++) {
                lastRef = mf.dictionary().internString("grow-string-" + i + "-" + "a".repeat(50));
            }
            assertTrue(mf.dictionary().capacity() > 4096L, "Dictionary should have grown beyond 4 KiB");
            assertEquals(new DictionaryCodec.StringEntry("grow-test-0"), mf.dictionary().readEntry(firstRef));
            assertTrue(mf.dictionary().readEntry(lastRef) instanceof DictionaryCodec.StringEntry);

            WireException fullEx = assertThrows(WireException.class, () -> {
                for (int i = 120; i < 500; i++) {
                    mf.dictionary().internString("overflow-string-" + i + "-" + "b".repeat(80));
                }
            });
            assertEquals(WireException.Code.DICTIONARY_FULL, fullEx.code());
        }
    }

    @Test
    void wakeupProtocolAndMetricsBatcherAutoFlush(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("batcher_wakeup.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(16384).metricsMaxFrameSize(1024)
                .tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(4096)
                .columnarMetrics(true)
                .metricsFlushIntervalMs(2L)
                .udsDoorbell(true)
                .build();

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            // Simulate sleeping collector in header CL2
            Atomics.setIntRelease(mf.segment(), HDR_WAIT_STATE_OFF, WAIT_STATE_SLEEPING);

            long t1 = 1_700_000_001_000_000_000L;
            int kMethod = mf.dictionary().internString("http.method");
            for (int i = 0; i < 20; i++) {
                mf.recordMeasurement(Codec02.MetricRow.ofLong(
                        288, t1 + i * 1000L, i, 0, null,
                        List.of(new AnyValue.TlvAttr(kMethod, AnyValue.ofString("GET")))));
            }

            // Wait briefly (> 2ms daemon flush interval) without manual flush()
            Thread.sleep(30L);

            // Wakeup should have transitioned wait_state SLEEPING (1) -> RUNNING (0) and incremented wake_epoch
            assertEquals(WAIT_STATE_RUNNING, Atomics.getIntAcquire(mf.segment(), HDR_WAIT_STATE_OFF));
            assertTrue(Atomics.getIntAcquire(mf.segment(), HDR_WAKE_EPOCH_OFF) >= 1);

            // Drain MPSC and verify Codec 0x02 rows
            var desc = mf.layout().metricsLane();
            var reader = new MpscShard.Reader(mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
            List<Codec02.MetricRow> decodedRows = new ArrayList<>();
            int frames = reader.drain((codec, sig, payload) -> {
                assertEquals(CODEC_COLUMNAR_SOA, codec);
                assertEquals(SIGNAL_METRICS, sig);
                decodedRows.addAll(Codec02.decodeMetricsPayload(payload, 0L, payload.byteSize()));
            }, 64 * 1024L);

            assertTrue(frames >= 1);
            assertEquals(20, decodedRows.size());
            assertEquals(19L, decodedRows.get(19).longValue());
        }
    }

    @Test
    void multiThreadedColumnarMetricsBatcher16Threads(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("mt_soa16.otlp");
        MmapConfig cfg = MmapConfig.standard8MiB();
        int numThreads = 16;
        int perThread = 500;
        int expectedTotal = numThreads * perThread;

        try (MmapFile mf = MmapFile.create(file, cfg)) {
            int kMethod = mf.dictionary().internString("http.method");
            int attrSetRef = mf.dictionary().internAttributeSet(
                    List.of(new AnyValue.TlvAttr(kMethod, AnyValue.ofString("GET"))));

            var desc = mf.layout().metricsLane();
            SpscShard.Reader[] spscReaders = new SpscShard.Reader[desc.numSpscShards()];
            long stride = SPSC_HEADER_SIZE + desc.spscShardCapacity();
            for (int i = 0; i < spscReaders.length; i++) {
                spscReaders[i] = new SpscShard.Reader(
                        mf.segment(), desc.spscBaseOffset() + i * stride, desc.spscShardCapacity(), desc.maxFrameSize());
            }
            var mpscReader = new MpscShard.Reader(
                    mf.segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);

            AtomicInteger decodedRows = new AtomicInteger(0);
            AtomicBoolean stop = new AtomicBoolean(false);
            SpscShard.FrameHandler handler = (codec, sig, payload) -> {
                assertEquals(CODEC_COLUMNAR_SOA, codec);
                assertEquals(SIGNAL_METRICS, sig);
                decodedRows.addAndGet(Codec02.decodeMetricsPayload(payload, 0L, payload.byteSize()).size());
            };
            Thread consumer = Thread.ofPlatform().daemon().start(() -> {
                while (!stop.get()) {
                    int n = 0;
                    for (var r : spscReaders) {
                        n += r.drain(handler, 64 * 1024L);
                    }
                    n += mpscReader.drain(handler, 64 * 1024L);
                    if (n == 0) Thread.onSpinWait();
                }
            });

            CountDownLatch latch = new CountDownLatch(numThreads);
            for (int t = 0; t < numThreads; t++) {
                int tid = t;
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        long t0 = 1_700_000_000_000_000_000L;
                        for (int i = 0; i < perThread; i++) {
                            assertTrue(mf.recordMeasurementFast(288, t0 + i * 100L, false, tid * 10_000L + i, false, attrSetRef));
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
            mf.flush();

            long deadline = System.nanoTime() + 5_000_000_000L;
            while (decodedRows.get() < expectedTotal && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            stop.set(true);
            consumer.join(2000L);
            for (var r : spscReaders) {
                r.drain(handler, 128 * 1024L);
            }
            mpscReader.drain(handler, 128 * 1024L);

            assertEquals(0L, mf.totalDroppedFrames());
            assertEquals(expectedTotal, decodedRows.get());
        }
    }
}
