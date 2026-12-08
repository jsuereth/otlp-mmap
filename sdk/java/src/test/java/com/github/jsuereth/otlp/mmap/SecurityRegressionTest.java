package com.github.jsuereth.otlp.mmap;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.KeyValue;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.metrics.DoubleCounter;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableLongGauge;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import com.github.jsuereth.otlp.mmap.otel.MmapLoggerProvider;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.Atomics;
import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.FileHeaderLayout;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.MpscShard;
import com.github.jsuereth.otlp.mmap.transport.SpscShard;
import com.github.jsuereth.otlp.mmap.transport.WakeupNotifier;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.TlvCodec;
import com.github.jsuereth.otlp.mmap.wire.WireException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Security regression test suite covering all 9 Java SDK Threat Model findings (J-01 through J-09).
 */
class SecurityRegressionTest {

    // ---- J-01 [CRITICAL]: Concurrent Arena.close() / Native FD race / Grown Arena cleanup ----

    @Test
    void j01_concurrentWriteAndCloseStressNoUseAfterClose(@TempDir Path tempDir) throws Exception {
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        for (int round = 0; round < 4; round++) {
            Path file = tempDir.resolve("race_" + round + ".otlp");
            MmapConfig cfg = MmapConfig.builder()
                    .numSpscShards(4)
                    .metricsSpscCap(16384).metricsMpscCap(32768).metricsMaxFrameSize(1024)
                    .tracesSpscCap(16384).tracesMpscCap(32768).tracesMaxFrameSize(1024)
                    .logsSpscCap(16384).logsMpscCap(32768).logsMaxFrameSize(1024)
                    .initialDictCapacity(8192)
                    .maxDictBytes(64 * 1024L)
                    .columnarMetrics(round % 2 == 0)
                    .udsDoorbell(true)
                    .heartbeatIntervalMs(100L)
                    .build();

            MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                    .serviceName("j01-stress")
                    .config(cfg)
                    .asyncMetricIntervalMs(50L)
                    .build();

            Tracer tracer = otel.getTracer("j01.tracer");
            Meter meter = otel.getMeter("j01.meter");
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("j01.logger");
            LongCounter counter = meter.counterBuilder("j01.req").build();
            ObservableLongGauge asyncGauge = meter.gaugeBuilder("j01.async").ofLongs()
                    .buildWithCallback(m -> m.record(1L, Attributes.of(AttributeKey.stringKey("k"), "v")));

            AtomicBoolean stop = new AtomicBoolean(false);
            int platformWorkers = 4;
            int virtualWorkers = 8;
            CountDownLatch started = new CountDownLatch(platformWorkers + virtualWorkers);
            CountDownLatch done = new CountDownLatch(platformWorkers + virtualWorkers);

            Runnable workload = () -> {
                started.countDown();
                try {
                    int i = 0;
                    while (!stop.get()) {
                        Span s = tracer.spanBuilder("op-" + (i & 31))
                                .setAttribute("k", "v-" + (i & 15))
                                .startSpan();
                        s.setAttribute("extra", i);
                        s.addEvent("ev");
                        s.setStatus(StatusCode.OK);
                        s.end();

                        counter.add(1L, Attributes.of(AttributeKey.stringKey("m"), "x"));

                        logger.logRecordBuilder()
                                .setSeverity(Severity.INFO)
                                .setBody("msg-" + (i & 7))
                                .setAttribute("lk", "lv")
                                .emit();

                        otel.mmapFile().wakeup().notifyIfSleeping();
                        i++;
                        // Briefly park virtual threads periodically so ForkJoinPool carriers drain
                        // externally-unparked virtual threads even on 1-2 vCPU CI runners
                        // (Thread.yield() alone re-pushes onto the carrier's local LIFO queue).
                        if ((i & 7) == 0 && Thread.currentThread().isVirtual()) {
                            LockSupport.parkNanos(100_000L);
                        }
                    }
                } catch (Throwable t) {
                    errors.add(t);
                } finally {
                    done.countDown();
                }
            };

            for (int t = 0; t < platformWorkers; t++) {
                Thread.ofPlatform().daemon().start(workload);
            }
            try (var vtExec = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int t = 0; t < virtualWorkers; t++) {
                    vtExec.submit(workload);
                }
                assertTrue(started.await(10, TimeUnit.SECONDS), "Timed out waiting for workers to start");
                Thread.sleep(25L);
                // Close concurrently while platform threads, virtual threads, heartbeat, batcher, and async metrics run!
                otel.close();
                // Double-close must also be idempotent
                otel.close();
                Thread.sleep(15L);
                stop.set(true);
                assertTrue(done.await(10, TimeUnit.SECONDS), "Timed out waiting for workers to stop");
            }
            asyncGauge.close();
            assertEquals(STATE_CLOSED, otel.mmapFile().producerState());
            assertTrue(otel.mmapFile().isClosed());
        }

        assertTrue(errors.isEmpty(), "Expected zero exceptions during concurrent write+close, got: " + errors);
    }

    @Test
    void j01_grownDictionaryArenasClosedDeterministically(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("grown_dict.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(512)
                .tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(4096)
                .maxDictBytes(32768)
                .columnarMetrics(false)
                .build();

        MmapFile mf = MmapFile.create(file, cfg);
        int ref = 0;
        for (int i = 0; i < 120; i++) {
            ref = mf.dictionary().internString("grow-arena-" + i + "-" + "x".repeat(60));
        }
        assertTrue(mf.dictionary().grownArenaCount() >= 1, "Expected at least one tracked grown Arena");
        assertTrue(mf.dictionary().readEntry(ref) instanceof DictionaryCodec.StringEntry);

        mf.close();
        assertEquals(0, mf.dictionary().grownArenaCount(), "All grown arenas must be closed on MmapFile.close()");

        // Post-close access must throw WireException (or return safe sentinel), NEVER IllegalStateException
        int finalRef = ref;
        WireException ex = assertThrows(WireException.class, () -> mf.dictionary().readEntry(finalRef));
        assertEquals(WireException.Code.INVALID_DICTIONARY_REF, ex.code());
        assertEquals(0L, mf.dictionary().endOffset());
        assertEquals(STATE_CLOSED, mf.producerState());
    }

    @Test
    void j01_wakeupNotifierConcurrentNotifyAndIdempotentClose(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("wakeup_race.otlp");
        try (Arena arena = Arena.ofShared()) {
            MemorySegment seg = arena.allocate(256, 64);
            WakeupNotifier wn = new WakeupNotifier(seg, file, true, true);
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(6);

            for (int i = 0; i < 4; i++) {
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        start.await();
                        for (int j = 0; j < 200; j++) {
                            Atomics.setIntRelease(seg, HDR_WAIT_STATE_OFF, WAIT_STATE_SLEEPING);
                            wn.notifyIfSleeping();
                            wn.forceNotify();
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    } finally {
                        done.countDown();
                    }
                });
            }
            for (int i = 0; i < 2; i++) {
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        start.await();
                        Thread.sleep(2L);
                        wn.close();
                        wn.close();
                    } catch (Throwable t) {
                        errors.add(t);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            done.await();
            assertTrue(errors.isEmpty(), "Unexpected error during concurrent WakeupNotifier close: " + errors);
        }
    }

    // ---- J-02 [HIGH]: No-throw OTel API boundary guards, zero pre-drop dict spill, null bucket advice ----

    @Test
    void j02_dictionaryFullNeverThrowsIntoHostApp(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("dict_full.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(256)
                .tracesMpscCap(4096).tracesMaxFrameSize(256)
                .logsMpscCap(4096).logsMaxFrameSize(256)
                .initialDictCapacity(1024)
                .maxDictBytes(1024) // Tiny dictionary: fills almost immediately
                .columnarMetrics(false)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("svc").config(cfg).build()) {
            Tracer tracer = otel.getTracer("t1");
            Meter meter = otel.getMeter("m1");
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("l1");
            LongCounter counter = meter.counterBuilder("c1").build();

            // Exhaust the 1024 B dictionary completely via high-cardinality keys
            assertDoesNotThrow(() -> {
                for (int i = 0; i < 100; i++) {
                    Tracer t = otel.getTracer("scope-" + i + "-" + "a".repeat(40));
                    Span s = t.spanBuilder("op")
                            .setAttribute("k-" + i + "-" + "b".repeat(40), "v")
                            .startSpan();
                    s.setAttribute("post-" + i, "v");
                    s.addEvent("ev", Attributes.of(AttributeKey.stringKey("ek-" + i), "ev"));
                    s.end();

                    Meter m = otel.getMeter("mscope-" + i + "-" + "c".repeat(40));
                    LongCounter c = m.counterBuilder("mc-" + i).build();
                    c.add(1L, Attributes.of(AttributeKey.stringKey("mk-" + i), "mv"));
                    counter.add(1L, Attributes.of(AttributeKey.stringKey("mk2-" + i), "mv"));

                    MmapLoggerProvider.MmapLogger l = otel.getLogsBridge().get("lscope-" + i + "-" + "d".repeat(40));
                    l.logRecordBuilder()
                            .setEventName("le-" + i)
                            .setBody("hello")
                            .setAttribute("lk-" + i, "lv")
                            .emit();
                    logger.logRecordBuilder()
                            .setEventName("le2-" + i)
                            .setBody("hello")
                            .setAttribute("lk2-" + i, "lv")
                            .emit();
                }
            });
            assertTrue(otel.mmapFile().totalDroppedFrames() > 0L, "Drops must be recorded when dictionary is full");
        }
    }

    @Test
    void j02_oversizedPayloadsNeverThrowAndZeroPreDropDictSpilling(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("no_dict_spill.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(4096).metricsMaxFrameSize(256)
                .tracesMpscCap(4096).tracesMaxFrameSize(256)
                .logsMpscCap(4096).logsMaxFrameSize(256)
                .initialDictCapacity(8192)
                .columnarMetrics(false)
                .attrSetDict(false)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("spill-guard").config(cfg).build()) {
            Tracer tracer = otel.getTracer("t");
            Meter meter = otel.getMeter("m");
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("l");
            LongCounter counter = meter.counterBuilder("c").build();

            String huge = "X".repeat(500);
            Span span = tracer.spanBuilder("ok-span").startSpan();
            long dictEndBefore = otel.mmapFile().dictionary().endOffset();

            // 1. Oversized span attribute -> drop without interning key
            assertDoesNotThrow(() -> span.setAttribute("spill.span.attr", huge));
            // 2. Oversized span event name with attributes -> drop without interning attribute key
            assertDoesNotThrow(() -> span.addEvent(huge, Attributes.of(AttributeKey.stringKey("spill.event.attr"), "v")));
            // 3. Oversized status message & span name update -> drop without throwing
            assertDoesNotThrow(() -> span.setStatus(StatusCode.ERROR, huge));
            assertDoesNotThrow(() -> span.updateName(huge));
            // 4. Oversized StartSpan name with builder attributes -> drop without interning builder attribute key
            assertDoesNotThrow(() -> {
                Span droppedSpan = tracer.spanBuilder(huge)
                        .setAttribute("spill.builder.attr", "v")
                        .startSpan();
                droppedSpan.end();
            });
            // 5. Oversized LogEvent body with eventName & attributes -> drop without interning eventName or attr keys
            assertDoesNotThrow(() -> logger.logRecordBuilder()
                    .setEventName("spill.log.event")
                    .setBody(huge)
                    .setAttribute("spill.log.attr", "v")
                    .emit());
            // 6. Oversized structured KV body log -> drop without interning KV keys
            assertDoesNotThrow(() -> logger.logRecordBuilder()
                    .setBody(Value.of(KeyValue.of("spill.log.bodykv", Value.of(huge))))
                    .emit());
            // 7. Oversized Codec 0x01 metric measurement -> drop without interning attr key
            assertDoesNotThrow(() -> counter.add(1L, Attributes.of(AttributeKey.stringKey("spill.metric.attr"), huge)));

            long dictEndAfter = otel.mmapFile().dictionary().endOffset();
            assertEquals(dictEndBefore, dictEndAfter,
                    "Oversized dropped frames must NOT spill any keys/eventNames into Dictionary v2!");
            var cache = otel.mmapFile().dictionary().stringCacheView();
            assertFalse(cache.containsKey("spill.span.attr"));
            assertFalse(cache.containsKey("spill.event.attr"));
            assertFalse(cache.containsKey("spill.builder.attr"));
            assertFalse(cache.containsKey("spill.log.event"));
            assertFalse(cache.containsKey("spill.log.attr"));
            assertFalse(cache.containsKey("spill.log.bodykv"));
            assertFalse(cache.containsKey("spill.metric.attr"));
            assertTrue(otel.mmapFile().totalDroppedFrames() >= 7L);

            span.end();
        }
    }

    @Test
    void j02_explicitBucketBoundariesAdviceFiltersNullsAndNonFinite(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("bucket_advice.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("advice").build()) {
            Meter meter = otel.getMeter("m");
            DoubleHistogram dh = assertDoesNotThrow(() -> meter.histogramBuilder("h.double")
                    .setExplicitBucketBoundariesAdvice(Arrays.asList(1.0, null, Double.NaN, Double.POSITIVE_INFINITY, 10.0))
                    .build());
            LongHistogram lh = assertDoesNotThrow(() -> meter.histogramBuilder("h.long")
                    .ofLongs()
                    .setExplicitBucketBoundariesAdvice(Arrays.asList(1L, null, 10L))
                    .build());
            assertDoesNotThrow(() -> {
                dh.record(5.0);
                lh.record(5L);
            });
        }
    }

    // ---- J-03 [HIGH]: Symlink refusal, atomic create, 0660 file / 0750 dir permissions ----

    @Test
    void j03_symlinkRefusedAndAtomicRestrictedPermissions(@TempDir Path tempDir) throws Exception {
        // 1. Symlink refusal: victim file must NOT be truncated or modified
        Path victim = tempDir.resolve("victim.txt");
        Files.writeString(victim, "DO_NOT_TRUNCATE");
        Path symlink = tempDir.resolve("planted.otlp");
        Files.createSymbolicLink(symlink, victim);

        MmapConfig cfg = MmapConfig.minimalPureMpsc();
        assertThrows(IOException.class, () -> MmapFile.create(symlink, cfg));
        assertEquals("DO_NOT_TRUNCATE", Files.readString(victim));

        // 2. Missing parent dir gets 0750; file gets 0660 (zero world permissions)
        Path nestedDir = tempDir.resolve("restricted_dir");
        Path target = nestedDir.resolve("telemetry.otlp");
        try (MmapFile mf = MmapFile.create(target, cfg)) {
            assertEquals(STATE_ACTIVE, mf.producerState());
            try {
                Set<PosixFilePermission> filePerms = Files.getPosixFilePermissions(target);
                assertFalse(filePerms.contains(PosixFilePermission.OTHERS_READ), "File must not be world-readable");
                assertFalse(filePerms.contains(PosixFilePermission.OTHERS_WRITE), "File must not be world-writable");
                assertFalse(filePerms.contains(PosixFilePermission.OTHERS_EXECUTE), "File must not be world-executable");
                assertTrue(filePerms.contains(PosixFilePermission.OWNER_READ));
                assertTrue(filePerms.contains(PosixFilePermission.OWNER_WRITE));

                Set<PosixFilePermission> dirPerms = Files.getPosixFilePermissions(nestedDir);
                assertFalse(dirPerms.contains(PosixFilePermission.OTHERS_READ), "Dir must not be world-readable");
                assertFalse(dirPerms.contains(PosixFilePermission.OTHERS_WRITE), "Dir must not be world-writable");
                assertFalse(dirPerms.contains(PosixFilePermission.OTHERS_EXECUTE), "Dir must not be world-executable");
            } catch (UnsupportedOperationException ignoredNonPosix) {
                // Non-POSIX filesystem fallback
            }
            // No leftover .tmp files in parent directory
            try (var listing = Files.list(nestedDir)) {
                List<Path> files = listing.toList();
                assertEquals(1, files.size(), "No leftover temp files should remain after atomic rename");
            }
        }
    }

    // ---- J-04 [HIGH]: Bounded caches & ThreadLocal cleanup on close ----

    @Test
    void j04_cachesBoundedAndThreadLocalsReleasedOnClose(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("bounded_caches.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(2)
                .metricsSpscCap(8192).metricsMpscCap(8192).metricsMaxFrameSize(512)
                .tracesSpscCap(8192).tracesMpscCap(8192).tracesMaxFrameSize(512)
                .logsSpscCap(8192).logsMpscCap(8192).logsMaxFrameSize(512)
                .initialDictCapacity(64 * 1024L)
                .maxDictBytes(4L * 1024L * 1024L)
                .build();

        MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("bounds").config(cfg).build();
        MmapFile mf = otel.mmapFile();

        // 1. Dictionary stringCache & reverseStringCache capped at MAX_STRING_CACHE_SIZE (16,384)
        int limit = DictionaryStore.MAX_STRING_CACHE_SIZE + 500;
        for (int i = 0; i < limit; i++) {
            mf.dictionary().internString("s" + i);
        }
        assertTrue(mf.dictionary().stringCacheView().size() <= DictionaryStore.MAX_STRING_CACHE_SIZE,
                "stringCache exceeded cap: " + mf.dictionary().stringCacheView().size());
        assertTrue(mf.dictionary().reverseStringCacheSize() <= DictionaryStore.MAX_STRING_CACHE_SIZE,
                "reverseStringCache exceeded cap: " + mf.dictionary().reverseStringCacheSize());

        // 2. Provider scope maps capped at 4,096
        for (int i = 0; i < 4_200; i++) {
            otel.getTracer("tracer.scope." + i);
            otel.getMeter("meter.scope." + i);
            otel.getLogsBridge().get("logger.scope." + i);
        }
        assertTrue(otel.getTracerProvider().cachedScopeCount() <= 4_096);
        assertTrue(otel.getMeterProvider().cachedScopeCount() <= 4_096);
        assertTrue(otel.getLogsBridge().cachedScopeCount() <= 4_096);

        // 3. ThreadLocal platform state tracked while open and cleared on close()
        otel.getTracer("tracer.scope.0").spanBuilder("x").startSpan().end();
        assertTrue(mf.tracesLane().activePlatformStateCount() >= 1);

        otel.close();
        assertEquals(0, mf.tracesLane().activePlatformStateCount());
        assertEquals(0, mf.metricsLane().activePlatformStateCount());
        assertEquals(0, mf.logsLane().activePlatformStateCount());
        assertEquals(0, otel.getTracerProvider().cachedScopeCount());
        assertEquals(0, otel.getMeterProvider().cachedScopeCount());
        assertEquals(0, otel.getLogsBridge().cachedScopeCount());
        assertEquals(0, mf.dictionary().stringCacheView().size());
    }

    // ---- J-05 [HIGH]: Integer overflows, u16 count validation, TlvCodec.encodedPayloadSize depth cap ----

    @Test
    void j05_shardNegativeAndOverflowPayloadLenRejected() {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment seg = arena.allocate(SPSC_HEADER_SIZE + 4096 + MPSC_HEADER_SIZE + 4096, 64);
            SpscShard spsc = new SpscShard(seg, 0L, 4096L, 256);
            long mpscOff = SPSC_HEADER_SIZE + 4096;
            MpscShard.initHeader(seg, mpscOff, 4096L, 256, 50);
            MpscShard mpsc = new MpscShard(seg, mpscOff, 4096L, 256, 50);

            MemorySegment src = MemorySegment.ofArray(new byte[16]);
            int[] badLens = {-1, -8, Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE - 4, 249, 256};
            for (int len : badLens) {
                assertEquals(SpscShard.WriteResult.MESSAGE_TOO_LARGE,
                        spsc.tryWrite(CODEC_BINARY, SIGNAL_METRICS, src, 0L, len, null),
                        "SPSC must reject payloadLen=" + len);
                assertEquals(SpscShard.WriteResult.MESSAGE_TOO_LARGE,
                        mpsc.tryWrite(CODEC_BINARY, SIGNAL_METRICS, src, 0L, len, null, null),
                        "MPSC must reject payloadLen=" + len);
            }
            assertEquals(0L, Atomics.getLongAcquire(seg, SPSC_TAIL_OFF));
            assertEquals(0L, Atomics.getLongAcquire(seg, mpscOff + MPSC_TAIL_OFF));
        }
    }

    @Test
    void j05_fileLayoutOverflowThrowsInvalidConfig() {
        MmapConfig huge = MmapConfig.builder()
                .numSpscShards(63)
                .metricsSpscCap(1L << 60)
                .metricsMpscCap(1L << 60)
                .tracesSpscCap(1L << 60)
                .tracesMpscCap(1L << 60)
                .logsSpscCap(1L << 60)
                .logsMpscCap(1L << 60)
                .metricsMaxFrameSize(8192)
                .tracesMaxFrameSize(4096)
                .logsMaxFrameSize(4096)
                .initialDictCapacity(4096)
                .maxDictBytes(64 * 1024L)
                .build();
        WireException ex = assertThrows(WireException.class, () -> FileHeaderLayout.computeLayout(huge));
        assertEquals(WireException.Code.INVALID_CONFIG, ex.code());
    }

    @Test
    void j05_u16CountsValidatedBeforePutU16() {
        MemorySegment buf = MemorySegment.ofArray(new byte[1024]);
        List<AnyValue.TlvAttr> tooManyAttrs = new ArrayList<>(65_536);
        AnyValue.TlvAttr oneAttr = new AnyValue.TlvAttr(64L, AnyValue.Empty.INSTANCE);
        for (int i = 0; i < 65_536; i++) {
            tooManyAttrs.add(oneAttr);
        }

        // DictionaryCodec AttributeSet > 65535
        DictionaryCodec.AttributeSetEntry bigAttrSet = new DictionaryCodec.AttributeSetEntry(tooManyAttrs);
        WireException e1 = assertThrows(WireException.class, () -> DictionaryCodec.estimatePayloadSize(bigAttrSet));
        assertEquals(WireException.Code.MESSAGE_TOO_LARGE, e1.code());
        WireException e2 = assertThrows(WireException.class,
                () -> DictionaryCodec.encodePayload(buf, 0L, buf.byteSize(), bigAttrSet));
        assertEquals(WireException.Code.MESSAGE_TOO_LARGE, e2.code());

        // DictionaryCodec ExplicitHistogram boundaries > 65535
        DictionaryCodec.MetricRefEntry bigHist = new DictionaryCodec.MetricRefEntry(
                64, 64, 0, 0, 0L, TEMPORALITY_CUMULATIVE, 0,
                new DictionaryCodec.ExplicitHistogramConfig(new double[65_536]), new int[0], List.of());
        WireException e3 = assertThrows(WireException.class, () -> DictionaryCodec.estimatePayloadSize(bigHist));
        assertEquals(WireException.Code.MESSAGE_TOO_LARGE, e3.code());

        // Codec01 UpdateAttributes > 65535
        byte[] tid = new byte[16];
        byte[] sid = new byte[8];
        Codec01.UpdateAttributes bigUpdate = new Codec01.UpdateAttributes(64, tid, sid, 0, tooManyAttrs);
        WireException e4 = assertThrows(WireException.class,
                () -> Codec01.encodeSpanEventPayload(buf, 0L, buf.byteSize(), bigUpdate));
        assertEquals(WireException.Code.MESSAGE_TOO_LARGE, e4.code());

        // Codec01 LogEvent > 65535
        Codec01.LogEvent bigLog = new Codec01.LogEvent(64, 1L, 9, 1L, true, 0, 0, null, null, null, tooManyAttrs);
        WireException e5 = assertThrows(WireException.class,
                () -> Codec01.encodeLogEventPayload(buf, 0L, buf.byteSize(), bigLog));
        assertEquals(WireException.Code.MESSAGE_TOO_LARGE, e5.code());
    }

    @Test
    void j05_tlvEncodedSizeEnforcesDepth64Cap() {
        AnyValue nested = AnyValue.ofLong(1L);
        for (int i = 0; i < MAX_TLV_DEPTH; i++) {
            nested = new AnyValue.Array(List.of(nested));
        }
        // Depth 64 succeeds
        assertTrue(TlvCodec.encodedSize(nested) > 0);

        // Depth 65 must throw MAX_DEPTH_EXCEEDED (never StackOverflowError)
        AnyValue depth65 = new AnyValue.Array(List.of(nested));
        WireException ex = assertThrows(WireException.class, () -> TlvCodec.encodedSize(depth65));
        assertEquals(WireException.Code.MAX_DEPTH_EXCEEDED, ex.code());
    }

    // ---- J-06 [MEDIUM]: Bounded DictionaryStore.acquireSharedWriteLock() timeout ----

    @Test
    void j06_staleDictionaryWriteLockTimesOutInsteadOfHanging(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("stale_lock.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("j06")
                .config(MmapConfig.minimalPureMpsc())
                .build()) {
            Tracer tracer = otel.getTracer("t");
            Span span = tracer.spanBuilder("op").startSpan();

            // Simulate a crashed peer process holding dict.write_lock = 1
            Atomics.setIntRelease(otel.mmapFile().dictionary().segment(), DICT_WRITE_LOCK_OFF, 1);

            long t0 = System.nanoTime();
            WireException ex = assertThrows(WireException.class,
                    () -> otel.mmapFile().dictionary().internString("new-key-under-stale-lock"));
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            assertEquals(WireException.Code.DICTIONARY_FULL, ex.code());
            assertTrue(elapsedMs < 1_000L, "Expected bounded timeout (<1s), took " + elapsedMs + " ms");

            // Via OTel API, stale write_lock converts cleanly into drop without throwing or hanging!
            assertDoesNotThrow(() -> span.setAttribute("another-new-key", "v"));
            assertTrue(otel.mmapFile().totalDroppedFrames() >= 1L);

            // Release lock before close
            Atomics.setIntRelease(otel.mmapFile().dictionary().segment(), DICT_WRITE_LOCK_OFF, 0);
            span.end();
        }
    }

    // ---- J-07 [MEDIUM]: Native FFM UDS socket SOCK_CLOEXEC, FD hygiene & futex ----

    @Test
    void j07_wakeupNotifierSocketCloexecAndNoFdLeak(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("j07_uds.otlp");
        try (Arena arena = Arena.ofShared()) {
            MemorySegment seg = arena.allocate(256, 64);
            Set<String> fdsBefore = snapshotOpenFds();
            Set<String> newSocketFds = new java.util.HashSet<>();
            try (WakeupNotifier wn = new WakeupNotifier(seg, file, true, true)) {
                Atomics.setIntRelease(seg, HDR_WAIT_STATE_OFF, WAIT_STATE_SLEEPING);
                assertDoesNotThrow(wn::notifyIfSleeping);
                assertDoesNotThrow(wn::forceNotify);

                // Verify every newly opened socket FD has O_CLOEXEC (02000000 octal = 0x80000)
                Set<String> fdsDuring = snapshotOpenFds();
                for (String fd : fdsDuring) {
                    if (!fdsBefore.contains(fd)) {
                        Path fdPath = Path.of("/proc/self/fd", fd);
                        try {
                            String target = Files.readSymbolicLink(fdPath).toString();
                            if (target.startsWith("socket:[")) {
                                newSocketFds.add(fd);
                                Path info = Path.of("/proc/self/fdinfo", fd);
                                String content = Files.readString(info);
                                for (String line : content.split("\n")) {
                                    if (line.startsWith("flags:")) {
                                        long flags = Long.parseLong(line.substring("flags:".length()).trim(), 8);
                                        assertTrue((flags & 0x80000L) != 0L,
                                                "Newly opened UDS socket FD " + fd + " missing O_CLOEXEC (flags=0"
                                                        + Long.toOctalString(flags) + ")");
                                    }
                                }
                            }
                        } catch (IOException | NumberFormatException ignored) {}
                    }
                }
            }
            // Verify every newly opened UDS socket FD was closed when WakeupNotifier.close() ran
            Set<String> fdsAfter = snapshotOpenFds();
            for (String sockFd : newSocketFds) {
                assertFalse(fdsAfter.contains(sockFd), "UDS socket FD " + sockFd + " leaked past WakeupNotifier.close()");
            }
        }
    }

    private static Set<String> snapshotOpenFds() {
        Path fdDir = Path.of("/proc/self/fd");
        if (!Files.isDirectory(fdDir)) {
            return Set.of();
        }
        try (var stream = Files.list(fdDir)) {
            Set<String> out = new java.util.HashSet<>();
            for (Path p : stream.toList()) {
                out.add(p.getFileName().toString());
            }
            return out;
        } catch (IOException e) {
            return Set.of();
        }
    }

    // ---- J-08 [MEDIUM]: Metrics NaN/negative, setStatus atomicity, unsigned ring wraparound ----

    @Test
    void j08_monotonicCountersAndHistogramsRejectNegativeAndNaN(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("metrics_validation.otlp");
        MmapConfig cfg = MmapConfig.builder()
                .numSpscShards(0)
                .metricsMpscCap(16384).metricsMaxFrameSize(1024)
                .tracesMpscCap(4096).tracesMaxFrameSize(512)
                .logsMpscCap(4096).logsMaxFrameSize(512)
                .initialDictCapacity(8192)
                .columnarMetrics(false)
                .build();

        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file).serviceName("j08").config(cfg).build()) {
            Meter meter = otel.getMeter("m");
            LongCounter lc = meter.counterBuilder("c.long").build();
            DoubleCounter dc = meter.counterBuilder("c.double").ofDoubles().build();
            LongHistogram lh = meter.histogramBuilder("h.long").ofLongs().build();
            DoubleHistogram dh = meter.histogramBuilder("h.double").build();
            LongUpDownCounter udc = meter.upDownCounterBuilder("udc.long").build();

            // Invalid values on monotonic instruments MUST be ignored
            lc.add(-5L);
            dc.add(-1.5d);
            dc.add(Double.NaN);
            lh.record(-10L);
            dh.record(-0.1d);
            dh.record(Double.NaN);

            // Valid values (including 0 and negative on UpDownCounter) MUST be recorded
            lc.add(0L);
            lc.add(7L);
            dc.add(2.5d);
            lh.record(100L);
            dh.record(3.25d);
            udc.add(-42L);

            var desc = otel.mmapFile().layout().metricsLane();
            var reader = new MpscShard.Reader(
                    otel.mmapFile().segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
            List<Codec01.Measurement> rows = new ArrayList<>();
            reader.drain((c, s, p) -> rows.add(Codec01.decodeMeasurementPayload(p, 0L, p.byteSize())), 64 * 1024L);

            assertEquals(6, rows.size(), "Expected only 6 valid measurements (all negative/NaN monotonic rejected)");
            assertEquals(0L, rows.get(0).longValue());
            assertEquals(7L, rows.get(1).longValue());
            assertEquals(2.5d, rows.get(2).doubleValue());
            assertEquals(100L, rows.get(3).longValue());
            assertEquals(3.25d, rows.get(4).doubleValue());
            assertEquals(-42L, rows.get(5).longValue());
        }
    }

    @Test
    void j08_spanSetStatusOkIsAtomicAndCannotBeOverwrittenByError(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("status_race.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("j08-status")
                .config(MmapConfig.minimalPureMpsc())
                .build()) {
            Tracer tracer = otel.getTracer("t");
            for (int iter = 0; iter < 50; iter++) {
                final String errMsg = "err-msg-" + iter;
                Span span = tracer.spanBuilder("s-" + iter).startSpan();
                CountDownLatch go = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(2);
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        go.await();
                        span.setStatus(StatusCode.OK);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                Thread.ofPlatform().daemon().start(() -> {
                    try {
                        go.await();
                        span.setStatus(StatusCode.ERROR, errMsg);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                go.countDown();
                done.await();
                span.end();
            }

            var desc = otel.mmapFile().layout().tracesLane();
            var reader = new MpscShard.Reader(
                    otel.mmapFile().segment(), desc.mpscOffset(), desc.mpscCapacity(), desc.maxFrameSize(), 50);
            List<Codec01.EndSpan> endSpans = new ArrayList<>();
            reader.drain((c, s, p) -> {
                Codec01.SpanEvent ev = Codec01.decodeSpanEventPayload(p, 0L, p.byteSize());
                if (ev instanceof Codec01.EndSpan es) {
                    endSpans.add(es);
                }
            }, 64 * 1024L);

            assertFalse(endSpans.isEmpty());
            for (Codec01.EndSpan es : endSpans) {
                assertEquals(1, es.statusCode(), "Once OK is set on a span, final status must be OK (1)");
                assertNull(es.statusMessage(), "OK status must not carry a torn ERROR statusMessage");
            }
        }
    }

    @Test
    void j08_unsignedRingWraparoundAcrossUint64Max() {
        try (Arena arena = Arena.ofConfined()) {
            long cap = 4096L;
            MemorySegment seg = arena.allocate(FILE_HEADER_SIZE + SPSC_HEADER_SIZE + cap + MPSC_HEADER_SIZE + cap, 64);
            long startCursor = 0xFFFF_FFFF_FFFF_FF00L; // 256 bytes before 2^64 wraparound!

            // 1. SPSC wraparound across 2^64
            long spscOff = FILE_HEADER_SIZE;
            Atomics.setLongRelease(seg, spscOff + SPSC_HEAD_OFF, startCursor);
            Atomics.setLongRelease(seg, spscOff + SPSC_TAIL_OFF, startCursor);
            SpscShard spsc = new SpscShard(seg, spscOff, cap, 256);
            SpscShard.Reader spscReader = new SpscShard.Reader(seg, spscOff, cap, 256);

            MemorySegment payload = MemorySegment.ofArray(new byte[40]);
            for (int i = 0; i < 20; i++) {
                assertEquals(SpscShard.WriteResult.OK,
                        spsc.tryWrite(CODEC_BINARY, SIGNAL_METRICS, payload, 0L, 40, null),
                        "SPSC write " + i + " across 2^64 wrap failed");
            }
            // Tail has now wrapped past 2^64 into small positive values!
            long spscTail = Atomics.getLongAcquire(seg, spscOff + SPSC_TAIL_OFF);
            assertTrue(spscTail > 0L && spscTail < 4096L, "Expected wrapped tail, got " + Long.toUnsignedString(spscTail));

            List<Integer> spscDrained = new ArrayList<>();
            int drainedCount = spscReader.drain((c, s, p) -> spscDrained.add((int) p.byteSize()), 64 * 1024L);
            assertEquals(20, drainedCount);
            assertEquals(20, spscDrained.size());

            // 2. MPSC wraparound across 2^64 (including Reader.drain cur != startHead & batch zeroing)
            long mpscOff = spscOff + SPSC_HEADER_SIZE + cap;
            MpscShard.initHeader(seg, mpscOff, cap, 256, 50);
            Atomics.setLongRelease(seg, mpscOff + MPSC_HEAD_OFF, startCursor);
            Atomics.setLongRelease(seg, mpscOff + MPSC_TAIL_OFF, startCursor);
            MpscShard mpsc = new MpscShard(seg, mpscOff, cap, 256, 50);
            MpscShard.Reader mpscReader = new MpscShard.Reader(seg, mpscOff, cap, 256, 50);

            long[] cachedHead = {startCursor};
            for (int i = 0; i < 20; i++) {
                assertEquals(SpscShard.WriteResult.OK,
                        mpsc.tryWrite(CODEC_BINARY, SIGNAL_METRICS, payload, 0L, 40, cachedHead, null),
                        "MPSC write " + i + " across 2^64 wrap failed");
            }
            long mpscTail = Atomics.getLongAcquire(seg, mpscOff + MPSC_TAIL_OFF);
            assertTrue(mpscTail > 0L && mpscTail < 4096L);

            List<Integer> mpscDrained = new ArrayList<>();
            int mpscCount = mpscReader.drain((c, s, p) -> mpscDrained.add((int) p.byteSize()), 64 * 1024L);
            assertEquals(20, mpscCount);
            assertEquals(mpscTail, Atomics.getLongAcquire(seg, mpscOff + MPSC_HEAD_OFF));
        }
    }

    // ---- J-09 [LOW]: Extreme Instant clamping & abandoned pooled builders ----

    @Test
    void j09_extremeInstantsAndAbandonedPooledBuilders(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("j09.otlp");
        try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(file)
                .serviceName("j09")
                .config(MmapConfig.minimalPureMpsc())
                .build()) {
            Tracer tracer = otel.getTracer("t");
            MmapLoggerProvider.MmapLogger logger = otel.getLogsBridge().get("l");

            // 1. Abandon pooled span & log builders without calling startSpan()/emit()
            var abandonedSpan = tracer.spanBuilder("abandoned").setAttribute("k", "big-value");
            var abandonedLog = logger.logRecordBuilder().setBody("abandoned").setAttribute("k", "big-value");
            assertNotNull(abandonedSpan);
            assertNotNull(abandonedLog);

            // 2. Subsequent builders on same thread work cleanly AND recover pooling
            Span s1 = tracer.spanBuilder("good-span")
                    .setStartTimestamp(Instant.MAX)
                    .setAttribute("k", "v1")
                    .startSpan();
            s1.end(Instant.MAX);

            // Verify builder pooling still works after an abandoned builder (same instance reused once returned!)
            var b1 = tracer.spanBuilder("reuse-1");
            b1.startSpan().end();
            var b2 = tracer.spanBuilder("reuse-2");
            assertSame(b1, b2, "Take-and-return builder pool must recover after an abandoned builder");
            b2.startSpan().end();

            logger.logRecordBuilder()
                    .setTimestamp(Instant.MAX)
                    .setObservedTimestamp(Instant.MIN)
                    .setBody("extreme-instant-log")
                    .emit();

            var lb1 = logger.logRecordBuilder().setBody("reuse-log-1");
            lb1.emit();
            var lb2 = logger.logRecordBuilder().setBody("reuse-log-2");
            assertSame(lb1, lb2, "Take-and-return log builder pool must recover after an abandoned builder");
            lb2.emit();

            // Verify extreme instants clamped to Long.MAX_VALUE / Long.MIN_VALUE on wire
            var logDesc = otel.mmapFile().layout().logsLane();
            var logReader = new MpscShard.Reader(
                    otel.mmapFile().segment(), logDesc.mpscOffset(), logDesc.mpscCapacity(), logDesc.maxFrameSize(), 50);
            AtomicReference<Codec01.LogEvent> firstLog = new AtomicReference<>();
            logReader.drain((c, s, p) -> {
                Codec01.LogEvent le = Codec01.decodeLogEventPayload(p, 0L, p.byteSize());
                firstLog.compareAndSet(null, le);
            }, 64 * 1024L);
            assertNotNull(firstLog.get());
            assertEquals(Long.MAX_VALUE, firstLog.get().timeUnixNano());
            assertEquals(Long.MIN_VALUE, firstLog.get().observedTimeUnixNano());
        }
    }
}
