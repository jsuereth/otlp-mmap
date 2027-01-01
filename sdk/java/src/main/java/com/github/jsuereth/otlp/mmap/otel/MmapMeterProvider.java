package com.github.jsuereth.otlp.mmap.otel;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.DoubleCounter;
import io.opentelemetry.api.metrics.DoubleCounterBuilder;
import io.opentelemetry.api.metrics.DoubleGauge;
import io.opentelemetry.api.metrics.DoubleGaugeBuilder;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.DoubleHistogramBuilder;
import io.opentelemetry.api.metrics.DoubleUpDownCounter;
import io.opentelemetry.api.metrics.DoubleUpDownCounterBuilder;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongCounterBuilder;
import io.opentelemetry.api.metrics.LongGauge;
import io.opentelemetry.api.metrics.LongGaugeBuilder;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.LongHistogramBuilder;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.LongUpDownCounterBuilder;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterBuilder;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.api.metrics.ObservableDoubleCounter;
import io.opentelemetry.api.metrics.ObservableDoubleGauge;
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement;
import io.opentelemetry.api.metrics.ObservableDoubleUpDownCounter;
import io.opentelemetry.api.metrics.ObservableLongCounter;
import io.opentelemetry.api.metrics.ObservableLongGauge;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import io.opentelemetry.api.metrics.ObservableLongUpDownCounter;
import io.opentelemetry.api.metrics.ObservableMeasurement;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.transport.RateLimitedLogger;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec02;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.SpanContextData;
import com.github.jsuereth.otlp.mmap.wire.WireException;

import java.lang.ref.WeakReference;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Logger;

import static com.github.jsuereth.otlp.mmap.wire.ProtocolConstants.*;

/**
 * OpenTelemetry {@link MeterProvider} backed by OTLP-MMAP v2 Dictionary v2 {@code MetricRef} / {@code AttributeSet}
 * and Codec {@code 0x02} Columnar SoA (or Codec {@code 0x01}) emission.
 *
 * <p>Uses a daemon thread for asynchronous observable instruments so the JVM exits cleanly after {@code main}.
 */
public final class MmapMeterProvider implements MeterProvider, AutoCloseable {

    private static final Logger LOG = Logger.getLogger(MmapMeterProvider.class.getName());
    private final RateLimitedLogger writeErrLog = new RateLimitedLogger(LOG);
    private final RateLimitedLogger callbackErrLog = new RateLimitedLogger(LOG);

    public static final int MAX_SCOPES = 4_096;
    public static final int MAX_TRACKED_ASYNC_SERIES = 4_096;

    private static final double[] DEFAULT_HISTOGRAM_BOUNDARIES = {
        0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0, 10000.0
    };

    private final MmapFile mmapFile;
    private final int resourceRef;
    private final long asyncCollectIntervalMs;
    private final boolean columnarMetrics;
    private final boolean attrSetDict;
    private final int maxInternedAttrSets;
    private final ConcurrentHashMap<ScopeKey, MmapMeter> meters = new ConcurrentHashMap<>();
    private final AtomicInteger metersSize = new AtomicInteger(0);
    private final ConcurrentHashMap<Attributes, Integer> attrSetCache = new ConcurrentHashMap<>();
    private final AtomicInteger attrSetCacheSize = new AtomicInteger(0);
    private final Set<AttrCache> activeAttrCaches = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<WeakReference<AttrCache>> localAttrCache = new ThreadLocal<>();
    private final CopyOnWriteArrayList<Runnable> asyncCallbacks = new CopyOnWriteArrayList<>();
    private final Object schedulerLock = new Object();
    private final AtomicBoolean schedulerStarted = new AtomicBoolean(false);
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile ScheduledExecutorService asyncScheduler;

    private static final class AttrCache {
        final WeakReference<Thread> owner;
        Attributes a0;
        int r0;
        Attributes a1;
        int r1;

        AttrCache(Thread owner) {
            this.owner = new WeakReference<>(owner);
        }
    }

    MmapMeterProvider(MmapFile mmapFile, int resourceRef, long asyncCollectIntervalMs) {
        this.mmapFile = mmapFile;
        this.resourceRef = resourceRef;
        this.asyncCollectIntervalMs = Math.max(50L, asyncCollectIntervalMs);
        this.columnarMetrics = mmapFile.config().columnarMetrics();
        this.attrSetDict = mmapFile.config().attrSetDict();
        this.maxInternedAttrSets = Math.max(0, mmapFile.config().maxInternedAttrSets());
    }

    public int cachedScopeCount() {
        return meters.size();
    }

    @Override
    public Meter get(String instrumentationScopeName) {
        return meterBuilder(instrumentationScopeName).build();
    }

    @Override
    public MeterBuilder meterBuilder(String instrumentationScopeName) {
        String name = (instrumentationScopeName == null || instrumentationScopeName.isEmpty())
                ? "unknown"
                : instrumentationScopeName;
        return new MmapMeterBuilder(name);
    }

    /**
     * Triggers an immediate collection pass of all registered async observable callbacks
     * and flushes any staged Codec {@code 0x02} rows recorded on this thread.
     */
    public void collectAsyncInstruments() {
        if (mmapFile.isClosed()) {
            return;
        }
        boolean ranAny = false;
        mmapFile.beginMetricsBatchScope();
        try {
            for (Runnable cb : asyncCallbacks) {
                ranAny = true;
                try {
                    cb.run();
                } catch (Exception e) {
                    callbackErrLog.logWarning("Exception thrown by async metric callback", e);
                }
            }
            if (ranAny && !mmapFile.isClosed()) {
                mmapFile.flush();
            }
        } finally {
            mmapFile.endMetricsBatchScope();
        }
    }

    private void registerAsyncCallback(Runnable callback) {
        if (callback == null || closing.get() || closed.get()) {
            return;
        }
        asyncCallbacks.add(callback);
        if (!schedulerStarted.get()) {
            synchronized (schedulerLock) {
                if (!closing.get() && !closed.get() && schedulerStarted.compareAndSet(false, true)) {
                    ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r ->
                            Thread.ofPlatform().daemon().name("otlp-mmap-async-metrics").unstarted(r));
                    this.asyncScheduler = exec;
                    exec.scheduleAtFixedRate(
                            this::collectAsyncInstruments,
                            asyncCollectIntervalMs,
                            asyncCollectIntervalMs,
                            TimeUnit.MILLISECONDS);
                }
            }
        }
    }

    @Override
    public void close() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        ScheduledExecutorService exec;
        synchronized (schedulerLock) {
            exec = this.asyncScheduler;
        }
        if (exec != null) {
            exec.shutdown();
            try {
                if (!exec.awaitTermination(2L, TimeUnit.SECONDS)) {
                    exec.shutdownNow();
                    exec.awaitTermination(2L, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                exec.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (!mmapFile.isClosed()) {
            collectAsyncInstruments();
        }
        closed.set(true);
        asyncCallbacks.clear();
        for (AttrCache ac : activeAttrCaches) {
            ac.a0 = null;
            ac.a1 = null;
        }
        activeAttrCaches.clear();
        attrSetCache.clear();
        attrSetCacheSize.set(0);
        meters.clear();
        metersSize.set(0);
    }

    private int internMetric(
            int scopeRef,
            String name,
            String description,
            String unit,
            int temporality,
            int aggFlags,
            DictionaryCodec.AggConfig aggConfig) {
        if (scopeRef == 0 || closed.get() || mmapFile.isClosed()) {
            return 0;
        }
        try {
            DictionaryStore dict = mmapFile.dictionary();
            int nameRef = dict.internString(name);
            int descRef = dict.internString(description);
            int unitRef = dict.internString(unit);
            return dict.internMetric(new DictionaryCodec.MetricRefEntry(
                    scopeRef, nameRef, descRef, unitRef, 0L,
                    temporality, aggFlags, aggConfig, new int[0], List.of()));
        } catch (WireException | IllegalStateException e) {
            if (!closed.get() && !mmapFile.isClosed()) {
                writeErrLog.logWarning("Failed to register metric " + name, e);
            }
            mmapFile.metricsLane().recordDrop(0);
            return 0;
        }
    }

    private void recordLong(int metricRef, long value, Attributes attributes, Context context) {
        recordRaw(metricRef, false, value, attributes, context);
    }

    private void recordDouble(int metricRef, double value, Attributes attributes, Context context) {
        recordRaw(metricRef, true, Double.doubleToRawLongBits(value), attributes, context);
    }

    private void recordRaw(int metricRef, boolean isDouble, long valueBits, Attributes attributes, Context context) {
        if (closed.get() || mmapFile.isClosed()) {
            return;
        }
        if (metricRef == 0) {
            mmapFile.metricsLane().recordDrop(0);
            return;
        }
        try {
            long nowNs = MmapConfig.currentEpochNanos();
            SpanContextData exemplar = extractExemplar(context);
            int maxPayload = mmapFile.metricsLane().maxPayloadSize();

            int attrSetRef = 0;
            List<AnyValue.TlvAttr> inlineAttrs = List.of();
            if (attributes != null && !attributes.isEmpty()) {
                if (attrSetDict) {
                    attrSetRef = lookupOrInternAttrSet(attributes);
                }
                if (attrSetRef == 0) {
                    int estAttrs = OtelConverters.estimateTlvAttrsSize(attributes);
                    int baseBytes = 24 + (exemplar != null ? SpanContextData.WIRE_SIZE : 0);
                    int estTotal = baseBytes + estAttrs;
                    if (estTotal > maxPayload || (!columnarMetrics && attributes.size() > 255)
                            || attributes.size() > MAX_SOA_TOTAL_ATTRS) {
                        // Drop BEFORE interning attribute keys (zero pre-drop dictionary spilling)
                        mmapFile.metricsLane().recordDrop(estTotal);
                        return;
                    }
                    inlineAttrs = OtelConverters.toTlvAttrs(mmapFile.dictionary(), attributes);
                }
            }

            if (columnarMetrics) {
                if (exemplar == null && inlineAttrs.isEmpty()) {
                    mmapFile.recordMeasurementFast(metricRef, nowNs, isDouble, valueBits, false, attrSetRef);
                } else {
                    mmapFile.recordMeasurement(new Codec02.MetricRow(
                            metricRef, nowNs, isDouble, valueBits, false, attrSetRef, exemplar, inlineAttrs));
                }
            } else if (inlineAttrs.isEmpty()) {
                mmapFile.writeMeasurement01Fast(metricRef, nowNs, isDouble, valueBits, attrSetRef, exemplar);
            } else {
                mmapFile.writeMeasurement01(new com.github.jsuereth.otlp.mmap.wire.Codec01.Measurement(
                        metricRef, nowNs, isDouble, valueBits, false, attrSetRef, exemplar, inlineAttrs));
            }
        } catch (WireException | IllegalStateException e) {
            if (!closed.get() && !mmapFile.isClosed()) {
                writeErrLog.logWarning("Failed to record metric measurement", e);
            }
            mmapFile.metricsLane().recordDrop(0);
        }
    }

    private AttrCache getOrCreateLocalAttrCache() {
        WeakReference<AttrCache> ref = localAttrCache.get();
        AttrCache ac = ref != null ? ref.get() : null;
        if (ac != null) {
            return ac;
        }
        if (closed.get()) {
            return null;
        }
        if (activeAttrCaches.size() >= 64) {
            for (AttrCache existing : activeAttrCaches) {
                Thread owner = existing.owner.get();
                if (owner == null || !owner.isAlive()) {
                    activeAttrCaches.remove(existing);
                }
            }
        }
        ac = new AttrCache(Thread.currentThread());
        activeAttrCaches.add(ac);
        if (closed.get()) {
            activeAttrCaches.remove(ac);
            return null;
        }
        localAttrCache.set(new WeakReference<>(ac));
        return ac;
    }

    private int lookupOrInternAttrSet(Attributes attributes) {
        boolean isPlatform = !Thread.currentThread().isVirtual();
        AttrCache local = null;
        if (isPlatform) {
            local = getOrCreateLocalAttrCache();
            if (local != null) {
                if (local.a0 == attributes) {
                    return local.r0;
                }
                if (local.a1 == attributes) {
                    return local.r1;
                }
            }
        }

        Integer cached = attrSetCache.get(attributes);
        if (cached != null) {
            int ref = cached;
            if (local != null) {
                local.a1 = local.a0;
                local.r1 = local.r0;
                local.a0 = attributes;
                local.r0 = ref;
            }
            return ref;
        }
        if (attrSetCacheSize.get() >= maxInternedAttrSets) {
            return 0;
        }
        // Check attribute set bounds before interning keys into Dictionary v2
        int estSize = OtelConverters.estimateTlvAttrsSize(attributes);
        long maxDict = mmapFile.config().maxDictBytes() == 0L ? DEFAULT_MAX_DICT_BYTES : mmapFile.config().maxDictBytes();
        if (attributes.size() > 0xFFFF || estSize + 12L > maxDict) {
            return 0;
        }
        List<AnyValue.TlvAttr> attrs = OtelConverters.toTlvAttrs(mmapFile.dictionary(), attributes);
        int ref = mmapFile.dictionary().internAttributeSet(attrs);
        if (ref != 0) {
            if (attrSetCacheSize.get() < maxInternedAttrSets) {
                Integer existing = attrSetCache.putIfAbsent(attributes, ref);
                if (existing != null) {
                    ref = existing;
                } else {
                    attrSetCacheSize.incrementAndGet();
                }
            }
            if (local != null) {
                local.a1 = local.a0;
                local.r1 = local.r0;
                local.a0 = attributes;
                local.r0 = ref;
            }
        }
        return ref;
    }

    private static SpanContextData extractExemplar(Context context) {
        Context ctx = context != null ? context : Context.current();
        if (ctx == Context.root()) {
            return null;
        }
        Span span = Span.fromContextOrNull(ctx);
        if (span == null) {
            return null;
        }
        if (span instanceof MmapTracerProvider.MmapSpan ms) {
            return ms.toSpanContextData();
        }
        var sc = span.getSpanContext();
        if (!sc.isValid()) {
            return null;
        }
        return OtelConverters.toSpanContextData(sc);
    }

    private record ScopeKey(String name, String version, String schemaUrl) {}

    private final class MmapMeterBuilder implements MeterBuilder {
        private final String name;
        private String version = "";
        private String schemaUrl = "";

        MmapMeterBuilder(String name) {
            this.name = name;
        }

        @Override
        public MeterBuilder setSchemaUrl(String schemaUrl) {
            this.schemaUrl = schemaUrl == null ? "" : schemaUrl;
            return this;
        }

        @Override
        public MeterBuilder setInstrumentationVersion(String instrumentationScopeVersion) {
            this.version = instrumentationScopeVersion == null ? "" : instrumentationScopeVersion;
            return this;
        }

        @Override
        public Meter build() {
            ScopeKey key = new ScopeKey(name, version, schemaUrl);
            MmapMeter cached = meters.get(key);
            if (cached != null) {
                return cached;
            }
            if (metersSize.get() >= MAX_SCOPES || closed.get() || mmapFile.isClosed()) {
                return MeterProvider.noop().get(name);
            }
            try {
                DictionaryStore dict = mmapFile.dictionary();
                int nameRef = dict.internString(key.name());
                int verRef = dict.internString(key.version());
                int schemaRef = dict.internString(key.schemaUrl());
                int scopeRef = dict.internScope(
                        new DictionaryCodec.ScopeEntry(resourceRef, nameRef, verRef, schemaRef, 0, List.of()));
                MmapMeter created = new MmapMeter(scopeRef);
                if (metersSize.get() < MAX_SCOPES) {
                    MmapMeter existing = meters.putIfAbsent(key, created);
                    if (existing != null) {
                        return existing;
                    }
                    metersSize.incrementAndGet();
                }
                return created;
            } catch (WireException | IllegalStateException e) {
                if (!closed.get() && !mmapFile.isClosed()) {
                    writeErrLog.logWarning("Failed to register meter scope " + name, e);
                }
                mmapFile.metricsLane().recordDrop(0);
                return MeterProvider.noop().get(name);
            }
        }
    }

    private final class MmapMeter implements Meter {
        private final int scopeRef;

        MmapMeter(int scopeRef) {
            this.scopeRef = scopeRef;
        }

        @Override
        public LongCounterBuilder counterBuilder(String name) {
            return new MmapLongCounterBuilder(scopeRef, name);
        }

        @Override
        public LongUpDownCounterBuilder upDownCounterBuilder(String name) {
            return new MmapLongUpDownCounterBuilder(scopeRef, name);
        }

        @Override
        public DoubleHistogramBuilder histogramBuilder(String name) {
            return new MmapDoubleHistogramBuilder(scopeRef, name);
        }

        @Override
        public DoubleGaugeBuilder gaugeBuilder(String name) {
            return new MmapDoubleGaugeBuilder(scopeRef, name);
        }

        @Override
        public BatchCallback batchCallback(
                Runnable callback,
                ObservableMeasurement observableMeasurement,
                ObservableMeasurement... additionalMeasurements) {
            registerAsyncCallback(callback);
            return new BatchCallback() {
                @Override
                public void close() {
                    asyncCallbacks.remove(callback);
                }
            };
        }
    }

    // ---- Counters (Sum, CUMULATIVE, IS_MONOTONIC) ----

    private final class MmapLongCounterBuilder implements LongCounterBuilder {
        private final int scopeRef;
        private final String name;
        private String description = "";
        private String unit = "";

        MmapLongCounterBuilder(int scopeRef, String name) {
            this.scopeRef = scopeRef;
            this.name = name;
        }

        @Override public LongCounterBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public LongCounterBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public DoubleCounterBuilder ofDoubles() {
            return new MmapDoubleCounterBuilder(scopeRef, name, description, unit);
        }

        @Override
        public LongCounter build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC, DictionaryCodec.SumConfig.INSTANCE);
            return new LongCounter() {
                @Override public void add(long value) { if (value >= 0L) recordLong(ref, value, Attributes.empty(), null); }
                @Override public void add(long value, Attributes attributes) { if (value >= 0L) recordLong(ref, value, attributes, null); }
                @Override public void add(long value, Attributes attributes, Context context) { if (value >= 0L) recordLong(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableLongCounter buildWithCallback(Consumer<ObservableLongMeasurement> callback) {
            ObservableLongMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableLongCounter() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableLongMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC | AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.SumConfig.INSTANCE);
            return new DeltaTrackingLongObserver(ref, true);
        }
    }

    private final class MmapDoubleCounterBuilder implements DoubleCounterBuilder {
        private final int scopeRef;
        private final String name;
        private String description;
        private String unit;

        MmapDoubleCounterBuilder(int scopeRef, String name, String description, String unit) {
            this.scopeRef = scopeRef;
            this.name = name;
            this.description = description;
            this.unit = unit;
        }

        @Override public DoubleCounterBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public DoubleCounterBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public DoubleCounter build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC, DictionaryCodec.SumConfig.INSTANCE);
            return new DoubleCounter() {
                @Override public void add(double value) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, Attributes.empty(), null); }
                @Override public void add(double value, Attributes attributes) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, attributes, null); }
                @Override public void add(double value, Attributes attributes, Context context) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableDoubleCounter buildWithCallback(Consumer<ObservableDoubleMeasurement> callback) {
            ObservableDoubleMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableDoubleCounter() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableDoubleMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_MONOTONIC | AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.SumConfig.INSTANCE);
            return new DeltaTrackingDoubleObserver(ref, true);
        }
    }

    // ---- UpDownCounters (Sum, non-monotonic) ----

    private final class MmapLongUpDownCounterBuilder implements LongUpDownCounterBuilder {
        private final int scopeRef;
        private final String name;
        private String description = "";
        private String unit = "";

        MmapLongUpDownCounterBuilder(int scopeRef, String name) {
            this.scopeRef = scopeRef;
            this.name = name;
        }

        @Override public LongUpDownCounterBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public LongUpDownCounterBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public DoubleUpDownCounterBuilder ofDoubles() {
            return new MmapDoubleUpDownCounterBuilder(scopeRef, name, description, unit);
        }

        @Override
        public LongUpDownCounter build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, 0, DictionaryCodec.SumConfig.INSTANCE);
            return new LongUpDownCounter() {
                @Override public void add(long value) { recordLong(ref, value, Attributes.empty(), null); }
                @Override public void add(long value, Attributes attributes) { recordLong(ref, value, attributes, null); }
                @Override public void add(long value, Attributes attributes, Context context) { recordLong(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableLongUpDownCounter buildWithCallback(Consumer<ObservableLongMeasurement> callback) {
            ObservableLongMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableLongUpDownCounter() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableLongMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.SumConfig.INSTANCE);
            return new DeltaTrackingLongObserver(ref, false);
        }
    }

    private final class MmapDoubleUpDownCounterBuilder implements DoubleUpDownCounterBuilder {
        private final int scopeRef;
        private final String name;
        private String description;
        private String unit;

        MmapDoubleUpDownCounterBuilder(int scopeRef, String name, String description, String unit) {
            this.scopeRef = scopeRef;
            this.name = name;
            this.description = description;
            this.unit = unit;
        }

        @Override public DoubleUpDownCounterBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public DoubleUpDownCounterBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public DoubleUpDownCounter build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, 0, DictionaryCodec.SumConfig.INSTANCE);
            return new DoubleUpDownCounter() {
                @Override public void add(double value) { recordDouble(ref, value, Attributes.empty(), null); }
                @Override public void add(double value, Attributes attributes) { recordDouble(ref, value, attributes, null); }
                @Override public void add(double value, Attributes attributes, Context context) { recordDouble(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableDoubleUpDownCounter buildWithCallback(Consumer<ObservableDoubleMeasurement> callback) {
            ObservableDoubleMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableDoubleUpDownCounter() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableDoubleMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.SumConfig.INSTANCE);
            return new DeltaTrackingDoubleObserver(ref, false);
        }
    }

    // ---- Histograms (ExplicitHistogram) ----

    private final class MmapDoubleHistogramBuilder implements DoubleHistogramBuilder {
        private final int scopeRef;
        private final String name;
        private String description = "";
        private String unit = "";
        private double[] boundaries = DEFAULT_HISTOGRAM_BOUNDARIES;

        MmapDoubleHistogramBuilder(int scopeRef, String name) {
            this.scopeRef = scopeRef;
            this.name = name;
        }

        @Override public DoubleHistogramBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public DoubleHistogramBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public DoubleHistogramBuilder setExplicitBucketBoundariesAdvice(List<Double> bucketBoundaries) {
            if (bucketBoundaries != null) {
                double[] tmp = new double[Math.min(bucketBoundaries.size(), MAX_HISTOGRAM_BOUNDARIES)];
                int count = 0;
                for (Double v : bucketBoundaries) {
                    if (v != null && Double.isFinite(v.doubleValue()) && count < tmp.length) {
                        tmp[count++] = v.doubleValue();
                    }
                }
                this.boundaries = normalizeBoundaries(tmp, count);
            }
            return this;
        }

        @Override
        public LongHistogramBuilder ofLongs() {
            return new MmapLongHistogramBuilder(scopeRef, name, description, unit, boundaries);
        }

        @Override
        public DoubleHistogram build() {
            int ref = internMetric(
                    scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, 0,
                    new DictionaryCodec.ExplicitHistogramConfig(boundaries));
            return new DoubleHistogram() {
                @Override public void record(double value) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, Attributes.empty(), null); }
                @Override public void record(double value, Attributes attributes) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, attributes, null); }
                @Override public void record(double value, Attributes attributes, Context context) { if (value >= 0.0d && !Double.isNaN(value)) recordDouble(ref, value, attributes, context); }
            };
        }
    }

    private final class MmapLongHistogramBuilder implements LongHistogramBuilder {
        private final int scopeRef;
        private final String name;
        private String description;
        private String unit;
        private double[] boundaries;

        MmapLongHistogramBuilder(int scopeRef, String name, String description, String unit, double[] boundaries) {
            this.scopeRef = scopeRef;
            this.name = name;
            this.description = description;
            this.unit = unit;
            this.boundaries = boundaries;
        }

        @Override public LongHistogramBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public LongHistogramBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public LongHistogramBuilder setExplicitBucketBoundariesAdvice(List<Long> bucketBoundaries) {
            if (bucketBoundaries != null) {
                double[] tmp = new double[Math.min(bucketBoundaries.size(), MAX_HISTOGRAM_BOUNDARIES)];
                int count = 0;
                for (Long v : bucketBoundaries) {
                    if (v != null && count < tmp.length) {
                        tmp[count++] = v.doubleValue();
                    }
                }
                this.boundaries = normalizeBoundaries(tmp, count);
            }
            return this;
        }

        @Override
        public LongHistogram build() {
            int ref = internMetric(
                    scopeRef, name, description, unit, TEMPORALITY_CUMULATIVE, 0,
                    new DictionaryCodec.ExplicitHistogramConfig(boundaries));
            return new LongHistogram() {
                @Override public void record(long value) { if (value >= 0L) recordLong(ref, value, Attributes.empty(), null); }
                @Override public void record(long value, Attributes attributes) { if (value >= 0L) recordLong(ref, value, attributes, null); }
                @Override public void record(long value, Attributes attributes, Context context) { if (value >= 0L) recordLong(ref, value, attributes, context); }
            };
        }
    }

    // ---- Gauges (sync + async) ----

    private final class MmapDoubleGaugeBuilder implements DoubleGaugeBuilder {
        private final int scopeRef;
        private final String name;
        private String description = "";
        private String unit = "";

        MmapDoubleGaugeBuilder(int scopeRef, String name) {
            this.scopeRef = scopeRef;
            this.name = name;
        }

        @Override public DoubleGaugeBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public DoubleGaugeBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public LongGaugeBuilder ofLongs() {
            return new MmapLongGaugeBuilder(scopeRef, name, description, unit);
        }

        @Override
        public DoubleGauge build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_UNSPECIFIED, 0, DictionaryCodec.GaugeConfig.INSTANCE);
            return new DoubleGauge() {
                @Override public void set(double value) { recordDouble(ref, value, Attributes.empty(), null); }
                @Override public void set(double value, Attributes attributes) { recordDouble(ref, value, attributes, null); }
                @Override public void set(double value, Attributes attributes, Context context) { recordDouble(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableDoubleGauge buildWithCallback(Consumer<ObservableDoubleMeasurement> callback) {
            ObservableDoubleMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableDoubleGauge() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableDoubleMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_UNSPECIFIED, AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.GaugeConfig.INSTANCE);
            return new ObservableDoubleMeasurement() {
                @Override public void record(double value) { recordDouble(ref, value, Attributes.empty(), null); }
                @Override public void record(double value, Attributes attributes) { recordDouble(ref, value, attributes, null); }
            };
        }
    }

    private final class MmapLongGaugeBuilder implements LongGaugeBuilder {
        private final int scopeRef;
        private final String name;
        private String description;
        private String unit;

        MmapLongGaugeBuilder(int scopeRef, String name, String description, String unit) {
            this.scopeRef = scopeRef;
            this.name = name;
            this.description = description;
            this.unit = unit;
        }

        @Override public LongGaugeBuilder setDescription(String d) { this.description = d == null ? "" : d; return this; }
        @Override public LongGaugeBuilder setUnit(String u) { this.unit = u == null ? "" : u; return this; }

        @Override
        public LongGauge build() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_UNSPECIFIED, 0, DictionaryCodec.GaugeConfig.INSTANCE);
            return new LongGauge() {
                @Override public void set(long value) { recordLong(ref, value, Attributes.empty(), null); }
                @Override public void set(long value, Attributes attributes) { recordLong(ref, value, attributes, null); }
                @Override public void set(long value, Attributes attributes, Context context) { recordLong(ref, value, attributes, context); }
            };
        }

        @Override
        public ObservableLongGauge buildWithCallback(Consumer<ObservableLongMeasurement> callback) {
            ObservableLongMeasurement obs = buildObserver();
            Runnable task = () -> callback.accept(obs);
            registerAsyncCallback(task);
            return new ObservableLongGauge() {
                @Override public void close() { asyncCallbacks.remove(task); }
            };
        }

        @Override
        public ObservableLongMeasurement buildObserver() {
            int ref = internMetric(scopeRef, name, description, unit, TEMPORALITY_UNSPECIFIED, AGG_FLAG_IS_ASYNCHRONOUS, DictionaryCodec.GaugeConfig.INSTANCE);
            return new ObservableLongMeasurement() {
                @Override public void record(long value) { recordLong(ref, value, Attributes.empty(), null); }
                @Override public void record(long value, Attributes attributes) { recordLong(ref, value, attributes, null); }
            };
        }
    }

    /**
     * Converts OpenTelemetry asynchronous cumulative Sum observations ({@code ObservableLongCounter}
     * and {@code ObservableLongUpDownCounter}) into exact deltas before writing to OTLP-MMAP,
     * so {@code otlp-mmap-collector}'s additive {@code AggregationState::Sum} maintains exact
     * cumulative totals without multi-collection inflation.
     */
    private final class DeltaTrackingLongObserver implements ObservableLongMeasurement {
        private final int metricRef;
        private final boolean monotonic;
        private final java.util.HashMap<Attributes, Long> lastObserved = new java.util.HashMap<>();

        DeltaTrackingLongObserver(int metricRef, boolean monotonic) {
            this.metricRef = metricRef;
            this.monotonic = monotonic;
        }

        @Override
        public void record(long value) {
            record(value, Attributes.empty());
        }

        @Override
        public void record(long value, Attributes attributes) {
            if (monotonic && value < 0L) {
                return;
            }
            Attributes key = attributes == null ? Attributes.empty() : attributes;
            long delta;
            synchronized (lastObserved) {
                Long prev = lastObserved.get(key);
                if (prev == null) {
                    if (lastObserved.size() >= MAX_TRACKED_ASYNC_SERIES) {
                        mmapFile.metricsLane().recordDrop(0);
                        return;
                    }
                    lastObserved.put(key, value);
                    delta = value;
                } else {
                    long prevVal = prev.longValue();
                    if (monotonic && value < prevVal) {
                        return;
                    }
                    delta = value - prevVal;
                    lastObserved.put(key, value);
                }
            }
            recordLong(metricRef, delta, key, null);
        }
    }

    /**
     * Floating-point counterpart to {@link DeltaTrackingLongObserver} for
     * {@code ObservableDoubleCounter} and {@code ObservableDoubleUpDownCounter}.
     */
    private final class DeltaTrackingDoubleObserver implements ObservableDoubleMeasurement {
        private final int metricRef;
        private final boolean monotonic;
        private final java.util.HashMap<Attributes, Double> lastObserved = new java.util.HashMap<>();

        DeltaTrackingDoubleObserver(int metricRef, boolean monotonic) {
            this.metricRef = metricRef;
            this.monotonic = monotonic;
        }

        @Override
        public void record(double value) {
            record(value, Attributes.empty());
        }

        @Override
        public void record(double value, Attributes attributes) {
            if (!Double.isFinite(value) || (monotonic && value < 0.0d)) {
                return;
            }
            Attributes key = attributes == null ? Attributes.empty() : attributes;
            double delta;
            synchronized (lastObserved) {
                Double prev = lastObserved.get(key);
                if (prev == null) {
                    if (lastObserved.size() >= MAX_TRACKED_ASYNC_SERIES) {
                        mmapFile.metricsLane().recordDrop(0);
                        return;
                    }
                    lastObserved.put(key, value);
                    delta = value;
                } else {
                    double prevVal = prev.doubleValue();
                    if (monotonic && value < prevVal) {
                        return;
                    }
                    delta = value - prevVal;
                    if (!Double.isFinite(delta)) {
                        return;
                    }
                    lastObserved.put(key, value);
                }
            }
            recordDouble(metricRef, delta, key, null);
        }
    }

    private static double[] normalizeBoundaries(double[] raw, int count) {
        if (count == 0) {
            return new double[0];
        }
        double[] sorted = java.util.Arrays.copyOf(raw, count);
        java.util.Arrays.sort(sorted);
        int unique = 1;
        for (int i = 1; i < sorted.length; i++) {
            if (sorted[i] > sorted[unique - 1]) {
                sorted[unique++] = sorted[i];
            }
        }
        return unique == sorted.length ? sorted : java.util.Arrays.copyOf(sorted, unique);
    }
}
