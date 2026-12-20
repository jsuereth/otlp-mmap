package com.github.jsuereth.otlp.mmap.equivalence.harness;

import com.github.jsuereth.otlp.mmap.equivalence.config.DeclarativeConfig;
import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioDescriptor;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.exporter.otlp.logs.OtlpGrpcLogRecordExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.LogLimits;
import io.opentelemetry.sdk.logs.LogLimitsBuilder;
import io.opentelemetry.sdk.logs.LogRecordProcessor;
import io.opentelemetry.sdk.logs.ReadWriteLogRecord;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.SdkLoggerProviderBuilder;
import io.opentelemetry.sdk.logs.export.BatchLogRecordProcessor;
import io.opentelemetry.sdk.logs.export.BatchLogRecordProcessorBuilder;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.metrics.Aggregation;
import io.opentelemetry.sdk.metrics.Base2ExponentialHistogramOptions;
import io.opentelemetry.sdk.metrics.ExemplarFilter;
import io.opentelemetry.sdk.metrics.ExplicitBucketHistogramOptions;
import io.opentelemetry.sdk.metrics.InstrumentSelector;
import io.opentelemetry.sdk.metrics.InstrumentSelectorBuilder;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.View;
import io.opentelemetry.sdk.metrics.ViewBuilder;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.CardinalityLimitSelector;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SdkTracerProviderBuilder;
import io.opentelemetry.sdk.trace.SpanLimits;
import io.opentelemetry.sdk.trace.SpanLimitsBuilder;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessorBuilder;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.ParentBasedSamplerBuilder;
import io.opentelemetry.sdk.trace.samplers.Sampler;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Configures and runs scenarios against the official OpenTelemetry Java SDK exporting
 * over OTLP/gRPC to {@link RunnerOptions#endpoint()}.
 */
public final class ReferenceHarness {

    private static final long DEFAULT_FLUSH_SLEEP_MS = 50L;

    private ReferenceHarness() {}

    public static String normalizeEndpoint(String endpoint) {
        if (endpoint == null) {
            return "";
        }
        String ep = endpoint.trim();
        while (ep.endsWith("/")) {
            ep = ep.substring(0, ep.length() - 1);
        }
        if (!ep.isEmpty() && !ep.startsWith("http://") && !ep.startsWith("https://")) {
            ep = "http://" + ep;
        }
        return ep;
    }

    public static void run(ScenarioDescriptor desc, RunnerOptions opts) throws IOException {
        if (opts.endpoint() == null || opts.endpoint().isBlank()) {
            throw new IllegalArgumentException("--endpoint is required in reference mode");
        }

        DeclarativeConfig.Document doc = opts.configPath() != null
                ? DeclarativeConfig.loadFile(opts.configPath())
                : defaultConfigForScenario(desc.id());

        if (doc != null && Boolean.TRUE.equals(doc.disabled())) {
            desc.run().run(OpenTelemetry.noop(), () -> {});
            return;
        }

        String ep = normalizeEndpoint(opts.endpoint());

        OtlpGrpcSpanExporter spanExp = OtlpGrpcSpanExporter.builder()
                .setEndpoint(ep)
                .build();
        OtlpGrpcMetricExporter metricExp = OtlpGrpcMetricExporter.builder()
                .setEndpoint(ep)
                .setAggregationTemporalitySelector(selectTemporality(doc))
                .build();
        OtlpGrpcLogRecordExporter logExp = OtlpGrpcLogRecordExporter.builder()
                .setEndpoint(ep)
                .build();

        long flushSleepMs = opts.flushSleepMs() >= 0L ? opts.flushSleepMs() : DEFAULT_FLUSH_SLEEP_MS;
        runWithExporters(desc, doc, spanExp, metricExp, logExp, flushSleepMs);
    }

    /**
     * Executes a scenario against the Reference Java SDK using caller-supplied exporters
     * (used by both live OTLP/gRPC runs and in-process JUnit self-checks).
     */
    public static void runWithExporters(
            ScenarioDescriptor desc,
            DeclarativeConfig.Document doc,
            SpanExporter spanExp,
            MetricExporter metricExp,
            LogRecordExporter logExp,
            long flushSleepMs) {
        if (doc != null && Boolean.TRUE.equals(doc.disabled())) {
            desc.run().run(OpenTelemetry.noop(), () -> {});
            return;
        }

        Resource res = buildReferenceResource(desc.id(), doc);
        SdkTracerProvider tp = buildReferenceTracerProvider(res, doc, spanExp);
        SdkMeterProvider mp = buildReferenceMeterProvider(res, doc, metricExp, desc.multiCycle());
        SdkLoggerProvider lp = buildReferenceLoggerProvider(res, doc, logExp);

        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setTracerProvider(tp)
                .setMeterProvider(mp)
                .setLoggerProvider(lp)
                .build();

        Runnable flushFn = () -> {
            CompletableResultCode rc = mp.forceFlush().join(10, TimeUnit.SECONDS);
            if (!rc.isSuccess()) {
                throw new RuntimeException("Reference MeterProvider.forceFlush() failed");
            }
            if (flushSleepMs > 0L) {
                sleepUninterruptibly(flushSleepMs);
            }
        };

        Throwable runErr = null;
        try {
            desc.run().run(sdk, flushFn);
        } catch (Throwable t) {
            runErr = t;
        } finally {
            CompletableResultCode tpShut = tp.shutdown().join(15, TimeUnit.SECONDS);
            CompletableResultCode mpShut = mp.shutdown().join(15, TimeUnit.SECONDS);
            CompletableResultCode lpShut = lp.shutdown().join(15, TimeUnit.SECONDS);
            if (runErr == null && (!tpShut.isSuccess() || !mpShut.isSuccess() || !lpShut.isSuccess())) {
                runErr = new RuntimeException(
                        "Reference SDK shutdown failed (tp=" + tpShut.isSuccess()
                                + ", mp=" + mpShut.isSuccess()
                                + ", lp=" + lpShut.isSuccess() + ")");
            }
        }
        if (runErr != null) {
            if (runErr instanceof RuntimeException re) {
                throw re;
            }
            if (runErr instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(runErr);
        }
    }

    public static Resource buildReferenceResource(String scenarioId, DeclarativeConfig.Document doc) {
        SdkResources.ResourceSpec sdkRes = SdkResources.forScenario(scenarioId);
        if (doc == null || doc.resource() == null) {
            return createResource(sdkRes.attributes(), sdkRes.schemaUrl());
        }

        String mode = "fill_missing";
        if (doc.distribution() != null
                && doc.distribution().otlpMmap() != null
                && doc.distribution().otlpMmap().resourceMergeMode() != null
                && !doc.distribution().otlpMmap().resourceMergeMode().isBlank()) {
            mode = doc.distribution().otlpMmap().resourceMergeMode().trim().toLowerCase(Locale.ROOT);
        }
        if ("sdk_only".equals(mode)) {
            return createResource(sdkRes.attributes(), sdkRes.schemaUrl());
        }

        Attributes cfgAttrs = doc.resource().parseResourceAttributes();
        Map<String, AttrEntry> merged = new LinkedHashMap<>();
        sdkRes.attributes().forEach((k, v) -> merged.put(k.getKey(), new AttrEntry(k, v)));
        boolean isOverride = "override".equals(mode);
        cfgAttrs.forEach((k, v) -> {
            if (isOverride || !merged.containsKey(k.getKey())) {
                merged.put(k.getKey(), new AttrEntry(k, v));
            }
        });

        AttributesBuilder ab = Attributes.builder();
        for (AttrEntry entry : merged.values()) {
            putUnchecked(ab, entry.key(), entry.value());
        }

        String cfgSchema = doc.resource().schemaUrl() == null ? "" : doc.resource().schemaUrl().trim();
        String mergedSchema = sdkRes.schemaUrl() == null ? "" : sdkRes.schemaUrl().trim();
        if (!cfgSchema.isEmpty()) {
            if (mergedSchema.isEmpty()) {
                mergedSchema = cfgSchema;
            } else if (!mergedSchema.equals(cfgSchema)) {
                mergedSchema = "";
            }
        }
        return createResource(ab.build(), mergedSchema);
    }

    private record AttrEntry(AttributeKey<?> key, Object value) {}

    @SuppressWarnings("unchecked")
    private static <T> void putUnchecked(AttributesBuilder ab, AttributeKey<T> key, Object val) {
        ab.put(key, (T) val);
    }

    private static Resource createResource(Attributes attrs, String schemaUrl) {
        if (schemaUrl != null && !schemaUrl.isEmpty()) {
            return Resource.create(attrs, schemaUrl);
        }
        return Resource.create(attrs);
    }

    public static SdkTracerProvider buildReferenceTracerProvider(
            Resource res, DeclarativeConfig.Document doc, SpanExporter exp) {
        SdkTracerProviderBuilder builder = SdkTracerProvider.builder().setResource(res);

        // SpanLimits: global attribute_limits first, then tracer_provider.limits overrides.
        SpanLimitsBuilder lb = SpanLimits.builder();
        boolean hasLimits = false;
        if (doc != null && doc.attributeLimits() != null) {
            if (doc.attributeLimits().attributeValueLengthLimit() != null) {
                lb.setMaxAttributeValueLength(doc.attributeLimits().attributeValueLengthLimit());
                hasLimits = true;
            }
            if (doc.attributeLimits().attributeCountLimit() != null) {
                lb.setMaxNumberOfAttributes(doc.attributeLimits().attributeCountLimit());
                hasLimits = true;
            }
        }
        if (doc != null && doc.tracerProvider() != null && doc.tracerProvider().limits() != null) {
            DeclarativeConfig.SpanLimitsCfg tl = doc.tracerProvider().limits();
            if (tl.attributeValueLengthLimit() != null) {
                lb.setMaxAttributeValueLength(tl.attributeValueLengthLimit());
                hasLimits = true;
            }
            if (tl.attributeCountLimit() != null) {
                lb.setMaxNumberOfAttributes(tl.attributeCountLimit());
                hasLimits = true;
            }
            if (tl.eventCountLimit() != null) {
                lb.setMaxNumberOfEvents(tl.eventCountLimit());
                hasLimits = true;
            }
            if (tl.linkCountLimit() != null) {
                lb.setMaxNumberOfLinks(tl.linkCountLimit());
                hasLimits = true;
            }
            if (tl.eventAttributeCountLimit() != null) {
                lb.setMaxNumberOfAttributesPerEvent(tl.eventAttributeCountLimit());
                hasLimits = true;
            }
            if (tl.linkAttributeCountLimit() != null) {
                lb.setMaxNumberOfAttributesPerLink(tl.linkAttributeCountLimit());
                hasLimits = true;
            }
        }
        if (hasLimits) {
            SpanLimits built = lb.build();
            builder.setSpanLimits(() -> built);
        }

        // Sampler
        Sampler sampler = Sampler.alwaysOn();
        if (doc != null && doc.tracerProvider() != null && doc.tracerProvider().sampler() != null) {
            Sampler s = buildSampler(doc.tracerProvider().sampler());
            if (s != null) {
                sampler = s;
            }
        }
        builder.setSampler(sampler);

        // Processor (batch vs simple)
        boolean useSimple = false;
        BatchSpanProcessorBuilder bsp = BatchSpanProcessor.builder(exp)
                .setScheduleDelay(Duration.ofMillis(100));
        if (doc != null
                && doc.tracerProvider() != null
                && doc.tracerProvider().processors() != null
                && !doc.tracerProvider().processors().isEmpty()) {
            DeclarativeConfig.ProcessorUnion p = doc.tracerProvider().processors().get(0);
            if (p.simple()) {
                useSimple = true;
            } else if (p.batch() != null) {
                DeclarativeConfig.BatchProcessorCfg b = p.batch();
                if (b.scheduleDelay() != null && b.scheduleDelay() > 0) {
                    bsp.setScheduleDelay(Duration.ofMillis(b.scheduleDelay()));
                }
                if (b.exportTimeout() != null && b.exportTimeout() > 0) {
                    bsp.setExporterTimeout(Duration.ofMillis(b.exportTimeout()));
                }
                if (b.maxQueueSize() != null && b.maxQueueSize() > 0) {
                    bsp.setMaxQueueSize(b.maxQueueSize());
                }
                if (b.maxExportBatchSize() != null && b.maxExportBatchSize() > 0) {
                    bsp.setMaxExportBatchSize(b.maxExportBatchSize());
                }
            }
        }
        SpanProcessor proc = useSimple ? SimpleSpanProcessor.create(exp) : bsp.build();
        builder.addSpanProcessor(proc);
        return builder.build();
    }

    private static Sampler buildSampler(DeclarativeConfig.SamplerUnionCfg s) {
        if (s == null) {
            return null;
        }
        if (s.alwaysOn()) {
            return Sampler.alwaysOn();
        }
        if (s.alwaysOff()) {
            return Sampler.alwaysOff();
        }
        if (s.traceIdRatioBased() != null) {
            return Sampler.traceIdRatioBased(s.traceIdRatioBased());
        }
        if (s.parentBased() != null) {
            DeclarativeConfig.ParentBasedCfg pb = s.parentBased();
            Sampler root = buildSampler(pb.root());
            if (root == null) {
                root = Sampler.alwaysOn();
            }
            ParentBasedSamplerBuilder pbb = Sampler.parentBasedBuilder(root);
            Sampler sub;
            if ((sub = buildSampler(pb.remoteParentSampled())) != null) {
                pbb.setRemoteParentSampled(sub);
            }
            if ((sub = buildSampler(pb.remoteParentNotSampled())) != null) {
                pbb.setRemoteParentNotSampled(sub);
            }
            if ((sub = buildSampler(pb.localParentSampled())) != null) {
                pbb.setLocalParentSampled(sub);
            }
            if ((sub = buildSampler(pb.localParentNotSampled())) != null) {
                pbb.setLocalParentNotSampled(sub);
            }
            return pbb.build();
        }
        return null;
    }

    public static AggregationTemporalitySelector selectTemporality(DeclarativeConfig.Document doc) {
        if (doc == null || doc.meterProvider() == null || doc.meterProvider().readers() == null) {
            return AggregationTemporalitySelector.alwaysCumulative();
        }
        for (DeclarativeConfig.MetricReaderCfg r : doc.meterProvider().readers()) {
            if (r.periodic() != null && r.periodic().exporter() != null) {
                DeclarativeConfig.ExporterUnionCfg exp = r.periodic().exporter();
                String pref = null;
                if (exp.otlpGrpc() != null) {
                    pref = exp.otlpGrpc().temporalityPreference();
                } else if (exp.otapGrpc() != null) {
                    pref = exp.otapGrpc().temporalityPreference();
                }
                if (pref != null) {
                    return switch (pref.trim().toLowerCase(Locale.ROOT)) {
                        case "delta" -> AggregationTemporalitySelector.deltaPreferred();
                        case "low_memory", "lowmemory" -> AggregationTemporalitySelector.lowMemory();
                        default -> AggregationTemporalitySelector.alwaysCumulative();
                    };
                }
            }
        }
        return AggregationTemporalitySelector.alwaysCumulative();
    }

    public static SdkMeterProvider buildReferenceMeterProvider(
            Resource res, DeclarativeConfig.Document doc, MetricExporter exp, boolean multiCycle) {
        SdkMeterProviderBuilder builder = SdkMeterProvider.builder().setResource(res);

        // Disable background timer drift in multi-cycle tests so exports happen strictly on flushFn / shutdown.
        Duration interval = Duration.ofMinutes(10);
        if (!multiCycle
                && doc != null
                && doc.meterProvider() != null
                && doc.meterProvider().readers() != null
                && !doc.meterProvider().readers().isEmpty()) {
            DeclarativeConfig.PeriodicReaderCfg pr = doc.meterProvider().readers().get(0).periodic();
            if (pr != null && pr.interval() != null && pr.interval() > 0) {
                interval = Duration.ofMillis(pr.interval());
            }
        }
        PeriodicMetricReader reader = PeriodicMetricReader.builder(exp)
                .setInterval(interval)
                .build();

        DeclarativeConfig.CardinalityLimitCfg cardLimits = null;
        if (doc != null
                && doc.meterProvider() != null
                && doc.meterProvider().readers() != null
                && !doc.meterProvider().readers().isEmpty()) {
            DeclarativeConfig.PeriodicReaderCfg pr = doc.meterProvider().readers().get(0).periodic();
            if (pr != null) {
                cardLimits = pr.cardinalityLimits();
            }
        }
        if (cardLimits != null) {
            builder.registerMetricReader(reader, buildCardinalityLimitSelector(cardLimits));
        } else {
            builder.registerMetricReader(reader);
        }

        // Exemplar filter
        if (doc != null && doc.meterProvider() != null && doc.meterProvider().exemplarFilter() != null) {
            switch (doc.meterProvider().exemplarFilter().trim().toLowerCase(Locale.ROOT)) {
                case "always_off" -> builder.setExemplarFilter(ExemplarFilter.alwaysOff());
                case "always_on" -> builder.setExemplarFilter(ExemplarFilter.alwaysOn());
                case "trace_based" -> builder.setExemplarFilter(ExemplarFilter.traceBased());
                default -> {
                    // Use default exemplar filter
                }
            }
        }

        // Views
        if (doc != null && doc.meterProvider() != null && doc.meterProvider().views() != null) {
            for (DeclarativeConfig.ViewCfg vc : doc.meterProvider().views()) {
                registerView(builder, vc);
            }
        }

        return builder.build();
    }

    private static CardinalityLimitSelector buildCardinalityLimitSelector(DeclarativeConfig.CardinalityLimitCfg cl) {
        CardinalityLimitSelector fallback = CardinalityLimitSelector.defaultCardinalityLimitSelector();
        return type -> {
            Integer specific = switch (type) {
                case COUNTER -> cl.counter();
                case UP_DOWN_COUNTER -> cl.upDownCounter();
                case HISTOGRAM -> cl.histogram();
                case GAUGE -> cl.gauge();
                case OBSERVABLE_COUNTER -> cl.observableCounter();
                case OBSERVABLE_UP_DOWN_COUNTER -> cl.observableUpDownCounter();
                case OBSERVABLE_GAUGE -> cl.observableGauge();
            };
            if (specific != null) {
                return specific;
            }
            if (cl.defaultLimit() != null) {
                return cl.defaultLimit();
            }
            return fallback.getCardinalityLimit(type);
        };
    }

    private static void registerView(SdkMeterProviderBuilder builder, DeclarativeConfig.ViewCfg vc) {
        DeclarativeConfig.ViewSelectorCfg sel = vc.selector();
        DeclarativeConfig.ViewStreamCfg st = vc.stream();

        InstrumentSelectorBuilder isb = InstrumentSelector.builder();
        boolean hasCriterion = false;
        if (sel != null) {
            if (sel.instrumentName() != null && !sel.instrumentName().isEmpty()) {
                isb.setName(sel.instrumentName());
                hasCriterion = true;
            }
            if (sel.instrumentType() != null && !sel.instrumentType().isEmpty()) {
                InstrumentType it = parseInstrumentType(sel.instrumentType());
                if (it != null) {
                    isb.setType(it);
                    hasCriterion = true;
                }
            }
            if (sel.unit() != null && !sel.unit().isEmpty()) {
                isb.setUnit(sel.unit());
                hasCriterion = true;
            }
            if (sel.meterName() != null && !sel.meterName().isEmpty()) {
                isb.setMeterName(sel.meterName());
                hasCriterion = true;
            }
            if (sel.meterVersion() != null && !sel.meterVersion().isEmpty()) {
                isb.setMeterVersion(sel.meterVersion());
                hasCriterion = true;
            }
            if (sel.meterSchemaUrl() != null && !sel.meterSchemaUrl().isEmpty()) {
                isb.setMeterSchemaUrl(sel.meterSchemaUrl());
                hasCriterion = true;
            }
        }
        if (!hasCriterion) {
            isb.setName("*");
        }

        ViewBuilder vb = View.builder();
        if (st != null) {
            if (st.name() != null && !st.name().isEmpty()) {
                vb.setName(st.name());
            }
            if (st.description() != null && !st.description().isEmpty()) {
                vb.setDescription(st.description());
            }
            if (st.attributeKeys() != null) {
                List<String> inc = st.attributeKeys().included() != null ? st.attributeKeys().included() : List.of();
                List<String> exc = st.attributeKeys().excluded() != null ? st.attributeKeys().excluded() : List.of();
                Predicate<String> filter = key -> {
                    if (!inc.isEmpty()) {
                        boolean matched = false;
                        for (String pat : inc) {
                            if (DeclarativeConfig.matchGlob(pat, key, false)) {
                                matched = true;
                                break;
                            }
                        }
                        if (!matched) {
                            return false;
                        }
                    }
                    for (String pat : exc) {
                        if (DeclarativeConfig.matchGlob(pat, key, false)) {
                            return false;
                        }
                    }
                    return true;
                };
                vb.setAttributeFilter(filter);
            }
            if (st.aggregation() != null) {
                vb.setAggregation(compileAggregation(st.aggregation()));
            }
            if (st.aggregationCardinalityLimit() != null) {
                vb.setCardinalityLimit(st.aggregationCardinalityLimit());
            }
        }

        builder.registerView(isb.build(), vb.build());
    }

    private static InstrumentType parseInstrumentType(String raw) {
        return switch (raw.trim().toLowerCase(Locale.ROOT)) {
            case "counter" -> InstrumentType.COUNTER;
            case "up_down_counter" -> InstrumentType.UP_DOWN_COUNTER;
            case "histogram" -> InstrumentType.HISTOGRAM;
            case "gauge" -> InstrumentType.GAUGE;
            case "observable_counter" -> InstrumentType.OBSERVABLE_COUNTER;
            case "observable_up_down_counter" -> InstrumentType.OBSERVABLE_UP_DOWN_COUNTER;
            case "observable_gauge" -> InstrumentType.OBSERVABLE_GAUGE;
            default -> null;
        };
    }

    private static Aggregation compileAggregation(DeclarativeConfig.ViewAggregationCfg a) {
        if (a.drop()) {
            return Aggregation.drop();
        }
        if (a.sum()) {
            return Aggregation.sum();
        }
        if (a.lastValue()) {
            return Aggregation.lastValue();
        }
        if (a.explicitBucketHistogram() != null) {
            DeclarativeConfig.ExplicitHistogramCfg cfg = a.explicitBucketHistogram();
            ExplicitBucketHistogramOptions.Builder ob = ExplicitBucketHistogramOptions.builder();
            if (cfg.boundaries() != null) {
                ob.setBucketBoundaries(cfg.boundaries());
            }
            if (cfg.recordMinMax() != null) {
                ob.setRecordMinMax(cfg.recordMinMax());
            }
            return Aggregation.explicitBucketHistogram(ob.build());
        }
        if (a.base2ExponentialBucketHistogram() != null) {
            DeclarativeConfig.ExponentialHistCfg cfg = a.base2ExponentialBucketHistogram();
            Base2ExponentialHistogramOptions.Builder ob = Base2ExponentialHistogramOptions.builder()
                    .setMaxBuckets(cfg.maxSize() != null ? cfg.maxSize() : 160)
                    .setMaxScale(cfg.maxScale() != null ? cfg.maxScale() : 20);
            if (cfg.recordMinMax() != null) {
                ob.setRecordMinMax(cfg.recordMinMax());
            }
            return Aggregation.base2ExponentialBucketHistogram(ob.build());
        }
        return Aggregation.defaultAggregation();
    }

    public static SdkLoggerProvider buildReferenceLoggerProvider(
            Resource res, DeclarativeConfig.Document doc, LogRecordExporter exp) {
        SdkLoggerProviderBuilder builder = SdkLoggerProvider.builder().setResource(res);

        // Log attribute limits: global attribute_limits first, then logger_provider.limits overrides.
        LogLimitsBuilder lb = LogLimits.builder();
        boolean hasLimits = false;
        if (doc != null && doc.attributeLimits() != null) {
            if (doc.attributeLimits().attributeCountLimit() != null) {
                lb.setMaxNumberOfAttributes(doc.attributeLimits().attributeCountLimit());
                hasLimits = true;
            }
            if (doc.attributeLimits().attributeValueLengthLimit() != null) {
                lb.setMaxAttributeValueLength(doc.attributeLimits().attributeValueLengthLimit());
                hasLimits = true;
            }
        }
        if (doc != null && doc.loggerProvider() != null && doc.loggerProvider().limits() != null) {
            DeclarativeConfig.LogLimitsCfg ll = doc.loggerProvider().limits();
            if (ll.attributeCountLimit() != null) {
                lb.setMaxNumberOfAttributes(ll.attributeCountLimit());
                hasLimits = true;
            }
            if (ll.attributeValueLengthLimit() != null) {
                lb.setMaxAttributeValueLength(ll.attributeValueLengthLimit());
                hasLimits = true;
            }
        }
        if (hasLimits) {
            LogLimits built = lb.build();
            builder.setLogLimits(() -> built);
        }

        boolean useSimple = false;
        BatchLogRecordProcessorBuilder blp = BatchLogRecordProcessor.builder(exp)
                .setScheduleDelay(Duration.ofMillis(100));
        if (doc != null
                && doc.loggerProvider() != null
                && doc.loggerProvider().processors() != null
                && !doc.loggerProvider().processors().isEmpty()) {
            DeclarativeConfig.ProcessorUnion p = doc.loggerProvider().processors().get(0);
            if (p.simple()) {
                useSimple = true;
            } else if (p.batch() != null) {
                DeclarativeConfig.BatchProcessorCfg b = p.batch();
                if (b.scheduleDelay() != null && b.scheduleDelay() > 0) {
                    blp.setScheduleDelay(Duration.ofMillis(b.scheduleDelay()));
                }
                if (b.exportTimeout() != null && b.exportTimeout() > 0) {
                    blp.setExporterTimeout(Duration.ofMillis(b.exportTimeout()));
                }
                if (b.maxQueueSize() != null && b.maxQueueSize() > 0) {
                    blp.setMaxQueueSize(b.maxQueueSize());
                }
                if (b.maxExportBatchSize() != null && b.maxExportBatchSize() > 0) {
                    blp.setMaxExportBatchSize(b.maxExportBatchSize());
                }
            }
        }

        LogRecordProcessor proc = useSimple ? SimpleLogRecordProcessor.create(exp) : blp.build();
        if (doc != null && doc.loggerProvider() != null) {
            DeclarativeConfig.LoggerConfiguratorCfg cfg = doc.loggerProvider().effectiveConfigurator();
            if (cfg != null) {
                proc = new LoggerConfiguratorProcessor(proc, cfg);
            }
        }
        builder.addLogRecordProcessor(proc);
        return builder.build();
    }

    /**
     * Implements OTel 1.0 LoggerConfigurator filtering semantics on top of an upstream
     * {@link LogRecordProcessor} for the Reference Java SDK.
     */
    private static final class LoggerConfiguratorProcessor implements LogRecordProcessor {
        private record ResolvedRule(boolean enabled, int minSeverityNum, boolean traceBased) {}
        private record NamedRule(String pattern, ResolvedRule rule) {}

        private final LogRecordProcessor next;
        private final ResolvedRule defaultRule;
        private final List<NamedRule> rules;

        LoggerConfiguratorProcessor(LogRecordProcessor next, DeclarativeConfig.LoggerConfiguratorCfg cfg) {
            this.next = next;
            this.defaultRule = resolveRule(cfg.defaultConfig());
            this.rules = new ArrayList<>();
            if (cfg.loggers() != null) {
                for (DeclarativeConfig.NamedLoggerRule lr : cfg.loggers()) {
                    this.rules.add(new NamedRule(lr.name(), resolveRule(lr.config())));
                }
            }
        }

        private static ResolvedRule resolveRule(DeclarativeConfig.LoggerRuleCfg r) {
            boolean enabled = true;
            int minSev = 0;
            boolean traceBased = false;
            if (r != null) {
                if (r.enabled() != null) {
                    enabled = r.enabled();
                }
                Severity parsed = DeclarativeConfig.parseSeverity(r.minimumSeverityRaw());
                if (parsed != null) {
                    minSev = parsed.getSeverityNumber();
                }
                if (r.traceBased() != null) {
                    traceBased = r.traceBased();
                }
            }
            return new ResolvedRule(enabled, minSev, traceBased);
        }

        private ResolvedRule ruleFor(String scopeName) {
            for (NamedRule r : rules) {
                if (DeclarativeConfig.matchGlob(r.pattern(), scopeName, false)) {
                    return r.rule();
                }
            }
            return defaultRule;
        }

        @Override
        public void onEmit(Context context, ReadWriteLogRecord logRecord) {
            String scopeName = logRecord.getInstrumentationScopeInfo().getName();
            ResolvedRule r = ruleFor(scopeName);
            if (!r.enabled()) {
                return;
            }
            Severity sev = logRecord.getSeverity();
            int sevNum = sev != null ? sev.getSeverityNumber() : 0;
            // Per OTel Logs spec: UNSPECIFIED (0) bypasses minimum_severity filtering.
            if (r.minSeverityNum() > 0 && sevNum > 0 && sevNum < r.minSeverityNum()) {
                return;
            }
            if (r.traceBased()) {
                SpanContext sc = logRecord.getSpanContext();
                if (sc == null || !sc.isValid()) {
                    Span s = context != null ? Span.fromContextOrNull(context) : null;
                    if (s != null) {
                        sc = s.getSpanContext();
                    }
                }
                if (sc != null && sc.isValid() && !sc.isSampled()) {
                    return;
                }
            }
            next.onEmit(context, logRecord);
        }

        @Override
        public CompletableResultCode shutdown() {
            return next.shutdown();
        }

        @Override
        public CompletableResultCode forceFlush() {
            return next.forceFlush();
        }
    }

    private static DeclarativeConfig.Document defaultConfigForScenario(String id) {
        String yaml = switch (id) {
            case "B5" -> """
                    file_format: "1.0"
                    attribute_limits:
                      attribute_value_length_limit: 8
                    tracer_provider:
                      limits:
                        attribute_count_limit: 3
                        event_count_limit: 2
                        link_count_limit: 2
                        event_attribute_count_limit: 2
                        link_attribute_count_limit: 2
                    """;
            case "B6_post_sample_off" -> """
                    file_format: "1.0"
                    tracer_provider:
                      sampler:
                        always_off: {}
                    """;
            case "B7" -> """
                    file_format: "1.0"
                    tracer_provider:
                      processors:
                        - batch:
                            schedule_delay: 5000
                            max_export_batch_size: 16
                    """;
            case "C5" -> """
                    file_format: "1.0"
                    meter_provider:
                      views:
                        - selector:
                            instrument_name: "exp.latency*"
                          stream:
                            aggregation:
                              base2_exponential_bucket_histogram:
                                max_size: 20
                                max_scale: 20
                                record_min_max: true
                    """;
            case "D2" -> """
                    file_format: "1.0"
                    meter_provider:
                      readers:
                        - periodic:
                            exporter:
                              otlp_grpc:
                                temporality_preference: delta
                      views:
                        - selector:
                            instrument_name: "d2.exp_hist"
                          stream:
                            aggregation:
                              base2_exponential_bucket_histogram:
                                max_size: 20
                                max_scale: 20
                                record_min_max: true
                    """;
            case "D3" -> """
                    file_format: "1.0"
                    meter_provider:
                      readers:
                        - periodic:
                            exporter:
                              otlp_grpc:
                                temporality_preference: low_memory
                    """;
            case "E1" -> """
                    file_format: "1.0"
                    meter_provider:
                      views:
                        - selector:
                            instrument_name: "http.server.*"
                          stream:
                            name: "http.server.renamed"
                            description: "Renamed via wildcard view"
                        - selector:
                            instrument_name: "db.?.time"
                            unit: "ms"
                          stream:
                            name: "db.query.time_ms"
                            description: "Matched single-char glob and unit"
                        - selector:
                            instrument_type: counter
                            meter_name: "e1.special.meter"
                            meter_version: "2.0.0"
                            meter_schema_url: "https://opentelemetry.io/schemas/1.28.0"
                          stream:
                            name: "e1.meter.matched"
                            description: "Matched by full meter identity"
                    """;
            case "E2" -> """
                    file_format: "1.0"
                    meter_provider:
                      views:
                        - selector:
                            instrument_name: "internal.debug.*"
                          stream:
                            aggregation:
                              drop: {}
                        - selector:
                            instrument_name: "rpc.duration"
                          stream:
                            name: "rpc.duration.explicit"
                            aggregation:
                              explicit_bucket_histogram:
                                boundaries: [10.0, 50.0, 100.0]
                                record_min_max: true
                        - selector:
                            instrument_name: "rpc.duration"
                          stream:
                            name: "rpc.duration.exp"
                            aggregation:
                              base2_exponential_bucket_histogram:
                                max_size: 20
                                max_scale: 20
                                record_min_max: true
                    """;
            case "E3" -> """
                    file_format: "1.0"
                    meter_provider:
                      views:
                        - selector:
                            instrument_name: "http.requests"
                          stream:
                            attribute_keys:
                              included: ["http.method", "http.status_code", "tenant"]
                              excluded: ["tenant"]
                    """;
            case "E4" -> """
                    file_format: "1.0"
                    meter_provider:
                      views:
                        - selector:
                            instrument_name: "e4.hist.custom"
                          stream:
                            aggregation:
                              explicit_bucket_histogram:
                                boundaries: [1.0, 10.0, 100.0]
                                record_min_max: false
                        - selector:
                            instrument_name: "e4.hist.as_sum"
                          stream:
                            aggregation:
                              sum: {}
                        - selector:
                            instrument_name: "e4.hist.empty_bounds"
                          stream:
                            aggregation:
                              explicit_bucket_histogram:
                                boundaries: []
                                record_min_max: true
                    """;
            case "E5" -> """
                    file_format: "1.0"
                    meter_provider:
                      readers:
                        - periodic:
                            cardinality_limits:
                              default: 5
                      views:
                        - selector:
                            instrument_name: "e5.view_limited"
                          stream:
                            aggregation_cardinality_limit: 3
                    """;
            case "F1_always_off" -> "file_format: \"1.0\"\nmeter_provider:\n  exemplar_filter: always_off\n";
            case "F1_always_on" -> "file_format: \"1.0\"\nmeter_provider:\n  exemplar_filter: always_on\n";
            case "F1_trace_based" -> "file_format: \"1.0\"\nmeter_provider:\n  exemplar_filter: trace_based\n";
            case "F2" -> """
                    file_format: "1.0"
                    meter_provider:
                      exemplar_filter: trace_based
                      views:
                        - selector:
                            instrument_name: "f2.http.requests"
                          stream:
                            attribute_keys:
                              included: ["http.method"]
                    """;
            case "F3" -> """
                    file_format: "1.0"
                    meter_provider:
                      exemplar_filter: trace_based
                      views:
                        - selector:
                            instrument_name: "f3.explicit_hist"
                          stream:
                            aggregation:
                              explicit_bucket_histogram:
                                boundaries: [10.0, 50.0, 100.0]
                                record_min_max: true
                        - selector:
                            instrument_name: "f3.exp_hist"
                          stream:
                            aggregation:
                              base2_exponential_bucket_histogram:
                                max_size: 20
                                max_scale: 20
                                record_min_max: true
                    """;
            case "G3" -> """
                    file_format: "1.0"
                    logger_provider:
                      logger_configurator:
                        default_config:
                          minimum_severity: info
                        loggers:
                          - name: "noisy.*"
                            config: { enabled: false }
                          - name: "audit.*"
                            config: { minimum_severity: debug }
                          - name: "sampled.*"
                            config: { trace_based: true }
                    """;
            case "G4" -> """
                    file_format: "1.0"
                    logger_provider:
                      limits:
                        attribute_count_limit: 2
                        attribute_value_length_limit: 8
                    """;
            case "H1_disabled" -> "file_format: \"1.0\"\ndisabled: true\n";
            default -> null;
        };
        return yaml != null ? DeclarativeConfig.parse(yaml, k -> null) : null;
    }

    private static void sleepUninterruptibly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
