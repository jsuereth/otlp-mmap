package com.github.jsuereth.otlp.mmap.equivalence.config;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.logs.Severity;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.nodes.MappingNode;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.NodeTuple;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.SequenceNode;
import org.yaml.snakeyaml.nodes.Tag;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * Parses OpenTelemetry Declarative Configuration ("1.0") YAML files with OTel-compliant
 * single-pass AST scalar environment variable substitution ({@code ${VAR:-default}} and {@code $$}),
 * type coercion, {@code attributes_list} percent-decoding, severity parsing, and glob matching.
 */
public final class DeclarativeConfig {

    private DeclarativeConfig() {}

    public record Document(
            String fileFormat,
            Boolean disabled,
            ResourceConfig resource,
            AttributeLimits attributeLimits,
            TracerProviderCfg tracerProvider,
            MeterProviderCfg meterProvider,
            LoggerProviderCfg loggerProvider,
            DistributionConfig distribution) {}

    public record ResourceConfig(
            List<AttributeEntry> attributes,
            String attributesList,
            String schemaUrl) {

        /**
         * Parses {@code resource.attributes_list} and {@code resource.attributes} with structured
         * {@code attributes} taking precedence over {@code attributes_list} per OTel 1.0 spec.
         */
        public Attributes parseResourceAttributes() {
            Map<String, AttrSetter> ordered = new LinkedHashMap<>();

            // 1. attributes_list (comma-separated key=value with RFC 3986 percent-decoding)
            if (attributesList != null && !attributesList.isBlank()) {
                for (String rawPair : attributesList.split(",", -1)) {
                    String pair = rawPair.trim();
                    if (pair.isEmpty()) {
                        continue;
                    }
                    int eq = pair.indexOf('=');
                    if (eq <= 0) {
                        continue;
                    }
                    String k = pair.substring(0, eq).trim();
                    String v = percentDecode(pair.substring(eq + 1).trim());
                    if (!k.isEmpty()) {
                        ordered.put(k, b -> b.put(k, v));
                    }
                }
            }

            // 2. structured attributes (higher precedence than attributes_list)
            if (attributes != null) {
                for (AttributeEntry entry : attributes) {
                    if (entry == null || entry.name() == null || entry.name().isEmpty() || entry.valueNode() == null) {
                        continue;
                    }
                    if (entry.valueNode() instanceof ScalarNode sn && Tag.NULL.equals(sn.getTag())) {
                        continue;
                    }
                    AttrSetter setter = entryToSetter(entry);
                    if (setter != null) {
                        ordered.put(entry.name(), setter);
                    }
                }
            }

            AttributesBuilder ab = Attributes.builder();
            for (AttrSetter setter : ordered.values()) {
                setter.apply(ab);
            }
            return ab.build();
        }
    }

    @FunctionalInterface
    private interface AttrSetter {
        void apply(AttributesBuilder builder);
    }

    public record AttributeEntry(String name, Node valueNode, String type) {}

    public record AttributeLimits(Integer attributeValueLengthLimit, Integer attributeCountLimit) {}

    public record TracerProviderCfg(
            SpanLimitsCfg limits,
            SamplerUnionCfg sampler,
            List<ProcessorUnion> processors) {}

    public record SpanLimitsCfg(
            Integer attributeValueLengthLimit,
            Integer attributeCountLimit,
            Integer eventCountLimit,
            Integer linkCountLimit,
            Integer eventAttributeCountLimit,
            Integer linkAttributeCountLimit) {}

    public record SamplerUnionCfg(
            boolean alwaysOn,
            boolean alwaysOff,
            Double traceIdRatioBased,
            ParentBasedCfg parentBased) {}

    public record ParentBasedCfg(
            SamplerUnionCfg root,
            SamplerUnionCfg remoteParentSampled,
            SamplerUnionCfg remoteParentNotSampled,
            SamplerUnionCfg localParentSampled,
            SamplerUnionCfg localParentNotSampled) {}

    public record ProcessorUnion(BatchProcessorCfg batch, boolean simple) {}

    public record BatchProcessorCfg(
            Integer scheduleDelay,
            Integer exportTimeout,
            Integer maxQueueSize,
            Integer maxExportBatchSize) {}

    public record MeterProviderCfg(
            String exemplarFilter,
            List<MetricReaderCfg> readers,
            List<ViewCfg> views) {}

    public record MetricReaderCfg(PeriodicReaderCfg periodic) {}

    public record PeriodicReaderCfg(
            Integer interval,
            Integer timeout,
            ExporterUnionCfg exporter,
            CardinalityLimitCfg cardinalityLimits) {}

    public record ExporterUnionCfg(OtlpGrpcExporterCfg otlpGrpc, OtlpGrpcExporterCfg otapGrpc) {}

    public record OtlpGrpcExporterCfg(
            String endpoint,
            String temporalityPreference,
            String defaultHistogramAggregation) {}

    public record CardinalityLimitCfg(
            Integer defaultLimit,
            Integer counter,
            Integer upDownCounter,
            Integer histogram,
            Integer gauge,
            Integer observableCounter,
            Integer observableUpDownCounter,
            Integer observableGauge) {}

    public record ViewCfg(ViewSelectorCfg selector, ViewStreamCfg stream) {}

    public record ViewSelectorCfg(
            String instrumentName,
            String instrumentType,
            String unit,
            String meterName,
            String meterVersion,
            String meterSchemaUrl) {}

    public record ViewStreamCfg(
            String name,
            String description,
            ViewAggregationCfg aggregation,
            Integer aggregationCardinalityLimit,
            IncludeExcludeCfg attributeKeys) {}

    public record IncludeExcludeCfg(List<String> included, List<String> excluded) {}

    public record ViewAggregationCfg(
            boolean defaultAgg,
            boolean drop,
            boolean sum,
            boolean lastValue,
            ExplicitHistogramCfg explicitBucketHistogram,
            ExponentialHistCfg base2ExponentialBucketHistogram) {}

    public record ExplicitHistogramCfg(List<Double> boundaries, Boolean recordMinMax) {}

    public record ExponentialHistCfg(Integer maxSize, Integer maxScale, Boolean recordMinMax) {}

    public record LoggerProviderCfg(
            LogLimitsCfg limits,
            List<ProcessorUnion> processors,
            LoggerConfiguratorCfg loggerConfiguratorDev,
            LoggerConfiguratorCfg loggerConfigurator) {
        public LoggerConfiguratorCfg effectiveConfigurator() {
            return loggerConfiguratorDev != null ? loggerConfiguratorDev : loggerConfigurator;
        }
    }

    public record LogLimitsCfg(Integer attributeValueLengthLimit, Integer attributeCountLimit) {}

    public record LoggerConfiguratorCfg(LoggerRuleCfg defaultConfig, List<NamedLoggerRule> loggers) {}

    public record NamedLoggerRule(String name, LoggerRuleCfg config) {}

    public record LoggerRuleCfg(Boolean enabled, String minimumSeverityRaw, Boolean traceBased) {}

    public record DistributionConfig(OtlpMmapDistConfig otlpMmap) {}

    public record OtlpMmapDistConfig(
            Boolean sharedSdkConfig,
            String resourceMergeMode,
            Boolean allowCollectorPostSampling,
            Integer shutdownDrainGraceMs) {}

    public static Document loadFile(Path path) throws IOException {
        String raw = Files.readString(path, StandardCharsets.UTF_8);
        return parse(raw, System::getenv);
    }

    public static Document parse(String yamlContent, Function<String, String> envLookup) {
        LoaderOptions opts = new LoaderOptions();
        Yaml yaml = new Yaml(opts);
        Node root = yaml.compose(new StringReader(yamlContent));
        if (root == null) {
            return new Document("", null, null, null, null, null, null, null);
        }
        Node substituted = substituteNode(root, envLookup);
        if (!(substituted instanceof MappingNode map)) {
            throw new IllegalArgumentException("Expected YAML mapping at document root");
        }
        return decodeDocument(map);
    }

    // ---- AST Single-Pass Environment Variable Substitution ----

    private static Node substituteNode(Node node, Function<String, String> lookup) {
        if (node == null) {
            return null;
        }
        if (node instanceof SequenceNode seq) {
            List<Node> updated = new ArrayList<>(seq.getValue().size());
            for (Node child : seq.getValue()) {
                updated.add(substituteNode(child, lookup));
            }
            return new SequenceNode(seq.getTag(), updated, seq.getFlowStyle());
        }
        if (node instanceof MappingNode map) {
            List<NodeTuple> tuples = new ArrayList<>(map.getValue().size());
            for (NodeTuple t : map.getValue()) {
                // Only substitute values; mapping keys remain literal.
                tuples.add(new NodeTuple(t.getKeyNode(), substituteNode(t.getValueNode(), lookup)));
            }
            return new MappingNode(map.getTag(), tuples, map.getFlowStyle());
        }
        if (node instanceof ScalarNode sn) {
            String raw = sn.getValue();
            if (raw == null || raw.indexOf('$') < 0) {
                return sn;
            }
            DumperOptions.ScalarStyle style = sn.getScalarStyle();
            boolean wasQuoted = style == DumperOptions.ScalarStyle.DOUBLE_QUOTED
                    || style == DumperOptions.ScalarStyle.SINGLE_QUOTED;
            SubResult res = substituteString(raw, lookup);
            if (res.resolvedNull() && !wasQuoted) {
                return new ScalarNode(
                        Tag.NULL, "", sn.getStartMark(), sn.getEndMark(), DumperOptions.ScalarStyle.PLAIN);
            }
            Tag tag = wasQuoted ? Tag.STR : inferScalarTag(res.value());
            return new ScalarNode(tag, res.value(), sn.getStartMark(), sn.getEndMark(), style);
        }
        return node;
    }

    private record SubResult(String value, boolean resolvedNull) {}

    static Tag inferScalarTag(String s) {
        if ("true".equals(s) || "false".equals(s)) {
            return Tag.BOOL;
        }
        if ("null".equals(s) || "~".equals(s) || s.isEmpty()) {
            return Tag.NULL;
        }
        try {
            Long.parseLong(s);
            return Tag.INT;
        } catch (NumberFormatException ignored) {
            // Fall through to double/string check
        }
        try {
            double d = Double.parseDouble(s);
            if (Double.isFinite(d)) {
                return Tag.FLOAT;
            }
        } catch (NumberFormatException ignored) {
            // Fall through to string
        }
        return Tag.STR;
    }

    private static SubResult substituteString(String in, Function<String, String> lookup) {
        StringBuilder b = new StringBuilder(in.length());
        int i = 0;
        boolean allNull = true;
        boolean sawExpr = false;

        while (i < in.length()) {
            char c = in.charAt(i);
            if (c != '$') {
                allNull = false;
                b.append(c);
                i++;
                continue;
            }
            if (i + 1 < in.length() && in.charAt(i + 1) == '$') {
                allNull = false;
                b.append('$');
                i += 2;
                continue;
            }
            if (i + 1 < in.length() && in.charAt(i + 1) == '{') {
                int end = in.indexOf('}', i + 2);
                if (end >= 0) {
                    String expr = in.substring(i + 2, end);
                    String name = expr;
                    String defVal = "";
                    boolean hasDef = false;
                    int sep = expr.indexOf(":-");
                    if (sep >= 0) {
                        name = expr.substring(0, sep);
                        defVal = expr.substring(sep + 2);
                        hasDef = true;
                    }
                    if (isValidEnvName(name)) {
                        sawExpr = true;
                        String val = lookup.apply(name);
                        if (val != null && !val.isEmpty()) {
                            allNull = false;
                            b.append(val);
                        } else if (hasDef) {
                            allNull = false;
                            b.append(defVal);
                        } else if (val != null) {
                            // Explicitly set to empty string: keep empty, not null if part of larger string
                            if (in.length() > (end - i) + 1) {
                                allNull = false;
                            }
                        }
                        i = end + 1;
                        continue;
                    }
                }
            }
            allNull = false;
            b.append(c);
            i++;
        }

        return new SubResult(b.toString(), sawExpr && allNull && b.isEmpty());
    }

    private static boolean isValidEnvName(String name) {
        if (name.isEmpty()) {
            return false;
        }
        for (int idx = 0; idx < name.length(); idx++) {
            char ch = name.charAt(idx);
            if (idx == 0) {
                if (!(ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z'))) {
                    return false;
                }
            } else {
                if (!(ch == '_' || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9'))) {
                    return false;
                }
            }
        }
        return true;
    }

    // ---- AST Decoding ----

    private static Map<String, Node> asMap(Node n) {
        if (!(n instanceof MappingNode mn)) {
            return Map.of();
        }
        Map<String, Node> out = new LinkedHashMap<>();
        for (NodeTuple t : mn.getValue()) {
            if (t.getKeyNode() instanceof ScalarNode k) {
                out.put(k.getValue(), t.getValueNode());
            }
        }
        return out;
    }

    private static String asString(Node n) {
        if (n instanceof ScalarNode sn && !Tag.NULL.equals(sn.getTag())) {
            return sn.getValue();
        }
        return null;
    }

    private static Boolean asBoolean(Node n) {
        String s = asString(n);
        if (s == null) {
            return null;
        }
        String lower = s.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(lower)) {
            return Boolean.TRUE;
        }
        if ("false".equals(lower)) {
            return Boolean.FALSE;
        }
        return null;
    }

    private static Integer asInt(Node n) {
        String s = asString(n);
        if (s == null || s.isBlank()) {
            return null;
        }
        return Integer.parseInt(s.trim());
    }

    private static Double asDouble(Node n) {
        String s = asString(n);
        if (s == null || s.isBlank()) {
            return null;
        }
        return Double.parseDouble(s.trim());
    }

    private static List<String> asStringList(Node n) {
        if (!(n instanceof SequenceNode seq)) {
            return List.of();
        }
        List<String> out = new ArrayList<>(seq.getValue().size());
        for (Node item : seq.getValue()) {
            String s = asString(item);
            if (s != null) {
                out.add(s);
            }
        }
        return out;
    }

    private static List<Double> asDoubleList(Node n) {
        if (!(n instanceof SequenceNode seq)) {
            return null;
        }
        List<Double> out = new ArrayList<>(seq.getValue().size());
        for (Node item : seq.getValue()) {
            Double d = asDouble(item);
            if (d != null) {
                out.add(d);
            }
        }
        return out;
    }

    private static Document decodeDocument(MappingNode root) {
        Map<String, Node> m = asMap(root);
        String fileFormat = asString(m.get("file_format"));
        Boolean disabled = asBoolean(m.get("disabled"));
        ResourceConfig resource = m.containsKey("resource") ? decodeResource(m.get("resource")) : null;
        AttributeLimits attrLimits = m.containsKey("attribute_limits") ? decodeAttributeLimits(m.get("attribute_limits")) : null;
        TracerProviderCfg tp = m.containsKey("tracer_provider") ? decodeTracerProvider(m.get("tracer_provider")) : null;
        MeterProviderCfg mp = m.containsKey("meter_provider") ? decodeMeterProvider(m.get("meter_provider")) : null;
        LoggerProviderCfg lp = m.containsKey("logger_provider") ? decodeLoggerProvider(m.get("logger_provider")) : null;
        DistributionConfig dist = m.containsKey("distribution") ? decodeDistribution(m.get("distribution")) : null;
        return new Document(fileFormat, disabled, resource, attrLimits, tp, mp, lp, dist);
    }

    private static ResourceConfig decodeResource(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        List<AttributeEntry> attrs = new ArrayList<>();
        if (m.get("attributes") instanceof SequenceNode seq) {
            for (Node item : seq.getValue()) {
                Map<String, Node> em = asMap(item);
                String name = asString(em.get("name"));
                Node val = em.get("value");
                String type = asString(em.get("type"));
                attrs.add(new AttributeEntry(name, val, type));
            }
        }
        return new ResourceConfig(attrs, asString(m.get("attributes_list")), asString(m.get("schema_url")));
    }

    private static AttributeLimits decodeAttributeLimits(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        return new AttributeLimits(
                asInt(m.get("attribute_value_length_limit")),
                asInt(m.get("attribute_count_limit")));
    }

    private static TracerProviderCfg decodeTracerProvider(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        SpanLimitsCfg limits = null;
        if (m.get("limits") instanceof MappingNode lm) {
            Map<String, Node> lmap = asMap(lm);
            limits = new SpanLimitsCfg(
                    asInt(lmap.get("attribute_value_length_limit")),
                    asInt(lmap.get("attribute_count_limit")),
                    asInt(lmap.get("event_count_limit")),
                    asInt(lmap.get("link_count_limit")),
                    asInt(lmap.get("event_attribute_count_limit")),
                    asInt(lmap.get("link_attribute_count_limit")));
        }
        SamplerUnionCfg sampler = decodeSampler(m.get("sampler"));
        List<ProcessorUnion> procs = decodeProcessors(m.get("processors"));
        return new TracerProviderCfg(limits, sampler, procs);
    }

    private static SamplerUnionCfg decodeSampler(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        boolean alwaysOn = m.containsKey("always_on");
        boolean alwaysOff = m.containsKey("always_off");
        Double ratio = null;
        if (m.get("trace_id_ratio_based") instanceof MappingNode rm) {
            Double r = asDouble(asMap(rm).get("ratio"));
            ratio = r != null ? r : 1.0d;
        }
        ParentBasedCfg pb = null;
        if (m.get("parent_based") instanceof MappingNode pm) {
            Map<String, Node> pmap = asMap(pm);
            pb = new ParentBasedCfg(
                    decodeSampler(pmap.get("root")),
                    decodeSampler(pmap.get("remote_parent_sampled")),
                    decodeSampler(pmap.get("remote_parent_not_sampled")),
                    decodeSampler(pmap.get("local_parent_sampled")),
                    decodeSampler(pmap.get("local_parent_not_sampled")));
        }
        return new SamplerUnionCfg(alwaysOn, alwaysOff, ratio, pb);
    }

    private static List<ProcessorUnion> decodeProcessors(Node n) {
        if (!(n instanceof SequenceNode seq)) {
            return List.of();
        }
        List<ProcessorUnion> out = new ArrayList<>();
        for (Node item : seq.getValue()) {
            Map<String, Node> m = asMap(item);
            BatchProcessorCfg batch = null;
            if (m.get("batch") instanceof MappingNode bm) {
                Map<String, Node> bmap = asMap(bm);
                batch = new BatchProcessorCfg(
                        asInt(bmap.get("schedule_delay")),
                        asInt(bmap.get("export_timeout")),
                        asInt(bmap.get("max_queue_size")),
                        asInt(bmap.get("max_export_batch_size")));
            }
            boolean simple = m.containsKey("simple");
            out.add(new ProcessorUnion(batch, simple));
        }
        return out;
    }

    private static MeterProviderCfg decodeMeterProvider(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        String exemplarFilter = asString(m.get("exemplar_filter"));

        List<MetricReaderCfg> readers = new ArrayList<>();
        if (m.get("readers") instanceof SequenceNode rseq) {
            for (Node item : rseq.getValue()) {
                Map<String, Node> rm = asMap(item);
                PeriodicReaderCfg periodic = null;
                if (rm.get("periodic") instanceof MappingNode pm) {
                    Map<String, Node> pmap = asMap(pm);
                    ExporterUnionCfg exp = null;
                    if (pmap.get("exporter") instanceof MappingNode em) {
                        Map<String, Node> emap = asMap(em);
                        exp = new ExporterUnionCfg(
                                decodeOtlpGrpcExporter(emap.get("otlp_grpc")),
                                decodeOtlpGrpcExporter(emap.get("otap_grpc")));
                    }
                    CardinalityLimitCfg cl = decodeCardinalityLimits(pmap.get("cardinality_limits"));
                    periodic = new PeriodicReaderCfg(
                            asInt(pmap.get("interval")),
                            asInt(pmap.get("timeout")),
                            exp,
                            cl);
                }
                readers.add(new MetricReaderCfg(periodic));
            }
        }

        List<ViewCfg> views = new ArrayList<>();
        if (m.get("views") instanceof SequenceNode vseq) {
            for (Node item : vseq.getValue()) {
                Map<String, Node> vm = asMap(item);
                Map<String, Node> sel = asMap(vm.get("selector"));
                ViewSelectorCfg selector = new ViewSelectorCfg(
                        asString(sel.get("instrument_name")),
                        asString(sel.get("instrument_type")),
                        asString(sel.get("unit")),
                        asString(sel.get("meter_name")),
                        asString(sel.get("meter_version")),
                        asString(sel.get("meter_schema_url")));

                Map<String, Node> st = asMap(vm.get("stream"));
                IncludeExcludeCfg attrKeys = null;
                if (st.get("attribute_keys") instanceof MappingNode akm) {
                    Map<String, Node> akmap = asMap(akm);
                    attrKeys = new IncludeExcludeCfg(
                            asStringList(akmap.get("included")),
                            asStringList(akmap.get("excluded")));
                }
                ViewAggregationCfg agg = decodeViewAggregation(st.get("aggregation"));
                ViewStreamCfg stream = new ViewStreamCfg(
                        asString(st.get("name")),
                        asString(st.get("description")),
                        agg,
                        asInt(st.get("aggregation_cardinality_limit")),
                        attrKeys);
                views.add(new ViewCfg(selector, stream));
            }
        }

        return new MeterProviderCfg(exemplarFilter, readers, views);
    }

    private static OtlpGrpcExporterCfg decodeOtlpGrpcExporter(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        return new OtlpGrpcExporterCfg(
                asString(m.get("endpoint")),
                asString(m.get("temporality_preference")),
                asString(m.get("default_histogram_aggregation")));
    }

    private static CardinalityLimitCfg decodeCardinalityLimits(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        return new CardinalityLimitCfg(
                asInt(m.get("default")),
                asInt(m.get("counter")),
                asInt(m.get("up_down_counter")),
                asInt(m.get("histogram")),
                asInt(m.get("gauge")),
                asInt(m.get("observable_counter")),
                asInt(m.get("observable_up_down_counter")),
                asInt(m.get("observable_gauge")));
    }

    private static ViewAggregationCfg decodeViewAggregation(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        ExplicitHistogramCfg explicit = null;
        if (m.containsKey("explicit_bucket_histogram")) {
            Map<String, Node> em = asMap(m.get("explicit_bucket_histogram"));
            explicit = new ExplicitHistogramCfg(
                    asDoubleList(em.get("boundaries")),
                    asBoolean(em.get("record_min_max")));
        }
        ExponentialHistCfg exp = null;
        if (m.containsKey("base2_exponential_bucket_histogram")) {
            Map<String, Node> em = asMap(m.get("base2_exponential_bucket_histogram"));
            exp = new ExponentialHistCfg(
                    asInt(em.get("max_size")),
                    asInt(em.get("max_scale")),
                    asBoolean(em.get("record_min_max")));
        }
        return new ViewAggregationCfg(
                m.containsKey("default"),
                m.containsKey("drop"),
                m.containsKey("sum"),
                m.containsKey("last_value"),
                explicit,
                exp);
    }

    private static LoggerProviderCfg decodeLoggerProvider(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        LogLimitsCfg limits = null;
        if (m.get("limits") instanceof MappingNode lm) {
            Map<String, Node> lmap = asMap(lm);
            limits = new LogLimitsCfg(
                    asInt(lmap.get("attribute_value_length_limit")),
                    asInt(lmap.get("attribute_count_limit")));
        }
        List<ProcessorUnion> procs = decodeProcessors(m.get("processors"));
        LoggerConfiguratorCfg devCfg = decodeLoggerConfigurator(m.get("logger_configurator/development"));
        LoggerConfiguratorCfg cfg = decodeLoggerConfigurator(m.get("logger_configurator"));
        return new LoggerProviderCfg(limits, procs, devCfg, cfg);
    }

    private static LoggerConfiguratorCfg decodeLoggerConfigurator(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        LoggerRuleCfg defCfg = decodeLoggerRule(m.get("default_config"));
        List<NamedLoggerRule> loggers = new ArrayList<>();
        if (m.get("loggers") instanceof SequenceNode seq) {
            for (Node item : seq.getValue()) {
                Map<String, Node> lm = asMap(item);
                String name = asString(lm.get("name"));
                LoggerRuleCfg rule = decodeLoggerRule(lm.get("config"));
                if (name != null) {
                    loggers.add(new NamedLoggerRule(name, rule));
                }
            }
        }
        return new LoggerConfiguratorCfg(defCfg, loggers);
    }

    private static LoggerRuleCfg decodeLoggerRule(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        return new LoggerRuleCfg(
                asBoolean(m.get("enabled")),
                asString(m.get("minimum_severity")),
                asBoolean(m.get("trace_based")));
    }

    private static DistributionConfig decodeDistribution(Node n) {
        if (!(n instanceof MappingNode)) {
            return null;
        }
        Map<String, Node> m = asMap(n);
        OtlpMmapDistConfig mmap = null;
        if (m.get("otlp_mmap") instanceof MappingNode om) {
            Map<String, Node> omap = asMap(om);
            mmap = new OtlpMmapDistConfig(
                    asBoolean(omap.get("shared_sdk_config")),
                    asString(omap.get("resource_merge_mode")),
                    asBoolean(omap.get("allow_collector_post_sampling")),
                    asInt(omap.get("shutdown_drain_grace_ms")));
        }
        return new DistributionConfig(mmap);
    }

    // ---- Attribute Entry Conversion ----

    private static AttrSetter entryToSetter(AttributeEntry e) {
        String name = e.name();
        String t = e.type() == null ? "" : e.type().trim().toLowerCase(Locale.ROOT);
        Node n = e.valueNode();

        switch (t) {
            case "string" -> {
                String s = asString(n);
                return s != null ? b -> b.put(name, s) : null;
            }
            case "bool" -> {
                Boolean bv = asBoolean(n);
                return bv != null ? b -> b.put(name, bv) : null;
            }
            case "int" -> {
                String s = asString(n);
                if (s == null) return null;
                try {
                    long lv = Long.parseLong(s.trim());
                    return b -> b.put(name, lv);
                } catch (NumberFormatException ex) {
                    return null;
                }
            }
            case "double" -> {
                String s = asString(n);
                if (s == null) return null;
                try {
                    double dv = Double.parseDouble(s.trim());
                    return b -> b.put(name, dv);
                } catch (NumberFormatException ex) {
                    return null;
                }
            }
            case "string_array" -> {
                List<String> vals = asStringList(n);
                return b -> b.put(AttributeKey.stringArrayKey(name), vals);
            }
            case "bool_array" -> {
                if (!(n instanceof SequenceNode seq)) return null;
                List<Boolean> vals = new ArrayList<>();
                for (Node c : seq.getValue()) {
                    Boolean bv = asBoolean(c);
                    if (bv != null) vals.add(bv);
                }
                return b -> b.put(AttributeKey.booleanArrayKey(name), vals);
            }
            case "int_array" -> {
                if (!(n instanceof SequenceNode seq)) return null;
                List<Long> vals = new ArrayList<>();
                for (Node c : seq.getValue()) {
                    String s = asString(c);
                    if (s != null) {
                        try {
                            vals.add(Long.parseLong(s.trim()));
                        } catch (NumberFormatException ignored) {}
                    }
                }
                return b -> b.put(AttributeKey.longArrayKey(name), vals);
            }
            case "double_array" -> {
                List<Double> vals = asDoubleList(n);
                return vals != null ? b -> b.put(AttributeKey.doubleArrayKey(name), vals) : null;
            }
            default -> {
                // Untyped: infer from YAML node kind & tag
            }
        }

        if (n instanceof SequenceNode seq) {
            if (seq.getValue().isEmpty()) {
                return b -> b.put(AttributeKey.stringArrayKey(name), List.of());
            }
            Tag firstTag = seq.getValue().get(0).getTag();
            if (Tag.BOOL.equals(firstTag)) {
                List<Boolean> vals = new ArrayList<>();
                for (Node c : seq.getValue()) {
                    Boolean bv = asBoolean(c);
                    vals.add(bv != null ? bv : Boolean.FALSE);
                }
                return b -> b.put(AttributeKey.booleanArrayKey(name), vals);
            }
            if (Tag.INT.equals(firstTag)) {
                List<Long> vals = new ArrayList<>();
                for (Node c : seq.getValue()) {
                    String s = asString(c);
                    vals.add(s != null ? Long.parseLong(s.trim()) : 0L);
                }
                return b -> b.put(AttributeKey.longArrayKey(name), vals);
            }
            if (Tag.FLOAT.equals(firstTag)) {
                List<Double> vals = new ArrayList<>();
                for (Node c : seq.getValue()) {
                    String s = asString(c);
                    vals.add(s != null ? Double.parseDouble(s.trim()) : 0.0d);
                }
                return b -> b.put(AttributeKey.doubleArrayKey(name), vals);
            }
            List<String> vals = asStringList(seq);
            return b -> b.put(AttributeKey.stringArrayKey(name), vals);
        }

        if (n instanceof ScalarNode sn) {
            if (Tag.BOOL.equals(sn.getTag())) {
                Boolean bv = asBoolean(sn);
                if (bv != null) return b -> b.put(name, bv);
            }
            if (Tag.INT.equals(sn.getTag())) {
                try {
                    long lv = Long.parseLong(sn.getValue().trim());
                    return b -> b.put(name, lv);
                } catch (NumberFormatException ignored) {}
            }
            if (Tag.FLOAT.equals(sn.getTag())) {
                try {
                    double dv = Double.parseDouble(sn.getValue().trim());
                    return b -> b.put(name, dv);
                } catch (NumberFormatException ignored) {}
            }
            String s = sn.getValue();
            return b -> b.put(name, s);
        }
        return null;
    }

    // ---- Percent-decoding, Severity Parsing & Glob Matching ----

    public static String percentDecode(String input) {
        if (input == null || input.indexOf('%') < 0) {
            return input;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(input.length());
        int i = 0;
        while (i < input.length()) {
            char c = input.charAt(i);
            if (c == '%' && i + 2 < input.length()) {
                int hi = Character.digit(input.charAt(i + 1), 16);
                int lo = Character.digit(input.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.write((hi << 4) | lo);
                    i += 3;
                    continue;
                }
            }
            byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
            out.write(utf8, 0, utf8.length);
            i++;
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    public static Severity parseSeverity(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            int num = Integer.parseInt(trimmed);
            if (num >= 0 && num <= 24) {
                for (Severity sev : Severity.values()) {
                    if (sev.getSeverityNumber() == num) {
                        return sev;
                    }
                }
            }
        } catch (NumberFormatException ignored) {
            // Try symbolic names below
        }
        return switch (trimmed.toLowerCase(Locale.ROOT)) {
            case "trace", "trace1" -> Severity.TRACE;
            case "trace2" -> Severity.TRACE2;
            case "trace3" -> Severity.TRACE3;
            case "trace4" -> Severity.TRACE4;
            case "debug", "debug1" -> Severity.DEBUG;
            case "debug2" -> Severity.DEBUG2;
            case "debug3" -> Severity.DEBUG3;
            case "debug4" -> Severity.DEBUG4;
            case "info", "info1" -> Severity.INFO;
            case "info2" -> Severity.INFO2;
            case "info3" -> Severity.INFO3;
            case "info4" -> Severity.INFO4;
            case "warn", "warn1" -> Severity.WARN;
            case "warn2" -> Severity.WARN2;
            case "warn3" -> Severity.WARN3;
            case "warn4" -> Severity.WARN4;
            case "error", "error1" -> Severity.ERROR;
            case "error2" -> Severity.ERROR2;
            case "error3" -> Severity.ERROR3;
            case "error4" -> Severity.ERROR4;
            case "fatal", "fatal1" -> Severity.FATAL;
            case "fatal2" -> Severity.FATAL2;
            case "fatal3" -> Severity.FATAL3;
            case "fatal4" -> Severity.FATAL4;
            default -> null;
        };
    }

    /**
     * Evaluates OpenTelemetry glob wildcards ({@code *} and {@code ?}).
     */
    public static boolean matchGlob(String pattern, String text, boolean caseInsensitiveAscii) {
        int[] pCps = pattern.codePoints().toArray();
        int[] tCps = text.codePoints().toArray();
        if (caseInsensitiveAscii) {
            for (int i = 0; i < pCps.length; i++) {
                if (pCps[i] >= 'A' && pCps[i] <= 'Z') {
                    pCps[i] = pCps[i] + ('a' - 'A');
                }
            }
            for (int i = 0; i < tCps.length; i++) {
                if (tCps[i] >= 'A' && tCps[i] <= 'Z') {
                    tCps[i] = tCps[i] + ('a' - 'A');
                }
            }
        }
        int pi = 0;
        int ti = 0;
        int starIdx = -1;
        int matchIdx = 0;
        while (ti < tCps.length) {
            if (pi < pCps.length && (pCps[pi] == '?' || pCps[pi] == tCps[ti])) {
                pi++;
                ti++;
            } else if (pi < pCps.length && pCps[pi] == '*') {
                starIdx = pi;
                matchIdx = ti;
                pi++;
            } else if (starIdx != -1) {
                pi = starIdx + 1;
                matchIdx++;
                ti = matchIdx;
            } else {
                return false;
            }
        }
        while (pi < pCps.length && pCps[pi] == '*') {
            pi++;
        }
        return pi == pCps.length;
    }
}
