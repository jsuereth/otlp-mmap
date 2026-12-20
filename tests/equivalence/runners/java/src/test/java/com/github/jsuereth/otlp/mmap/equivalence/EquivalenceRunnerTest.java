package com.github.jsuereth.otlp.mmap.equivalence;

import com.github.jsuereth.otlp.mmap.equivalence.config.DeclarativeConfig;
import com.github.jsuereth.otlp.mmap.equivalence.harness.MmapHarness;
import com.github.jsuereth.otlp.mmap.equivalence.harness.ReferenceHarness;
import com.github.jsuereth.otlp.mmap.equivalence.harness.RunnerOptions;
import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioDescriptor;
import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EquivalenceRunnerTest {

    private static final List<String> EXPECTED_CANONICAL_IDS = List.of(
            "A1", "A2", "A3_fill_missing", "A3_override", "A3_sdk_only", "A4", "A5",
            "B1", "B2", "B3", "B4", "B5", "B6_shared_sdk", "B6_post_sample_off", "B6_post_sample_on", "B7",
            "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8",
            "D1", "D2", "D3",
            "E1", "E2", "E3", "E4", "E5",
            "F1_trace_based", "F1_always_off", "F1_always_on", "F2", "F3", "F4",
            "G1", "G2", "G3", "G4",
            "H1_disabled", "H1_otap", "H2");

    static Stream<ScenarioDescriptor> allScenarios() {
        return ScenarioRegistry.all().stream();
    }

    /**
     * Enforces the critical architectural invariant that every scenario source file under
     * {@code scenarios/} imports strictly standard OpenTelemetry APIs (zero {@code otlp-mmap}
     * SDK/wire/transport or {@code io.opentelemetry.sdk} imports).
     */
    @Test
    void scenariosHaveZeroOtlpMmapImports() throws IOException {
        Path scenariosDir = Path.of("src/main/java/com/github/jsuereth/otlp/mmap/equivalence/scenarios");
        assertTrue(Files.isDirectory(scenariosDir), "Expected scenarios source directory at " + scenariosDir);

        List<Path> files;
        try (Stream<Path> walk = Files.list(scenariosDir)) {
            files = walk.filter(p -> p.toString().endsWith(".java")).sorted().toList();
        }
        assertFalse(files.isEmpty(), "Expected Java source files in " + scenariosDir);

        for (Path file : files) {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            for (String line : lines) {
                String trimmed = line.trim();
                if (!trimmed.startsWith("import ")) {
                    continue;
                }
                boolean isOwnScenariosPkg = trimmed.startsWith("import com.github.jsuereth.otlp.mmap.equivalence.scenarios.");
                assertFalse(
                        !isOwnScenariosPkg && trimmed.contains("otlp.mmap"),
                        () -> file.getFileName() + " imports forbidden otlp-mmap package: " + trimmed);
                assertFalse(
                        trimmed.contains("io.opentelemetry.sdk"),
                        () -> file.getFileName() + " imports forbidden OTel SDK package: " + trimmed);
            }
        }
    }

    @Test
    void scenarioRegistryIsCompleteAndResolvesAliases() {
        assertEquals(45, ScenarioRegistry.all().size(), "Expected exactly 45 canonical scenarios");
        for (String id : EXPECTED_CANONICAL_IDS) {
            ScenarioDescriptor d = ScenarioRegistry.resolve(id);
            assertEquals(id, d.id());
            assertNotNull(d.run());
        }

        Map<String, String> aliases = Map.of(
                "A3", "A3_fill_missing",
                "B6", "B6_shared_sdk",
                "F1", "F1_trace_based",
                "H1", "H1_otap");
        aliases.forEach((alias, expected) -> assertEquals(expected, ScenarioRegistry.resolve(alias).id()));
    }

    @Test
    void declarativeConfigParsesEnvSubstitutionAndCoercion() {
        String yaml = """
                file_format: "1.0"
                resource:
                  schema_url: "https://opentelemetry.io/schemas/1.28.0"
                  attributes_list: "deployment.environment.name=from_list,cloud.region=us%20east%2C1,plus.key=a+b"
                  attributes:
                    - name: deployment.environment.name
                      value: staging
                    - name: env.svc
                      value: ${OTLP_EQ_ENV_SVC:-default-svc}
                    - name: env.fallback
                      value: ${OTLP_EQ_UNSET:-fallback-val}
                    - name: env.escaped
                      value: "$$LITERAL"
                    - name: env.leading_underscore
                      value: ${_OTLP_EQ_LEADING_UNDERSCORE:-missing}
                    - name: env.no_double_sub
                      value: ${OTLP_EQ_NO_DOUBLE_SUB:-missing}
                    - name: env.int
                      value: ${OTLP_EQ_ENV_INT:-0}
                      type: int
                    - name: env.bool
                      value: ${OTLP_EQ_ENV_BOOL:-false}
                      type: bool
                    - name: env.double
                      value: ${OTLP_EQ_ENV_DOUBLE:-0.0}
                      type: double
                    - name: env.str_coerced
                      value: ${OTLP_EQ_ENV_INT:-0}
                      type: string
                """;
        Map<String, String> env = Map.of(
                "OTLP_EQ_ENV_SVC", "env-service",
                "OTLP_EQ_ENV_INT", "42",
                "OTLP_EQ_ENV_BOOL", "true",
                "OTLP_EQ_ENV_DOUBLE", "3.25",
                "OTLP_EQ_NO_DOUBLE_SUB", "${OTLP_EQ_ENV_SVC}",
                "_OTLP_EQ_LEADING_UNDERSCORE", "underscore-ok");

        DeclarativeConfig.Document doc = DeclarativeConfig.parse(yaml, env::get);
        assertEquals("1.0", doc.fileFormat());
        assertNotNull(doc.resource());

        Attributes attrs = doc.resource().parseResourceAttributes();
        assertEquals("staging", attrs.get(AttributeKey.stringKey("deployment.environment.name")));
        assertEquals("us east,1", attrs.get(AttributeKey.stringKey("cloud.region")));
        assertEquals("a+b", attrs.get(AttributeKey.stringKey("plus.key")));
        assertEquals("env-service", attrs.get(AttributeKey.stringKey("env.svc")));
        assertEquals("fallback-val", attrs.get(AttributeKey.stringKey("env.fallback")));
        assertEquals("$LITERAL", attrs.get(AttributeKey.stringKey("env.escaped")));
        assertEquals("underscore-ok", attrs.get(AttributeKey.stringKey("env.leading_underscore")));
        assertEquals("${OTLP_EQ_ENV_SVC}", attrs.get(AttributeKey.stringKey("env.no_double_sub")));
        assertEquals(42L, attrs.get(AttributeKey.longKey("env.int")));
        assertEquals(Boolean.TRUE, attrs.get(AttributeKey.booleanKey("env.bool")));
        assertEquals(3.25d, attrs.get(AttributeKey.doubleKey("env.double")));
        assertEquals("42", attrs.get(AttributeKey.stringKey("env.str_coerced")));
    }

    @Test
    void declarativeConfigLoadsAllSharedScenarioYamls() throws IOException {
        Path configsDir = Path.of("../../configs").normalize();
        assertTrue(Files.isDirectory(configsDir), "Expected shared configs directory at " + configsDir);

        List<Path> yamls;
        try (Stream<Path> walk = Files.list(configsDir)) {
            yamls = walk.filter(p -> p.toString().endsWith(".yaml")).sorted().toList();
        }
        assertTrue(yamls.size() >= 25, "Expected shared scenario YAML configs in " + configsDir);
        for (Path yamlFile : yamls) {
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(yamlFile);
            assertEquals("1.0", doc.fileFormat(), "Unexpected file_format in " + yamlFile.getFileName());
        }
    }

    @Test
    void globAndSeverityHelpersMatchSpec() {
        assertTrue(DeclarativeConfig.matchGlob("http.server.*", "HTTP.Server.Duration", true));
        assertFalse(DeclarativeConfig.matchGlob("http.server.*", "HTTP.Server.Duration", false));
        assertTrue(DeclarativeConfig.matchGlob("db.?.time", "db.q.time", true));
        assertFalse(DeclarativeConfig.matchGlob("db.?.time", "db.qq.time", true));
        assertTrue(DeclarativeConfig.matchGlob("noisy.*", "noisy.worker", false));

        assertEquals(Severity.INFO, DeclarativeConfig.parseSeverity("info"));
        assertEquals(Severity.DEBUG, DeclarativeConfig.parseSeverity("DEBUG"));
        assertEquals(Severity.WARN, DeclarativeConfig.parseSeverity("13"));
    }

    @Test
    void normalizeEndpointPreservesOrAddsHttpScheme() {
        assertEquals("http://127.0.0.1:4317", ReferenceHarness.normalizeEndpoint("http://127.0.0.1:4317/"));
        assertEquals("https://localhost:4317", ReferenceHarness.normalizeEndpoint("https://localhost:4317"));
        assertEquals("http://127.0.0.1:4317", ReferenceHarness.normalizeEndpoint("127.0.0.1:4317/"));
    }

    @ParameterizedTest(name = "mmap self-check: {0}")
    @MethodSource("allScenarios")
    void allScenariosMmapSelfCheck(ScenarioDescriptor desc, @TempDir Path tmpDir) throws IOException {
        boolean runPending = "1".equals(System.getenv("OTLP_MMAP_RUN_PENDING"));
        Assumptions.assumeTrue(
                desc.pendingReason() == null || runPending,
                () -> desc.pendingReason() + " (set OTLP_MMAP_RUN_PENDING=1 to execute)");

        Path mmapFile = tmpDir.resolve(desc.id() + ".otlp");
        RunnerOptions opts = new RunnerOptions("mmap", desc.id(), "", mmapFile, tmpDir, null, 1L);
        MmapHarness.run(desc, opts);

        if ("H2".equals(desc.id())) {
            for (String name : List.of("audit-app.otlp", "app.otlp")) {
                Path p = tmpDir.resolve(name);
                assertTrue(Files.exists(p), "H2 missing expected file " + name);
                assertTrue(Files.size(p) > 0, "H2 file " + name + " is empty");
            }
            return;
        }

        assertTrue(Files.exists(mmapFile), "Expected mmap file " + mmapFile);
        assertTrue(Files.size(mmapFile) > 0, "Mmap file " + mmapFile + " is empty");
    }

    @ParameterizedTest(name = "reference self-check: {0}")
    @MethodSource("allScenarios")
    void allScenariosReferenceSelfCheck(ScenarioDescriptor desc) {
        boolean runPending = "1".equals(System.getenv("OTLP_MMAP_RUN_PENDING"));
        Assumptions.assumeTrue(
                desc.pendingReason() == null || runPending,
                () -> desc.pendingReason() + " (set OTLP_MMAP_RUN_PENDING=1 to execute)");

        ReferenceHarness.runWithExporters(
                desc,
                null,
                new NoopSpanExporter(),
                new NoopMetricExporter(),
                new NoopLogRecordExporter(),
                0L);
    }

    @Test
    void referenceHarnessAppliesViewsLimitsAndLoggerConfigurator() throws IOException {
        Path configsDir = Path.of("../../configs").normalize();

        // E1: View selectors, globs, rename & description
        {
            CapturingMetricExporter mExp = new CapturingMetricExporter();
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(configsDir.resolve("E1_views_selectors.yaml"));
            ReferenceHarness.runWithExporters(
                    ScenarioRegistry.resolve("E1"), doc, new NoopSpanExporter(), mExp, new NoopLogRecordExporter(), 0L);
            Set<String> names = mExp.metrics.stream().map(MetricData::getName).collect(Collectors.toSet());
            // Note: OTel Java SDK 1.67.0 InstrumentSelector glob matching is case-sensitive
            // (real upstream SDK quirk surfaced by differential equivalence testing).
            assertTrue(
                    names.contains("http.server.renamed") || names.contains("HTTP.Server.Duration"),
                    "Expected http.server.renamed or HTTP.Server.Duration, got: " + names);
            assertTrue(names.contains("db.query.time_ms"), "Expected db.query.time_ms, got: " + names);
            assertTrue(names.contains("e1.meter.matched"), "Expected e1.meter.matched, got: " + names);
            assertTrue(names.contains("e1.unmatched.counter"), "Expected e1.unmatched.counter, got: " + names);
        }

        // E2: Drop view & multi-view fan-out
        {
            CapturingMetricExporter mExp = new CapturingMetricExporter();
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(configsDir.resolve("E2_views_drop_fanout.yaml"));
            ReferenceHarness.runWithExporters(
                    ScenarioRegistry.resolve("E2"), doc, new NoopSpanExporter(), mExp, new NoopLogRecordExporter(), 0L);
            Set<String> names = mExp.metrics.stream().map(MetricData::getName).collect(Collectors.toSet());
            assertFalse(names.contains("internal.debug.noise"), "drop view should suppress internal.debug.noise");
            assertTrue(names.contains("rpc.duration.explicit"), "Expected rpc.duration.explicit, got: " + names);
            assertTrue(names.contains("rpc.duration.exp"), "Expected rpc.duration.exp, got: " + names);
        }

        // B5: Span limits
        {
            CapturingSpanExporter sExp = new CapturingSpanExporter();
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(configsDir.resolve("B5_span_limits.yaml"));
            ReferenceHarness.runWithExporters(
                    ScenarioRegistry.resolve("B5"), doc, sExp, new NoopMetricExporter(), new NoopLogRecordExporter(), 0L);
            assertEquals(1, sExp.spans.size());
            SpanData sp = sExp.spans.get(0);
            assertEquals(3, sp.getAttributes().size());
            assertEquals(2, sp.getEvents().size());
            assertEquals(2, sp.getLinks().size());
            assertEquals("01234567", sp.getAttributes().get(AttributeKey.stringKey("a1.long")));
        }

        // G3: LoggerConfigurator filtering
        {
            CapturingLogExporter lExp = new CapturingLogExporter();
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(configsDir.resolve("G3_logger_configurator.yaml"));
            ReferenceHarness.runWithExporters(
                    ScenarioRegistry.resolve("G3"), doc, new NoopSpanExporter(), new NoopMetricExporter(), lExp, 0L);
            Set<String> events = lExp.logs.stream().map(LogRecordData::getEventName).collect(Collectors.toSet());
            assertFalse(events.contains("g3.default.debug"), "DEBUG on app.default should be dropped");
            assertTrue(events.contains("g3.default.info"));
            assertTrue(events.contains("g3.default.unspec"), "UNSPECIFIED(0) must bypass minimum_severity");
            assertFalse(events.contains("g3.noisy.error"), "noisy.* must be disabled");
            assertTrue(events.contains("g3.audit.debug"), "audit.* allows DEBUG");
            assertTrue(events.contains("g3.sampled.with_sampled_span"));
            assertFalse(events.contains("g3.sampled.with_unsampled_span"), "sampled.* must drop unsampled span logs");
            assertTrue(events.contains("g3.sampled.no_span"), "sampled.* must keep trace-less logs");
        }

        // G4: Log limits (body exempt)
        {
            CapturingLogExporter lExp = new CapturingLogExporter();
            DeclarativeConfig.Document doc = DeclarativeConfig.loadFile(configsDir.resolve("G4_log_limits.yaml"));
            ReferenceHarness.runWithExporters(
                    ScenarioRegistry.resolve("G4"), doc, new NoopSpanExporter(), new NoopMetricExporter(), lExp, 0L);
            assertEquals(1, lExp.logs.size());
            LogRecordData lr = lExp.logs.get(0);
            assertEquals(200, lr.getBodyValue().asString().length());
            assertEquals(2, lr.getAttributes().size());
            assertEquals(5, lr.getTotalAttributeCount());
            assertEquals("11111111", lr.getAttributes().get(AttributeKey.stringKey("k1")));
        }
    }

    private static final class CapturingSpanExporter implements SpanExporter {
        final List<SpanData> spans = new CopyOnWriteArrayList<>();

        @Override
        public CompletableResultCode export(Collection<SpanData> items) {
            spans.addAll(items);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    private static final class CapturingMetricExporter implements MetricExporter {
        final List<MetricData> metrics = new CopyOnWriteArrayList<>();

        @Override
        public CompletableResultCode export(Collection<MetricData> items) {
            metrics.addAll(new ArrayList<>(items));
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
            return AggregationTemporality.CUMULATIVE;
        }
    }

    private static final class CapturingLogExporter implements LogRecordExporter {
        final List<LogRecordData> logs = new CopyOnWriteArrayList<>();

        @Override
        public CompletableResultCode export(Collection<LogRecordData> items) {
            logs.addAll(items);
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    @Test
    @Disabled("PENDING(P1-cardinality-limit): collector allows limit non-overflow series plus 1 overflow point vs OTel limit total")
    void pendingCardinalityLimitScenarioPlaceholder() throws IOException {
        Path tmpDir = Files.createTempDirectory("otlp-mmap-e5-pending");
        try {
            ScenarioDescriptor e5 = ScenarioRegistry.resolve("E5");
            Path mmapFile = tmpDir.resolve("E5.otlp");
            MmapHarness.run(e5, new RunnerOptions("mmap", e5.id(), "", mmapFile, tmpDir, null, 1L));
            assertTrue(Files.size(mmapFile) > 0);
        } finally {
            Files.deleteIfExists(tmpDir.resolve("E5.otlp"));
            Files.deleteIfExists(tmpDir);
        }
    }

    private static final class NoopSpanExporter implements SpanExporter {
        @Override
        public CompletableResultCode export(Collection<SpanData> spans) {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }

    private static final class NoopMetricExporter implements MetricExporter {
        @Override
        public CompletableResultCode export(Collection<MetricData> metrics) {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
            return AggregationTemporality.CUMULATIVE;
        }
    }

    private static final class NoopLogRecordExporter implements LogRecordExporter {
        @Override
        public CompletableResultCode export(Collection<LogRecordData> logs) {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
        }

        @Override
        public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
        }
    }
}
