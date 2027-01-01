package com.github.jsuereth.otlp.mmap.equivalence.harness;

import com.github.jsuereth.otlp.mmap.equivalence.scenarios.ScenarioDescriptor;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.DictionaryStore;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.Codec01;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;
import com.github.jsuereth.otlp.mmap.wire.ProtocolConstants;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

/**
 * Configures and runs scenarios against the OTLP-MMAP Pure Java FFM SDK writing to
 * {@link RunnerOptions#mmapFile()} (or {@link RunnerOptions#mmapDir()} for multi-file scenario {@code H2}).
 */
public final class MmapHarness {

    private static final long DEFAULT_FLUSH_SLEEP_MS = 350L;
    private static final long DETERMINISTIC_ASYNC_INTERVAL_MS = 600_000L;

    private MmapHarness() {}

    public static void run(ScenarioDescriptor desc, RunnerOptions opts) throws IOException {
        if ("H2".equals(desc.id())) {
            runMultiFileH2(desc, opts);
            return;
        }
        if (opts.mmapFile() == null) {
            throw new IllegalArgumentException("--mmap-file is required in mmap mode");
        }
        Path parent = opts.mmapFile().toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        // A4 exercises Dictionary v2 Resource EntityRefs directly via sdk/java transport/wire.
        if ("A4".equals(desc.id())) {
            runEntitiesA4(opts.mmapFile());
            return;
        }

        SdkResources.ResourceSpec res = SdkResources.forScenario(desc.id());
        MmapOpenTelemetry.Builder builder = MmapOpenTelemetry.builder(opts.mmapFile())
                .config(MmapConfig.standard8MiB())
                .resourceAttributes(res.attributes())
                .asyncMetricIntervalMs(DETERMINISTIC_ASYNC_INTERVAL_MS);
        if (res.schemaUrl() != null && !res.schemaUrl().isEmpty()) {
            builder.resourceSchemaUrl(res.schemaUrl());
        }

        long flushSleepMs = opts.flushSleepMs() >= 0L ? opts.flushSleepMs() : DEFAULT_FLUSH_SLEEP_MS;
        try (MmapOpenTelemetry otel = builder.build()) {
            Runnable flushFn = () -> {
                otel.flush();
                if (flushSleepMs > 0L) {
                    sleepUninterruptibly(flushSleepMs);
                }
            };
            desc.run().run(otel, flushFn);
            otel.flush();
        }
    }

    /**
     * Writes both {@code audit-app.otlp} (critical policy via {@code file_starts_with: "audit-"})
     * and {@code app.otlp} (best_effort policy via {@code file_glob: "*.otlp"}) inside {@code --mmap-dir}.
     */
    private static void runMultiFileH2(ScenarioDescriptor desc, RunnerOptions opts) throws IOException {
        Path dir = opts.mmapDir();
        if (dir == null && opts.mmapFile() != null) {
            dir = opts.mmapFile().toAbsolutePath().getParent();
        }
        if (dir == null) {
            throw new IllegalArgumentException("--mmap-dir (or --mmap-file) is required for scenario H2");
        }
        Files.createDirectories(dir);

        record FileSpec(String filename, String serviceName) {}
        List<FileSpec> files = List.of(
                new FileSpec("audit-app.otlp", "audit-svc"),
                new FileSpec("app.otlp", SdkResources.DEFAULT_SERVICE_NAME));

        for (FileSpec f : files) {
            Path path = dir.resolve(f.filename());
            try (MmapOpenTelemetry otel = MmapOpenTelemetry.builder(path)
                    .config(MmapConfig.standard8MiB())
                    .serviceName(f.serviceName())
                    .asyncMetricIntervalMs(DETERMINISTIC_ASYNC_INTERVAL_MS)
                    .build()) {
                desc.run().run(otel, otel::flush);
                otel.flush();
            }
        }
    }

    /**
     * Writes a Dictionary v2 {@code ResourceEntry} containing an OTel {@code EntityRef}
     * ({@code type="service"}, {@code id_keys=["service.name"]}, {@code description_keys=["service.version"]})
     * alongside a span, counter measurement, and log record referencing that resource.
     */
    private static void runEntitiesA4(Path path) throws IOException {
        try (MmapFile file = MmapFile.create(path, MmapConfig.standard8MiB())) {
            DictionaryStore dict = file.dictionary();
            int schemaRef = dict.internString(SdkResources.DEFAULT_SCHEMA_URL);
            int typeRef = dict.internString("service");
            int kSvcName = dict.internString("service.name");
            int kSvcVer = dict.internString("service.version");
            int kSdkName = dict.internString("telemetry.sdk.name");
            int kSdkLang = dict.internString("telemetry.sdk.language");
            int kSdkVer = dict.internString("telemetry.sdk.version");

            DictionaryCodec.EntityRef entityRef = new DictionaryCodec.EntityRef(
                    schemaRef,
                    typeRef,
                    new int[] {kSvcName},
                    new int[] {kSvcVer});

            List<AnyValue.TlvAttr> resAttrs = List.of(
                    new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kSvcName),
                            AnyValue.ofString(SdkResources.DEFAULT_SERVICE_NAME)),
                    new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kSvcVer),
                            AnyValue.ofString("1.0.0")),
                    new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kSdkName),
                            AnyValue.ofString("otlp-mmap")),
                    new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kSdkLang),
                            AnyValue.ofString("java")),
                    new AnyValue.TlvAttr(
                            Integer.toUnsignedLong(kSdkVer),
                            AnyValue.ofString(resolveJavaSdkVersion())));

            int resRef = dict.internResource(new DictionaryCodec.ResourceEntry(
                    schemaRef,
                    0,
                    resAttrs,
                    List.of(entityRef)));

            int scopeNameRef = dict.internString("conformance.a4");
            int emptyRef = dict.internString("");
            int scopeRef = dict.internScope(new DictionaryCodec.ScopeEntry(
                    resRef, scopeNameRef, emptyRef, emptyRef, 0, List.of()));

            long nowNs = MmapConfig.currentEpochNanos();
            byte[] traceId = {
                (byte) 0xA4, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
            };
            byte[] spanId = {(byte) 0xA4, 1, 2, 3, 4, 5, 6, 7};

            file.writeSpanEvent(new Codec01.StartSpan(
                    scopeRef,
                    traceId,
                    spanId,
                    nowNs,
                    1, // SPAN_KIND_INTERNAL
                    0x101,
                    null,
                    0,
                    "a4.entity.span",
                    null,
                    List.of()));
            file.writeSpanEvent(new Codec01.EndSpan(
                    scopeRef,
                    traceId,
                    spanId,
                    nowNs + 1_000_000L,
                    1, // STATUS_CODE_OK
                    false,
                    0,
                    0,
                    0,
                    null));

            int mNameRef = dict.internString("a4.entity.counter");
            int metricRef = dict.internMetric(new DictionaryCodec.MetricRefEntry(
                    scopeRef,
                    mNameRef,
                    emptyRef,
                    emptyRef,
                    0L,
                    ProtocolConstants.TEMPORALITY_CUMULATIVE,
                    ProtocolConstants.AGG_FLAG_IS_MONOTONIC,
                    DictionaryCodec.SumConfig.INSTANCE,
                    new int[0],
                    List.of()));
            file.writeMeasurement01(Codec01.Measurement.ofLong(
                    metricRef, nowNs, 1L, 0, null, List.of()));

            file.writeLogEvent(new Codec01.LogEvent(
                    scopeRef,
                    nowNs,
                    9, // INFO
                    nowNs,
                    true,
                    0,
                    0,
                    null,
                    null,
                    AnyValue.ofString("a4 entity log"),
                    List.of()));

            file.flush();
        }
    }

    private static String resolveJavaSdkVersion() {
        try (InputStream in = MmapOpenTelemetry.class.getResourceAsStream("version.properties")) {
            if (in != null) {
                Properties props = new Properties();
                props.load(in);
                String propVer = props.getProperty("version");
                if (propVer != null && !propVer.isBlank() && !propVer.contains("${")) {
                    return propVer.trim();
                }
            }
        } catch (IOException ignored) {
            // Fall through to package metadata.
        }
        Package pkg = MmapOpenTelemetry.class.getPackage();
        if (pkg != null) {
            String implVer = pkg.getImplementationVersion();
            if (implVer != null && !implVer.isBlank()) {
                return implVer.trim();
            }
        }
        return "unknown";
    }

    private static void sleepUninterruptibly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
