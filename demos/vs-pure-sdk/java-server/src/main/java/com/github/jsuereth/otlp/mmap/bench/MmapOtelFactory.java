package com.github.jsuereth.otlp.mmap.bench;

import io.opentelemetry.api.OpenTelemetry;
import com.github.jsuereth.otlp.mmap.otel.MmapOpenTelemetry;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Configures the OTLP-MMAP v2 Pure Java FFM SDK writing to a shared-memory file
 * drained asynchronously by the out-of-band otlp-mmap-collector sidecar.
 */
public final class MmapOtelFactory {

    private MmapOtelFactory() {}

    public static OtelHandle create(
            String serviceName,
            String instanceId,
            String mmapFilePath,
            String preset,
            long asyncMetricIntervalMs) throws IOException {
        MmapConfig config = switch (preset.toLowerCase(Locale.ROOT)) {
            case "edge", "2m" -> MmapConfig.edge2MiB();
            case "high", "high_throughput", "32m" -> MmapConfig.highThroughput32MiB();
            case "extreme", "128m" -> MmapConfig.extreme128MiB();
            default -> MmapConfig.standard8MiB();
        };

        MmapOpenTelemetry otel = MmapOpenTelemetry.builder(Path.of(mmapFilePath))
                .serviceName(serviceName)
                .resourceAttribute("service.instance.id", instanceId)
                .asyncMetricIntervalMs(asyncMetricIntervalMs)
                .config(config)
                .build();

        return new OtelHandle() {
            @Override
            public OpenTelemetry openTelemetry() {
                return otel;
            }

            @Override
            public void flush() {
                otel.flush();
            }

            @Override
            public void close() {
                otel.flush();
                otel.close();
            }
        };
    }
}
