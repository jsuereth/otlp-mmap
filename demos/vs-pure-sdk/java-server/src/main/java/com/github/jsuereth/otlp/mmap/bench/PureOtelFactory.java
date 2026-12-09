package com.github.jsuereth.otlp.mmap.bench;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.otlp.logs.OtlpGrpcLogRecordExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.BatchLogRecordProcessor;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Configures the official Traditional OpenTelemetry Java SDK with standard OTLP/gRPC batching:
 * BatchSpanProcessor + PeriodicExportingMetricReader + BatchLogRecordProcessor.
 */
public final class PureOtelFactory {

    private PureOtelFactory() {}

    public static OtelHandle create(
            String serviceName,
            String instanceId,
            String otlpEndpoint,
            long bspDelayMs,
            long metricIntervalMs,
            long blrpDelayMs) {
        Resource resource = Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), serviceName,
                AttributeKey.stringKey("service.instance.id"), instanceId)));

        String compression = System.getenv("OTEL_EXPORTER_OTLP_COMPRESSION");
        boolean useGzip = compression != null && "gzip".equalsIgnoreCase(compression.trim());

        var spanExporterBuilder = OtlpGrpcSpanExporter.builder()
                .setEndpoint(otlpEndpoint);
        if (useGzip) {
            spanExporterBuilder.setCompression("gzip");
        }
        OtlpGrpcSpanExporter spanExporter = spanExporterBuilder.build();
        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .setResource(resource)
                .addSpanProcessor(BatchSpanProcessor.builder(spanExporter)
                        .setScheduleDelay(Duration.ofMillis(bspDelayMs))
                        .setMaxQueueSize(8192)
                        .setMaxExportBatchSize(512)
                        .build())
                .build();

        var metricExporterBuilder = OtlpGrpcMetricExporter.builder()
                .setEndpoint(otlpEndpoint);
        if (useGzip) {
            metricExporterBuilder.setCompression("gzip");
        }
        OtlpGrpcMetricExporter metricExporter = metricExporterBuilder.build();
        SdkMeterProvider meterProvider = SdkMeterProvider.builder()
                .setResource(resource)
                .registerMetricReader(PeriodicMetricReader.builder(metricExporter)
                        .setInterval(Duration.ofMillis(metricIntervalMs))
                        .build())
                .build();

        var logExporterBuilder = OtlpGrpcLogRecordExporter.builder()
                .setEndpoint(otlpEndpoint);
        if (useGzip) {
            logExporterBuilder.setCompression("gzip");
        }
        OtlpGrpcLogRecordExporter logExporter = logExporterBuilder.build();
        SdkLoggerProvider loggerProvider = SdkLoggerProvider.builder()
                .setResource(resource)
                .addLogRecordProcessor(BatchLogRecordProcessor.builder(logExporter)
                        .setScheduleDelay(Duration.ofMillis(blrpDelayMs))
                        .setMaxQueueSize(8192)
                        .setMaxExportBatchSize(512)
                        .build())
                .build();

        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setMeterProvider(meterProvider)
                .setLoggerProvider(loggerProvider)
                .build();

        return new OtelHandle() {
            @Override
            public OpenTelemetry openTelemetry() {
                return sdk;
            }

            @Override
            public void flush() {
                tracerProvider.forceFlush().join(5, TimeUnit.SECONDS);
                meterProvider.forceFlush().join(5, TimeUnit.SECONDS);
                loggerProvider.forceFlush().join(5, TimeUnit.SECONDS);
            }

            @Override
            public void close() {
                flush();
                sdk.close();
            }
        };
    }
}
