package com.github.jsuereth.otlp.mmap.otel;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.context.propagation.ContextPropagators;
import com.github.jsuereth.otlp.mmap.transport.MmapConfig;
import com.github.jsuereth.otlp.mmap.transport.MmapFile;
import com.github.jsuereth.otlp.mmap.wire.AnyValue;
import com.github.jsuereth.otlp.mmap.wire.DictionaryCodec;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * Pure-Java FFM {@link OpenTelemetry} implementation writing directly to an OTLP-MMAP v2 shared-memory file.
 */
public final class MmapOpenTelemetry implements OpenTelemetry, AutoCloseable {

    private final MmapFile mmapFile;
    private final MmapTracerProvider tracerProvider;
    private final MmapMeterProvider meterProvider;
    private final MmapLoggerProvider loggerProvider;
    private final ContextPropagators propagators;

    private MmapOpenTelemetry(
            MmapFile mmapFile,
            int resourceRef,
            ContextPropagators propagators,
            long asyncMetricIntervalMs) {
        this.mmapFile = mmapFile;
        this.tracerProvider = new MmapTracerProvider(mmapFile, resourceRef);
        this.meterProvider = new MmapMeterProvider(mmapFile, resourceRef, asyncMetricIntervalMs);
        this.loggerProvider = new MmapLoggerProvider(mmapFile, resourceRef);
        this.propagators = propagators;
    }

    public static Builder builder(Path mmapPath) {
        return new Builder(mmapPath);
    }

    @Override
    public MmapTracerProvider getTracerProvider() {
        return tracerProvider;
    }

    @Override
    public MmapMeterProvider getMeterProvider() {
        return meterProvider;
    }

    @Override
    public MmapLoggerProvider getLogsBridge() {
        return loggerProvider;
    }

    @Override
    public ContextPropagators getPropagators() {
        return propagators;
    }

    public MmapFile mmapFile() {
        return mmapFile;
    }

    /**
     * Collects async observable metrics, flushes staged Codec {@code 0x02} batches, and notifies the collector.
     */
    public void flush() {
        meterProvider.collectAsyncInstruments();
        mmapFile.flush();
    }

    @Override
    public void close() {
        meterProvider.close();
        tracerProvider.clearCaches();
        loggerProvider.clearCaches();
        mmapFile.close();
    }

    public static final class Builder {
        private final Path mmapPath;
        private MmapConfig config = MmapConfig.standard8MiB();
        private final AttributesBuilder resourceAttrs = Attributes.builder();
        private String resourceSchemaUrl = "";
        private ContextPropagators propagators = ContextPropagators.noop();
        private long asyncMetricIntervalMs = 1000L;

        Builder(Path mmapPath) {
            this.mmapPath = Objects.requireNonNull(mmapPath, "mmapPath");
        }

        public Builder config(MmapConfig config) {
            this.config = Objects.requireNonNull(config, "config");
            return this;
        }

        public Builder serviceName(String serviceName) {
            if (serviceName != null && !serviceName.isEmpty()) {
                this.resourceAttrs.put("service.name", serviceName);
            }
            return this;
        }

        public Builder resourceAttribute(String key, String value) {
            if (key != null && !key.isEmpty() && value != null) {
                this.resourceAttrs.put(key, value);
            }
            return this;
        }

        public Builder resourceAttributes(Attributes attrs) {
            if (attrs != null) {
                this.resourceAttrs.putAll(attrs);
            }
            return this;
        }

        public Builder resourceSchemaUrl(String schemaUrl) {
            this.resourceSchemaUrl = schemaUrl == null ? "" : schemaUrl;
            return this;
        }

        public Builder propagators(ContextPropagators propagators) {
            this.propagators = Objects.requireNonNull(propagators, "propagators");
            return this;
        }

        public Builder asyncMetricIntervalMs(long ms) {
            this.asyncMetricIntervalMs = ms;
            return this;
        }

        public MmapOpenTelemetry build() throws IOException {
            MmapFile file = MmapFile.create(mmapPath, config);
            try {
                Attributes attrs = ResourceDefaults.resolveResourceAttributes(resourceAttrs.build());
                int schemaRef = file.dictionary().internString(resourceSchemaUrl);
                List<AnyValue.TlvAttr> tlvAttrs = OtelConverters.toTlvAttrs(file.dictionary(), attrs);
                int resourceRef = file.dictionary().internResource(
                        new DictionaryCodec.ResourceEntry(schemaRef, 0, tlvAttrs, List.of()));
                return new MmapOpenTelemetry(file, resourceRef, propagators, asyncMetricIntervalMs);
            } catch (Throwable t) {
                file.close();
                throw t;
            }
        }
    }
}
