package com.github.jsuereth.otlp.mmap.bench;

import io.opentelemetry.api.OpenTelemetry;

/**
 * Mode-agnostic OpenTelemetry handle so the HTTP server never statically references
 * unused SDK classes (preventing Metaspace/classloading cross-contamination).
 */
public interface OtelHandle extends AutoCloseable {
    OpenTelemetry openTelemetry();

    void flush();

    @Override
    void close();
}
