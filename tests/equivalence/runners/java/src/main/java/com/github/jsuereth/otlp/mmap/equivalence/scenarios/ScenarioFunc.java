package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;

/**
 * Workload function executed identically against both Reference OpenTelemetry Java SDK
 * and OTLP-MMAP Java SDK.
 *
 * <p>ARCHITECTURAL INVARIANT: The {@code scenarios} package MUST NEVER import any
 * {@code otlp-mmap} SDK/wire/transport class or {@code io.opentelemetry.sdk.*} class.
 */
@FunctionalInterface
public interface ScenarioFunc {
    void run(OpenTelemetry openTelemetry, Runnable flushFn);
}
