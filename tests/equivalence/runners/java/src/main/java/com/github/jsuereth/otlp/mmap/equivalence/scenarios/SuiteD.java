package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;

import java.util.List;

final class SuiteD {

    private SuiteD() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.multiCycle("D1", "D", "Cumulative Multi-Cycle", SuiteD::scenarioD1),
                ScenarioDescriptor.multiCycle(
                        "D2", "D", "Delta Multi-Cycle + Idle Gap + UpDownCounter", SuiteD::scenarioD2),
                ScenarioDescriptor.multiCycle("D3", "D", "LowMemory Temporality", SuiteD::scenarioD3));
    }

    // D1: Cumulative Multi-Cycle (Cycle 1: +5, Cycle 2: idle, Cycle 3: +7 => 5 -> 5 -> 12).
    private static void scenarioD1(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.d1");
        LongCounter ctr = meter.counterBuilder("d1.cumulative.counter").build();
        Attributes attrs = Attributes.of(AttributeKey.stringKey("env"), "test");

        // Cycle 1: +5
        ctr.add(5L, attrs);
        flush.run();

        // Cycle 2: idle (0 new recordings)
        flush.run();

        // Cycle 3: +7
        ctr.add(7L, attrs);
        flush.run();
    }

    // D2: Delta Multi-Cycle + Idle Gap + UpDownCounter + ExpHistogram (d2.exp_hist).
    private static void scenarioD2(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.d2");

        LongCounter ctr = meter.counterBuilder("d2.delta.counter").build();
        LongUpDownCounter ud = meter.upDownCounterBuilder("d2.delta.updown").build();
        DoubleHistogram expHist = meter.histogramBuilder("d2.exp_hist").build();
        Attributes attrs = Attributes.of(AttributeKey.stringKey("op"), "work");

        // Cycle 1: Counter +5, UpDownCounter +10, ExpHistogram [1.0, 1000.0]
        ctr.add(5L, attrs);
        ud.add(10L, attrs);
        expHist.record(1.0d, attrs);
        expHist.record(1000.0d, attrs);
        flush.run();

        // Cycle 2: idle (no recordings)
        flush.run();

        // Cycle 3: Counter +3, UpDownCounter -4, ExpHistogram [2.0]
        ctr.add(3L, attrs);
        ud.add(-4L, attrs);
        expHist.record(2.0d, attrs);
        flush.run();
    }

    // D3: LowMemory Temporality (sync Counter & Histogram -> DELTA, sync UpDownCounter -> CUMULATIVE).
    private static void scenarioD3(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.d3");

        LongCounter ctr = meter.counterBuilder("d3.lowmem.counter").build();
        DoubleHistogram hist = meter.histogramBuilder("d3.lowmem.hist").build();
        LongUpDownCounter ud = meter.upDownCounterBuilder("d3.lowmem.updown").build();
        Attributes attrs = Attributes.of(AttributeKey.stringKey("tier"), "lowmem");

        // Cycle 1
        ctr.add(4L, attrs);
        hist.record(25.0d, attrs);
        ud.add(10L, attrs);
        flush.run();

        // Cycle 2
        ctr.add(6L, attrs);
        hist.record(75.0d, attrs);
        ud.add(-3L, attrs);
        flush.run();
    }
}
