package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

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

    // D3: LowMemory Temporality across all 6 instruments:
    // sync Counter & Histogram -> DELTA; sync UpDownCounter, async ObservableCounter &
    // async ObservableUpDownCounter -> CUMULATIVE; async ObservableGauge -> Gauge.
    private static void scenarioD3(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.d3");

        LongCounter ctr = meter.counterBuilder("d3.lowmem.counter").build();
        DoubleHistogram hist = meter.histogramBuilder("d3.lowmem.hist").build();
        LongUpDownCounter ud = meter.upDownCounterBuilder("d3.lowmem.updown").build();
        ObservableLongMeasurement obsCtr = meter.counterBuilder("d3.lowmem.obs_counter").buildObserver();
        ObservableLongMeasurement obsUd = meter.upDownCounterBuilder("d3.lowmem.obs_updown").buildObserver();
        ObservableLongMeasurement obsGauge =
                meter.gaugeBuilder("d3.lowmem.obs_gauge").ofLongs().buildObserver();
        Attributes attrs = Attributes.of(AttributeKey.stringKey("tier"), "lowmem");

        AtomicLong cycle = new AtomicLong();
        BatchCallback reg = meter.batchCallback(() -> {
            long c = cycle.get();
            if (c == 1L) {
                obsCtr.record(100L, attrs);
                obsUd.record(50L, attrs);
                obsGauge.record(10L, attrs);
            } else if (c == 2L) {
                obsCtr.record(130L, attrs);
                obsUd.record(35L, attrs);
                obsGauge.record(20L, attrs);
            }
        }, obsCtr, obsUd, obsGauge);
        try {
            // Cycle 1
            cycle.set(1L);
            ctr.add(4L, attrs);
            hist.record(25.0d, attrs);
            ud.add(10L, attrs);
            flush.run();

            // Cycle 2
            cycle.set(2L);
            ctr.add(6L, attrs);
            hist.record(75.0d, attrs);
            ud.add(-3L, attrs);
            flush.run();
        } finally {
            reg.close();
        }
    }
}
