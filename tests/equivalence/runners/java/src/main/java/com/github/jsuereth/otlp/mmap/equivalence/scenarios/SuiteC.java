package com.github.jsuereth.otlp.mmap.equivalence.scenarios;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.DoubleCounter;
import io.opentelemetry.api.metrics.DoubleGauge;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.DoubleUpDownCounter;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongGauge;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

final class SuiteC {

    private SuiteC() {}

    static List<ScenarioDescriptor> descriptors() {
        return List.of(
                ScenarioDescriptor.of("C1", "C", "Sync Counter (Int64 & Float64)", SuiteC::scenarioC1),
                ScenarioDescriptor.of("C2", "C", "Sync UpDownCounter (Int64 & Float64)", SuiteC::scenarioC2),
                ScenarioDescriptor.of("C3", "C", "Sync Gauge (Int64 & Float64)", SuiteC::scenarioC3),
                ScenarioDescriptor.of("C4", "C", "Sync Histogram (ExplicitBucketHistogram)", SuiteC::scenarioC4),
                ScenarioDescriptor.of("C5", "C", "Base2ExponentialBucketHistogram", SuiteC::scenarioC5),
                ScenarioDescriptor.multiCycle(
                        "C6", "C", "Async ObservableCounter & ObservableUpDownCounter", SuiteC::scenarioC6),
                ScenarioDescriptor.multiCycle("C7", "C", "Async ObservableGauge", SuiteC::scenarioC7),
                ScenarioDescriptor.of("C8", "C", "Metric Attributes Edge Cases", SuiteC::scenarioC8));
    }

    // C1: Sync Counter (Int64 & Float64) across multiple attribute sets + NaN ignored.
    private static void scenarioC1(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c1");

        LongCounter ic = meter.counterBuilder("c1.int.counter")
                .setDescription("int counter")
                .setUnit("1")
                .build();
        Attributes get = Attributes.of(AttributeKey.stringKey("method"), "GET");
        Attributes post = Attributes.of(AttributeKey.stringKey("method"), "POST");
        ic.add(5L, get);
        ic.add(7L, get);
        ic.add(3L, post);

        DoubleCounter fc = meter.counterBuilder("c1.float.counter")
                .setDescription("float counter")
                .setUnit("s")
                .ofDoubles()
                .build();
        fc.add(1.5d, get);
        fc.add(Double.NaN, get);
        fc.add(2.25d, get);
        fc.add(0.5d, post);
    }

    // C2: Sync UpDownCounter (Int64 & Float64) with positive & negative deltas + NaN ignored.
    private static void scenarioC2(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c2");

        LongUpDownCounter iud = meter.upDownCounterBuilder("c2.int.updown").build();
        Attributes db = Attributes.of(AttributeKey.stringKey("pool"), "db");
        iud.add(10L, db);
        iud.add(-4L, db);
        iud.add(-9L, db); // net -3

        DoubleUpDownCounter fud = meter.upDownCounterBuilder("c2.float.updown").ofDoubles().build();
        Attributes cache = Attributes.of(AttributeKey.stringKey("pool"), "cache");
        fud.add(10.5d, cache);
        fud.add(Double.NaN, cache);
        fud.add(-4.0d, cache);
        fud.add(-9.25d, cache); // net -2.75
    }

    // C3: Sync Gauge (Int64 & Float64) updated repeatedly within one collection window + NaN ignored.
    private static void scenarioC3(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c3");

        LongGauge ig = meter.gaugeBuilder("c3.int.gauge").ofLongs().build();
        Attributes temp = Attributes.of(AttributeKey.stringKey("sensor"), "temp");
        ig.set(42L, temp);
        ig.set(99L, temp);
        ig.set(17L, temp);

        DoubleGauge fg = meter.gaugeBuilder("c3.float.gauge").build();
        Attributes load = Attributes.of(AttributeKey.stringKey("sensor"), "load");
        fg.set(42.5d, load);
        fg.set(99.0d, load);
        fg.set(Double.NaN, load);
        fg.set(17.25d, load);
    }

    // C4: Sync Histogram (ExplicitBucketHistogram): default boundaries, advisory boundaries,
    // exact upper-inclusive boundary values, NaN/+Inf/-Inf ignored, and negative values omitting sum.
    private static void scenarioC4(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c4");

        LongHistogram ih = meter.histogramBuilder("c4.int.hist.default").ofLongs().build();
        Attributes defAttrs = Attributes.of(AttributeKey.stringKey("kind"), "default");
        for (long v : new long[] {0L, 5L, 10L, 50L, 100L, 10000L, 10001L}) {
            ih.record(v, defAttrs);
        }

        DoubleHistogram fh = meter.histogramBuilder("c4.float.hist.advisory")
                .setExplicitBucketBoundariesAdvice(List.of(10.0d, 50.0d, 100.0d))
                .build();
        Attributes posAttrs = Attributes.of(AttributeKey.stringKey("kind"), "positive");
        for (double v : new double[] {
            0.0d, 5.0d, 10.0d, 50.0d, 100.0d, 10000.0d, 10001.0d,
            Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
        }) {
            fh.record(v, posAttrs);
        }

        DoubleHistogram fhNeg = meter.histogramBuilder("c4.float.hist.negative")
                .setExplicitBucketBoundariesAdvice(List.of(10.0d, 50.0d, 100.0d))
                .build();
        Attributes negAttrs = Attributes.of(AttributeKey.stringKey("kind"), "negative");
        fhNeg.record(-5.0d, negAttrs);
        fhNeg.record(10.0d, negAttrs);
    }

    // C5: Base2ExponentialBucketHistogram via view matching "exp.latency*".
    private static void scenarioC5(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c5");

        DoubleHistogram expPos = meter.histogramBuilder("exp.latency").build();
        Attributes posAttrs = Attributes.of(AttributeKey.stringKey("series"), "pos");
        for (double v : new double[] {
            0.0d, 0.005d, 1.0d, 2.0d, 4.0d, 100.0d, 100000.0d,
            Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
        }) {
            expPos.record(v, posAttrs);
        }

        DoubleHistogram expNeg = meter.histogramBuilder("exp.latency.negative").build();
        Attributes negAttrs = Attributes.of(AttributeKey.stringKey("series"), "neg");
        for (double v : new double[] {-2.0d, -8.0d, 4.0d}) {
            expNeg.record(v, negAttrs);
        }
    }

    // C6: Async ObservableCounter & ObservableUpDownCounter with static {src: "proc"} and
    // disappearing/reappearing {src: "ephemeral"} series across 3 cycles.
    private static void scenarioC6(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c6");

        ObservableLongMeasurement obsCounter = meter.counterBuilder("c6.async.counter").buildObserver();
        ObservableLongMeasurement obsUpDown = meter.upDownCounterBuilder("c6.async.updown").buildObserver();

        AtomicLong cycle = new AtomicLong();
        Attributes proc = Attributes.of(AttributeKey.stringKey("src"), "proc");
        Attributes ephemeral = Attributes.of(AttributeKey.stringKey("src"), "ephemeral");

        BatchCallback reg = meter.batchCallback(() -> {
            long c = cycle.get();
            if (c == 1L) {
                obsCounter.record(100L, proc);
                obsUpDown.record(50L, proc);
                obsCounter.record(10L, ephemeral);
                obsUpDown.record(5L, ephemeral);
            } else if (c == 2L) {
                obsCounter.record(130L, proc);
                obsUpDown.record(35L, proc);
                // ephemeral intentionally omitted in Cycle 2
            } else if (c == 3L) {
                obsCounter.record(130L, proc);
                obsUpDown.record(45L, proc);
                obsCounter.record(25L, ephemeral);
                obsUpDown.record(2L, ephemeral);
            }
        }, obsCounter, obsUpDown);
        try {
            // Cycle 1: proc=(100, 50), ephemeral=(10, 5)
            cycle.set(1L);
            flush.run();

            // Cycle 2: proc=(130, 35), ephemeral omitted
            cycle.set(2L);
            flush.run();

            // Cycle 3: proc=(130, 45), ephemeral=(25, 2) reappears
            cycle.set(3L);
            flush.run();
        } finally {
            reg.close();
        }
    }

    // C7: Async ObservableGauge with dynamic series across 2 cycles.
    private static void scenarioC7(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c7");

        ObservableLongMeasurement obsGauge = meter.gaugeBuilder("c7.async.gauge").ofLongs().buildObserver();
        AtomicLong cycle = new AtomicLong();
        Attributes hostA = Attributes.of(AttributeKey.stringKey("host"), "a");
        Attributes hostB = Attributes.of(AttributeKey.stringKey("host"), "b");
        Attributes hostC = Attributes.of(AttributeKey.stringKey("host"), "c");

        BatchCallback reg = meter.batchCallback(() -> {
            long c = cycle.get();
            if (c == 1L) {
                obsGauge.record(10L, hostA);
                obsGauge.record(20L, hostB);
            } else if (c == 2L) {
                obsGauge.record(15L, hostA);
                obsGauge.record(30L, hostC);
            }
        }, obsGauge);
        try {
            cycle.set(1L);
            flush.run();

            cycle.set(2L);
            flush.run();
        } finally {
            reg.close();
        }
    }

    // C8: Metric Attributes Edge Cases (empty set {}, duplicate keys k=1,k=2 -> k=2, slice attributes).
    private static void scenarioC8(OpenTelemetry otel, Runnable flush) {
        Meter meter = otel.getMeterProvider().get("conformance.c8");

        LongCounter ctr = meter.counterBuilder("c8.attrs.counter").build();
        // Empty attribute set {}
        ctr.add(1L);
        // Duplicate keys in one recording: last wins (k="second")
        ctr.add(2L, Attributes.builder().put("k", "first").put("k", "second").build());
        // Confirm deduplication merges with canonical k="second"
        ctr.add(3L, Attributes.of(AttributeKey.stringKey("k"), "second"));
        // Slice attributes
        ctr.add(4L, Attributes.builder()
                .put(AttributeKey.stringArrayKey("tags"), List.of("a", "b"))
                .put(AttributeKey.longArrayKey("nums"), List.of(1L, 2L, 3L))
                .build());
    }
}
