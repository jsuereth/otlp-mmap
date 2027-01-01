use super::FlushFn;
use anyhow::Result;
use opentelemetry::metrics::MeterProvider;
use opentelemetry::{Array, KeyValue, StringValue, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// C1: Sync Counter (u64 & f64) across multiple attribute sets + NaN ignored.
pub fn scenario_c1<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c1");

    let ic = meter
        .u64_counter("c1.int.counter")
        .with_description("int counter")
        .with_unit("1")
        .build();
    ic.add(5, &[KeyValue::new("method", "GET")]);
    ic.add(7, &[KeyValue::new("method", "GET")]);
    ic.add(3, &[KeyValue::new("method", "POST")]);

    let fc = meter
        .f64_counter("c1.float.counter")
        .with_description("float counter")
        .with_unit("s")
        .build();
    fc.add(1.5, &[KeyValue::new("method", "GET")]);
    fc.add(f64::NAN, &[KeyValue::new("method", "GET")]);
    fc.add(2.25, &[KeyValue::new("method", "GET")]);
    fc.add(0.5, &[KeyValue::new("method", "POST")]);
    Ok(())
}

/// C2: Sync UpDownCounter (i64 & f64) with positive & negative deltas + NaN ignored.
pub fn scenario_c2<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c2");

    let iud = meter.i64_up_down_counter("c2.int.updown").build();
    iud.add(10, &[KeyValue::new("pool", "db")]);
    iud.add(-4, &[KeyValue::new("pool", "db")]);
    iud.add(-9, &[KeyValue::new("pool", "db")]);

    let fud = meter.f64_up_down_counter("c2.float.updown").build();
    fud.add(10.5, &[KeyValue::new("pool", "cache")]);
    fud.add(f64::NAN, &[KeyValue::new("pool", "cache")]);
    fud.add(-4.0, &[KeyValue::new("pool", "cache")]);
    fud.add(-9.25, &[KeyValue::new("pool", "cache")]);
    Ok(())
}

/// C3: Sync Gauge (i64 & f64) updated repeatedly within one window + NaN ignored.
pub fn scenario_c3<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c3");

    let ig = meter.i64_gauge("c3.int.gauge").build();
    ig.record(42, &[KeyValue::new("sensor", "temp")]);
    ig.record(99, &[KeyValue::new("sensor", "temp")]);
    ig.record(17, &[KeyValue::new("sensor", "temp")]);

    let fg = meter.f64_gauge("c3.float.gauge").build();
    fg.record(42.5, &[KeyValue::new("sensor", "load")]);
    fg.record(99.0, &[KeyValue::new("sensor", "load")]);
    fg.record(f64::NAN, &[KeyValue::new("sensor", "load")]);
    fg.record(17.25, &[KeyValue::new("sensor", "load")]);
    Ok(())
}

/// C4: Sync Histogram (ExplicitBucketHistogram): default bounds, advisory bounds,
/// exact boundary values, NaN/±Inf ignored, and negative values omitting sum.
pub fn scenario_c4<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c4");

    let ih = meter.u64_histogram("c4.int.hist.default").build();
    for v in [0_u64, 5, 10, 50, 100, 10000, 10001] {
        ih.record(v, &[KeyValue::new("kind", "default")]);
    }

    let fh = meter
        .f64_histogram("c4.float.hist.advisory")
        .with_boundaries(vec![10.0, 50.0, 100.0])
        .build();
    for v in [
        0.0,
        5.0,
        10.0,
        50.0,
        100.0,
        10000.0,
        10001.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        fh.record(v, &[KeyValue::new("kind", "positive")]);
    }

    let fh_neg = meter
        .f64_histogram("c4.float.hist.negative")
        .with_boundaries(vec![10.0, 50.0, 100.0])
        .build();
    fh_neg.record(-5.0, &[KeyValue::new("kind", "negative")]);
    fh_neg.record(10.0, &[KeyValue::new("kind", "negative")]);
    Ok(())
}

/// C5: Base2ExponentialBucketHistogram via view matching "exp.latency*".
pub fn scenario_c5<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c5");

    let exp_pos = meter.f64_histogram("exp.latency").build();
    for v in [
        0.0,
        0.005,
        1.0,
        2.0,
        4.0,
        100.0,
        100000.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        exp_pos.record(v, &[KeyValue::new("series", "pos")]);
    }

    let exp_neg = meter.f64_histogram("exp.latency.negative").build();
    for v in [-2.0, -8.0, 4.0] {
        exp_neg.record(v, &[KeyValue::new("series", "neg")]);
    }
    Ok(())
}

/// C6: Async ObservableCounter & ObservableUpDownCounter with static {src: "proc"} and
/// disappearing/reappearing {src: "ephemeral"} series across 3 cycles.
pub fn scenario_c6<MP: MeterProvider>(mp: &MP, flush: FlushFn<'_>) -> Result<()> {
    let meter = mp.meter("conformance.c6");

    let cycle = Arc::new(AtomicI64::new(0));

    let c_clone = Arc::clone(&cycle);
    let _obs_counter = meter
        .u64_observable_counter("c6.async.counter")
        .with_callback(move |obs| match c_clone.load(Ordering::Relaxed) {
            1 => {
                obs.observe(100, &[KeyValue::new("src", "proc")]);
                obs.observe(10, &[KeyValue::new("src", "ephemeral")]);
            }
            2 => {
                obs.observe(130, &[KeyValue::new("src", "proc")]);
                // ephemeral intentionally omitted in Cycle 2
            }
            3 => {
                obs.observe(130, &[KeyValue::new("src", "proc")]);
                obs.observe(25, &[KeyValue::new("src", "ephemeral")]);
            }
            _ => {}
        })
        .build();

    let u_clone = Arc::clone(&cycle);
    let _obs_updown = meter
        .i64_observable_up_down_counter("c6.async.updown")
        .with_callback(move |obs| match u_clone.load(Ordering::Relaxed) {
            1 => {
                obs.observe(50, &[KeyValue::new("src", "proc")]);
                obs.observe(5, &[KeyValue::new("src", "ephemeral")]);
            }
            2 => {
                obs.observe(35, &[KeyValue::new("src", "proc")]);
                // ephemeral intentionally omitted in Cycle 2
            }
            3 => {
                obs.observe(45, &[KeyValue::new("src", "proc")]);
                obs.observe(2, &[KeyValue::new("src", "ephemeral")]);
            }
            _ => {}
        })
        .build();

    // Cycle 1: proc=(100, 50), ephemeral=(10, 5)
    cycle.store(1, Ordering::Relaxed);
    flush()?;

    // Cycle 2: proc=(130, 35), ephemeral omitted
    cycle.store(2, Ordering::Relaxed);
    flush()?;

    // Cycle 3: proc=(130, 45), ephemeral=(25, 2) reappears
    cycle.store(3, Ordering::Relaxed);
    flush()
}

/// C7: Async ObservableGauge with dynamic series across 2 cycles.
pub fn scenario_c7<MP: MeterProvider>(mp: &MP, flush: FlushFn<'_>) -> Result<()> {
    let meter = mp.meter("conformance.c7");

    let cycle = Arc::new(AtomicI64::new(0));
    let cy_clone = Arc::clone(&cycle);
    let _obs_gauge = meter
        .i64_observable_gauge("c7.async.gauge")
        .with_callback(move |obs| match cy_clone.load(Ordering::Relaxed) {
            1 => {
                obs.observe(10, &[KeyValue::new("host", "a")]);
                obs.observe(20, &[KeyValue::new("host", "b")]);
            }
            2 => {
                obs.observe(15, &[KeyValue::new("host", "a")]);
                obs.observe(30, &[KeyValue::new("host", "c")]);
            }
            _ => {}
        })
        .build();

    cycle.store(1, Ordering::Relaxed);
    flush()?;

    cycle.store(2, Ordering::Relaxed);
    flush()
}

/// C8: Metric Attributes Edge Cases (empty set {}, duplicate keys k=first,k=second -> k=second, slices).
pub fn scenario_c8<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.c8");
    let ctr = meter.u64_counter("c8.attrs.counter").build();

    ctr.add(1, &[]);
    ctr.add(
        2,
        &[KeyValue::new("k", "first"), KeyValue::new("k", "second")],
    );
    ctr.add(3, &[KeyValue::new("k", "second")]);
    ctr.add(
        4,
        &[
            KeyValue::new(
                "tags",
                Value::Array(Array::String(vec![
                    StringValue::from("a"),
                    StringValue::from("b"),
                ])),
            ),
            KeyValue::new("nums", Value::Array(Array::I64(vec![1, 2, 3]))),
        ],
    );
    Ok(())
}
