use super::FlushFn;
use anyhow::Result;
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// D1: Cumulative Multi-Cycle (Cycle 1: +5, Cycle 2: idle, Cycle 3: +7 => 5 -> 5 -> 12).
pub fn scenario_d1<MP: MeterProvider>(mp: &MP, flush: FlushFn<'_>) -> Result<()> {
    let meter = mp.meter("conformance.d1");
    let ctr = meter.u64_counter("d1.cumulative.counter").build();
    let attrs = [KeyValue::new("env", "test")];

    ctr.add(5, &attrs);
    flush()?;

    // Cycle 2: idle
    flush()?;

    ctr.add(7, &attrs);
    flush()
}

/// D2: Delta Multi-Cycle + Idle Gap + UpDownCounter + ExpHistogram (d2.exp_hist).
pub fn scenario_d2<MP: MeterProvider>(mp: &MP, flush: FlushFn<'_>) -> Result<()> {
    let meter = mp.meter("conformance.d2");
    let ctr = meter.u64_counter("d2.delta.counter").build();
    let ud = meter.i64_up_down_counter("d2.delta.updown").build();
    let exp_hist = meter.f64_histogram("d2.exp_hist").build();
    let attrs = [KeyValue::new("op", "work")];

    // Cycle 1
    ctr.add(5, &attrs);
    ud.add(10, &attrs);
    exp_hist.record(1.0, &attrs);
    exp_hist.record(1000.0, &attrs);
    flush()?;

    // Cycle 2: idle
    flush()?;

    // Cycle 3
    ctr.add(3, &attrs);
    ud.add(-4, &attrs);
    exp_hist.record(2.0, &attrs);
    flush()
}

/// D3: LowMemory Temporality across all 6 instruments:
/// sync Counter & Histogram -> DELTA; sync UpDownCounter, async ObservableCounter &
/// async ObservableUpDownCounter -> CUMULATIVE; async ObservableGauge -> Gauge.
pub fn scenario_d3<MP: MeterProvider>(mp: &MP, flush: FlushFn<'_>) -> Result<()> {
    let meter = mp.meter("conformance.d3");
    let ctr = meter.u64_counter("d3.lowmem.counter").build();
    let hist = meter.f64_histogram("d3.lowmem.hist").build();
    let ud = meter.i64_up_down_counter("d3.lowmem.updown").build();
    let attrs = [KeyValue::new("tier", "lowmem")];

    let cycle = Arc::new(AtomicI64::new(0));

    let c_ctr = Arc::clone(&cycle);
    let _obs_ctr = meter
        .u64_observable_counter("d3.lowmem.obs_counter")
        .with_callback(move |obs| match c_ctr.load(Ordering::Relaxed) {
            1 => obs.observe(100, &[KeyValue::new("tier", "lowmem")]),
            2 => obs.observe(130, &[KeyValue::new("tier", "lowmem")]),
            _ => {}
        })
        .build();

    let c_ud = Arc::clone(&cycle);
    let _obs_ud = meter
        .i64_observable_up_down_counter("d3.lowmem.obs_updown")
        .with_callback(move |obs| match c_ud.load(Ordering::Relaxed) {
            1 => obs.observe(50, &[KeyValue::new("tier", "lowmem")]),
            2 => obs.observe(35, &[KeyValue::new("tier", "lowmem")]),
            _ => {}
        })
        .build();

    let c_gauge = Arc::clone(&cycle);
    let _obs_gauge = meter
        .i64_observable_gauge("d3.lowmem.obs_gauge")
        .with_callback(move |obs| match c_gauge.load(Ordering::Relaxed) {
            1 => obs.observe(10, &[KeyValue::new("tier", "lowmem")]),
            2 => obs.observe(20, &[KeyValue::new("tier", "lowmem")]),
            _ => {}
        })
        .build();

    // Cycle 1
    cycle.store(1, Ordering::Relaxed);
    ctr.add(4, &attrs);
    hist.record(25.0, &attrs);
    ud.add(10, &attrs);
    flush()?;

    // Cycle 2
    cycle.store(2, Ordering::Relaxed);
    ctr.add(6, &attrs);
    hist.record(75.0, &attrs);
    ud.add(-3, &attrs);
    flush()
}
