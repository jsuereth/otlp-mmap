use super::DEFAULT_SCHEMA_URL;
use anyhow::Result;
use opentelemetry::metrics::MeterProvider;
use opentelemetry::{InstrumentationScope, KeyValue};

/// E1: Selectors, case-insensitive globs, single-char ?, unit, meter identity, rename & description.
pub fn scenario_e1<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.e1");

    let http_dur = meter
        .f64_histogram("HTTP.Server.Duration")
        .with_description("original http desc")
        .build();
    http_dur.record(12.5, &[KeyValue::new("route", "/home")]);

    let db_time = meter
        .f64_histogram("db.q.time")
        .with_unit("ms")
        .with_description("original db desc")
        .build();
    db_time.record(4.5, &[KeyValue::new("db.system", "postgres")]);

    let special_scope = InstrumentationScope::builder("e1.special.meter")
        .with_version("2.0.0")
        .with_schema_url(DEFAULT_SCHEMA_URL)
        .build();
    let special_meter = mp.meter_with_scope(special_scope);
    let special_ctr = special_meter
        .u64_counter("e1.special.counter")
        .with_description("original special desc")
        .build();
    special_ctr.add(7, &[KeyValue::new("kind", "special")]);

    let unmatched = meter
        .u64_counter("e1.unmatched.counter")
        .with_description("unmatched original")
        .build();
    unmatched.add(3, &[]);
    Ok(())
}

/// E2: Drop View (internal.debug.*) & Multi-View Fan-Out (rpc.duration -> explicit + exp).
pub fn scenario_e2<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.e2");

    let debug_noise = meter.u64_counter("internal.debug.noise").build();
    debug_noise.add(999, &[KeyValue::new("drop", "yes")]);

    let rpc_dur = meter.f64_histogram("rpc.duration").build();
    for v in [5.0, 25.0, 75.0, 150.0] {
        rpc_dur.record(v, &[KeyValue::new("rpc.service", "orders")]);
    }
    Ok(())
}

/// E3: attribute_keys Filtering (excluded wins over included) & Series Merging.
pub fn scenario_e3<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.e3");
    let reqs = meter.u64_counter("http.requests").build();

    reqs.add(
        1,
        &[
            KeyValue::new("http.method", "GET"),
            KeyValue::new("http.status_code", 200_i64),
            KeyValue::new("tenant", "acme"),
            KeyValue::new("request.id", "req-1"),
        ],
    );
    reqs.add(
        2,
        &[
            KeyValue::new("http.method", "GET"),
            KeyValue::new("http.status_code", 200_i64),
            KeyValue::new("tenant", "beta"),
            KeyValue::new("request.id", "req-2"),
        ],
    );
    reqs.add(
        3,
        &[
            KeyValue::new("http.method", "GET"),
            KeyValue::new("http.status_code", 200_i64),
            KeyValue::new("tenant", "gamma"),
            KeyValue::new("request.id", "req-3"),
        ],
    );
    Ok(())
}

/// E4: View Aggregation Overrides (custom boundaries + no min/max, hist -> sum, empty boundaries).
pub fn scenario_e4<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.e4");

    let custom_hist = meter.f64_histogram("e4.hist.custom").build();
    for v in [0.5, 5.0, 50.0, 200.0] {
        custom_hist.record(v, &[]);
    }

    let hist_as_sum = meter.f64_histogram("e4.hist.as_sum").build();
    hist_as_sum.record(5.0, &[KeyValue::new("slot", "a")]);
    hist_as_sum.record(12.0, &[KeyValue::new("slot", "a")]);

    let empty_bounds_hist = meter.f64_histogram("e4.hist.empty_bounds").build();
    empty_bounds_hist.record(3.0, &[]);
    empty_bounds_hist.record(7.0, &[]);
    Ok(())
}

/// E5: Cardinality Limits & Overflow Bucket (reader default=5, view limit=3, 8 distinct series each).
pub fn scenario_e5<MP: MeterProvider>(mp: &MP) -> Result<()> {
    let meter = mp.meter("conformance.e5");
    let def_limited = meter.u64_counter("e5.default_limited").build();
    let view_limited = meter.u64_counter("e5.view_limited").build();

    for i in 0..8 {
        let uid = format!("u{i}");
        def_limited.add(1, &[KeyValue::new("user_id", uid.clone())]);
        view_limited.add(1, &[KeyValue::new("user_id", uid)]);
    }
    Ok(())
}
