use super::FlushFn;
use anyhow::Result;
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, KeyValue};

/// F1: ExemplarFilter modes (trace_based, always_off, always_on) across sampled, unsampled, and no-span contexts.
pub fn scenario_f1<TP, MP>(tp: &TP, mp: &MP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
{
    let tracer = tp.tracer("conformance.f1");
    let meter = mp.meter("conformance.f1");
    let ctr = meter.u64_counter("f1.exemplar.counter").build();

    // 1. Active sampled span context
    tracer.in_span("f1.sampled.span", |_cx| {
        ctr.add(10, &[KeyValue::new("ctx", "sampled")]);
    });

    // 2. Active unsampled valid SpanContext
    let unsampled_sc = SpanContext::new(
        TraceId::from_bytes([0xF1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
        SpanId::from_bytes([0xF1, 1, 2, 3, 4, 5, 6, 7]),
        TraceFlags::NOT_SAMPLED,
        false,
        TraceState::NONE,
    );
    {
        let _guard = Context::new()
            .with_remote_span_context(unsampled_sc)
            .attach();
        ctr.add(20, &[KeyValue::new("ctx", "unsampled")]);
    }

    // 3. No span context
    {
        let _guard = Context::new().attach();
        ctr.add(30, &[KeyValue::new("ctx", "none")]);
    }
    Ok(())
}

/// F2: filtered_attributes Population (view retains http.method; drops request.id & user.tier).
pub fn scenario_f2<TP, MP>(tp: &TP, mp: &MP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
{
    let tracer = tp.tracer("conformance.f2");
    let meter = mp.meter("conformance.f2");
    let reqs = meter.u64_counter("f2.http.requests").build();

    tracer.in_span("f2.req.span", |_cx| {
        reqs.add(
            1,
            &[
                KeyValue::new("http.method", "POST"),
                KeyValue::new("request.id", "req-042"),
                KeyValue::new("user.tier", "enterprise"),
            ],
        );
    });
    Ok(())
}

/// F3: Reservoir Sizing per Aggregation.
pub fn scenario_f3<TP, MP>(tp: &TP, mp: &MP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
{
    let tracer = tp.tracer("conformance.f3");
    let meter = mp.meter("conformance.f3");

    let ctr = meter.u64_counter("f3.counter").build();
    let gauge = meter.f64_gauge("f3.gauge").build();
    let explicit_hist = meter
        .f64_histogram("f3.explicit_hist")
        .with_boundaries(vec![10.0, 50.0, 100.0])
        .build();
    let exp_hist = meter.f64_histogram("f3.exp_hist").build();

    let bucket_samples = [5.0, 25.0, 75.0, 150.0];

    tracer.in_span("f3.reservoir.span", |_cx| {
        for i in 0..30_u64 {
            ctr.add(i + 1, &[]);
            gauge.record((i + 1) as f64, &[]);
            explicit_hist.record(bucket_samples[(i as usize) % bucket_samples.len()], &[]);
            exp_hist.record(((i + 1) as f64) * 1.5, &[]);
        }
    });
    Ok(())
}

/// F4: Unconditional Exemplar Reset on Export in Cumulative mode.
pub fn scenario_f4<TP, MP>(tp: &TP, mp: &MP, flush: FlushFn<'_>) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
{
    let tracer = tp.tracer("conformance.f4");
    let meter = mp.meter("conformance.f4");
    let ctr = meter.u64_counter("f4.counter").build();

    tracer.in_span("f4.cycle1.span", |_cx| {
        for _ in 0..5 {
            ctr.add(1, &[KeyValue::new("op", "read")]);
        }
    });
    flush()?;

    // Cycle 2: 0 observations -> unchanged cumulative sum (5) with 0 exemplars
    flush()
}
