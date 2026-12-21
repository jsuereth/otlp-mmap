use anyhow::Result;
use opentelemetry::KeyValue;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer, TracerProvider};
use std::time::{Duration, UNIX_EPOCH};

/// H1: Core multi-signal workload (Traces + Metrics + Logs) for disabled:true and OTAP/gRPC parity.
pub fn scenario_h1<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.h1");
    let meter = mp.meter("conformance.h1");
    let logger = lp.logger("conformance.h1");

    let root_builder = tracer
        .span_builder("h1.root")
        .with_kind(SpanKind::Server)
        .with_attributes([KeyValue::new("transport", "parity")]);

    tracer.in_span_with_builder(root_builder, |root_cx| {
        let child_builder = tracer
            .span_builder("h1.child")
            .with_kind(SpanKind::Client)
            .with_attributes([KeyValue::new("attempt", 1_i64)]);
        tracer.in_span_with_builder_and_context(child_builder, &root_cx, |child_cx| {
            child_cx.span().set_status(Status::Ok);

            let mut rec = logger.create_log_record();
            rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
            rec.set_severity_number(Severity::Info);
            rec.set_severity_text("INFO");
            rec.set_event_name("h1.parity.log");
            rec.set_body(AnyValue::String("otap parity log".into()));
            rec.add_attribute("component", "h1");
            logger.emit(rec);
        });

        let ctr = meter.u64_counter("h1.requests").build();
        ctr.add(4, &[KeyValue::new("route", "/parity")]);

        let gauge = meter.f64_gauge("h1.temperature").build();
        gauge.record(21.5, &[KeyValue::new("zone", "a")]);

        let hist = meter
            .f64_histogram("h1.latency")
            .with_boundaries(vec![10.0, 50.0, 100.0])
            .build();
        hist.record(15.0, &[]);
        hist.record(75.0, &[]);
    });

    Ok(())
}

/// H2: Named Policies & Multi-File workload (run per file in --mmap-dir: audit-app.otlp and app.otlp).
pub fn scenario_h2<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.h2");
    let meter = mp.meter("conformance.h2");
    let logger = lp.logger("conformance.h2");

    let builder = tracer
        .span_builder("h2.policy.span")
        .with_attributes([KeyValue::new("policy.test", "multifile")]);

    tracer.in_span_with_builder(builder, |_cx| {
        let ctr = meter.u64_counter("h2.policy.counter").build();
        ctr.add(3, &[KeyValue::new("kind", "multifile")]);

        let mut rec = logger.create_log_record();
        rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
        rec.set_severity_number(Severity::Info);
        rec.set_event_name("h2.policy.log");
        rec.set_body(AnyValue::String("multifile policy log".into()));
        logger.emit(rec);
    });

    Ok(())
}
