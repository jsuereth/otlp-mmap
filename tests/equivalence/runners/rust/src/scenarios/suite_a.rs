use super::DEFAULT_SCHEMA_URL;
use anyhow::Result;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{Span, Tracer, TracerProvider};
use opentelemetry::{Array, InstrumentationScope, KeyValue, StringValue, Value};
use std::time::{Duration, UNIX_EPOCH};

fn all_type_attrs(prefix: &str) -> Vec<KeyValue> {
    vec![
        KeyValue::new(format!("{prefix}.str"), "hello-world"),
        KeyValue::new(format!("{prefix}.bool"), true),
        KeyValue::new(format!("{prefix}.int64"), -9_876_543_210_i64),
        KeyValue::new(format!("{prefix}.float64"), 123.456_f64),
        KeyValue::new(
            format!("{prefix}.str_arr"),
            Value::Array(Array::String(vec![
                StringValue::from("one"),
                StringValue::from("two"),
                StringValue::from(""),
            ])),
        ),
        KeyValue::new(
            format!("{prefix}.bool_arr"),
            Value::Array(Array::Bool(vec![true, false, true])),
        ),
        KeyValue::new(
            format!("{prefix}.int64_arr"),
            Value::Array(Array::I64(vec![-1, 0, 42])),
        ),
        KeyValue::new(
            format!("{prefix}.float64_arr"),
            Value::Array(Array::F64(vec![-1.5, 0.0, 2.25])),
        ),
        KeyValue::new(format!("{prefix}.empty_str"), ""),
        KeyValue::new(format!("{prefix}.utf8"), "日本語🚀"),
    ]
}

fn all_type_log_attrs(prefix: &str) -> Vec<(String, AnyValue)> {
    vec![
        (
            format!("{prefix}.str"),
            AnyValue::String("hello-world".into()),
        ),
        (format!("{prefix}.bool"), AnyValue::Boolean(true)),
        (format!("{prefix}.int64"), AnyValue::Int(-9_876_543_210)),
        (format!("{prefix}.float64"), AnyValue::Double(123.456)),
        (
            format!("{prefix}.str_arr"),
            AnyValue::ListAny(Box::new(vec![
                AnyValue::String("one".into()),
                AnyValue::String("two".into()),
                AnyValue::String("".into()),
            ])),
        ),
        (
            format!("{prefix}.bool_arr"),
            AnyValue::ListAny(Box::new(vec![
                AnyValue::Boolean(true),
                AnyValue::Boolean(false),
                AnyValue::Boolean(true),
            ])),
        ),
        (
            format!("{prefix}.int64_arr"),
            AnyValue::ListAny(Box::new(vec![
                AnyValue::Int(-1),
                AnyValue::Int(0),
                AnyValue::Int(42),
            ])),
        ),
        (
            format!("{prefix}.float64_arr"),
            AnyValue::ListAny(Box::new(vec![
                AnyValue::Double(-1.5),
                AnyValue::Double(0.0),
                AnyValue::Double(2.25),
            ])),
        ),
        (format!("{prefix}.empty_str"), AnyValue::String("".into())),
        (
            format!("{prefix}.utf8"),
            AnyValue::String("日本語🚀".into()),
        ),
    ]
}

/// A1: All Attribute Value Types across Resource (via harness), Scope, Span, Metric, and Log.
pub fn scenario_a1<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let scope = InstrumentationScope::builder("conformance.a1")
        .with_version("1.0.0")
        .with_attributes(all_type_attrs("scope"))
        .build();

    let tracer = tp.tracer_with_scope(scope.clone());
    let mut span = tracer
        .span_builder("a1.all_types.span")
        .with_attributes(all_type_attrs("span"))
        .start(&tracer);
    span.end();

    let meter = mp.meter_with_scope(scope.clone());
    let ctr = meter.u64_counter("a1.all_types.counter").build();
    ctr.add(1, &all_type_attrs("metric"));

    let logger = lp.logger_with_scope(scope);
    let mut rec = logger.create_log_record();
    rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
    rec.set_severity_number(Severity::Info);
    rec.set_severity_text("INFO");
    rec.set_body(AnyValue::String("a1 all types log".into()));
    rec.add_attributes(all_type_log_attrs("log"));
    logger.emit(rec);

    Ok(())
}

/// A2: Multi-Scope Identity (different version, different schema_url, plus scope attributes).
pub fn scenario_a2<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let scopes = [
        ("conformance.multi", "1.0.0", "", "v1"),
        ("conformance.multi", "2.0.0", "", "v2"),
        (
            "conformance.multi",
            "2.0.0",
            DEFAULT_SCHEMA_URL,
            "v2-schema",
        ),
    ];

    for (name, version, schema_url, tag) in scopes {
        let mut builder = InstrumentationScope::builder(name)
            .with_version(version)
            .with_attributes([KeyValue::new("scope.tag", tag)]);
        if !schema_url.is_empty() {
            builder = builder.with_schema_url(schema_url);
        }
        let scope = builder.build();

        let tracer = tp.tracer_with_scope(scope.clone());
        let mut span = tracer.start(format!("a2.span.{tag}"));
        span.end();

        let meter = mp.meter_with_scope(scope.clone());
        let ctr = meter.u64_counter("a2.counter").build();
        ctr.add(1, &[KeyValue::new("scope.tag", tag)]);

        let logger = lp.logger_with_scope(scope);
        let mut rec = logger.create_log_record();
        rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
        rec.set_severity_number(Severity::Info);
        rec.set_body(AnyValue::String(format!("a2 log {tag}").into()));
        logger.emit(rec);
    }
    Ok(())
}

/// A3: Declarative Config Resource Enrichment (fill_missing, override, sdk_only).
pub fn scenario_a3<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.a3");
    let mut span = tracer.start("a3.resource.span");
    span.end();

    let ctr = mp
        .meter("conformance.a3")
        .u64_counter("a3.resource.counter")
        .build();
    ctr.add(1, &[]);

    let logger = lp.logger("conformance.a3");
    let mut rec = logger.create_log_record();
    rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
    rec.set_severity_number(Severity::Info);
    rec.set_body(AnyValue::String("a3 resource log".into()));
    logger.emit(rec);
    Ok(())
}

/// A4: Resource Entities (`entity_refs` configured in mmap harness builder).
pub fn scenario_a4<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.a4");
    let mut span = tracer.start("a4.entity.span");
    span.end();

    let ctr = mp
        .meter("conformance.a4")
        .u64_counter("a4.entity.counter")
        .build();
    ctr.add(1, &[]);

    let logger = lp.logger("conformance.a4");
    let mut rec = logger.create_log_record();
    rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
    rec.set_severity_number(Severity::Info);
    rec.set_body(AnyValue::String("a4 entity log".into()));
    logger.emit(rec);
    Ok(())
}

/// A5: Config `${ENV:-default}` & Type Coercion.
pub fn scenario_a5<TP, MP, LP>(tp: &TP, mp: &MP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    MP: MeterProvider,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.a5");
    let mut span = tracer.start("a5.env.span");
    span.end();

    let ctr = mp
        .meter("conformance.a5")
        .u64_counter("a5.env.counter")
        .build();
    ctr.add(1, &[]);

    let logger = lp.logger("conformance.a5");
    let mut rec = logger.create_log_record();
    rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
    rec.set_severity_number(Severity::Info);
    rec.set_body(AnyValue::String("a5 env log".into()));
    logger.emit(rec);
    Ok(())
}
