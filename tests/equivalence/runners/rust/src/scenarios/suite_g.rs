use super::DEFAULT_SCHEMA_URL;
use anyhow::Result;
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, InstrumentationScope, Key};
use std::collections::HashMap;
use std::time::{Duration, UNIX_EPOCH};

/// G1: Full LogRecord Data Model & every AnyValue body kind.
pub fn scenario_g1<LP: LoggerProvider>(lp: &LP) -> Result<()> {
    let scope = InstrumentationScope::builder("conformance.g1")
        .with_version("1.0.0")
        .with_schema_url(DEFAULT_SCHEMA_URL)
        .build();
    let logger = lp.logger_with_scope(scope);

    let base_ts: u64 = 1_700_000_000_000_000_000;

    let mut inner_map = HashMap::new();
    inner_map.insert(Key::new("ok"), AnyValue::Boolean(true));
    let mut root_map = HashMap::new();
    root_map.insert(Key::new("msg"), AnyValue::String("nested map".into()));
    root_map.insert(
        Key::new("tags"),
        AnyValue::ListAny(Box::new(vec![
            AnyValue::String("vip".into()),
            AnyValue::Int(7),
        ])),
    );
    root_map.insert(Key::new("inner"), AnyValue::Map(Box::new(inner_map)));

    struct LogEntrySpec {
        sev: Option<Severity>,
        sev_text: Option<&'static str>,
        event_name: &'static str,
        body: Option<AnyValue>,
    }

    #[allow(clippy::approx_constant)]
    let entries = vec![
        LogEntrySpec {
            sev: None,
            sev_text: None,
            event_name: "g1.unspec",
            body: Some(AnyValue::String("unspecified severity".into())),
        },
        LogEntrySpec {
            sev: Some(Severity::Trace),
            sev_text: Some("TRACE"),
            event_name: "g1.str",
            body: Some(AnyValue::String("hello log body".into())),
        },
        LogEntrySpec {
            sev: Some(Severity::Debug),
            sev_text: Some("DEBUG"),
            event_name: "g1.int",
            body: Some(AnyValue::Int(123_456_789)),
        },
        LogEntrySpec {
            sev: Some(Severity::Info),
            sev_text: Some("INFO"),
            event_name: "g1.float",
            body: Some(AnyValue::Double(3.14159)),
        },
        LogEntrySpec {
            sev: Some(Severity::Warn),
            sev_text: Some("WARN"),
            event_name: "g1.bool",
            body: Some(AnyValue::Boolean(true)),
        },
        LogEntrySpec {
            sev: Some(Severity::Error),
            sev_text: Some("ERROR"),
            event_name: "g1.bytes",
            body: Some(AnyValue::Bytes(Box::new(vec![0xDE, 0xAD, 0xBE, 0xEF]))),
        },
        LogEntrySpec {
            sev: Some(Severity::Fatal),
            sev_text: Some("FATAL"),
            event_name: "g1.slice",
            body: Some(AnyValue::ListAny(Box::new(vec![
                AnyValue::String("elem1".into()),
                AnyValue::Int(42),
                AnyValue::ListAny(Box::new(vec![AnyValue::Boolean(false)])),
            ]))),
        },
        LogEntrySpec {
            sev: Some(Severity::Info),
            sev_text: Some("INFO"),
            event_name: "g1.map",
            body: Some(AnyValue::Map(Box::new(root_map))),
        },
        LogEntrySpec {
            sev: Some(Severity::Info),
            sev_text: Some("INFO"),
            event_name: "g1.empty",
            body: None,
        },
    ];

    for (i, e) in entries.into_iter().enumerate() {
        let mut rec = logger.create_log_record();
        let ts = base_ts + (i as u64) * 1_000_000;
        rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(ts));
        rec.set_observed_timestamp(UNIX_EPOCH + Duration::from_nanos(ts + 500_000));
        if let Some(s) = e.sev {
            rec.set_severity_number(s);
        }
        if let Some(st) = e.sev_text {
            rec.set_severity_text(st);
        }
        rec.set_event_name(e.event_name);
        if let Some(b) = e.body {
            rec.set_body(b);
        }
        rec.add_attribute("entry.idx", i as i64);
        logger.emit(rec);
    }
    Ok(())
}

/// G2: Trace-Correlated Logs (active sampled span, active unsampled span, background context).
pub fn scenario_g2<TP, LP>(tp: &TP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.g2");
    let logger = lp.logger("conformance.g2");

    // 1. Inside active sampled span
    tracer.in_span("g2.sampled.span", |_cx| {
        let mut r1 = logger.create_log_record();
        r1.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_001_000_000));
        r1.set_severity_number(Severity::Info);
        r1.set_event_name("g2.sampled");
        r1.set_body(AnyValue::String("inside sampled span".into()));
        logger.emit(r1);
    });

    // 2. Inside active unsampled valid SpanContext
    let unsampled_sc = SpanContext::new(
        TraceId::from_bytes([0x62, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
        SpanId::from_bytes([0x62, 1, 2, 3, 4, 5, 6, 7]),
        TraceFlags::NOT_SAMPLED,
        false,
        TraceState::NONE,
    );
    {
        let _guard = Context::new()
            .with_remote_span_context(unsampled_sc)
            .attach();
        let mut r2 = logger.create_log_record();
        r2.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_002_000_000));
        r2.set_severity_number(Severity::Warn);
        r2.set_event_name("g2.unsampled");
        r2.set_body(AnyValue::String("inside unsampled span".into()));
        logger.emit(r2);
    }

    // 3. Outside any span
    {
        let _guard = Context::new().attach();
        let mut r3 = logger.create_log_record();
        r3.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_003_000_000));
        r3.set_severity_number(Severity::Error);
        r3.set_event_name("g2.no_span");
        r3.set_body(AnyValue::String("outside span".into()));
        logger.emit(r3);
    }
    Ok(())
}

/// G3: LoggerConfigurator Filtering.
pub fn scenario_g3<TP, LP>(tp: &TP, lp: &LP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
    LP: LoggerProvider,
{
    let tracer = tp.tracer("conformance.g3");

    let def_log = lp.logger("app.default");
    let noisy_log = lp.logger("noisy.worker");
    let audit_log = lp.logger("audit.trail");
    let sampled_log = lp.logger("sampled.api");

    let emit =
        |l: &LP::Logger, sev: Option<Severity>, event_name: &'static str, body: &'static str| {
            let mut r = l.create_log_record();
            r.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
            if let Some(s) = sev {
                r.set_severity_number(s);
            }
            r.set_event_name(event_name);
            r.set_body(AnyValue::String(body.into()));
            l.emit(r);
        };

    // app.default (minimum_severity: info): DEBUG dropped; INFO, WARN, UNSPECIFIED(0) kept.
    emit(
        &def_log,
        Some(Severity::Debug),
        "g3.default.debug",
        "default debug dropped",
    );
    emit(
        &def_log,
        Some(Severity::Info),
        "g3.default.info",
        "default info kept",
    );
    emit(
        &def_log,
        Some(Severity::Warn),
        "g3.default.warn",
        "default warn kept",
    );
    emit(&def_log, None, "g3.default.unspec", "default unspec kept");

    // noisy.worker (enabled: false): all dropped.
    emit(
        &noisy_log,
        Some(Severity::Info),
        "g3.noisy.info",
        "noisy info dropped",
    );
    emit(
        &noisy_log,
        Some(Severity::Error),
        "g3.noisy.error",
        "noisy error dropped",
    );
    emit(&noisy_log, None, "g3.noisy.unspec", "noisy unspec dropped");

    // audit.trail (minimum_severity: debug): DEBUG, INFO, UNSPECIFIED kept.
    emit(
        &audit_log,
        Some(Severity::Debug),
        "g3.audit.debug",
        "audit debug kept",
    );
    emit(
        &audit_log,
        Some(Severity::Info),
        "g3.audit.info",
        "audit info kept",
    );
    emit(&audit_log, None, "g3.audit.unspec", "audit unspec kept");

    // sampled.api (trace_based: true): sampled-span & trace-less kept; unsampled-span dropped.
    tracer.in_span("g3.sampled.span", |_cx| {
        emit(
            &sampled_log,
            Some(Severity::Info),
            "g3.sampled.with_sampled_span",
            "sampled kept",
        );
    });

    let unsampled_sc = SpanContext::new(
        TraceId::from_bytes([0x63, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
        SpanId::from_bytes([0x63, 1, 2, 3, 4, 5, 6, 7]),
        TraceFlags::NOT_SAMPLED,
        false,
        TraceState::NONE,
    );
    {
        let _guard = Context::new()
            .with_remote_span_context(unsampled_sc)
            .attach();
        emit(
            &sampled_log,
            Some(Severity::Error),
            "g3.sampled.with_unsampled_span",
            "unsampled dropped",
        );
    }
    {
        let _guard = Context::new().attach();
        emit(
            &sampled_log,
            Some(Severity::Info),
            "g3.sampled.no_span",
            "no span kept",
        );
    }
    Ok(())
}

/// G4: Log Attribute Limits (attribute_count_limit=2, attribute_value_length_limit=8; 200-char body exempt).
pub fn scenario_g4<LP: LoggerProvider>(lp: &LP) -> Result<()> {
    let logger = lp.logger("conformance.g4");
    let long_body = "B".repeat(200);
    let long_val = "v".repeat(30);

    let mut rec = logger.create_log_record();
    rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
    rec.set_severity_number(Severity::Warn);
    rec.set_severity_text("WARN");
    rec.set_event_name("g4.limits");
    rec.set_body(AnyValue::String(long_body.into()));
    rec.add_attributes([
        ("k1", format!("11111111{long_val}")),
        ("k2", format!("22222222{long_val}")),
        ("k3.drop", format!("33333333{long_val}")),
        ("k4.drop", format!("44444444{long_val}")),
        ("k5.drop", format!("55555555{long_val}")),
    ]);
    logger.emit(rec);
    Ok(())
}
