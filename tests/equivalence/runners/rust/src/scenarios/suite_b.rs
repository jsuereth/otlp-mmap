use anyhow::Result;
use opentelemetry::trace::{
    Link, Span, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Array, Context, KeyValue, StringValue, Value};
use std::str::FromStr;
use std::time::{Duration, UNIX_EPOCH};

#[derive(Debug)]
struct DiskFullError;

impl std::fmt::Display for DiskFullError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("disk full")
    }
}

impl std::error::Error for DiskFullError {}

/// B1: Hierarchy, all 5 SpanKinds, TraceState, and remote parent SpanContext.
pub fn scenario_b1<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
    <TP::Tracer as Tracer>::Span: Send + Sync + 'static,
{
    let tracer = tp.tracer("conformance.b1");
    let ts = TraceState::from_str("vendor1=a,vendor2=b")?;
    let remote_parent = SpanContext::new(
        TraceId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
        SpanId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8]),
        TraceFlags::SAMPLED,
        true,
        ts,
    );
    let parent_cx = Context::new().with_remote_span_context(remote_parent);

    let root_builder = tracer.span_builder("b1.server").with_kind(SpanKind::Server);
    tracer.in_span_with_builder_and_context(root_builder, &parent_cx, |root_cx| {
        let children = [
            ("b1.internal", SpanKind::Internal),
            ("b1.client", SpanKind::Client),
            ("b1.producer", SpanKind::Producer),
            ("b1.consumer", SpanKind::Consumer),
        ];
        for (name, kind) in children {
            let mut child = tracer
                .span_builder(name)
                .with_kind(kind)
                .start_with_context(&tracer, &root_cx);
            child.end();
        }
    });
    Ok(())
}

/// B2: Span Lifecycle Mutations (UpdateName, SetAttributes overwrite, AddEvent, RecordError, AddLink).
pub fn scenario_b2<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b2");
    let link_ts = TraceState::from_str("linkvendor=lv1")?;
    let link_sc = SpanContext::new(
        TraceId::from_bytes([
            0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
            0x1e, 0x1f,
        ]),
        SpanId::from_bytes([0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28]),
        TraceFlags::SAMPLED,
        true,
        link_ts,
    );

    let mut span = tracer
        .span_builder("b2.initial.name")
        .with_start_time(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000))
        .with_attributes([
            KeyValue::new("attr.overwrite", "initial"),
            KeyValue::new("attr.keep", "kept"),
        ])
        .start(&tracer);

    span.update_name("b2.final.name");
    span.set_attributes([
        KeyValue::new("attr.overwrite", "updated"),
        KeyValue::new("attr.added", 7_i64),
    ]);
    span.add_event_with_timestamp(
        "b2.custom.event",
        UNIX_EPOCH + Duration::from_nanos(1_700_000_000_100_000_000),
        vec![
            KeyValue::new("ev.key", "ev.val"),
            KeyValue::new("ev.seq", 1_i64),
        ],
    );
    span.record_error(&DiskFullError);
    span.add_link(link_sc, vec![KeyValue::new("link.kind", "follow-up")]);
    span.end_with_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_500_000_000));
    Ok(())
}

/// B3: SetStatus Precedence (Ok > Error > Unset) & Description Rules.
pub fn scenario_b3<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b3");

    let mut s1 = tracer.start("b3.unset_only");
    s1.set_status(Status::Unset);
    s1.end();

    let mut s2 = tracer.start("b3.error_stays");
    s2.set_status(Status::error("db timeout"));
    s2.set_status(Status::error("retry failed"));
    s2.set_status(Status::Unset);
    s2.end();

    let mut s3 = tracer.start("b3.ok_precedence");
    s3.set_status(Status::Unset);
    s3.set_status(Status::error("db timeout"));
    s3.set_status(Status::error("retry failed"));
    s3.set_status(Status::Unset);
    s3.set_status(Status::Ok);
    s3.set_status(Status::error("too late"));
    s3.end();
    Ok(())
}

/// B4: Post-End() Immutability.
pub fn scenario_b4<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b4");
    let link_sc = SpanContext::new(
        TraceId::from_bytes([0x44, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]),
        SpanId::from_bytes([0x44, 1, 2, 3, 4, 5, 6, 7]),
        TraceFlags::SAMPLED,
        false,
        TraceState::NONE,
    );

    let mut span = tracer
        .span_builder("b4.immutable")
        .with_attributes([KeyValue::new("state", "before-end")])
        .start(&tracer);
    span.end();

    // All post-End() calls MUST be strict no-ops.
    span.update_name("b4.mutated.after.end");
    span.set_attributes([
        KeyValue::new("state", "after-end"),
        KeyValue::new("late.attr", "forbidden"),
    ]);
    span.add_event("b4.late.event", vec![]);
    span.add_link(link_sc, vec![]);
    span.set_status(Status::error("late error"));
    span.end();
    Ok(())
}

/// B5: Span Limits & dropped_*_count.
pub fn scenario_b5<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b5");

    let make_link = |idx: u8| -> Link {
        let sc = SpanContext::new(
            TraceId::from_bytes([0xB5, idx, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14]),
            SpanId::from_bytes([0xB5, idx, 1, 2, 3, 4, 5, 6]),
            TraceFlags::SAMPLED,
            false,
            TraceState::NONE,
        );
        Link::new(
            sc,
            vec![
                KeyValue::new("la1", "0123456789ABCDEF"),
                KeyValue::new("la2", i64::from(idx)),
                KeyValue::new("la3.drop", "drop-me-3"),
                KeyValue::new("la4.drop", "drop-me-4"),
            ],
            0,
        )
    };

    let mut span = tracer
        .span_builder("b5.limits.span")
        .with_attributes([
            KeyValue::new("a1.long", "0123456789ABCDEF"),
            KeyValue::new(
                "a2.arr",
                Value::Array(Array::String(vec![
                    StringValue::from("abcdefghijkl"),
                    StringValue::from("short"),
                ])),
            ),
            KeyValue::new("a3.keep", 3_i64),
            KeyValue::new("a4.drop", "dropped-4"),
            KeyValue::new("a5.drop", "dropped-5"),
            KeyValue::new("a6.drop", "dropped-6"),
        ])
        .with_links(vec![make_link(1), make_link(2), make_link(3), make_link(4)])
        .start(&tracer);

    for i in 1_u64..=4 {
        span.add_event_with_timestamp(
            format!("b5.ev.{i}"),
            UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000 + i * 1_000_000),
            vec![
                KeyValue::new("ea1", "1234567890123456"),
                KeyValue::new("ea2", i as i64),
                KeyValue::new("ea3.drop", "dropped-3"),
                KeyValue::new("ea4.drop", "dropped-4"),
            ],
        );
    }

    span.end();
    Ok(())
}

/// B6: Sampling Boundary (shared_sdk_config, post_sample_off, post_sample_on).
pub fn scenario_b6<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b6");
    for i in 0_i64..5 {
        let mut span = tracer
            .span_builder(format!("b6.span.{i}"))
            .with_attributes([KeyValue::new("seq", i)])
            .start(&tracer);
        span.end();
    }
    Ok(())
}

/// B7: Batch Processor & Shutdown Drain (50 spans).
pub fn scenario_b7<TP>(tp: &TP) -> Result<()>
where
    TP: TracerProvider,
{
    let tracer = tp.tracer("conformance.b7");
    for i in 0_i64..50 {
        let mut span = tracer
            .span_builder(format!("b7.batch.span.{i:02}"))
            .with_attributes([KeyValue::new("index", i)])
            .start(&tracer);
        span.end();
    }
    Ok(())
}
