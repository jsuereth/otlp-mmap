"""Suite B: Traces API & SDK Semantics (B1-B7).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import (
    Link,
    NonRecordingSpan,
    SpanContext,
    SpanKind,
    StatusCode,
    TraceFlags,
    TraceState,
)

from .registry import Descriptor, FlushFunc, register


def _bytes_to_int(b: bytes) -> int:
    return int.from_bytes(b, byteorder="big", signed=False)


def scenario_b1(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B1: Hierarchy, all 5 SpanKinds, TraceState, and remote parent SpanContext."""
    tracer = tp.get_tracer("conformance.b1")

    ts = TraceState.from_header(["vendor1=a,vendor2=b"])
    remote_parent = SpanContext(
        trace_id=_bytes_to_int(bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16])),
        span_id=_bytes_to_int(bytes([1, 2, 3, 4, 5, 6, 7, 8])),
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=ts,
    )
    parent_ctx = trace.set_span_in_context(NonRecordingSpan(remote_parent), Context())

    root_span = tracer.start_span("b1.server", context=parent_ctx, kind=SpanKind.SERVER)
    root_ctx = trace.set_span_in_context(root_span, parent_ctx)

    children = [
        ("b1.internal", SpanKind.INTERNAL),
        ("b1.client", SpanKind.CLIENT),
        ("b1.producer", SpanKind.PRODUCER),
        ("b1.consumer", SpanKind.CONSUMER),
    ]
    for name, kind in children:
        child = tracer.start_span(name, context=root_ctx, kind=kind)
        child.end()

    root_span.end()


def scenario_b2(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B2: Span Lifecycle Mutations (update_name, set_attributes, add_event, record_exception, add_link)."""
    tracer = tp.get_tracer("conformance.b2")

    link_ts = TraceState.from_header(["linkvendor=lv1"])
    link_sc = SpanContext(
        trace_id=_bytes_to_int(
            bytes([0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x1B, 0x1C, 0x1D, 0x1E, 0x1F])
        ),
        span_id=_bytes_to_int(bytes([0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28])),
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=link_ts,
    )

    span = tracer.start_span(
        "b2.initial.name",
        start_time=1_700_000_000_000_000_000,
        attributes={
            "attr.overwrite": "initial",
            "attr.keep": "kept",
        },
    )
    span.update_name("b2.final.name")
    span.set_attributes(
        {
            "attr.overwrite": "updated",
            "attr.added": 7,
        }
    )
    span.add_event(
        "b2.custom.event",
        attributes={"ev.key": "ev.val", "ev.seq": 1},
        timestamp=1_700_000_000_100_000_000,
    )
    span.record_exception(
        RuntimeError("disk full"),
        timestamp=1_700_000_000_200_000_000,
    )
    span.add_link(link_sc, attributes={"link.kind": "follow-up"})
    span.end(end_time=1_700_000_000_500_000_000)


def scenario_b3(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B3: SetStatus Precedence (Ok > Error > Unset) & Description Rules."""
    tracer = tp.get_tracer("conformance.b3")

    # (a) Unset("ignored") -> stays Unset, ""
    s1 = tracer.start_span("b3.unset_only")
    s1.set_status(StatusCode.UNSET, "ignored")
    s1.end()

    # (b)-(d) Error("db timeout") -> Error("retry failed") -> Unset("nope") -> stays Error, "retry failed"
    s2 = tracer.start_span("b3.error_stays")
    s2.set_status(StatusCode.ERROR, "db timeout")
    s2.set_status(StatusCode.ERROR, "retry failed")
    s2.set_status(StatusCode.UNSET, "nope")
    s2.end()

    # Full (a)-(f) sequence: Unset -> Error -> Error -> Unset -> Ok("ignored msg") -> Error("too late")
    s3 = tracer.start_span("b3.ok_precedence")
    s3.set_status(StatusCode.UNSET, "ignored")
    s3.set_status(StatusCode.ERROR, "db timeout")
    s3.set_status(StatusCode.ERROR, "retry failed")
    s3.set_status(StatusCode.UNSET, "nope")
    s3.set_status(StatusCode.OK, "ignored msg")
    s3.set_status(StatusCode.ERROR, "too late")
    s3.end()


def scenario_b4(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B4: Post-End() Immutability."""
    tracer = tp.get_tracer("conformance.b4")

    link_sc = SpanContext(
        trace_id=_bytes_to_int(bytes([0x44, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15])),
        span_id=_bytes_to_int(bytes([0x44, 1, 2, 3, 4, 5, 6, 7])),
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )

    span = tracer.start_span("b4.immutable", attributes={"state": "before-end"})
    span.end()

    # All post-End() calls MUST be strict no-ops.
    span.update_name("b4.mutated.after.end")
    span.set_attributes({"state": "after-end", "late.attr": "forbidden"})
    span.add_event("b4.late.event")
    span.add_link(link_sc)
    span.set_status(StatusCode.ERROR, "late error")
    span.end()


def scenario_b5(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B5: Span Limits & dropped_*_count."""
    tracer = tp.get_tracer("conformance.b5")

    def make_link(idx: int) -> Link:
        sc = SpanContext(
            trace_id=_bytes_to_int(bytes([0xB5, idx, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14])),
            span_id=_bytes_to_int(bytes([0xB5, idx, 1, 2, 3, 4, 5, 6])),
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
        )
        return Link(
            context=sc,
            attributes={
                "la1": "0123456789ABCDEF",
                "la2": idx,
                "la3.drop": "drop-me-3",
                "la4.drop": "drop-me-4",
            },
        )

    span = tracer.start_span(
        "b5.limits.span",
        attributes={
            "a1.long": "0123456789ABCDEF",
            "a2.arr": ["abcdefghijkl", "short"],
            "a3.keep": 3,
            "a4.drop": "dropped-4",
            "a5.drop": "dropped-5",
            "a6.drop": "dropped-6",
        },
        links=[make_link(1), make_link(2), make_link(3), make_link(4)],
    )

    for i in range(1, 5):
        span.add_event(
            f"b5.ev.{i}",
            timestamp=1_700_000_000_000_000_000 + i * 1_000_000,
            attributes={
                "ea1": "1234567890123456",
                "ea2": i,
                "ea3.drop": "dropped-3",
                "ea4.drop": "dropped-4",
            },
        )

    span.end()


def scenario_b6(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B6: Sampling Boundary (shared_sdk_config, post_sample_off, post_sample_on)."""
    tracer = tp.get_tracer("conformance.b6")
    for i in range(5):
        span = tracer.start_span(f"b6.span.{i}", attributes={"seq": i})
        span.end()


def scenario_b7(tp: Any, _mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """B7: Batch Processor & Shutdown Drain (50 spans)."""
    tracer = tp.get_tracer("conformance.b7")
    for i in range(50):
        span = tracer.start_span(f"b7.batch.span.{i:02d}", attributes={"index": i})
        span.end()


register(Descriptor(id="B1", suite="B", title="Hierarchy, Kinds, TraceState & Remote Parent", run=scenario_b1))
register(Descriptor(id="B2", suite="B", title="Span Lifecycle Mutations", run=scenario_b2))
register(Descriptor(id="B3", suite="B", title="SetStatus Precedence & Description Rules", run=scenario_b3))
register(Descriptor(id="B4", suite="B", title="Post-End() Immutability", run=scenario_b4))
register(Descriptor(id="B5", suite="B", title="Span Limits & dropped_*_count", run=scenario_b5))
register(Descriptor(id="B6_shared_sdk", suite="B", title="Sampling Boundary (shared_sdk_config)", run=scenario_b6))
register(Descriptor(id="B6_post_sample_off", suite="B", title="Sampling Boundary (post_sample always_off)", run=scenario_b6))
register(Descriptor(id="B6_post_sample_on", suite="B", title="Sampling Boundary (post_sample always_on)", run=scenario_b6))
register(Descriptor(id="B7", suite="B", title="Batch Processor & Shutdown Drain", run=scenario_b7))
