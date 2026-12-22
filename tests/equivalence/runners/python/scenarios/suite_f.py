"""Suite F: Exemplars (F1-F4).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

from .registry import Descriptor, FlushFunc, register


def _bytes_to_int(b: bytes) -> int:
    return int.from_bytes(b, byteorder="big", signed=False)


def scenario_f1(tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """F1: ExemplarFilter modes (trace_based, always_off, always_on) across sampled, unsampled, no-span."""
    tracer = tp.get_tracer("conformance.f1")
    meter = mp.get_meter("conformance.f1")

    ctr = meter.create_counter("f1.exemplar.counter")

    # 1. Active sampled span context
    span = tracer.start_span("f1.sampled.span")
    sampled_ctx = trace.set_span_in_context(span, Context())
    ctr.add(10, attributes={"ctx": "sampled"}, context=sampled_ctx)
    span.end()

    # 2. Active unsampled valid SpanContext
    unsampled_sc = SpanContext(
        trace_id=_bytes_to_int(bytes([0xF1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15])),
        span_id=_bytes_to_int(bytes([0xF1, 1, 2, 3, 4, 5, 6, 7])),
        is_remote=False,
        trace_flags=TraceFlags(0),  # NOT sampled
    )
    unsampled_ctx = trace.set_span_in_context(NonRecordingSpan(unsampled_sc), Context())
    ctr.add(20, attributes={"ctx": "unsampled"}, context=unsampled_ctx)

    # 3. No span context
    ctr.add(30, attributes={"ctx": "none"}, context=Context())


def scenario_f2(tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """F2: filtered_attributes Population (view retains http.method; drops request.id & user.tier)."""
    tracer = tp.get_tracer("conformance.f2")
    meter = mp.get_meter("conformance.f2")

    reqs = meter.create_counter("f2.http.requests")

    # Exercise ambient active span context capture (no explicit context= kwarg).
    with tracer.start_as_current_span("f2.req.span"):
        reqs.add(
            1,
            attributes={
                "http.method": "POST",
                "request.id": "req-042",
                "user.tier": "enterprise",
            },
        )


def scenario_f3(tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """F3: Reservoir Sizing per Aggregation (30 sampled observations)."""
    tracer = tp.get_tracer("conformance.f3")
    meter = mp.get_meter("conformance.f3")

    ctr = meter.create_counter("f3.counter")
    gauge = meter.create_gauge("f3.gauge")
    explicit_hist = meter.create_histogram(
        "f3.explicit_hist",
        explicit_bucket_boundaries_advisory=[10.0, 50.0, 100.0],
    )
    exp_hist = meter.create_histogram("f3.exp_hist")

    bucket_samples = (5.0, 25.0, 75.0, 150.0)

    span = tracer.start_span("f3.reservoir.span")
    span_ctx = trace.set_span_in_context(span, Context())
    for i in range(30):
        ctr.add(i + 1, context=span_ctx)
        gauge.set(float(i + 1), context=span_ctx)
        explicit_hist.record(bucket_samples[i % len(bucket_samples)], context=span_ctx)
        exp_hist.record(float(i + 1) * 1.5, context=span_ctx)
    span.end()


def scenario_f4(tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """F4: Unconditional Exemplar Reset on Export in Cumulative mode."""
    tracer = tp.get_tracer("conformance.f4")
    meter = mp.get_meter("conformance.f4")

    ctr = meter.create_counter("f4.counter")

    # Cycle 1: 5 sampled observations
    span = tracer.start_span("f4.cycle1.span")
    span_ctx = trace.set_span_in_context(span, Context())
    for _ in range(5):
        ctr.add(1, attributes={"op": "read"}, context=span_ctx)
    span.end()
    flush()

    # Cycle 2: 0 observations -> unchanged cumulative sum (5) with 0 exemplars
    flush()


register(Descriptor(id="F1_trace_based", suite="F", title="ExemplarFilter Mode (trace_based)", run=scenario_f1))
register(Descriptor(id="F1_always_off", suite="F", title="ExemplarFilter Mode (always_off)", run=scenario_f1))
register(
    Descriptor(
        id="F1_always_on",
        suite="F",
        title="ExemplarFilter Mode (always_on)",
        pending_reason=(
            "PENDING(P1-M-12): ExemplarFilter::AlwaysOn drops measurements "
            "without a SpanContext"
        ),
        run=scenario_f1,
    )
)
register(
    Descriptor(
        id="F2",
        suite="F",
        title="Exemplar filtered_attributes Population",
        pending_reason="PENDING(PR-156): exemplar filtered_attributes lands in PR #156",
        run=scenario_f2,
    )
)
register(
    Descriptor(
        id="F3",
        suite="F",
        title="Reservoir Sizing per Aggregation",
        pending_reason=(
            "PENDING(PR-156): SimpleFixedSizeReservoir (2 Sum/Gauge, 8 ExpHist) "
            "lands in PR #156"
        ),
        run=scenario_f3,
    )
)
register(
    Descriptor(
        id="F4",
        suite="F",
        title="Unconditional Exemplar Reset on Export",
        multi_cycle=True,
        pending_reason=(
            "PENDING(PR-156): unconditional cumulative exemplar reset lands in PR #156"
        ),
        run=scenario_f4,
    )
)
