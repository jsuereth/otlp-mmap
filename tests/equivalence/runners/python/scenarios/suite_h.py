"""Suite H: Collector Config Extensions & Transport Parity (H1-H2).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import SpanKind, StatusCode

try:
    from opentelemetry import logs as otel_logs
except ImportError:  # pragma: no cover
    from opentelemetry import _logs as otel_logs  # type: ignore[no-redef]

from .registry import Descriptor, FlushFunc, register

_BASE_TS_NS = 1_700_000_000_000_000_000


def scenario_h1(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """H1: Core multi-signal workload (Traces + Metrics + Logs) for disabled:true & OTAP/gRPC parity."""
    tracer = tp.get_tracer("conformance.h1")
    meter = mp.get_meter("conformance.h1")
    logger = lp.get_logger("conformance.h1")

    root = tracer.start_span(
        "h1.root",
        kind=SpanKind.SERVER,
        attributes={"transport": "parity"},
    )
    root_ctx = trace.set_span_in_context(root, Context())

    child = tracer.start_span(
        "h1.child",
        context=root_ctx,
        kind=SpanKind.CLIENT,
        attributes={"attempt": 1},
    )
    child_ctx = trace.set_span_in_context(child, root_ctx)
    child.set_status(StatusCode.OK, "")
    child.end()

    ctr = meter.create_counter("h1.requests")
    ctr.add(4, attributes={"route": "/parity"}, context=root_ctx)

    gauge = meter.create_gauge("h1.temperature")
    gauge.set(21.5, attributes={"zone": "a"}, context=root_ctx)

    hist = meter.create_histogram(
        "h1.latency",
        explicit_bucket_boundaries_advisory=[10.0, 50.0, 100.0],
    )
    hist.record(15.0, context=root_ctx)
    hist.record(75.0, context=root_ctx)

    logger.emit(
        timestamp=_BASE_TS_NS,
        context=child_ctx,
        severity_number=otel_logs.SeverityNumber.INFO,
        severity_text="INFO",
        event_name="h1.parity.log",
        body="otap parity log",
        attributes={"component": "h1"},
    )

    root.end()


def scenario_h2(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """H2: Named Policies & Multi-File workload (run per file: audit-app.otlp and app.otlp)."""
    tracer = tp.get_tracer("conformance.h2")
    meter = mp.get_meter("conformance.h2")
    logger = lp.get_logger("conformance.h2")

    span = tracer.start_span(
        "h2.policy.span",
        attributes={"policy.test": "multifile"},
    )
    span_ctx = trace.set_span_in_context(span, Context())

    ctr = meter.create_counter("h2.policy.counter")
    ctr.add(3, attributes={"kind": "multifile"}, context=span_ctx)

    logger.emit(
        timestamp=_BASE_TS_NS,
        context=span_ctx,
        severity_number=otel_logs.SeverityNumber.INFO,
        event_name="h2.policy.log",
        body="multifile policy log",
    )

    span.end()


register(Descriptor(id="H1_disabled", suite="H", title="Config disabled: true exports zero telemetry", run=scenario_h1))
register(Descriptor(id="H1_otap", suite="H", title="OTAP/gRPC Transport Parity", run=scenario_h1))
register(Descriptor(id="H2", suite="H", title="Named Policies & Multi-File Rules", run=scenario_h2))
