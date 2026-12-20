"""Suite A: Resource, Entities & Instrumentation Scope (A1-A5).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

try:
    from opentelemetry import logs as otel_logs
except ImportError:  # pragma: no cover
    from opentelemetry import _logs as otel_logs  # type: ignore[no-redef]

from .registry import Descriptor, FlushFunc, register

DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0"
_BASE_TS_NS = 1_700_000_000_000_000_000


def _all_type_attrs(prefix: str) -> dict[str, Any]:
    return {
        f"{prefix}.str": "hello-world",
        f"{prefix}.bool": True,
        f"{prefix}.int64": -9876543210,
        f"{prefix}.float64": 123.456,
        f"{prefix}.str_arr": ["one", "two", ""],
        f"{prefix}.bool_arr": [True, False, True],
        f"{prefix}.int64_arr": [-1, 0, 42],
        f"{prefix}.float64_arr": [-1.5, 0.0, 2.25],
        f"{prefix}.empty_str": "",
        f"{prefix}.utf8": "日本語🚀",
    }


def scenario_a1(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """A1: All Attribute Value Types across Resource, Scope, Span, Metric, and Log."""
    scope_attrs = _all_type_attrs("scope")

    tracer = tp.get_tracer(
        "conformance.a1",
        instrumenting_library_version="1.0.0",
        attributes=scope_attrs,
    )
    span = tracer.start_span("a1.all_types.span", attributes=_all_type_attrs("span"))
    span.end()

    meter = mp.get_meter(
        "conformance.a1",
        version="1.0.0",
        attributes=scope_attrs,
    )
    ctr = meter.create_counter("a1.all_types.counter")
    ctr.add(1, attributes=_all_type_attrs("metric"))

    logger = lp.get_logger(
        "conformance.a1",
        version="1.0.0",
        attributes=scope_attrs,
    )
    logger.emit(
        timestamp=_BASE_TS_NS,
        severity_number=otel_logs.SeverityNumber.INFO,
        severity_text="INFO",
        body="a1 all types log",
        attributes=_all_type_attrs("log"),
    )


def scenario_a2(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """A2: Multi-Scope Identity (version, schema_url, scope attributes)."""
    scopes = [
        ("conformance.multi", "1.0.0", None, "v1"),
        ("conformance.multi", "2.0.0", None, "v2"),
        ("conformance.multi", "2.0.0", DEFAULT_SCHEMA_URL, "v2-schema"),
    ]

    for name, version, schema_url, tag in scopes:
        scope_attrs = {"scope.tag": tag}

        tracer = tp.get_tracer(
            name,
            instrumenting_library_version=version,
            schema_url=schema_url,
            attributes=scope_attrs,
        )
        span = tracer.start_span(f"a2.span.{tag}")
        span.end()

        meter = mp.get_meter(
            name,
            version=version,
            schema_url=schema_url,
            attributes=scope_attrs,
        )
        ctr = meter.create_counter("a2.counter")
        ctr.add(1, attributes={"scope.tag": tag})

        logger = lp.get_logger(
            name,
            version=version,
            schema_url=schema_url,
            attributes=scope_attrs,
        )
        logger.emit(
            timestamp=_BASE_TS_NS,
            severity_number=otel_logs.SeverityNumber.INFO,
            body=f"a2 log {tag}",
        )


def scenario_a3(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """A3: Declarative Config Resource Enrichment (fill_missing, override, sdk_only)."""
    span = tp.get_tracer("conformance.a3").start_span("a3.resource.span")
    span.end()

    ctr = mp.get_meter("conformance.a3").create_counter("a3.resource.counter")
    ctr.add(1)

    lp.get_logger("conformance.a3").emit(
        timestamp=_BASE_TS_NS,
        severity_number=otel_logs.SeverityNumber.INFO,
        body="a3 resource log",
    )


def scenario_a4(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """A4: Resource Entities (entity_refs)."""
    span = tp.get_tracer("conformance.a4").start_span("a4.entity.span")
    span.end()

    ctr = mp.get_meter("conformance.a4").create_counter("a4.entity.counter")
    ctr.add(1)

    lp.get_logger("conformance.a4").emit(
        timestamp=_BASE_TS_NS,
        severity_number=otel_logs.SeverityNumber.INFO,
        body="a4 entity log",
    )


def scenario_a5(tp: Any, mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """A5: Config ${ENV:-default} & Type Coercion."""
    span = tp.get_tracer("conformance.a5").start_span("a5.env.span")
    span.end()

    ctr = mp.get_meter("conformance.a5").create_counter("a5.env.counter")
    ctr.add(1)

    lp.get_logger("conformance.a5").emit(
        timestamp=_BASE_TS_NS,
        severity_number=otel_logs.SeverityNumber.INFO,
        body="a5 env log",
    )


register(Descriptor(id="A1", suite="A", title="All Attribute Value Types", run=scenario_a1))
register(Descriptor(id="A2", suite="A", title="Multi-Scope Identity", run=scenario_a2))
register(
    Descriptor(
        id="A3_fill_missing",
        suite="A",
        title="Declarative Config Resource Enrichment (fill_missing)",
        pending_reason=(
            "PENDING(P1-R-01): resource.attributes_list percent-decoding "
            "not yet implemented in collector"
        ),
        run=scenario_a3,
    )
)
register(
    Descriptor(
        id="A3_override",
        suite="A",
        title="Declarative Config Resource Enrichment (override)",
        pending_reason=(
            "PENDING(P1-R-01): resource.attributes_list percent-decoding "
            "not yet implemented in collector"
        ),
        run=scenario_a3,
    )
)
register(
    Descriptor(
        id="A3_sdk_only",
        suite="A",
        title="Declarative Config Resource Enrichment (sdk_only)",
        run=scenario_a3,
    )
)
register(
    Descriptor(
        id="A4",
        suite="A",
        title="Resource Entities (entity_refs)",
        run=scenario_a4,
    )
)
register(
    Descriptor(
        id="A5",
        suite="A",
        title="Config ${ENV:-default} & Type Coercion",
        run=scenario_a5,
    )
)
