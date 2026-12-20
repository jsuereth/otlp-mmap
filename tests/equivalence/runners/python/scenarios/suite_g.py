"""Suite G: Logs API, SDK & LoggerConfigurator (G1-G4).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

try:
    from opentelemetry import logs as otel_logs
except ImportError:  # pragma: no cover
    from opentelemetry import _logs as otel_logs  # type: ignore[no-redef]

from .registry import Descriptor, FlushFunc, register

DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0"
_BASE_TS_NS = 1_700_000_000_000_000_000


def _bytes_to_int(b: bytes) -> int:
    return int.from_bytes(b, byteorder="big", signed=False)


def scenario_g1(_tp: Any, _mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """G1: Full LogRecord Data Model & every AnyValue body kind."""
    logger = lp.get_logger(
        "conformance.g1",
        version="1.0.0",
        schema_url=DEFAULT_SCHEMA_URL,
    )
    sev = otel_logs.SeverityNumber

    entries: list[tuple[Any, str | None, str, Any]] = [
        (sev.UNSPECIFIED, None, "g1.unspec", "unspecified severity"),
        (sev.TRACE, "TRACE", "g1.str", "hello log body"),
        (sev.DEBUG, "DEBUG", "g1.int", 123456789),
        (sev.INFO, "INFO", "g1.float", 3.14159),
        (sev.WARN, "WARN", "g1.bool", True),
        (sev.ERROR, "ERROR", "g1.bytes", bytes([0xDE, 0xAD, 0xBE, 0xEF])),
        (sev.FATAL, "FATAL", "g1.slice", ["elem1", 42, [False]]),
        (
            sev.INFO,
            "INFO",
            "g1.map",
            {
                "msg": "nested map",
                "tags": ["vip", 7],
                "inner": {"ok": True},
            },
        ),
        (sev.INFO, "INFO", "g1.empty", None),
    ]

    for idx, (sev_num, sev_text, event_name, body) in enumerate(entries):
        ts = _BASE_TS_NS + idx * 1_000_000
        obs_ts = ts + 500_000
        logger.emit(
            timestamp=ts,
            observed_timestamp=obs_ts,
            severity_number=sev_num,
            severity_text=sev_text,
            event_name=event_name,
            body=body,
            attributes={"entry.idx": idx},
        )


def scenario_g2(tp: Any, _mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """G2: Trace-Correlated Logs (active sampled span, active unsampled span, empty context)."""
    tracer = tp.get_tracer("conformance.g2")
    logger = lp.get_logger("conformance.g2")
    sev = otel_logs.SeverityNumber

    # 1. Inside active sampled span
    span = tracer.start_span("g2.sampled.span")
    sampled_ctx = trace.set_span_in_context(span, Context())
    logger.emit(
        timestamp=1_700_000_000_001_000_000,
        context=sampled_ctx,
        severity_number=sev.INFO,
        event_name="g2.sampled",
        body="inside sampled span",
    )
    span.end()

    # 2. Inside active unsampled valid SpanContext
    unsampled_sc = SpanContext(
        trace_id=_bytes_to_int(bytes([0x62, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15])),
        span_id=_bytes_to_int(bytes([0x62, 1, 2, 3, 4, 5, 6, 7])),
        is_remote=False,
        trace_flags=TraceFlags(0),
    )
    unsampled_ctx = trace.set_span_in_context(NonRecordingSpan(unsampled_sc), Context())
    logger.emit(
        timestamp=1_700_000_000_002_000_000,
        context=unsampled_ctx,
        severity_number=sev.WARN,
        event_name="g2.unsampled",
        body="inside unsampled span",
    )

    # 3. Outside any span (empty Context)
    logger.emit(
        timestamp=1_700_000_000_003_000_000,
        context=Context(),
        severity_number=sev.ERROR,
        event_name="g2.no_span",
        body="outside span",
    )


def scenario_g3(tp: Any, _mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """G3: LoggerConfigurator Filtering."""
    tracer = tp.get_tracer("conformance.g3")
    sev = otel_logs.SeverityNumber

    def_log = lp.get_logger("app.default")
    noisy_log = lp.get_logger("noisy.worker")
    audit_log = lp.get_logger("audit.trail")
    sampled_log = lp.get_logger("sampled.api")

    def emit(logger: Any, emit_ctx: Context, severity: Any, event_name: str, body: str) -> None:
        logger.emit(
            timestamp=_BASE_TS_NS,
            context=emit_ctx,
            severity_number=severity,
            event_name=event_name,
            body=body,
        )

    empty_ctx = Context()

    # app.default (minimum_severity: info): DEBUG dropped; INFO, WARN, UNSPECIFIED(0) kept.
    emit(def_log, empty_ctx, sev.DEBUG, "g3.default.debug", "default debug dropped")
    emit(def_log, empty_ctx, sev.INFO, "g3.default.info", "default info kept")
    emit(def_log, empty_ctx, sev.WARN, "g3.default.warn", "default warn kept")
    emit(def_log, empty_ctx, sev.UNSPECIFIED, "g3.default.unspec", "default unspec kept")

    # noisy.worker (enabled: false): all dropped.
    emit(noisy_log, empty_ctx, sev.INFO, "g3.noisy.info", "noisy info dropped")
    emit(noisy_log, empty_ctx, sev.ERROR, "g3.noisy.error", "noisy error dropped")
    emit(noisy_log, empty_ctx, sev.UNSPECIFIED, "g3.noisy.unspec", "noisy unspec dropped")

    # audit.trail (minimum_severity: debug): DEBUG, INFO, UNSPECIFIED kept.
    emit(audit_log, empty_ctx, sev.DEBUG, "g3.audit.debug", "audit debug kept")
    emit(audit_log, empty_ctx, sev.INFO, "g3.audit.info", "audit info kept")
    emit(audit_log, empty_ctx, sev.UNSPECIFIED, "g3.audit.unspec", "audit unspec kept")

    # sampled.api (trace_based: true): sampled-span & trace-less kept; unsampled-span dropped.
    span = tracer.start_span("g3.sampled.span")
    sampled_ctx = trace.set_span_in_context(span, Context())
    emit(sampled_log, sampled_ctx, sev.INFO, "g3.sampled.with_sampled_span", "sampled kept")
    span.end()

    unsampled_sc = SpanContext(
        trace_id=_bytes_to_int(bytes([0x63, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15])),
        span_id=_bytes_to_int(bytes([0x63, 1, 2, 3, 4, 5, 6, 7])),
        is_remote=False,
        trace_flags=TraceFlags(0),
    )
    unsampled_ctx = trace.set_span_in_context(NonRecordingSpan(unsampled_sc), Context())
    emit(sampled_log, unsampled_ctx, sev.ERROR, "g3.sampled.with_unsampled_span", "unsampled dropped")
    emit(sampled_log, Context(), sev.INFO, "g3.sampled.no_span", "no span kept")


def scenario_g4(_tp: Any, _mp: Any, lp: Any, _flush: FlushFunc) -> None:
    """G4: Log Attribute Limits (attribute_count_limit=2, attribute_value_length_limit=8; 200-char body exempt)."""
    logger = lp.get_logger("conformance.g4")

    long_body = "B" * 200
    long_val = "v" * 30

    logger.emit(
        timestamp=_BASE_TS_NS,
        severity_number=otel_logs.SeverityNumber.WARN,
        severity_text="WARN",
        event_name="g4.limits",
        body=long_body,
        attributes={
            "k1": "11111111" + long_val,
            "k2": "22222222" + long_val,
            "k3.drop": "33333333" + long_val,
            "k4.drop": "44444444" + long_val,
            "k5.drop": "55555555" + long_val,
        },
    )


register(Descriptor(id="G1", suite="G", title="Full LogRecord Data Model & AnyValue Bodies", run=scenario_g1))
register(Descriptor(id="G2", suite="G", title="Trace-Correlated Logs", run=scenario_g2))
register(Descriptor(id="G3", suite="G", title="LoggerConfigurator Filtering", run=scenario_g3))
register(Descriptor(id="G4", suite="G", title="Log Attribute Limits (Body Exempt)", run=scenario_g4))
