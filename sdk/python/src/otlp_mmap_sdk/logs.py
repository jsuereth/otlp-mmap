"""OpenTelemetry Logs API implementation backed by OTLP-MMAP v2 (Codec 0x01 crash-immediate).

Dual-compatible with:
  - ``opentelemetry.logs`` (>= 1.46, ``context``-based ``LogRecord``, ``Logger.enabled()``)
  - ``opentelemetry._logs`` (< 1.46 fallback, ``trace_id``/``span_id`` ``LogRecord``)
"""

from __future__ import annotations

import threading
import traceback
from typing import Any, Mapping

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.util import types as otel_types

try:
    from opentelemetry import logs as otel_logs

    HAS_PUBLIC_LOGS_API = True
except ImportError:  # pragma: no cover - fallback for opentelemetry-api < 1.46
    from opentelemetry import _logs as otel_logs  # type: ignore[no-redef]

    HAS_PUBLIC_LOGS_API = False

from otlp_mmap_sdk.client import OtlpMmapClient

LogRecord = otel_logs.LogRecord
SeverityNumber = otel_logs.SeverityNumber


def _severity_to_int(sev: Any) -> int:
    if sev is None:
        return 0
    val = getattr(sev, "value", sev)
    iv = int(val)
    return max(0, min(24, iv))


def _resolve_span_context(record: Any, ctx: Context | None) -> Any:
    # 1. Legacy < 1.46 LogRecord fields (trace_id / span_id directly on record)
    if record is not None:
        rec_tid = getattr(record, "trace_id", None)
        rec_sid = getattr(record, "span_id", None)
        if rec_tid and rec_sid:
            rec_flags = getattr(record, "trace_flags", 0) or 0
            return (int(rec_tid), int(rec_sid), int(rec_flags))

    # 2. Modern >= 1.46 context-based resolution (record.context -> explicit context -> active)
    resolved_ctx = ctx
    if resolved_ctx is None and record is not None:
        resolved_ctx = getattr(record, "context", None)

    span_ctx = trace.get_current_span(resolved_ctx).get_span_context()
    if span_ctx is not None and span_ctx.is_valid:
        return span_ctx
    return None


def _merge_exception_attrs(
    attributes: Mapping[str, Any] | None,
    exception: BaseException | None,
) -> dict[str, Any] | Mapping[str, Any] | None:
    if exception is None:
        return attributes
    exc_type = type(exception)
    type_name = (
        f"{exc_type.__module__}.{exc_type.__qualname__}"
        if exc_type.__module__ not in ("builtins", "__main__")
        else exc_type.__qualname__
    )
    stacktrace = "".join(
        traceback.format_exception(exc_type, exception, exception.__traceback__)
    )
    merged: dict[str, Any] = dict(attributes) if attributes else {}
    merged.setdefault("exception.type", type_name)
    merged.setdefault("exception.message", str(exception))
    merged.setdefault("exception.stacktrace", stacktrace)
    return merged


class MmapLogger(otel_logs.Logger):
    """OpenTelemetry Logger emitting crash-immediate Codec 0x01 LogEvents."""

    def __init__(
        self,
        client: OtlpMmapClient,
        scope_ref: int,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
        *,
        min_severity: SeverityNumber | int = 0,
    ) -> None:
        super().__init__(
            name=name,
            version=version,
            schema_url=schema_url,
            attributes=attributes,
        )
        self._client = client
        self._scope_ref = scope_ref
        self._min_severity = _severity_to_int(min_severity)

    def enabled(
        self,
        *,
        context: Context | None = None,
        severity_number: SeverityNumber | None = None,
        event_name: str | None = None,
        **_kwargs: Any,
    ) -> bool:
        if self._client.is_shutdown:
            return False
        if severity_number is not None and self._min_severity > 0:
            return _severity_to_int(severity_number) >= self._min_severity
        return True

    def emit(
        self,
        record: LogRecord | None = None,
        *,
        timestamp: int | None = None,
        observed_timestamp: int | None = None,
        context: Context | None = None,
        severity_number: SeverityNumber | int | None = None,
        severity_text: str | None = None,
        body: Any = None,
        attributes: otel_types.Attributes = None,
        event_name: str | None = None,
        exception: BaseException | None = None,
        **_kwargs: Any,
    ) -> None:
        if record is not None:
            ts = record.timestamp if timestamp is None else timestamp
            obs_ts = (
                record.observed_timestamp
                if observed_timestamp is None
                else observed_timestamp
            )
            sev_num = (
                record.severity_number if severity_number is None else severity_number
            )
            sev_text = record.severity_text if severity_text is None else severity_text
            rec_body = record.body if body is None else body
            rec_attrs = record.attributes if attributes is None else attributes
            ev_name = (
                getattr(record, "event_name", None)
                if event_name is None
                else event_name
            )
            exc = getattr(record, "exception", None) if exception is None else exception
        else:
            ts = timestamp
            obs_ts = observed_timestamp
            sev_num = severity_number
            sev_text = severity_text
            rec_body = body
            rec_attrs = attributes
            ev_name = event_name
            exc = exception

        sev_int = _severity_to_int(sev_num)
        if self._min_severity > 0 and sev_int > 0 and sev_int < self._min_severity:
            return

        span_ctx = _resolve_span_context(record, context)
        merged_attrs = _merge_exception_attrs(rec_attrs, exc)

        self._client.writer.emit_log(
            self._scope_ref,
            severity_number=sev_int,
            severity_text=sev_text,
            event_name=ev_name,
            body=rec_body,
            time_unix_nano=ts,
            observed_time_unix_nano=obs_ts,
            span_context=span_ctx,
            attrs=merged_attrs,
        )


class MmapLoggerProvider(otel_logs.LoggerProvider):
    """OpenTelemetry LoggerProvider backed by an :class:`OtlpMmapClient`."""

    def __init__(
        self,
        client: OtlpMmapClient,
        *,
        owns_client: bool = False,
        min_severity: SeverityNumber | int = 0,
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._min_severity = _severity_to_int(min_severity)
        self._loggers: dict[tuple[str, str, str], MmapLogger] = {}
        self._lock = threading.Lock()

    def get_logger(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
        **_kwargs: Any,
    ) -> MmapLogger:
        n = name or ""
        v = version or ""
        s = schema_url or ""
        if not attributes:
            key = (n, v, s)
            cached = self._loggers.get(key)
            if cached is not None:
                return cached
            with self._lock:
                cached = self._loggers.get(key)
                if cached is not None:
                    return cached
                scope_ref = self._client.register_scope(n, v, s)
                logger = MmapLogger(
                    self._client,
                    scope_ref,
                    n,
                    version=version,
                    schema_url=schema_url,
                    min_severity=self._min_severity,
                )
                self._loggers[key] = logger
                return logger
        scope_ref = self._client.register_scope(n, v, s, attributes)
        return MmapLogger(
            self._client,
            scope_ref,
            n,
            version=version,
            schema_url=schema_url,
            attributes=attributes,
            min_severity=self._min_severity,
        )

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        self._client.flush()
        return True

    def shutdown(self) -> None:
        if self._owns_client:
            self._client.shutdown()
        else:
            self._client.flush()
