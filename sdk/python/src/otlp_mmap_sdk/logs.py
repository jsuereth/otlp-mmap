"""OpenTelemetry Logs API implementation backed by OTLP-MMAP v2 (Codec 0x01 crash-immediate).

Dual-compatible with:
  - ``opentelemetry.logs`` (>= 1.46, ``context``-based ``LogRecord``, ``Logger.enabled()``)
  - ``opentelemetry._logs`` (< 1.46 fallback, ``trace_id``/``span_id`` ``LogRecord``)
"""

from __future__ import annotations

import logging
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

from otlp_mmap_sdk._ratelimit import RateLimitedLogger
from otlp_mmap_sdk.client import OtlpMmapClient, _canonical_attr_key

LogRecord = otel_logs.LogRecord
SeverityNumber = otel_logs.SeverityNumber

_MAX_CACHED_LOGGERS = 4096
logger = logging.getLogger(__name__)
_MAX_STACKTRACE_CHARS = 1024
_MAX_EXCEPTION_MESSAGE_CHARS = 512
_TRUNCATION_MARKER = "\n... (truncated) ...\n"


def _truncate_stacktrace(tb: str, limit: int = _MAX_STACKTRACE_CHARS) -> str:
    if len(tb) > limit:
        keep = max(0, limit - len(_TRUNCATION_MARKER))
        head = keep // 2
        tail = keep - head
        tb = tb[:head] + _TRUNCATION_MARKER + (tb[-tail:] if tail > 0 else "")
    encoded = tb.encode("utf-8")
    max_bytes = limit * 2
    if len(encoded) > max_bytes:
        tb = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return tb


def _truncate_message(msg: str, limit: int = _MAX_EXCEPTION_MESSAGE_CHARS) -> str:
    if len(msg) > limit:
        msg = msg[: max(0, limit - 3)] + "..."
    encoded = msg.encode("utf-8")
    max_bytes = limit * 2
    if len(encoded) > max_bytes:
        msg = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return msg


def _severity_to_int(sev: Any) -> int:
    if sev is None:
        return 0
    try:
        val = getattr(sev, "value", sev)
        iv = int(val)
        return max(0, min(24, iv))
    except Exception:
        return 0


def _resolve_span_context(record: Any, ctx: Context | None) -> Any:
    try:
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
    except Exception:
        return None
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
    stacktrace = _truncate_stacktrace(
        "".join(
            traceback.format_exception(exc_type, exception, exception.__traceback__)
        )
    )
    merged: dict[str, Any] = dict(attributes) if attributes else {}
    merged.setdefault("exception.type", type_name)
    merged.setdefault("exception.message", _truncate_message(str(exception)))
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
        can_reregister: bool = True,
    ) -> None:
        super().__init__(
            name=name,
            version=version,
            schema_url=schema_url,
            attributes=attributes,
        )
        self._client = client
        self._scope_ref = scope_ref
        self._scope_name = name
        self._scope_version = version or ""
        self._scope_schema_url = schema_url or ""
        self._scope_attributes = (
            dict(attributes) if attributes is not None else None
        )
        self._can_reregister = can_reregister and scope_ref > 0
        self._writer_epoch = client.writer_epoch
        self._lock = threading.Lock()
        self._err_log = RateLimitedLogger(logger)
        self._min_severity = _severity_to_int(min_severity)
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._lock = threading.Lock()
        self._err_log.reset_lock_after_fork()

    def _resolve_scope_ref(self) -> int:
        client = self._client
        if not client.ensure_active():
            return 0
        epoch = client.writer_epoch
        if self._writer_epoch == epoch and self._scope_ref > 0:
            return self._scope_ref
        if not self._can_reregister:
            return self._scope_ref if self._writer_epoch == epoch else 0
        with self._lock:
            epoch = client.writer_epoch
            if self._writer_epoch == epoch and self._scope_ref > 0:
                return self._scope_ref
            new_ref = client.register_scope(
                self._scope_name,
                self._scope_version,
                self._scope_schema_url,
                self._scope_attributes,
            )
            self._scope_ref = new_ref
            self._writer_epoch = epoch
            return new_ref

    def enabled(
        self,
        *,
        context: Context | None = None,
        severity_number: SeverityNumber | None = None,
        event_name: str | None = None,
        **_kwargs: Any,
    ) -> bool:
        try:
            if self._client.is_shutdown:
                return False
            if self._writer_epoch == self._client.writer_epoch:
                if self._scope_ref <= 0:
                    return False
            elif not self._can_reregister:
                return False
            if severity_number is not None and self._min_severity > 0:
                return _severity_to_int(severity_number) >= self._min_severity
            return True
        except Exception:
            return False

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
        scope_ref = self._resolve_scope_ref()
        if scope_ref <= 0:
            return
        try:
            if record is not None:
                ts = record.timestamp if timestamp is None else timestamp
                obs_ts = (
                    record.observed_timestamp
                    if observed_timestamp is None
                    else observed_timestamp
                )
                sev_num = (
                    record.severity_number
                    if severity_number is None
                    else severity_number
                )
                sev_text = (
                    record.severity_text if severity_text is None else severity_text
                )
                rec_body = record.body if body is None else body
                rec_attrs = record.attributes if attributes is None else attributes
                ev_name = (
                    getattr(record, "event_name", None)
                    if event_name is None
                    else event_name
                )
                exc = (
                    getattr(record, "exception", None)
                    if exception is None
                    else exception
                )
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
                scope_ref,
                severity_number=sev_int,
                severity_text=sev_text,
                event_name=ev_name,
                body=rec_body,
                time_unix_nano=ts,
                observed_time_unix_nano=obs_ts,
                span_context=span_ctx,
                attrs=merged_attrs,
            )
        except Exception:
            self._err_log.exception("Failed to emit log record")
            self._client.record_sdk_drop(3)


class MmapLoggerProvider(otel_logs.LoggerProvider):
    """OpenTelemetry LoggerProvider backed by an :class:`OtlpMmapClient`."""

    def __init__(
        self,
        client: OtlpMmapClient,
        *,
        owns_client: bool = False,
        min_severity: SeverityNumber | int = 0,
        max_cached_loggers: int = _MAX_CACHED_LOGGERS,
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._min_severity = _severity_to_int(min_severity)
        self._max_cached_loggers = max(0, max_cached_loggers)
        self._loggers: dict[tuple[str, str, str, Any], MmapLogger] = {}
        self._lock = threading.Lock()
        self._err_log = RateLimitedLogger(logger)
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._lock = threading.Lock()
        self._err_log.reset_lock_after_fork()

    def get_logger(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
        **_kwargs: Any,
    ) -> MmapLogger:
        if not self._client.ensure_active():
            return MmapLogger(
                self._client,
                0,
                name or "",
                version=version,
                schema_url=schema_url,
                min_severity=self._min_severity,
                can_reregister=False,
            )
        try:
            n = name or ""
            v = version or ""
            s = schema_url or ""
            attr_key = _canonical_attr_key(attributes)
            if attr_key is not None:
                key = (n, v, s, attr_key)
                cached = self._loggers.get(key)
                if cached is not None:
                    return cached
                with self._lock:
                    cached = self._loggers.get(key)
                    if cached is not None:
                        return cached
                    effective_attrs = attributes if attr_key else None
                    scope_ref = self._client.register_scope(
                        n, v, s, effective_attrs
                    )
                    logger = MmapLogger(
                        self._client,
                        scope_ref,
                        n,
                        version=version,
                        schema_url=schema_url,
                        attributes=effective_attrs,
                        min_severity=self._min_severity,
                    )
                    if (
                        scope_ref > 0
                        and len(self._loggers) < self._max_cached_loggers
                    ):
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
        except Exception:
            self._err_log.exception("Failed to emit log record")
            self._client.record_sdk_drop(3)
            return MmapLogger(
                self._client,
                0,
                name or "",
                version=version,
                schema_url=schema_url,
                min_severity=self._min_severity,
                can_reregister=False,
            )

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        try:
            self._client.flush()
            return True
        except Exception:
            logger.exception("Failed to force-flush MmapLoggerProvider")
            return False

    def shutdown(self) -> None:
        try:
            if self._owns_client:
                self._client.shutdown()
            else:
                self._client.flush()
        except Exception:
            logger.exception("Failed to shut down MmapLoggerProvider")
