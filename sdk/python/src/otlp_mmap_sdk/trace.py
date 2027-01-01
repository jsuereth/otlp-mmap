"""OpenTelemetry Trace API implementation backed by OTLP-MMAP v2 (Codec 0x01 crash-immediate)."""

from __future__ import annotations

import logging
import threading
import traceback
from contextlib import contextmanager
from typing import Any, Iterator, Mapping, Sequence

import otlp_mmap_pybindings as _native
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import (
    Link,
    Span,
    SpanContext,
    SpanKind,
    Status,
    StatusCode,
    TraceFlags,
    TraceState,
    Tracer,
    TracerProvider,
)
from opentelemetry.util import types as otel_types

from otlp_mmap_sdk._ratelimit import RateLimitedLogger
from otlp_mmap_sdk.client import OtlpMmapClient, _canonical_attr_key

_MAX_CACHED_TRACERS = 4096
logger = logging.getLogger(__name__)
_MAX_STACKTRACE_CHARS = 1024
_MAX_EXCEPTION_MESSAGE_CHARS = 512
_TRUNCATION_MARKER = "\n... (truncated) ...\n"
_TRACE_FLAG_SAMPLED = int(TraceFlags.SAMPLED)
_TRACE_FLAG_RANDOM = 0x02
_TRACE_FLAGS_W3C_MASK = _TRACE_FLAG_SAMPLED | _TRACE_FLAG_RANDOM

_SPAN_KIND_TO_WIRE: dict[SpanKind, int] = {
    SpanKind.INTERNAL: 1,
    SpanKind.SERVER: 2,
    SpanKind.CLIENT: 3,
    SpanKind.PRODUCER: 4,
    SpanKind.CONSUMER: 5,
}

_STATUS_CODE_TO_WIRE: dict[StatusCode, int] = {
    StatusCode.UNSET: 0,
    StatusCode.OK: 1,
    StatusCode.ERROR: 2,
}


def _trace_state_header(ts: TraceState | None) -> str | None:
    if not ts:
        return None
    try:
        header = ts.to_header()
        return header or None
    except Exception:
        return None


def _truncate_stacktrace(tb: str, limit: int = _MAX_STACKTRACE_CHARS) -> str:
    """Truncates a Python traceback to fit comfortably inside an OTLP-MMAP frame."""
    if len(tb) > limit:
        keep = max(0, limit - len(_TRUNCATION_MARKER))
        head = keep // 2
        tail = keep - head
        tb = tb[:head] + _TRUNCATION_MARKER + (tb[-tail:] if tail > 0 else "")
    # Also guard multi-byte UTF-8 expansion against frame budget.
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


class MmapSpan(Span):
    """OpenTelemetry Span committing every lifecycle event immediately via Codec 0x01."""

    __slots__ = (
        "_client",
        "_scope_ref",
        "_writer_epoch",
        "_context",
        "_lock",
        "_recording",
        "_status_code",
        "_status_message",
        "_err_log",
    )

    def __init__(
        self,
        client: OtlpMmapClient,
        scope_ref: int,
        context: SpanContext,
        *,
        recording: bool = True,
        writer_epoch: int | None = None,
        err_log: RateLimitedLogger | None = None,
    ) -> None:
        self._client = client
        self._scope_ref = scope_ref
        self._writer_epoch = (
            client.writer_epoch if writer_epoch is None else writer_epoch
        )
        self._context = context
        self._lock = threading.Lock()
        self._recording = recording
        self._status_code = 0
        self._status_message: str | None = None
        self._err_log = err_log if err_log is not None else RateLimitedLogger(logger)

    def _same_writer_epoch(self) -> bool:
        return (
            self._scope_ref > 0
            and not self._client.is_shutdown
            and not self._client.is_unreopened_fork_child
            and self._writer_epoch == self._client.writer_epoch
        )

    def get_span_context(self) -> SpanContext:
        return self._context

    def is_recording(self) -> bool:
        if not self._same_writer_epoch():
            return False
        with self._lock:
            return self._recording

    def set_attribute(self, key: str, value: otel_types.AttributeValue) -> None:
        if not key or value is None or not self._same_writer_epoch():
            return
        try:
            with self._lock:
                if not self._recording:
                    return
                self._client.writer.update_span_attributes(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    {key: value},
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def set_attributes(
        self, attributes: Mapping[str, otel_types.AttributeValue]
    ) -> None:
        if not attributes or not self._same_writer_epoch():
            return
        try:
            with self._lock:
                if not self._recording:
                    return
                self._client.writer.update_span_attributes(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    attributes,
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def add_event(
        self,
        name: str,
        attributes: otel_types.Attributes = None,
        timestamp: int | None = None,
    ) -> None:
        if not self._same_writer_epoch():
            return
        try:
            with self._lock:
                if not self._recording:
                    return
                self._client.writer.add_span_event(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    name,
                    timestamp_ns=timestamp,
                    attrs=attributes,
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def add_link(
        self,
        context: SpanContext,
        attributes: otel_types.Attributes = None,
    ) -> None:
        if not self._same_writer_epoch():
            return
        try:
            if context is None or not context.is_valid:
                return
            flags = int(context.trace_flags) | (1 << 8)
            if context.is_remote:
                flags |= 1 << 9
            with self._lock:
                if not self._recording:
                    return
                self._client.writer.add_span_link(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    [
                        (
                            context.trace_id,
                            context.span_id,
                            flags,
                            _trace_state_header(context.trace_state) or "",
                            attributes,
                        )
                    ],
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def update_name(self, name: str) -> None:
        if not self._same_writer_epoch():
            return
        try:
            with self._lock:
                if not self._recording:
                    return
                self._client.writer.change_span_name(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    name,
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def set_status(
        self,
        status: Status | StatusCode,
        description: str | None = None,
    ) -> None:
        if not self._same_writer_epoch():
            return
        try:
            if isinstance(status, Status):
                code = _STATUS_CODE_TO_WIRE.get(status.status_code, 0)
                msg = status.description
            else:
                code = _STATUS_CODE_TO_WIRE.get(status, 0)
                msg = description

            # Per OTel spec: UNSET is ignored and OK cannot be overridden.
            if code == 0:
                return
            with self._lock:
                if not self._recording or self._status_code == 1:
                    return
                self._status_code = code
                self._status_message = msg if code == 2 else None
                self._client.writer.set_span_status(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    self._status_code,
                    status_message=self._status_message,
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def record_exception(
        self,
        exception: BaseException,
        attributes: otel_types.Attributes = None,
        timestamp: int | None = None,
        escaped: bool = False,
    ) -> None:
        if not self._same_writer_epoch():
            return
        try:
            with self._lock:
                if not self._recording:
                    return
            exc_type = type(exception)
            type_name = (
                f"{exc_type.__module__}.{exc_type.__qualname__}"
                if exc_type.__module__ not in ("builtins", "__main__")
                else exc_type.__qualname__
            )
            stacktrace = _truncate_stacktrace(
                "".join(
                    traceback.format_exception(
                        exc_type, exception, exception.__traceback__
                    )
                )
            )
            merged: dict[str, Any] = {
                "exception.type": type_name,
                "exception.message": _truncate_message(str(exception)),
                "exception.stacktrace": stacktrace,
                "exception.escaped": str(escaped),
            }
            if attributes:
                for k, v in attributes.items():
                    if k and v is not None:
                        merged[k] = v
            self.add_event("exception", attributes=merged, timestamp=timestamp)
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)

    def end(self, end_time: int | None = None) -> None:
        if not self._same_writer_epoch():
            self._recording = False
            return
        try:
            with self._lock:
                if not self._recording:
                    return
                self._recording = False
                if not self._same_writer_epoch():
                    return
                self._client.writer.end_span(
                    self._scope_ref,
                    self._context.trace_id,
                    self._context.span_id,
                    status_code=self._status_code,
                    status_message=self._status_message,
                    timestamp_ns=end_time,
                )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)


class MmapTracer(Tracer):
    """OpenTelemetry Tracer writing crash-immediate Codec 0x01 SpanEvents."""

    def __init__(
        self,
        client: OtlpMmapClient,
        scope_ref: int,
        *,
        scope_name: str | None = None,
        scope_version: str = "",
        scope_schema_url: str = "",
        scope_attributes: Mapping[str, Any] | None = None,
    ) -> None:
        self._client = client
        self._scope_ref = scope_ref
        self._scope_name = scope_name
        self._scope_version = scope_version
        self._scope_schema_url = scope_schema_url
        self._scope_attributes = (
            dict(scope_attributes) if scope_attributes is not None else None
        )
        self._writer_epoch = client.writer_epoch
        self._lock = threading.Lock()
        self._err_log = RateLimitedLogger(logger)
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._lock = threading.Lock()
        self._err_log.reset_lock_after_fork()

    def _resolve_scope_ref(self) -> tuple[int, int]:
        """Returns ``(scope_ref, writer_epoch)``, lazily re-registering scope after fork."""
        client = self._client
        if not client.ensure_active():
            return 0, client.writer_epoch
        epoch = client.writer_epoch
        if self._writer_epoch == epoch and self._scope_ref > 0:
            return self._scope_ref, epoch
        if self._scope_name is None:
            return (self._scope_ref if self._writer_epoch == epoch else 0), epoch
        with self._lock:
            epoch = client.writer_epoch
            if self._writer_epoch == epoch and self._scope_ref > 0:
                return self._scope_ref, epoch
            new_ref = client.register_scope(
                self._scope_name,
                self._scope_version,
                self._scope_schema_url,
                self._scope_attributes,
            )
            self._scope_ref = new_ref
            self._writer_epoch = epoch
            return new_ref, epoch

    def start_span(
        self,
        name: str,
        context: Context | None = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: otel_types.Attributes = None,
        links: Sequence[Link] | None = None,
        start_time: int | None = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
        **_kwargs: Any,
    ) -> MmapSpan:
        parent_ctx = trace.get_current_span(context).get_span_context()
        if parent_ctx is not None and parent_ctx.is_valid:
            trace_id: int | None = parent_ctx.trace_id
            parent_span_id: int | None = parent_ctx.span_id
            trace_state = parent_ctx.trace_state
            raw_trace_flags = int(parent_ctx.trace_flags) & _TRACE_FLAGS_W3C_MASK
            flags = raw_trace_flags | (1 << 8)
            if parent_ctx.is_remote:
                flags |= 1 << 9
        else:
            trace_id = None
            parent_span_id = None
            trace_state = TraceState()
            raw_trace_flags = _TRACE_FLAGS_W3C_MASK
            flags = raw_trace_flags | (1 << 8)

        scope_ref, writer_epoch = self._resolve_scope_ref()
        if scope_ref <= 0:
            tid = trace_id if trace_id is not None else _native.next_trace_id()
            sid = _native.next_span_id()
            span_ctx = SpanContext(
                trace_id=tid,
                span_id=sid,
                is_remote=False,
                trace_flags=TraceFlags(raw_trace_flags & ~_TRACE_FLAG_SAMPLED),
                trace_state=trace_state,
            )
            return MmapSpan(
                self._client,
                scope_ref,
                span_ctx,
                recording=False,
                writer_epoch=writer_epoch,
            )

        wire_kind = _SPAN_KIND_TO_WIRE.get(kind, 1)
        try:
            tid, sid, _ok = self._client.writer.start_span(
                scope_ref,
                name,
                span_kind=wire_kind,
                trace_id=trace_id,
                parent_span_id=parent_span_id,
                flags=flags,
                trace_state=_trace_state_header(trace_state),
                timestamp_ns=start_time,
                attrs=attributes,
            )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)
            tid = trace_id if trace_id is not None else _native.next_trace_id()
            sid = _native.next_span_id()

        span_ctx = SpanContext(
            trace_id=tid,
            span_id=sid,
            is_remote=False,
            trace_flags=TraceFlags(raw_trace_flags),
            trace_state=trace_state,
        )
        span = MmapSpan(
            self._client,
            scope_ref,
            span_ctx,
            writer_epoch=writer_epoch,
            err_log=self._err_log,
        )
        if links:
            try:
                self._client.writer.add_span_link(
                    scope_ref,
                    tid,
                    sid,
                    links,
                )
            except Exception:
                self._err_log.exception("Failed to add span links")
                self._client.record_sdk_drop(2)
        return span

    @contextmanager
    def start_as_current_span(
        self,
        name: str,
        context: Context | None = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: otel_types.Attributes = None,
        links: Sequence[Link] | None = None,
        start_time: int | None = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
        end_on_exit: bool = True,
        **_kwargs: Any,
    ) -> Iterator[Span]:
        span = self.start_span(
            name=name,
            context=context,
            kind=kind,
            attributes=attributes,
            links=links,
            start_time=start_time,
            record_exception=record_exception,
            set_status_on_exception=set_status_on_exception,
        )
        with trace.use_span(
            span,
            end_on_exit=end_on_exit,
            record_exception=record_exception,
            set_status_on_exception=set_status_on_exception,
        ) as active:
            yield active


class MmapTracerProvider(TracerProvider):
    """OpenTelemetry TracerProvider backed by an :class:`OtlpMmapClient`."""

    def __init__(
        self,
        client: OtlpMmapClient,
        *,
        owns_client: bool = False,
        max_cached_tracers: int = _MAX_CACHED_TRACERS,
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._max_cached_tracers = max(0, max_cached_tracers)
        self._tracers: dict[tuple[str, str, str, Any], MmapTracer] = {}
        self._lock = threading.Lock()
        self._err_log = RateLimitedLogger(logger)
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._lock = threading.Lock()
        self._err_log.reset_lock_after_fork()

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
    ) -> MmapTracer:
        if not self._client.ensure_active():
            return MmapTracer(self._client, 0)
        try:
            name = instrumenting_module_name or ""
            version = instrumenting_library_version or ""
            schema = schema_url or ""
            attr_key = _canonical_attr_key(attributes)
            if attr_key is not None:
                key = (name, version, schema, attr_key)
                cached = self._tracers.get(key)
                if cached is not None:
                    return cached
                with self._lock:
                    cached = self._tracers.get(key)
                    if cached is not None:
                        return cached
                    effective_attrs = attributes if attr_key else None
                    scope_ref = self._client.register_scope(
                        name, version, schema, effective_attrs
                    )
                    tracer = MmapTracer(
                        self._client,
                        scope_ref,
                        scope_name=name,
                        scope_version=version,
                        scope_schema_url=schema,
                        scope_attributes=effective_attrs,
                    )
                    if (
                        scope_ref > 0
                        and len(self._tracers) < self._max_cached_tracers
                    ):
                        self._tracers[key] = tracer
                    return tracer
            scope_ref = self._client.register_scope(name, version, schema, attributes)
            return MmapTracer(
                self._client,
                scope_ref,
                scope_name=name,
                scope_version=version,
                scope_schema_url=schema,
                scope_attributes=attributes,
            )
        except Exception:
            self._err_log.exception("Failed to record span operation")
            self._client.record_sdk_drop(2)
            return MmapTracer(self._client, 0)

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        try:
            self._client.flush()
            return True
        except Exception:
            logger.exception("Failed to force-flush MmapTracerProvider")
            return False

    def shutdown(self) -> None:
        try:
            if self._owns_client:
                self._client.shutdown()
            else:
                self._client.flush()
        except Exception:
            logger.exception("Failed to shut down MmapTracerProvider")
