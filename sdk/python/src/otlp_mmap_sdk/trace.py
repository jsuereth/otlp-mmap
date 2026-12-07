"""OpenTelemetry Trace API implementation backed by OTLP-MMAP v2 (Codec 0x01 crash-immediate)."""

from __future__ import annotations

import threading
import traceback
from contextlib import contextmanager
from typing import Any, Iterator, Mapping, Sequence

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

from otlp_mmap_sdk.client import OtlpMmapClient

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
    header = ts.to_header()
    return header or None


class MmapSpan(Span):
    """OpenTelemetry Span committing every lifecycle event immediately via Codec 0x01."""

    __slots__ = (
        "_client",
        "_scope_ref",
        "_context",
        "_lock",
        "_recording",
        "_status_code",
        "_status_message",
    )

    def __init__(
        self,
        client: OtlpMmapClient,
        scope_ref: int,
        context: SpanContext,
    ) -> None:
        self._client = client
        self._scope_ref = scope_ref
        self._context = context
        self._lock = threading.Lock()
        self._recording = True
        self._status_code = 0
        self._status_message: str | None = None

    def get_span_context(self) -> SpanContext:
        return self._context

    def is_recording(self) -> bool:
        return self._recording

    def set_attribute(self, key: str, value: otel_types.AttributeValue) -> None:
        if not self._recording:
            return
        self._client.writer.update_span_attributes(
            self._scope_ref,
            self._context.trace_id,
            self._context.span_id,
            {key: value},
        )

    def set_attributes(
        self, attributes: Mapping[str, otel_types.AttributeValue]
    ) -> None:
        if not self._recording or not attributes:
            return
        self._client.writer.update_span_attributes(
            self._scope_ref,
            self._context.trace_id,
            self._context.span_id,
            attributes,
        )

    def add_event(
        self,
        name: str,
        attributes: otel_types.Attributes = None,
        timestamp: int | None = None,
    ) -> None:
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

    def add_link(
        self,
        context: SpanContext,
        attributes: otel_types.Attributes = None,
    ) -> None:
        if not self._recording or not context.is_valid:
            return
        flags = int(context.trace_flags) | (1 << 8)
        if context.is_remote:
            flags |= 1 << 9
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

    def update_name(self, name: str) -> None:
        if not self._recording:
            return
        self._client.writer.change_span_name(
            self._scope_ref,
            self._context.trace_id,
            self._context.span_id,
            name,
        )

    def set_status(
        self,
        status: Status | StatusCode,
        description: str | None = None,
    ) -> None:
        if not self._recording:
            return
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
            out_code = self._status_code
            out_msg = self._status_message

        self._client.writer.set_span_status(
            self._scope_ref,
            self._context.trace_id,
            self._context.span_id,
            out_code,
            status_message=out_msg,
        )

    def record_exception(
        self,
        exception: BaseException,
        attributes: otel_types.Attributes = None,
        timestamp: int | None = None,
        escaped: bool = False,
    ) -> None:
        if not self._recording:
            return
        exc_type = type(exception)
        type_name = (
            f"{exc_type.__module__}.{exc_type.__qualname__}"
            if exc_type.__module__ not in ("builtins", "__main__")
            else exc_type.__qualname__
        )
        stacktrace = "".join(
            traceback.format_exception(exc_type, exception, exception.__traceback__)
        )
        merged: dict[str, Any] = {
            "exception.type": type_name,
            "exception.message": str(exception),
            "exception.stacktrace": stacktrace,
        }
        if escaped:
            merged["exception.escaped"] = True
        if attributes:
            merged.update(attributes)
        self.add_event("exception", attributes=merged, timestamp=timestamp)

    def end(self, end_time: int | None = None) -> None:
        with self._lock:
            if not self._recording:
                return
            self._recording = False
            status_code = self._status_code
            status_message = self._status_message

        self._client.writer.end_span(
            self._scope_ref,
            self._context.trace_id,
            self._context.span_id,
            status_code=status_code,
            status_message=status_message,
            timestamp_ns=end_time,
        )


class MmapTracer(Tracer):
    """OpenTelemetry Tracer writing crash-immediate Codec 0x01 SpanEvents."""

    def __init__(self, client: OtlpMmapClient, scope_ref: int) -> None:
        self._client = client
        self._scope_ref = scope_ref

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
            flags = int(TraceFlags.SAMPLED) | (1 << 8)
            if parent_ctx.is_remote:
                flags |= 1 << 9
        else:
            trace_id = None
            parent_span_id = None
            trace_state = TraceState()
            flags = int(TraceFlags.SAMPLED)

        wire_kind = _SPAN_KIND_TO_WIRE.get(kind, 1)
        tid, sid, _ok = self._client.writer.start_span(
            self._scope_ref,
            name,
            span_kind=wire_kind,
            trace_id=trace_id,
            parent_span_id=parent_span_id,
            flags=flags,
            trace_state=_trace_state_header(trace_state),
            timestamp_ns=start_time,
            attrs=attributes,
        )
        span_ctx = SpanContext(
            trace_id=tid,
            span_id=sid,
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            trace_state=trace_state,
        )
        span = MmapSpan(self._client, self._scope_ref, span_ctx)
        if links:
            self._client.writer.add_span_link(
                self._scope_ref,
                tid,
                sid,
                links,
            )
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
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._tracers: dict[tuple[str, str, str], MmapTracer] = {}
        self._lock = threading.Lock()

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
    ) -> MmapTracer:
        name = instrumenting_module_name or ""
        version = instrumenting_library_version or ""
        schema = schema_url or ""
        if not attributes:
            key = (name, version, schema)
            cached = self._tracers.get(key)
            if cached is not None:
                return cached
            with self._lock:
                cached = self._tracers.get(key)
                if cached is not None:
                    return cached
                scope_ref = self._client.register_scope(name, version, schema)
                tracer = MmapTracer(self._client, scope_ref)
                self._tracers[key] = tracer
                return tracer
        scope_ref = self._client.register_scope(name, version, schema, attributes)
        return MmapTracer(self._client, scope_ref)

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        self._client.flush()
        return True

    def shutdown(self) -> None:
        if self._owns_client:
            self._client.shutdown()
        else:
            self._client.flush()
