from typing import Optional, Dict, Any, Union, Sequence, Iterator, Mapping
from contextlib import contextmanager
import secrets
import threading
import traceback

from opentelemetry.trace import (
    TracerProvider,
    Tracer,
    Span,
    SpanContext,
    SpanKind,
    Status,
    StatusCode,
    Link,
    TraceFlags,
    TraceState,
)
from opentelemetry import trace, context as context_api
from .common import get_exporter, now_ns

_SPAN_FLAGS_TRACE_FLAGS_MASK = 0x000000FF
_SPAN_FLAGS_CONTEXT_HAS_IS_REMOTE_MASK = 0x00000100
_SPAN_FLAGS_CONTEXT_IS_REMOTE_MASK = 0x00000200


def _status_code_to_int(code: StatusCode) -> int:
    if code == StatusCode.OK:
        return 1
    if code == StatusCode.ERROR:
        return 2
    return 0


def _serialize_trace_state(trace_state: Optional[TraceState]) -> str:
    if not trace_state:
        return ""
    return trace_state.to_header()


def _link_to_dict(
    context: SpanContext,
    attributes: Optional[Mapping[str, Any]] = None,
    dropped_attributes_count: int = 0,
) -> Dict[str, Any]:
    flags = (int(context.trace_flags) & _SPAN_FLAGS_TRACE_FLAGS_MASK) | _SPAN_FLAGS_CONTEXT_HAS_IS_REMOTE_MASK
    if context.is_remote:
        flags |= _SPAN_FLAGS_CONTEXT_IS_REMOTE_MASK
    return {
        "trace_id": context.trace_id.to_bytes(16, "big"),
        "span_id": context.span_id.to_bytes(8, "big"),
        "trace_state": _serialize_trace_state(context.trace_state),
        "attributes": dict(attributes) if attributes else {},
        "dropped_attributes_count": dropped_attributes_count,
        "flags": flags,
    }


def _random_non_zero_bytes(length: int) -> bytes:
    while True:
        raw = secrets.token_bytes(length)
        if any(raw):
            return raw


class MmapTracerProvider(TracerProvider):
    def __init__(
        self,
        file_path: str,
        resource_attributes: Optional[Dict[str, Any]] = None,
        resource_schema_url: Optional[str] = None,
        *,
        spans_buffer_size: Optional[int] = None,
        events_buffer_size: Optional[int] = None,
        measurements_buffer_size: Optional[int] = None,
        num_buffers: Optional[int] = None,
        max_attribute_value_length: Optional[int] = None,
    ):
        self._exporter = get_exporter(
            file_path,
            events_buffer_size=events_buffer_size,
            spans_buffer_size=spans_buffer_size,
            measurements_buffer_size=measurements_buffer_size,
            num_buffers=num_buffers,
            max_attribute_value_length=max_attribute_value_length,
        )
        self._resource_ref = self._exporter.create_resource(
            dict(resource_attributes) if resource_attributes else {},
            resource_schema_url,
        )
        self._shutdown = False

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version: Optional[str] = None,
        schema_url: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> Tracer:
        return MmapTracer(
            self._exporter,
            self._resource_ref,
            instrumenting_module_name,
            instrumenting_library_version,
            schema_url,
            attributes,
        )

    def shutdown(self) -> None:
        self._shutdown = True

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


class MmapTracer(Tracer):
    def __init__(
        self,
        exporter,
        resource_ref: int,
        name: str,
        version: Optional[str],
        schema_url: Optional[str],
        attributes: Optional[Dict[str, Any]] = None,
    ):
        self._exporter = exporter
        self._scope_ref = exporter.create_instrumentation_scope(
            resource_ref,
            name,
            version,
            dict(attributes) if attributes else {},
            schema_url,
        )

    def start_span(
        self,
        name: str,
        context: Optional[context_api.Context] = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: Optional[Dict[str, Any]] = None,
        links: Optional[Sequence[Link]] = None,
        start_time: Optional[int] = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
    ) -> Span:
        if context is None:
            context = context_api.get_current()

        parent_span = trace.get_current_span(context)
        parent_span_context = parent_span.get_span_context() if parent_span else None

        if parent_span_context and parent_span_context.is_valid:
            trace_id_bytes = parent_span_context.trace_id.to_bytes(16, "big")
            parent_span_id_bytes = parent_span_context.span_id.to_bytes(8, "big")
            trace_state = parent_span_context.trace_state
            parent_is_remote = parent_span_context.is_remote
            has_parent = True
        else:
            trace_id_bytes = _random_non_zero_bytes(16)
            parent_span_id_bytes = None
            trace_state = TraceState()
            parent_is_remote = False
            has_parent = False

        span_id_bytes = _random_non_zero_bytes(8)

        trace_id_int = int.from_bytes(trace_id_bytes, "big")
        span_id_int = int.from_bytes(span_id_bytes, "big")

        span_context = SpanContext(
            trace_id=trace_id_int,
            span_id=span_id_int,
            is_remote=False,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            trace_state=trace_state,
        )

        return MmapSpan(
            name=name,
            context=span_context,
            exporter=self._exporter,
            scope_ref=self._scope_ref,
            kind=kind,
            attributes=attributes,
            links=links,
            start_time=start_time if start_time is not None else now_ns(),
            parent_span_id=parent_span_id_bytes,
            trace_id_bytes=trace_id_bytes,
            span_id_bytes=span_id_bytes,
            has_parent=has_parent,
            parent_is_remote=parent_is_remote,
        )

    @contextmanager
    def start_as_current_span(
        self,
        name: str,
        context: Optional[context_api.Context] = None,
        kind: SpanKind = SpanKind.INTERNAL,
        attributes: Optional[Dict[str, Any]] = None,
        links: Optional[Sequence[Link]] = None,
        start_time: Optional[int] = None,
        record_exception: bool = True,
        set_status_on_exception: bool = True,
        end_on_exit: bool = True,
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
        ):
            yield span


class MmapSpan(Span):
    def __init__(
        self,
        name: str,
        context: SpanContext,
        exporter,
        scope_ref: int,
        kind: SpanKind,
        attributes: Optional[Mapping[str, Any]],
        links: Optional[Sequence[Link]],
        start_time: int,
        parent_span_id: Optional[bytes],
        trace_id_bytes: bytes,
        span_id_bytes: bytes,
        has_parent: bool = False,
        parent_is_remote: bool = False,
    ):
        super().__init__()
        self._context = context
        self._exporter = exporter
        self._scope_ref = scope_ref
        self._trace_id_bytes = trace_id_bytes
        self._span_id_bytes = span_id_bytes
        self._end_time: Optional[int] = None
        self._ended = False
        self._kind = kind
        self._status = Status(StatusCode.UNSET)
        self._lock = threading.RLock()

        kind_int = 1  # Internal
        if kind == SpanKind.SERVER:
            kind_int = 2
        elif kind == SpanKind.CLIENT:
            kind_int = 3
        elif kind == SpanKind.PRODUCER:
            kind_int = 4
        elif kind == SpanKind.CONSUMER:
            kind_int = 5

        flags = int(context.trace_flags) & _SPAN_FLAGS_TRACE_FLAGS_MASK
        if has_parent:
            flags |= _SPAN_FLAGS_CONTEXT_HAS_IS_REMOTE_MASK
            if parent_is_remote:
                flags |= _SPAN_FLAGS_CONTEXT_IS_REMOTE_MASK

        trace_state_str = _serialize_trace_state(context.trace_state)

        self._exporter.record_span_start(
            scope_ref,
            trace_id_bytes,
            span_id_bytes,
            parent_span_id,
            flags,
            name,
            kind_int,
            start_time,
            dict(attributes) if attributes else {},
            trace_state=trace_state_str,
        )

        if links:
            link_dicts = []
            for link in links:
                if link.context and link.context.is_valid:
                    link_dicts.append(
                        _link_to_dict(
                            link.context,
                            link.attributes,
                            getattr(link, "dropped_attributes", 0) or 0,
                        )
                    )
            if link_dicts:
                self._exporter.record_span_add_links(
                    scope_ref,
                    trace_id_bytes,
                    span_id_bytes,
                    link_dicts,
                )

    def get_span_context(self) -> SpanContext:
        return self._context

    @property
    def kind(self) -> SpanKind:
        return self._kind

    def end(self, end_time: Optional[int] = None) -> None:
        with self._lock:
            if self._ended:
                return
            self._ended = True
            self._end_time = end_time if end_time is not None else now_ns()
            if self._status.status_code != StatusCode.UNSET:
                status_code: Optional[int] = _status_code_to_int(self._status.status_code)
                status_message: Optional[str] = (
                    self._status.description or ""
                    if self._status.status_code == StatusCode.ERROR
                    else ""
                )
            else:
                status_code = None
                status_message = None

            self._exporter.record_span_end(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                self._end_time,
                status_code=status_code,
                status_message=status_message,
            )

    def is_recording(self) -> bool:
        return not self._ended

    def add_event(
        self,
        name: str,
        attributes: Optional[Mapping[str, Any]] = None,
        timestamp: Optional[int] = None,
    ) -> None:
        with self._lock:
            if self._ended:
                return
            self._exporter.record_span_add_event(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                name,
                timestamp if timestamp is not None else now_ns(),
                dict(attributes) if attributes else {},
            )

    def add_link(
        self,
        context: SpanContext,
        attributes: Optional[Mapping[str, Any]] = None,
    ) -> None:
        with self._lock:
            if self._ended:
                return
            if not context or not context.is_valid:
                return
            self._exporter.record_span_add_links(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                [_link_to_dict(context, attributes)],
            )

    def update_name(self, name: str) -> None:
        with self._lock:
            if self._ended:
                return
            self._exporter.record_span_update_name(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                name,
            )

    def set_attribute(self, key: str, value: Any) -> None:
        with self._lock:
            if self._ended:
                return
            if not key or value is None:
                return
            self._exporter.record_span_set_attributes(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                {key: value},
            )

    def set_attributes(self, attributes: Mapping[str, Any]) -> None:
        with self._lock:
            if self._ended:
                return
            filtered = {k: v for k, v in attributes.items() if k and v is not None}
            if not filtered:
                return
            self._exporter.record_span_set_attributes(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                filtered,
            )

    def set_status(
        self,
        status: Union[Status, StatusCode],
        description: Optional[str] = None,
    ) -> None:
        with self._lock:
            if self._ended:
                return
            if isinstance(status, Status):
                new_code = status.status_code
                new_desc = status.description
            else:
                new_code = status
                new_desc = description

            # OTel status precedence:
            # - Setting UNSET is ignored.
            # - Once set to OK, status cannot be overwritten.
            if new_code == StatusCode.UNSET:
                return
            if self._status.status_code == StatusCode.OK:
                return

            effective_desc = (new_desc or "") if new_code == StatusCode.ERROR else ""
            self._status = Status(
                status_code=new_code,
                description=effective_desc if new_code == StatusCode.ERROR else None,
            )
            self._exporter.record_span_set_status(
                self._scope_ref,
                self._trace_id_bytes,
                self._span_id_bytes,
                _status_code_to_int(new_code),
                effective_desc,
            )

    def record_exception(
        self,
        exception: BaseException,
        attributes: Optional[Mapping[str, Any]] = None,
        timestamp: Optional[int] = None,
        escaped: bool = False,
    ) -> None:
        with self._lock:
            if self._ended:
                return
            exc_type = type(exception)
            if exc_type.__module__ and exc_type.__module__ != "builtins":
                type_name = f"{exc_type.__module__}.{exc_type.__qualname__}"
            else:
                type_name = exc_type.__qualname__

            stacktrace = "".join(
                traceback.format_exception(exc_type, exception, exception.__traceback__)
            )

            event_attrs: Dict[str, Any] = {
                "exception.type": type_name,
                "exception.message": str(exception),
                "exception.stacktrace": stacktrace,
                "exception.escaped": bool(escaped),
            }
            if attributes:
                event_attrs.update(attributes)

            self.add_event("exception", attributes=event_attrs, timestamp=timestamp)
