from typing import Optional, Dict, Any, Mapping
from opentelemetry import trace
from opentelemetry._logs import LoggerProvider, Logger, LogRecord, SeverityNumber
from .common import get_exporter, now_ns


class MmapLoggerProvider(LoggerProvider):
    def __init__(
        self,
        file_path: str,
        resource_attributes: Optional[Dict[str, Any]] = None,
        resource_schema_url: Optional[str] = None,
        *,
        events_buffer_size: Optional[int] = None,
        spans_buffer_size: Optional[int] = None,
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

    def get_logger(
        self,
        name: str,
        version: Optional[str] = None,
        schema_url: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> Logger:
        return MmapLogger(
            self._exporter,
            self._resource_ref,
            name,
            version,
            schema_url,
            attributes,
            provider=self,
        )

    def shutdown(self) -> None:
        self._shutdown = True

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


class MmapLogger(Logger):
    def __init__(
        self,
        exporter,
        resource_ref: int,
        name: str,
        version: Optional[str],
        schema_url: Optional[str],
        attributes: Optional[Dict[str, Any]] = None,
        provider: Optional[MmapLoggerProvider] = None,
    ):
        super().__init__(name, version, schema_url, attributes)
        self._exporter = exporter
        self._provider = provider
        self._scope_ref = exporter.create_instrumentation_scope(
            resource_ref,
            name,
            version,
            dict(attributes) if attributes else {},
            schema_url,
        )

    def enabled(
        self,
        *,
        context: Optional[Any] = None,
        severity_number: Optional[SeverityNumber] = None,
        event_name: Optional[str] = None,
    ) -> bool:
        if self._provider is not None and self._provider._shutdown:
            return False
        return True

    def emit(
        self,
        record: Optional[LogRecord] = None,
        *,
        timestamp: Optional[int] = None,
        observed_timestamp: Optional[int] = None,
        context: Optional[Any] = None,
        severity_number: Optional[SeverityNumber] = None,
        severity_text: Optional[str] = None,
        body: Optional[Any] = None,
        attributes: Optional[Mapping[str, Any]] = None,
        event_name: Optional[str] = None,
        exception: Optional[BaseException] = None,
    ) -> None:
        if self._provider is not None and self._provider._shutdown:
            return

        if record is not None:
            resolved_event_name = getattr(record, "event_name", "") or ""
            resolved_body = record.body
            attrs = dict(record.attributes) if record.attributes else {}
            raw_sev = record.severity_number
            resolved_severity_text = record.severity_text or ""
            resolved_timestamp = (
                record.timestamp if record.timestamp is not None else now_ns()
            )
            resolved_observed = getattr(record, "observed_timestamp", None)
            dropped_attributes_count = getattr(record, "dropped_attributes", 0) or 0
            rec_trace_id = record.trace_id
            rec_span_id = record.span_id
            rec_trace_flags = record.trace_flags
        else:
            resolved_event_name = event_name or ""
            resolved_body = body
            attrs = dict(attributes) if attributes else {}
            raw_sev = severity_number
            resolved_severity_text = severity_text or ""
            resolved_timestamp = timestamp if timestamp is not None else now_ns()
            resolved_observed = observed_timestamp
            dropped_attributes_count = 0
            rec_trace_id = None
            rec_span_id = None
            rec_trace_flags = None

        if raw_sev is None:
            resolved_severity_number = 0
        elif hasattr(raw_sev, "value"):
            resolved_severity_number = int(raw_sev.value)
        else:
            resolved_severity_number = int(raw_sev)

        ctx = None
        if rec_trace_id and rec_span_id:
            ctx = {
                "trace_id": rec_trace_id.to_bytes(16, "big"),
                "span_id": rec_span_id.to_bytes(8, "big"),
                "flags": int(rec_trace_flags) if rec_trace_flags else 0,
            }
        elif rec_trace_id is None and rec_span_id is None:
            span = (
                trace.get_current_span(context)
                if context is not None
                else trace.get_current_span()
            )
            sc = span.get_span_context() if span else None
            if sc and sc.is_valid:
                ctx = {
                    "trace_id": sc.trace_id.to_bytes(16, "big"),
                    "span_id": sc.span_id.to_bytes(8, "big"),
                    "flags": int(sc.trace_flags) & 0xFF,
                }

        self._exporter.record_event(
            self._scope_ref,
            ctx,
            resolved_event_name,
            resolved_timestamp,
            resolved_severity_number,
            resolved_severity_text,
            attrs,
            body=resolved_body,
            observed_time_unix_nano=resolved_observed,
            dropped_attributes_count=dropped_attributes_count,
        )
