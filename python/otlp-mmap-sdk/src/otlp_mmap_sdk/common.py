import os
import threading
import time
from typing import Dict, Optional
import otlp_mmap_internal

_exporters: Dict[str, "otlp_mmap_internal.OtlpMmapExporter"] = {}
_lock = threading.Lock()


def _env_int(name: str) -> Optional[int]:
    val = os.environ.get(name)
    if val is None or val == "":
        return None
    return int(val)


def get_exporter(
    file_path: str,
    *,
    events_buffer_size: Optional[int] = None,
    spans_buffer_size: Optional[int] = None,
    measurements_buffer_size: Optional[int] = None,
    num_buffers: Optional[int] = None,
    max_attribute_value_length: Optional[int] = None,
) -> "otlp_mmap_internal.OtlpMmapExporter":
    """
    Get or create a singleton exporter for the given file path.
    This ensures that multiple providers (Meter, Tracer, Logger) sharing the same mmap file
    use the same exporter instance, which is thread-safe.

    Buffer sizes act as a security boundary bounding the maximum encoded size of any single
    ring-buffer event (oversized events are split where possible or dropped rather than spilled
    into the dictionary). Defaults can also be configured via environment variables:
    `SDK_MMAP_EVENTS_BUFFER_SIZE`, `SDK_MMAP_SPANS_BUFFER_SIZE`,
    `SDK_MMAP_MEASUREMENTS_BUFFER_SIZE`, `SDK_MMAP_NUM_BUFFERS`, and
    `OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT`.
    """
    with _lock:
        if file_path not in _exporters:
            _exporters[file_path] = otlp_mmap_internal.create_otlp_mmap_exporter(
                file_path,
                events_buffer_size=(
                    events_buffer_size
                    if events_buffer_size is not None
                    else _env_int("SDK_MMAP_EVENTS_BUFFER_SIZE")
                ),
                spans_buffer_size=(
                    spans_buffer_size
                    if spans_buffer_size is not None
                    else _env_int("SDK_MMAP_SPANS_BUFFER_SIZE")
                ),
                measurements_buffer_size=(
                    measurements_buffer_size
                    if measurements_buffer_size is not None
                    else _env_int("SDK_MMAP_MEASUREMENTS_BUFFER_SIZE")
                ),
                num_buffers=(
                    num_buffers
                    if num_buffers is not None
                    else _env_int("SDK_MMAP_NUM_BUFFERS")
                ),
                max_attribute_value_length=(
                    max_attribute_value_length
                    if max_attribute_value_length is not None
                    else _env_int("OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT")
                ),
            )
        return _exporters[file_path]


def now_ns() -> int:
    return time.time_ns()
