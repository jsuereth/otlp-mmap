"""Core OTLP-MMAP v2 client managing the shared-memory writer and AttributeSet cache."""

from __future__ import annotations

import threading
from typing import Any, Mapping

import otlp_mmap_pybindings as _native

_SCALAR_TYPES = (str, bool, int, float, bytes)


def _canonical_attr_key(
    attributes: Mapping[str, Any],
) -> tuple[tuple[str, type, Any], ...] | None:
    """Returns a collision-free hashable key for small scalar attribute dicts, else None."""
    if len(attributes) > 16:
        return None
    items: list[tuple[str, type, Any]] = []
    for k, v in attributes.items():
        if v is None:
            continue
        if not isinstance(k, str) or not isinstance(v, _SCALAR_TYPES):
            return None
        items.append((k, type(v), v))
    if not items:
        return ()
    items.sort(key=lambda item: item[0])
    return tuple(items)


class OtlpMmapClient:
    """Shared handle to an OTLP-MMAP v2 shared-memory file across Traces, Metrics, and Logs.

    Wraps :class:`otlp_mmap_pybindings.MmapWriter` with a bounded canonical
    ``AttributeSet`` interning cache for O(1) steady-state metric recording.
    """

    def __init__(
        self,
        path: str,
        service_name: str = "unknown_service",
        *,
        preset: str = "standard",
        resource_attributes: Mapping[str, Any] | None = None,
        schema_url: str = "",
        metrics_batch_rows: int = 32,
        metrics_flush_interval_ms: float = 2.0,
        use_columnar_metrics: bool = True,
        max_dict_bytes: int | None = None,
        max_cached_attr_sets: int = 4096,
    ) -> None:
        self._writer = _native.MmapWriter(
            path,
            service_name=service_name,
            preset=preset,
            resource_attributes=resource_attributes,
            schema_url=schema_url,
            metrics_batch_rows=metrics_batch_rows,
            metrics_flush_interval_ms=metrics_flush_interval_ms,
            use_columnar_metrics=use_columnar_metrics,
            max_dict_bytes=max_dict_bytes,
        )
        self._path = path
        self._max_cached_attr_sets = max(0, max_cached_attr_sets)
        self._attr_set_cache: dict[tuple[tuple[str, type, Any], ...], int] = {}
        self._lock = threading.Lock()
        self._shutdown = False

    @property
    def writer(self) -> _native.MmapWriter:
        return self._writer

    @property
    def path(self) -> str:
        return self._path

    @property
    def is_shutdown(self) -> bool:
        return self._shutdown

    @property
    def resource_ref(self) -> int:
        return self._writer.resource_ref

    def register_scope(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: Mapping[str, Any] | None = None,
    ) -> int:
        return self._writer.register_scope(
            name,
            version or "",
            schema_url=schema_url or "",
            attributes=attributes,
        )

    def intern_attribute_set(self, attributes: Mapping[str, Any]) -> int:
        """Explicitly interns a canonical AttributeSet into Dictionary v2."""
        key = _canonical_attr_key(attributes)
        if key is not None:
            cached = self._attr_set_cache.get(key)
            if cached is not None:
                return cached
        ref = self._writer.intern_attribute_set(attributes)
        if key is not None:
            with self._lock:
                if len(self._attr_set_cache) < self._max_cached_attr_sets:
                    self._attr_set_cache[key] = ref
        return ref

    def resolve_metric_attributes(
        self, attributes: Mapping[str, Any] | None
    ) -> tuple[int | None, Mapping[str, Any] | None]:
        """Resolves attributes to ``(attr_set_ref, inline_attrs)``.

        Uses the bounded AttributeSet cache for low-cardinality scalar attribute
        sets so steady-state metrics skip TLV encoding completely. Falls back to
        inline attributes once cardinality exceeds ``max_cached_attr_sets`` or
        when non-scalar values are present.
        """
        if not attributes:
            return None, None
        key = _canonical_attr_key(attributes)
        if key is None:
            return None, attributes
        if not key:
            return None, None
        cached = self._attr_set_cache.get(key)
        if cached is not None:
            return cached, None
        if self._max_cached_attr_sets == 0:
            return None, attributes
        with self._lock:
            cached = self._attr_set_cache.get(key)
            if cached is not None:
                return cached, None
            if len(self._attr_set_cache) >= self._max_cached_attr_sets:
                return None, attributes
            ref = self._writer.intern_attribute_set(attributes)
            self._attr_set_cache[key] = ref
            return ref, None

    def stats(self) -> dict[str, Any]:
        return self._writer.stats()

    def header(self) -> dict[str, Any]:
        return self._writer.header()

    def dict_end(self) -> int:
        return self._writer.dict_end()

    def dict_num_entries(self) -> int:
        return self._writer.dict_num_entries()

    def flush(self) -> None:
        if not self._shutdown:
            self._writer.flush()

    def shutdown(self) -> None:
        with self._lock:
            if self._shutdown:
                return
            self._shutdown = True
        self._writer.shutdown()

    def __enter__(self) -> OtlpMmapClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.shutdown()
