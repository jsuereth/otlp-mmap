"""Core OTLP-MMAP v2 client managing the shared-memory writer and AttributeSet cache."""

from __future__ import annotations

import math
import os
import struct
import threading
from typing import Any, Mapping

import otlp_mmap_pybindings as _native

_SCALAR_TYPES = (str, bool, int, float, bytes)
_MAX_CANONICAL_SEQ_LEN = 64
_CANONICAL_NAN_BYTES = struct.pack(">d", float("nan"))


_FORK_EPOCH = 0


def _bump_python_fork_epoch() -> None:
    global _FORK_EPOCH
    _FORK_EPOCH += 1


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_bump_python_fork_epoch)


def _canonical_scalar_key(v: Any) -> tuple[type, Any] | None:
    if not isinstance(v, _SCALAR_TYPES):
        return None
    if isinstance(v, float):
        v_key: Any = (
            _CANONICAL_NAN_BYTES if math.isnan(v) else struct.pack(">d", float(v))
        )
    else:
        v_key = v
    return (type(v), v_key)


def _canonical_attr_key(
    attributes: Mapping[str, Any] | None,
) -> tuple[tuple[str, Any], ...] | None:
    """Returns a collision-free hashable key for small scalar/array attribute dicts, else None.

    Canonicalizes floats via IEEE-754 big-endian bytes and collapses all NaNs to a
    single canonical bit pattern so ``float('nan')`` cannot poison cache slots.
    Supports bounded flat scalar sequences (``list`` / ``tuple``) so array-valued
    metric attributes intern cleanly into Dictionary v2 ``AttributeSet`` entries.
    """
    if not attributes:
        return ()
    try:
        if len(attributes) > 16:
            return None
        items: list[tuple[str, Any]] = []
        for k, v in attributes.items():
            if v is None:
                continue
            if not isinstance(k, str):
                return None
            scalar = _canonical_scalar_key(v)
            if scalar is not None:
                items.append((k, scalar))
                continue
            if isinstance(v, (list, tuple)) and len(v) <= _MAX_CANONICAL_SEQ_LEN:
                elems: list[tuple[type, Any]] = []
                for elem in v:
                    elem_key = _canonical_scalar_key(elem)
                    if elem_key is None:
                        return None
                    elems.append(elem_key)
                items.append((k, ("seq", tuple(elems))))
                continue
            return None
        if not items:
            return ()
        items.sort(key=lambda item: item[0])
        return tuple(items)
    except Exception:
        return None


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
        self._creator_fork_epoch = _FORK_EPOCH
        self._max_cached_attr_sets = max(0, max_cached_attr_sets)
        self._attr_set_cache: dict[tuple[tuple[str, Any], ...], int] = {}
        self._lock = threading.Lock()
        self._shutdown = False
        self._sdk_dropped_count = 0

    @property
    def writer(self) -> _native.MmapWriter:
        return self._writer

    @property
    def path(self) -> str:
        return self._path

    @property
    def is_shutdown(self) -> bool:
        return self._shutdown or _FORK_EPOCH != self._creator_fork_epoch

    @property
    def resource_ref(self) -> int:
        return self._writer.resource_ref

    @property
    def sdk_dropped_count(self) -> int:
        return self._sdk_dropped_count

    def record_sdk_drop(self, signal_kind: int = 0, dropped_bytes: int = 0) -> None:
        """Records an SDK-caught error drop without ever throwing into host application code."""
        self._sdk_dropped_count += 1
        if self.is_shutdown or signal_kind not in (1, 2, 3):
            return
        try:
            self._writer.record_drop(signal_kind, dropped_bytes)
        except Exception:
            pass

    def register_scope(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: Mapping[str, Any] | None = None,
    ) -> int:
        if self.is_shutdown:
            return 0
        try:
            return self._writer.register_scope(
                name,
                version or "",
                schema_url=schema_url or "",
                attributes=attributes,
            )
        except Exception:
            self.record_sdk_drop()
            return 0

    def intern_attribute_set(self, attributes: Mapping[str, Any]) -> int:
        """Explicitly interns a canonical AttributeSet into Dictionary v2.

        Returns ``0`` (invalid ref) if the client is shut down or the dictionary is full.
        """
        if self.is_shutdown:
            return 0
        try:
            key = _canonical_attr_key(attributes)
            if key is not None:
                cached = self._attr_set_cache.get(key)
                if cached is not None:
                    return cached
            ref = self._writer.intern_attribute_set(attributes)
            if key is not None and ref > 0:
                with self._lock:
                    if len(self._attr_set_cache) < self._max_cached_attr_sets:
                        self._attr_set_cache[key] = ref
            return ref
        except Exception:
            self.record_sdk_drop(1)
            return 0

    def resolve_metric_attributes(
        self, attributes: Mapping[str, Any] | None
    ) -> tuple[int | None, Mapping[str, Any] | None]:
        """Resolves attributes to ``(attr_set_ref, inline_attrs)``.

        Uses the bounded AttributeSet cache for low-cardinality scalar attribute
        sets so steady-state metrics skip TLV encoding completely. Falls back to
        inline attributes once cardinality exceeds ``max_cached_attr_sets``,
        when non-scalar values are present, or when Dictionary v2 is full.
        """
        if not attributes or self.is_shutdown:
            return None, None
        try:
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
                if self.is_shutdown:
                    return None, None
                cached = self._attr_set_cache.get(key)
                if cached is not None:
                    return cached, None
                if len(self._attr_set_cache) >= self._max_cached_attr_sets:
                    return None, attributes
                ref = self._writer.intern_attribute_set(attributes)
                if ref <= 0:
                    return None, attributes
                self._attr_set_cache[key] = ref
                return ref, None
        except Exception:
            # DictionaryFull or conversion failure: fall back to inline attrs cleanly (P-01).
            return None, attributes

    def stats(self) -> dict[str, Any]:
        return self._writer.stats()

    def header(self) -> dict[str, Any]:
        return self._writer.header()

    def dict_end(self) -> int:
        return self._writer.dict_end()

    def dict_num_entries(self) -> int:
        return self._writer.dict_num_entries()

    def flush(self) -> None:
        if self.is_shutdown:
            return
        try:
            self._writer.flush()
        except Exception:
            pass

    def shutdown(self) -> None:
        # Fork safety: avoid acquiring potentially poisoned locks in forked children.
        if _FORK_EPOCH != self._creator_fork_epoch:
            self._shutdown = True
            return
        with self._lock:
            if self._shutdown:
                return
            self._shutdown = True
            self._attr_set_cache.clear()
        try:
            self._writer.shutdown()
        except Exception:
            pass

    def __enter__(self) -> OtlpMmapClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.shutdown()
