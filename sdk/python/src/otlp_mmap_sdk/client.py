"""Core OTLP-MMAP v2 client managing the shared-memory writer and AttributeSet cache."""

from __future__ import annotations

import logging
import math
import os
import re
import struct
import threading
import weakref
from typing import Any, Mapping

import otlp_mmap_pybindings as _native
from otlp_mmap_sdk._ratelimit import RateLimitedLogger
from otlp_mmap_sdk.overflow import OverflowConfig
from otlp_mmap_sdk.resource import resolve_resource_attributes

_SCALAR_TYPES = (str, bool, int, float, bytes)
_MAX_CANONICAL_SEQ_LEN = 64
_CANONICAL_NAN_BYTES = struct.pack(">d", float("nan"))
_PID_SUFFIX_RE = re.compile(r"\.pid-\d+$")
logger = logging.getLogger(__name__)

VALID_FORK_STRATEGIES: tuple[str, ...] = ("noop", "reopen_per_pid")

_FORK_EPOCH = 0
_CLIENT_REGISTRY_LOCK = threading.Lock()
_CLIENT_REGISTRY: weakref.WeakSet[OtlpMmapClient] = weakref.WeakSet()


def _parse_env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _parse_fork_strategy(fork_strategy: str | None) -> str:
    if fork_strategy is None:
        raw = os.environ.get("OTLP_MMAP_FORK_STRATEGY", "noop").strip().lower()
        resolved = raw or "noop"
    else:
        resolved = fork_strategy.strip().lower()
    if resolved not in VALID_FORK_STRATEGIES:
        raise ValueError(
            f"unknown fork_strategy {fork_strategy!r} "
            f"(expected one of {', '.join(VALID_FORK_STRATEGIES)})"
        )
    return resolved


def derive_worker_path(
    base_path: str,
    pid: int | None = None,
    *,
    worker_id: int | str | None = None,
) -> str:
    """Derives an isolated per-worker ``.otlp`` file path for a given PID.

    Supports two forms:
      1. Explicit template placeholders ``{pid}`` and/or ``{worker_id}`` in ``base_path``
         (for example ``"/otlp/export/api-{pid}.otlp"``).
      2. Plain paths (for example ``"/otlp/export/api.otlp"``), inserting ``.pid-<pid>``
         before the ``.otlp`` extension (replacing any existing ``.pid-<old>`` suffix
         so double-forking never chains suffixes).
    """
    effective_pid = os.getpid() if pid is None else int(pid)
    effective_worker_id = str(effective_pid if worker_id is None else worker_id)

    if "{pid}" in base_path or "{worker_id}" in base_path:
        return base_path.replace("{pid}", str(effective_pid)).replace(
            "{worker_id}", effective_worker_id
        )

    parent_dir, filename = os.path.split(base_path)
    if not filename:
        filename = "telemetry.otlp"
    if filename.endswith(".otlp"):
        stem = filename[:-5]
        ext = ".otlp"
    else:
        stem, ext = os.path.splitext(filename)
        if not ext:
            ext = ".otlp"
    stem = _PID_SUFFIX_RE.sub("", stem)
    derived_name = f"{stem}.pid-{effective_pid}{ext}"
    return os.path.join(parent_dir, derived_name) if parent_dir else derived_name


class BoundAttributeSet(int):
    """Fork-safe Dictionary v2 ``AttributeSet`` reference (``int`` subclass).

    Behaves identically to a plain integer ``attr_set_ref`` on the hot path, while
    retaining its originating writer epoch and shallow-copied attribute dictionary so
    bound metric recordings transparently re-intern into a child's fresh Dictionary v2
    after ``os.fork()`` + reopen.
    """

    _writer_epoch: int
    _attributes: dict[str, Any] | None

    def __new__(
        cls,
        ref: int,
        *,
        writer_epoch: int = 0,
        attributes: Mapping[str, Any] | None = None,
    ) -> BoundAttributeSet:
        obj = super().__new__(cls, int(ref))
        obj._writer_epoch = writer_epoch
        obj._attributes = (
            {k: list(v) if isinstance(v, list) else v for k, v in attributes.items()}
            if attributes is not None
            else None
        )
        return obj


def _before_fork() -> None:
    _CLIENT_REGISTRY_LOCK.acquire()


def _after_fork_in_parent() -> None:
    try:
        _CLIENT_REGISTRY_LOCK.release()
    except RuntimeError:
        pass


def _after_fork_in_child() -> None:
    global _FORK_EPOCH, _CLIENT_REGISTRY_LOCK
    _FORK_EPOCH += 1
    _CLIENT_REGISTRY_LOCK = threading.Lock()
    for client in list(_CLIENT_REGISTRY):
        try:
            client._on_after_fork_in_child()
        except Exception:
            pass


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_in_parent,
        after_in_child=_after_fork_in_child,
    )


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
            if not k:
                continue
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
    ``AttributeSet`` interning cache for O(1) steady-state metric recording and
    configurable ``os.fork()`` lifecycle handling:

    - ``fork_strategy="noop"`` (default, Threat Model ``P-04``): forked children
      become safe no-ops without touching the parent's rings unless explicitly
      reopened via :meth:`reopen_after_fork` (for example in a Gunicorn ``post_fork`` hook).
    - ``fork_strategy="reopen_per_pid"``: forked children transparently reopen an
      isolated per-PID ``.otlp`` file on first use (or eagerly in ``post_fork``),
      re-registering scopes, metrics, and bound attribute sets into the child's
      fresh Dictionary v2.
    """

    def __init__(
        self,
        path: str,
        service_name: str | None = None,
        *,
        preset: str = "standard",
        resource_attributes: Mapping[str, Any] | None = None,
        schema_url: str = "",
        metrics_batch_rows: int = 32,
        metrics_flush_interval_ms: float = 2.0,
        use_columnar_metrics: bool = True,
        max_dict_bytes: int | None = None,
        max_cached_attr_sets: int = 4096,
        fork_strategy: str | None = None,
        per_pid_path: bool | None = None,
        overflow: OverflowConfig | str | None = None,
    ) -> None:
        resolved_strategy = _parse_fork_strategy(fork_strategy)
        resolved_per_pid = (
            _parse_env_bool("OTLP_MMAP_PER_PID_PATH", False)
            if per_pid_path is None
            else bool(per_pid_path)
        )
        effective_path = (
            derive_worker_path(path)
            if (resolved_per_pid or "{pid}" in path or "{worker_id}" in path)
            else path
        )

        if isinstance(overflow, str):
            resolved_overflow: OverflowConfig | None = OverflowConfig.from_profile(
                overflow
            )
        else:
            resolved_overflow = overflow
        overflow_kwargs = (
            resolved_overflow._to_native_kwargs()
            if resolved_overflow is not None
            else {}
        )

        resolved_res_attrs = resolve_resource_attributes(
            service_name=service_name,
            resource_attributes=resource_attributes,
        )
        resolved_service_name = str(resolved_res_attrs["service.name"])
        self._writer = _native.MmapWriter(
            effective_path,
            service_name=resolved_service_name,
            preset=preset,
            resource_attributes=resolved_res_attrs,
            schema_url=schema_url,
            metrics_batch_rows=metrics_batch_rows,
            metrics_flush_interval_ms=metrics_flush_interval_ms,
            use_columnar_metrics=use_columnar_metrics,
            max_dict_bytes=max_dict_bytes,
            **overflow_kwargs,
        )
        self._base_path = path
        self._path = effective_path
        self._service_name = resolved_service_name
        self._preset = preset
        self._resource_attributes: dict[str, Any] = dict(resolved_res_attrs)
        self._schema_url = schema_url
        self._metrics_batch_rows = metrics_batch_rows
        self._metrics_flush_interval_ms = metrics_flush_interval_ms
        self._use_columnar_metrics = use_columnar_metrics
        self._max_dict_bytes = max_dict_bytes
        self._overflow = resolved_overflow
        self._fork_strategy = resolved_strategy
        self._per_pid_path = resolved_per_pid

        self._creator_fork_epoch = _FORK_EPOCH
        self._writer_epoch = 0
        self._max_cached_attr_sets = max(0, max_cached_attr_sets)
        self._attr_set_cache: dict[tuple[tuple[str, Any], ...], int] = {}
        self._current_epoch_attr_refs: set[int] = set()
        self._lock = threading.Lock()
        self._fork_listeners: weakref.WeakSet[Any] = weakref.WeakSet()
        self._shutdown = False
        self._sdk_dropped_count = 0
        self._write_err_log = RateLimitedLogger(logger)

        with _CLIENT_REGISTRY_LOCK:
            _CLIENT_REGISTRY.add(self)

    def _register_fork_listener(self, listener: Any) -> None:
        try:
            with self._lock:
                self._fork_listeners.add(listener)
        except TypeError:
            pass

    def _on_after_fork_in_child(self) -> None:
        """Resets inherited locks in the newly forked (single-threaded) child process."""
        self._lock = threading.Lock()
        self._write_err_log.reset_lock_after_fork()
        for obj in list(self._fork_listeners):
            cb = getattr(obj, "_on_after_fork_in_child", None)
            if cb is not None:
                try:
                    cb()
                except Exception:
                    pass

    @property
    def base_path(self) -> str:
        return self._base_path

    @property
    def fork_strategy(self) -> str:
        return self._fork_strategy

    @property
    def writer_epoch(self) -> int:
        return self._writer_epoch

    @property
    def is_unreopened_fork_child(self) -> bool:
        return _FORK_EPOCH != self._creator_fork_epoch

    @property
    def writer(self) -> _native.MmapWriter:
        if (
            self._fork_strategy == "reopen_per_pid"
            and not self._shutdown
            and _FORK_EPOCH != self._creator_fork_epoch
        ):
            self.ensure_active()
        return self._writer

    @property
    def path(self) -> str:
        return self._path

    @property
    def is_shutdown(self) -> bool:
        if self._shutdown:
            return True
        if _FORK_EPOCH != self._creator_fork_epoch:
            return self._fork_strategy != "reopen_per_pid"
        return False

    @property
    def resource_ref(self) -> int:
        return self.writer.resource_ref

    @property
    def sdk_dropped_count(self) -> int:
        return self._sdk_dropped_count

    def ensure_active(self) -> bool:
        """Fast-path check returning True if the client can write in this process.

        In ``fork_strategy="reopen_per_pid"`` mode, transparently reopens an isolated
        per-PID ``.otlp`` file on the first call after ``os.fork()``. Never throws into
        host application code (Threat Model ``P-01``).
        """
        if self._shutdown:
            return False
        if _FORK_EPOCH == self._creator_fork_epoch:
            return True
        if self._fork_strategy != "reopen_per_pid":
            return False
        try:
            self.reopen_after_fork()
            return not self._shutdown
        except Exception:
            logger.exception(
                "Failed to reopen OTLP-MMAP client after fork; disabling telemetry in child"
            )
            self._sdk_dropped_count += 1
            self._shutdown = True
            return False

    def reopen_after_fork(
        self,
        path: str | None = None,
        *,
        resource_attributes: Mapping[str, Any] | None = None,
        worker_id: int | str | None = None,
    ) -> str:
        """Opens a fresh, isolated ``.otlp`` file for the current forked worker process.

        Safe to call explicitly from a Gunicorn ``post_fork`` hook even when the client
        was initialized with the default ``fork_strategy="noop"``. Idempotent if already
        reopened in the current fork epoch (when ``path`` and ``resource_attributes``
        are omitted).

        Raises on I/O errors so startup hooks can log misconfiguration; lazy reopen via
        :meth:`ensure_active` catches errors and degrades cleanly to no-op.
        """
        with self._lock:
            if self._shutdown:
                raise RuntimeError("cannot reopen an already shut down OtlpMmapClient")
            if (
                _FORK_EPOCH == self._creator_fork_epoch
                and path is None
                and resource_attributes is None
                and worker_id is None
            ):
                return self._path

            pid = os.getpid()
            if path is None:
                new_path = derive_worker_path(
                    self._base_path, pid=pid, worker_id=worker_id
                )
            elif "{pid}" in path or "{worker_id}" in path:
                new_path = derive_worker_path(path, pid=pid, worker_id=worker_id)
            else:
                new_path = path

            merged_res = dict(self._resource_attributes)
            if resource_attributes is not None:
                for k, v in resource_attributes.items():
                    if k and v is not None:
                        merged_res[k] = v
            if resource_attributes is None or "process.pid" not in resource_attributes:
                merged_res["process.pid"] = pid

            overflow_kwargs = (
                self._overflow._to_native_kwargs()
                if self._overflow is not None
                else {}
            )
            new_writer = _native.MmapWriter(
                new_path,
                service_name=str(merged_res.get("service.name", self._service_name)),
                preset=self._preset,
                resource_attributes=merged_res,
                schema_url=self._schema_url,
                metrics_batch_rows=self._metrics_batch_rows,
                metrics_flush_interval_ms=self._metrics_flush_interval_ms,
                use_columnar_metrics=self._use_columnar_metrics,
                max_dict_bytes=self._max_dict_bytes,
                **overflow_kwargs,
            )

            # Replace writer reference (the old writer's Rust Drop skips parent SHM
            # mutation because `std::process::id() != creator_pid`).
            self._writer = new_writer
            self._path = new_path
            self._creator_fork_epoch = _FORK_EPOCH
            self._writer_epoch += 1
            new_epoch = self._writer_epoch
            self._attr_set_cache.clear()
            self._current_epoch_attr_refs.clear()
            listeners = list(self._fork_listeners)

        for obj in listeners:
            cb = getattr(obj, "_on_client_reopened", None)
            if cb is not None:
                try:
                    cb(new_epoch)
                except Exception:
                    logger.exception("Error in OTLP-MMAP client fork reopen listener")

        return new_path

    def record_sdk_drop(self, signal_kind: int = 0, dropped_bytes: int = 0) -> None:
        """Records an SDK-caught error drop without ever throwing into host application code."""
        self._sdk_dropped_count += 1
        if (
            self._shutdown
            or _FORK_EPOCH != self._creator_fork_epoch
            or signal_kind not in (1, 2, 3)
        ):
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
        if not self.ensure_active():
            return 0
        try:
            return self._writer.register_scope(
                name,
                version or "",
                schema_url=schema_url or "",
                attributes=attributes,
            )
        except Exception:
            self._write_err_log.exception(
                "Failed to register instrumentation scope %r", name
            )
            self.record_sdk_drop()
            return 0

    def intern_attribute_set(self, attributes: Mapping[str, Any]) -> int:
        """Explicitly interns a canonical AttributeSet into Dictionary v2.

        Returns a :class:`BoundAttributeSet` (an ``int`` subclass) on success, or ``0``
        if the client is shut down or the dictionary is full.
        """
        if not self.ensure_active():
            return 0
        try:
            epoch = self._writer_epoch
            key = _canonical_attr_key(attributes)
            if key is not None:
                cached = self._attr_set_cache.get(key)
                if cached is not None:
                    return BoundAttributeSet(
                        cached, writer_epoch=epoch, attributes=attributes
                    )
            ref = self._writer.intern_attribute_set(attributes)
            if ref > 0:
                with self._lock:
                    if epoch == self._writer_epoch:
                        if (
                            key is not None
                            and len(self._attr_set_cache) < self._max_cached_attr_sets
                        ):
                            self._attr_set_cache[key] = ref
                        if len(self._current_epoch_attr_refs) < max(
                            4096, self._max_cached_attr_sets * 2
                        ):
                            self._current_epoch_attr_refs.add(ref)
                return BoundAttributeSet(ref, writer_epoch=epoch, attributes=attributes)
            return ref
        except Exception:
            self._write_err_log.exception("Failed to intern metric attribute set")
            self.record_sdk_drop(1)
            return 0

    def resolve_bound_attr_set_ref(self, attr_set_ref: int | None) -> int | None:
        """Validates or transparently re-interns a pre-bound ``attr_set_ref`` across forks."""
        if not attr_set_ref or attr_set_ref <= 0:
            return None
        if isinstance(attr_set_ref, BoundAttributeSet):
            if attr_set_ref._writer_epoch == self._writer_epoch:
                return int(attr_set_ref)
            if attr_set_ref._attributes:
                reinterned = self.intern_attribute_set(attr_set_ref._attributes)
                return int(reinterned) if reinterned > 0 else None
            return None
        if self._writer_epoch == 0:
            return int(attr_set_ref)
        if attr_set_ref in self._current_epoch_attr_refs:
            return int(attr_set_ref)
        return None

    def resolve_metric_attributes(
        self, attributes: Mapping[str, Any] | None
    ) -> tuple[int | None, Mapping[str, Any] | None]:
        """Resolves attributes to ``(attr_set_ref, inline_attrs)``.

        Uses the bounded AttributeSet cache for low-cardinality scalar attribute
        sets so steady-state metrics skip TLV encoding completely. Falls back to
        inline attributes once cardinality exceeds ``max_cached_attr_sets``,
        when non-scalar values are present, or when Dictionary v2 is full.
        """
        if not attributes or not self.ensure_active():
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
                if not self.ensure_active():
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
                if len(self._current_epoch_attr_refs) < max(
                    4096, self._max_cached_attr_sets * 2
                ):
                    self._current_epoch_attr_refs.add(ref)
                return ref, None
        except Exception:
            # DictionaryFull or conversion failure: fall back to inline attrs cleanly (P-01).
            self._write_err_log.debug(
                "Falling back to inline metric attributes after AttributeSet interning error",
                exc_info=True,
            )
            return None, attributes

    def stats(self) -> dict[str, Any]:
        return self.writer.stats()

    def overflow_config(self) -> dict[str, Any]:
        return self.writer.overflow_config()

    def header(self) -> dict[str, Any]:
        return self.writer.header()

    def dict_end(self) -> int:
        return self.writer.dict_end()

    def dict_num_entries(self) -> int:
        return self.writer.dict_num_entries()

    def flush(self) -> None:
        if self._shutdown or _FORK_EPOCH != self._creator_fork_epoch:
            return
        try:
            self._writer.flush()
        except Exception:
            self._write_err_log.exception("Failed to flush OTLP-MMAP writer")

    def shutdown(self) -> None:
        # Fork safety (P-04): an unreopened forked child must NEVER acquire inherited
        # locks, lazily open a new file just to close it, or mutate parent shared memory.
        if _FORK_EPOCH != self._creator_fork_epoch:
            self._shutdown = True
            self._attr_set_cache.clear()
            self._current_epoch_attr_refs.clear()
            return
        with self._lock:
            if self._shutdown:
                return
            self._shutdown = True
            self._attr_set_cache.clear()
            self._current_epoch_attr_refs.clear()
        try:
            self._writer.shutdown()
        except Exception:
            logger.exception("Failed to shut down OTLP-MMAP writer")

    def __enter__(self) -> OtlpMmapClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.shutdown()
