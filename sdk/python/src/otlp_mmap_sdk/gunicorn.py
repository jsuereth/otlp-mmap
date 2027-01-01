"""Gunicorn and POSIX prefork multi-worker integration for OTLP-MMAP v2 Python SDK.

Provides zero-dependency Gunicorn server hooks (``post_fork``, ``worker_exit``,
``child_exit``, ``on_exit``) and safe stale-file cleanup so both ``--preload`` and
non-preload multi-worker Gunicorn deployments emit isolated per-worker ``.otlp``
files without corrupting shared-memory rings or leaking tmpfs space.

Drop-in ``gunicorn.conf.py`` usage::

    from otlp_mmap_sdk.gunicorn import child_exit, on_exit, post_fork, worker_exit

Or with custom path / preset / cleanup tuning::

    from otlp_mmap_sdk.gunicorn import bind_gunicorn_hooks

    bind_gunicorn_hooks(
        globals(),
        base_path="/otlp/export/my-api.otlp",
        preset="edge",
        orphan_min_age_secs=30.0,
    )
"""

from __future__ import annotations

import logging
import os
import re
import stat
import struct
import threading
import time
import weakref
from typing import Any, Callable, Mapping, MutableMapping

from otlp_mmap_sdk.client import derive_worker_path

_OTLP_MAGIC = b"OTLPMMP2"
_OTLP_VERSION = 2
_PRODUCER_STATE_CLOSED = 3
_HEADER_PROBE_BYTES = 128

logger = logging.getLogger(__name__)

_SDK_REGISTRY_LOCK = threading.Lock()
_SDK_REGISTRY: weakref.WeakSet[Any] = weakref.WeakSet()


def _before_fork() -> None:
    _SDK_REGISTRY_LOCK.acquire()


def _after_fork_in_parent() -> None:
    try:
        _SDK_REGISTRY_LOCK.release()
    except RuntimeError:
        pass


def _after_fork_in_child() -> None:
    global _SDK_REGISTRY_LOCK
    _SDK_REGISTRY_LOCK = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_in_parent,
        after_in_child=_after_fork_in_child,
    )


def register_sdk(sdk: Any) -> None:
    """Weakly registers an :class:`~otlp_mmap_sdk.OtlpMmapSdk` for Gunicorn lifecycle hooks."""
    with _SDK_REGISTRY_LOCK:
        _SDK_REGISTRY.add(sdk)


def _snapshot_registered_sdks() -> list[Any]:
    with _SDK_REGISTRY_LOCK:
        return list(_SDK_REGISTRY)


def _is_pid_alive(pid: int) -> bool:
    """Returns True if ``pid`` is alive, reserved (``<= 1``), or matches the current process."""
    if pid <= 1 or pid == os.getpid():
        return True
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # EPERM indicates the process exists under another UID.
        return True
    except OSError:
        return True


def _build_worker_file_regex(base_path: str) -> tuple[str, re.Pattern[str]]:
    """Returns ``(parent_dir, compiled_filename_regex)`` capturing the numeric PID group."""
    parent_dir, filename = os.path.split(base_path)
    parent_dir = parent_dir or "."
    if not filename:
        filename = "telemetry.otlp"

    if "{pid}" in filename:
        # Support `{pid}` and optional `{worker_id}` placeholders safely.
        escaped = re.escape(filename)
        pattern = escaped.replace(re.escape("{pid}"), r"(?P<pid>\d+)")
        pattern = pattern.replace(re.escape("{worker_id}"), r"[A-Za-z0-9_.-]+")
        return parent_dir, re.compile(f"^{pattern}$")

    if filename.endswith(".otlp"):
        stem = filename[:-5]
        ext = ".otlp"
    else:
        stem, ext = os.path.splitext(filename)
        if not ext:
            ext = ".otlp"
    stem = re.sub(r"\.pid-\d+$", "", stem)
    pattern = f"^{re.escape(stem)}\\.pid-(?P<pid>\\d+){re.escape(ext)}$"
    return parent_dir, re.compile(pattern)


def _probe_otlp_header_nofollow(path: str) -> tuple[int, int, int] | None:
    """Safely probes ``(producer_pid, producer_state, collector_heartbeat_ns)`` without
    following symlinks or blocking on FIFOs (Threat Model ``R-03`` / ``P-03``).
    """
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC

    fd = -1
    try:
        fd = os.open(path, flags)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size < _HEADER_PROBE_BYTES:
            return None
        hdr = os.read(fd, _HEADER_PROBE_BYTES)
        if len(hdr) < _HEADER_PROBE_BYTES:
            return None
        if hdr[0:8] != _OTLP_MAGIC:
            return None
        version = struct.unpack_from("<I", hdr, 8)[0]
        if version != _OTLP_VERSION:
            return None
        producer_pid = struct.unpack_from("<I", hdr, 56)[0]
        producer_state = struct.unpack_from("<I", hdr, 72)[0]
        collector_heartbeat_ns = struct.unpack_from("<Q", hdr, 80)[0]
        return producer_pid, producer_state, collector_heartbeat_ns
    except OSError:
        return None
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def _safe_unlink_doorbell_socket(mmap_path: str) -> None:
    """Removes companion ``<mmap_path>.sock`` ONLY if it is a Unix domain socket (``R-15``)."""
    sock_path = f"{mmap_path}.sock"
    try:
        st = os.lstat(sock_path)
        if stat.S_ISSOCK(st.st_mode):
            os.unlink(sock_path)
    except OSError:
        pass


def cleanup_stale_worker_files(
    base_path: str,
    *,
    min_age_secs: float = 30.0,
    closed_grace_secs: float = 5.0,
    now_secs: float | None = None,
) -> list[str]:
    """Safely unlinks dead worker ``.otlp`` files derived from ``base_path``.

    A candidate file is removed ONLY when ALL of the following hold:
      1. Its filename matches the per-PID pattern derived from ``base_path``.
      2. ``lstat`` / ``fstat`` confirm it is a regular file (never follows symlinks or FIFOs).
      3. Its OTLP-MMAP v2 header has ``MAGIC == b"OTLPMMP2"``, ``version == 2``, and
         ``header.producer_pid`` matches the PID in the filename.
      4. ``producer_pid`` is confirmed dead (``ESRCH`` from ``os.kill(pid, 0)``).
      5. Either ``file_age >= min_age_secs`` (reclaims ``SIGKILL`` / unattached orphans so
         tmpfs never exhausts) OR ``producer_state == CLOSED`` AND
         ``collector_heartbeat_ns > 0`` AND ``file_age >= closed_grace_secs`` (fast reclaim
         after graceful ``--max-requests`` worker recycling once the collector has attached).

    Never raises into host application code. Returns the sorted list of removed paths.
    """
    removed: list[str] = []
    if not base_path:
        return removed
    try:
        parent_dir, name_re = _build_worker_file_regex(base_path)
        if not os.path.isdir(parent_dir):
            return removed
        now = time.time() if now_secs is None else now_secs
        min_age = max(0.0, float(min_age_secs))
        closed_grace = max(0.0, float(closed_grace_secs))

        entries = sorted(os.listdir(parent_dir))
        for name in entries:
            m = name_re.match(name)
            if m is None:
                continue
            try:
                pid = int(m.group("pid"))
            except ValueError:
                continue
            if _is_pid_alive(pid):
                continue

            full_path = os.path.join(parent_dir, name)
            try:
                st = os.lstat(full_path)
            except OSError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue

            probe = _probe_otlp_header_nofollow(full_path)
            if probe is None:
                continue
            hdr_pid, producer_state, collector_hb = probe
            if hdr_pid != pid:
                continue

            age_secs = max(0.0, now - st.st_mtime)
            is_closed_and_seen = (
                producer_state == _PRODUCER_STATE_CLOSED
                and collector_hb > 0
                and age_secs >= closed_grace
            )
            if age_secs >= min_age or is_closed_and_seen:
                try:
                    os.unlink(full_path)
                    _safe_unlink_doorbell_socket(full_path)
                    removed.append(full_path)
                except OSError:
                    pass
    except Exception:
        logger.warning(
            "Failed to clean up stale worker files for %r", base_path, exc_info=True
        )
    return removed


def reopen_registered_sdks(
    *,
    base_path: str | None = None,
    pid: int | None = None,
    worker_id: int | str | None = None,
    resource_attributes: Mapping[str, Any] | None = None,
) -> list[str]:
    """Reopens every registered pre-fork :class:`~otlp_mmap_sdk.OtlpMmapSdk` in this worker.

    Returns the list of newly opened per-worker ``.otlp`` file paths.
    """
    effective_pid = os.getpid() if pid is None else int(pid)
    reopened: list[str] = []
    for sdk in _snapshot_registered_sdks():
        client = getattr(sdk, "client", None)
        if client is None or getattr(client, "_shutdown", True):
            continue
        if not client.is_unreopened_fork_child:
            continue
        target_path = (
            derive_worker_path(base_path, pid=effective_pid, worker_id=worker_id)
            if base_path is not None
            else None
        )
        new_path = sdk.reopen_after_fork(
            path=target_path,
            resource_attributes=resource_attributes,
            worker_id=worker_id,
        )
        reopened.append(new_path)
    return reopened


def shutdown_registered_sdks() -> None:
    """Flushes and shuts down every registered SDK owned by the current process."""
    for sdk in _snapshot_registered_sdks():
        client = getattr(sdk, "client", None)
        if client is None or client.is_unreopened_fork_child:
            continue
        try:
            sdk.force_flush()
        except Exception:
            logger.exception("Failed to force-flush registered SDK during worker exit")
        try:
            sdk.shutdown()
        except Exception:
            logger.exception("Failed to shut down registered SDK during worker exit")


def _collect_cleanup_base_paths(explicit_base_path: str | None) -> list[str]:
    paths: list[str] = []
    if explicit_base_path:
        paths.append(explicit_base_path)
    env_base = os.environ.get("OTLP_MMAP_BASE_FILE") or os.environ.get("OTLP_MMAP_FILE")
    if env_base and env_base not in paths:
        paths.append(env_base)
    for sdk in _snapshot_registered_sdks():
        client = getattr(sdk, "client", None)
        bp = getattr(client, "base_path", None)
        if bp and bp not in paths:
            paths.append(bp)
    return paths


def configure_gunicorn_hooks(
    *,
    base_path: str | None = None,
    preset: str | None = None,
    orphan_min_age_secs: float = 30.0,
    closed_grace_secs: float = 5.0,
    cleanup_on_child_exit: bool = True,
) -> dict[str, Callable[..., None]]:
    """Builds a configured set of Gunicorn server hook callables.

    Supports both ``--preload`` (reopens pre-initialized :class:`OtlpMmapSdk` instances
    on isolated per-PID files inside ``post_fork``) and non-preload mode (sets per-PID
    ``OTLP_MMAP_FILE`` inside ``post_fork`` before the worker imports the WSGI/ASGI app).
    """

    def _post_fork(_server: Any, worker: Any) -> None:
        worker_pid = getattr(worker, "pid", None) or os.getpid()
        worker_age = getattr(worker, "age", None)
        extra_res: dict[str, Any] = {"process.pid": int(worker_pid)}
        if worker_age is not None:
            extra_res["gunicorn.worker.age"] = int(worker_age)

        # 1. Preload mode: reopen any SDK already created in master before fork.
        reopen_registered_sdks(
            base_path=base_path,
            pid=int(worker_pid),
            resource_attributes=extra_res,
        )

        # 2. Non-preload mode: derive per-worker OTLP_MMAP_FILE before app import.
        resolved_base = (
            base_path
            or os.environ.get("OTLP_MMAP_BASE_FILE")
            or os.environ.get("OTLP_MMAP_FILE")
        )
        if resolved_base:
            os.environ["OTLP_MMAP_BASE_FILE"] = resolved_base
            os.environ["OTLP_MMAP_FILE"] = derive_worker_path(
                resolved_base, pid=int(worker_pid)
            )
        if preset is not None:
            os.environ.setdefault("OTLP_MMAP_PRESET", preset)

    def _worker_exit(_server: Any, _worker: Any) -> None:
        shutdown_registered_sdks()

    def _child_exit(_server: Any, _worker: Any) -> None:
        if not cleanup_on_child_exit:
            return
        for bp in _collect_cleanup_base_paths(base_path):
            cleanup_stale_worker_files(
                bp,
                min_age_secs=orphan_min_age_secs,
                closed_grace_secs=closed_grace_secs,
            )

    def _on_exit(_server: Any) -> None:
        shutdown_registered_sdks()
        if cleanup_on_child_exit:
            for bp in _collect_cleanup_base_paths(base_path):
                cleanup_stale_worker_files(
                    bp,
                    min_age_secs=orphan_min_age_secs,
                    closed_grace_secs=closed_grace_secs,
                )

    return {
        "post_fork": _post_fork,
        "worker_exit": _worker_exit,
        "child_exit": _child_exit,
        "on_exit": _on_exit,
    }


def bind_gunicorn_hooks(
    namespace: MutableMapping[str, Any],
    *,
    base_path: str | None = None,
    preset: str | None = None,
    orphan_min_age_secs: float = 30.0,
    closed_grace_secs: float = 5.0,
    cleanup_on_child_exit: bool = True,
) -> dict[str, Callable[..., None]]:
    """Binds Gunicorn hooks into a ``gunicorn.conf.py`` module namespace (``globals()``)."""
    hooks = configure_gunicorn_hooks(
        base_path=base_path,
        preset=preset,
        orphan_min_age_secs=orphan_min_age_secs,
        closed_grace_secs=closed_grace_secs,
        cleanup_on_child_exit=cleanup_on_child_exit,
    )
    namespace.update(hooks)
    return hooks


_DEFAULT_HOOKS = configure_gunicorn_hooks()
post_fork = _DEFAULT_HOOKS["post_fork"]
worker_exit = _DEFAULT_HOOKS["worker_exit"]
child_exit = _DEFAULT_HOOKS["child_exit"]
on_exit = _DEFAULT_HOOKS["on_exit"]

__all__ = [
    "bind_gunicorn_hooks",
    "child_exit",
    "cleanup_stale_worker_files",
    "configure_gunicorn_hooks",
    "derive_worker_path",
    "on_exit",
    "post_fork",
    "register_sdk",
    "reopen_registered_sdks",
    "shutdown_registered_sdks",
    "worker_exit",
]
