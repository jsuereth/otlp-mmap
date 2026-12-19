"""Tests for Gunicorn / POSIX prefork multi-worker support and P-04 fork invariants."""

from __future__ import annotations

import os
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import otlp_mmap_pybindings as native
import pytest

from otlp_mmap_sdk import OtlpMmapClient, OtlpMmapSdk, derive_worker_path
from otlp_mmap_sdk import gunicorn as mmap_gunicorn


# ============================================================================
# 1. Path Derivation & Config Validation
# ============================================================================


def test_derive_worker_path_variants() -> None:
    assert derive_worker_path("/otlp/export/app.otlp", pid=1234) == (
        "/otlp/export/app.pid-1234.otlp"
    )
    # Re-deriving an already PID-suffixed path replaces the old PID rather than chaining.
    assert derive_worker_path("/otlp/export/app.pid-1234.otlp", pid=5678) == (
        "/otlp/export/app.pid-5678.otlp"
    )
    # Template placeholders
    assert derive_worker_path("/otlp/export/app-{pid}.otlp", pid=42) == (
        "/otlp/export/app-42.otlp"
    )
    assert derive_worker_path(
        "/otlp/export/w{worker_id}-{pid}.otlp", pid=99, worker_id=3
    ) == "/otlp/export/w3-99.otlp"
    # Relative path and missing extension
    assert derive_worker_path("worker.otlp", pid=7) == "worker.pid-7.otlp"
    assert derive_worker_path("/tmp/telemetry", pid=8) == "/tmp/telemetry.pid-8.otlp"


def test_fork_strategy_validation_and_env_defaults(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ValueError, match="fork_strategy"):
        OtlpMmapClient(
            str(tmp_path / "bad.otlp"),
            preset="edge",
            fork_strategy="shared_unsafe",
        )

    monkeypatch.setenv("OTLP_MMAP_FORK_STRATEGY", "reopen_per_pid")
    monkeypatch.setenv("OTLP_MMAP_PER_PID_PATH", "true")
    base = str(tmp_path / "env_app.otlp")
    sdk = OtlpMmapSdk(base, service_name="env-svc", preset="edge")
    try:
        assert sdk.client.fork_strategy == "reopen_per_pid"
        assert sdk.client.base_path == base
        assert sdk.client.path == derive_worker_path(base, pid=os.getpid())
        assert Path(sdk.client.path).is_file()
    finally:
        sdk.shutdown()


def test_template_path_substitutes_pid_automatically(tmp_path: Path) -> None:
    tmpl = str(tmp_path / "svc-{pid}.otlp")
    sdk = OtlpMmapSdk(tmpl, service_name="tmpl-svc", preset="edge")
    try:
        expected = str(tmp_path / f"svc-{os.getpid()}.otlp")
        assert sdk.client.path == expected
        assert sdk.client.base_path == tmpl
        assert Path(expected).is_file()
    finally:
        sdk.shutdown()


# ============================================================================
# 2. P-04 Default No-Op Safety + Parent SPSC Shard Preservation on Child GC/Exit
# ============================================================================


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_p04_default_noop_child_gc_drop_preserves_parent_spsc_and_rings(
    tmp_path: Path,
) -> None:
    """Verifies that even when a forked child drops the inherited SDK via normal
    sys.exit(0) / GC (not os._exit), it neither closes the parent file nor clears
    the parent's SPSC claimed_spsc_mask in shared memory.
    """
    mmap_file = str(tmp_path / "p04_gc_fork.otlp")
    script = f"""
import gc
import os
import sys
import otlp_mmap_pybindings as native
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber

# Standard preset has S=4 SPSC shards per lane + columnar metrics SPSC lease.
sdk = OtlpMmapSdk({mmap_file!r}, service_name="parent-spsc", preset="standard")
tracer = sdk.tracer_provider.get_tracer("spsc.t", "1.0")
meter = sdk.meter_provider.get_meter("spsc.m", "1.0")
logger = sdk.logger_provider.get_logger("spsc.l", "1.0")
counter = meter.create_counter("spsc.c")

with tracer.start_as_current_span("parent-before"):
    counter.add(1, {{"phase": "before"}})
    logger.emit(severity_number=SeverityNumber.INFO, body="parent-before")

pid = os.fork()
if pid == 0:
    # Default fork_strategy is "noop": child must be shut down and never touch parent!
    assert sdk.client.fork_strategy == "noop"
    assert sdk.client.is_shutdown is True
    counter.add(999, {{"phase": "child-ignored"}})
    logger.emit(severity_number=SeverityNumber.ERROR, body="child-ignored")
    with tracer.start_as_current_span("child-ignored"):
        pass
    # Explicitly drop and GC the SDK before normal exit to exercise Rust Drop!
    del tracer, meter, logger, counter, sdk
    gc.collect()
    sys.exit(0)

_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0

# Parent file MUST still be ACTIVE, and parent's SPSC shard 0 claim bit MUST still be set!
assert sdk.client.is_shutdown is False
assert sdk.client.stats()["producer_state"] == native.PRODUCER_STATE_ACTIVE
for lane_idx in (0, 1, 2):
    desc = sdk.client.writer.raw_lane_descriptor_bytes(lane_idx)
    claimed_mask = int.from_bytes(desc[48:56], "little")
    assert claimed_mask & 1 == 1, f"lane {{lane_idx}} lost shard 0 claim bit: {{claimed_mask:#x}}"

with tracer.start_as_current_span("parent-after"):
    counter.add(2, {{"phase": "after"}})
    logger.emit(severity_number=SeverityNumber.INFO, body="parent-after")
sdk.shutdown()
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    # Only the parent file should exist (no child files created under noop).
    otlp_files = sorted(p.name for p in tmp_path.glob("*.otlp"))
    assert otlp_files == ["p04_gc_fork.otlp"]

    reader = native.TestReader(mmap_file)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert reader.stats()["dropped_frames"] == 0
    drained = reader.drain_all()
    assert [l["body"] for l in drained["logs"]] == ["parent-before", "parent-after"]
    assert [m["value"] for m in drained["metrics"]] == [1, 2]
    start_names = [s["name"] for s in drained["spans"] if s["event_kind"] == 1]
    assert start_names == ["parent-before", "parent-after"]


# ============================================================================
# 3. Transparent Multi-Worker Reopen (`fork_strategy="reopen_per_pid"`)
# ============================================================================


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_reopen_per_pid_multi_worker_all_signals_and_unique_trace_ids(
    tmp_path: Path,
) -> None:
    """Simulates Gunicorn `--preload` with 4 forked workers using pre-fork captured
    tracer, meter, instruments, bound AttributeSet, async observable gauge, and logger.

    Verifies:
      - Parent file stays ACTIVE while workers run and exit, then closes cleanly.
      - Each of 4 workers emits traces, sync/bound/async metrics, and logs into its own
        isolated `.pid-<pid>.otlp` file readable by `TestReader` with 0 drops.
      - Each worker file records `producer_pid == worker_pid` and `process.pid == worker_pid`.
      - Post-fork Rust PRNG re-seeding guarantees zero trace_id / span_id collisions across workers.
    """
    base_file = str(tmp_path / "preload_app.otlp")
    script = f"""
import json
import os
import sys
import time
import otlp_mmap_pybindings as native
from opentelemetry.metrics import Observation
from opentelemetry.trace import SpanKind, Status, StatusCode
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber

sdk = OtlpMmapSdk(
    {base_file!r},
    service_name="gunicorn-preload-svc",
    preset="edge",
    resource_attributes={{"deployment.environment": "test"}},
    async_collect_interval_secs=0.02,
    fork_strategy="reopen_per_pid",
)
tracer = sdk.tracer_provider.get_tracer("web.app", "1.0.0")
meter = sdk.meter_provider.get_meter("web.app", "1.0.0")
logger = sdk.logger_provider.get_logger("web.app", "1.0.0")

req_counter = meter.create_counter("http.requests", unit="{{req}}")
lat_hist = meter.create_histogram("http.latency_ms", unit="ms")
bound_attrs = req_counter.bind({{"http.route": "/items"}})
meter.create_observable_gauge(
    "worker.pid_gauge",
    callbacks=[lambda _opts: [Observation(os.getpid(), {{"role": "process"}})]],
)

# Parent emits before fork (also warms up TL_STANDALONE_RNG before fork!).
with tracer.start_as_current_span("parent-boot", kind=SpanKind.INTERNAL) as sp:
    sp.set_status(Status(StatusCode.OK))
req_counter.add_bound(1, bound_attrs)
lat_hist.record_bound(2.5, bound_attrs)
logger.emit(severity_number=SeverityNumber.INFO, body="parent-before-fork")

# Start a span in parent that stays open across fork; children must NOT emit EndSpan for it.
inflight_parent_span = tracer.start_span("parent-inflight-across-fork")

child_pids = []
for idx in range(4):
    pid = os.fork()
    if pid == 0:
        my_pid = os.getpid()
        # Pre-fork inflight span must safely no-op in child without creating child file yet
        assert inflight_parent_span.is_recording() is False
        inflight_parent_span.set_attribute("child.must.not.write", True)
        inflight_parent_span.end()
        assert sdk.client.is_unreopened_fork_child is True

        # Now handle requests using pre-fork captured tracer/instruments/bound_attrs/logger!
        for req_i in range(5):
            with tracer.start_as_current_span(
                f"worker-{{idx}}-req-{{req_i}}",
                kind=SpanKind.SERVER,
                attributes={{"worker.idx": idx, "worker.pid": my_pid}},
            ) as sp:
                sp.add_event("handled")
                sp.set_status(Status(StatusCode.OK))
                logger.emit(
                    event_name="request.done",
                    severity_number=SeverityNumber.INFO,
                    body=f"worker-{{idx}}-pid-{{my_pid}}-req-{{req_i}}",
                    attributes={{"worker.idx": idx}},
                )
            req_counter.add_bound(1, bound_attrs)
            req_counter.add(1, {{"http.route": "/health", "worker.idx": idx}})
            lat_hist.record_bound(10.0 + idx, bound_attrs)

        # Wait briefly so restarted periodic async collector runs in child too!
        time.sleep(0.06)
        assert sdk.client.path.endswith(f".pid-{{my_pid}}.otlp")
        sdk.force_flush()
        sdk.shutdown()
        sys.exit(0)
    child_pids.append(pid)

for pid in child_pids:
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f"child {{pid}} failed: {{status}}"

# Parent MUST still be active and end its inflight span cleanly!
assert sdk.client.stats()["producer_state"] == native.PRODUCER_STATE_ACTIVE
inflight_parent_span.set_status(Status(StatusCode.OK))
inflight_parent_span.end()
logger.emit(severity_number=SeverityNumber.INFO, body="parent-after-fork")
sdk.shutdown()

print(json.dumps({{"parent_pid": os.getpid(), "child_pids": child_pids}}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    import json

    meta = json.loads(proc.stdout.strip().splitlines()[-1])
    parent_pid = meta["parent_pid"]
    child_pids = meta["child_pids"]
    assert len(child_pids) == 4

    # 1. Verify parent file integrity
    parent_reader = native.TestReader(base_file)
    assert parent_reader.header()["producer_pid"] == parent_pid
    assert parent_reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert parent_reader.stats()["dropped_frames"] == 0
    parent_drained = parent_reader.drain_all()
    assert [l["body"] for l in parent_drained["logs"]] == [
        "parent-before-fork",
        "parent-after-fork",
    ]
    parent_starts = [s["name"] for s in parent_drained["spans"] if s["event_kind"] == 1]
    assert parent_starts == ["parent-boot", "parent-inflight-across-fork"]
    parent_ends = [s for s in parent_drained["spans"] if s["event_kind"] == 2]
    assert len(parent_ends) == 2

    # 2. Verify all 4 worker files independently + zero trace/span ID collisions across workers!
    all_trace_ids: set[int] = set()
    all_span_ids: set[int] = set()
    for idx, cpid in enumerate(child_pids):
        worker_file = derive_worker_path(base_file, pid=cpid)
        assert Path(worker_file).is_file(), f"missing worker file {worker_file}"
        r = native.TestReader(worker_file)
        assert r.header()["producer_pid"] == cpid
        assert r.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
        assert r.stats()["dropped_frames"] == 0

        d = r.drain_all(max_frames_per_lane=10000)
        # Verify logs
        assert len(d["logs"]) == 5
        assert all(f"pid-{cpid}" in l["body"] for l in d["logs"])

        # Verify spans (5 requests; NO orphan EndSpan from parent-inflight-across-fork!)
        starts = [s for s in d["spans"] if s["event_kind"] == 1]
        ends = [s for s in d["spans"] if s["event_kind"] == 2]
        assert len(starts) == 5
        assert len(ends) == 5
        for s in starts:
            assert s["attributes"]["worker.pid"] == cpid
            assert s["trace_id"] not in all_trace_ids, "PRNG trace_id collision across workers!"
            assert s["span_id"] not in all_span_ids, "PRNG span_id collision across workers!"
            all_trace_ids.add(s["trace_id"])
            all_span_ids.add(s["span_id"])

        # Verify Resource attributes include `process.pid == cpid` and inherited attrs!
        scope = r.dict_get_scope(starts[0]["scope_ref"])
        res = r.dict_get_resource(scope["resource_ref"])
        assert res["attributes"]["service.name"] == "gunicorn-preload-svc"
        assert res["attributes"]["deployment.environment"] == "test"
        assert res["attributes"]["process.pid"] == cpid

        # Verify sync, bound (pre-fork re-interned!), and async metrics all landed cleanly!
        by_name: dict[str, list[dict]] = {}
        for m in d["metrics"]:
            by_name.setdefault(m["metric_name"], []).append(m)

        assert len(by_name["http.requests"]) == 10
        bound_rows = [
            m for m in by_name["http.requests"] if m["attributes"] == {"http.route": "/items"}
        ]
        assert len(bound_rows) == 5
        assert all(m["attr_set_ref"] is not None for m in bound_rows)
        assert len(by_name["http.latency_ms"]) == 5
        assert all(m["attributes"] == {"http.route": "/items"} for m in by_name["http.latency_ms"])
        assert len(by_name["worker.pid_gauge"]) >= 1
        assert all(m["value"] == cpid for m in by_name["worker.pid_gauge"])

    assert len(all_trace_ids) == 20
    assert len(all_span_ids) == 20


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_reopen_per_pid_edge_cases_shutdown_before_fork_and_unreopened_child(
    tmp_path: Path,
) -> None:
    """Verifies:
    1. A client shut down BEFORE fork stays shut down in the child (never reopens).
    2. An unreopened child calling shutdown() neither creates a file nor closes parent.
    3. Double-fork (parent -> worker -> grandchild) produces 3 isolated files without chaining `.pid-`.
    """
    base_shut = str(tmp_path / "already_shut.otlp")
    base_lazy = str(tmp_path / "lazy_child.otlp")
    script = f"""
import json
import os
import sys
import otlp_mmap_pybindings as native
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber

# Case 1: Shut down before fork -> child must NOT reopen.
sdk_shut = OtlpMmapSdk({base_shut!r}, service_name="shut", preset="edge", fork_strategy="reopen_per_pid")
l_shut = sdk_shut.logger_provider.get_logger("s", "1.0")
sdk_shut.shutdown()

# Case 2: Active before fork -> child 1 shuts down without emitting (must NOT create file);
#         child 2 emits & forks grandchild (double-fork).
sdk_lazy = OtlpMmapSdk({base_lazy!r}, service_name="lazy", preset="edge", fork_strategy="reopen_per_pid")
l_lazy = sdk_lazy.logger_provider.get_logger("l", "1.0")
l_lazy.emit(severity_number=SeverityNumber.INFO, body="parent-msg")

pid1 = os.fork()
if pid1 == 0:
    assert sdk_shut.client.is_shutdown is True
    l_shut.emit(severity_number=SeverityNumber.INFO, body="never")
    # Shut down sdk_lazy without writing anything -> must NOT create child file!
    sdk_lazy.shutdown()
    assert sdk_lazy.client.is_shutdown is True
    sys.exit(0)
_, st1 = os.waitpid(pid1, 0)
assert os.WIFEXITED(st1) and os.WEXITSTATUS(st1) == 0

# Parent must still be ACTIVE!
assert sdk_lazy.client.stats()["producer_state"] == native.PRODUCER_STATE_ACTIVE

r_fd, w_fd = os.pipe()
pid2 = os.fork()
if pid2 == 0:
    os.close(r_fd)
    l_lazy.emit(severity_number=SeverityNumber.INFO, body="child2-msg")
    gc_pid = os.fork()
    if gc_pid == 0:
        l_lazy.emit(severity_number=SeverityNumber.INFO, body="grandchild-msg")
        sdk_lazy.shutdown()
        sys.exit(0)
    _, gc_st = os.waitpid(gc_pid, 0)
    assert os.WIFEXITED(gc_st) and os.WEXITSTATUS(gc_st) == 0
    sdk_lazy.shutdown()
    os.write(w_fd, str(gc_pid).encode())
    os.close(w_fd)
    sys.exit(0)
os.close(w_fd)
gc_pid = int(os.read(r_fd, 64).decode())
os.close(r_fd)
_, st2 = os.waitpid(pid2, 0)
assert os.WIFEXITED(st2) and os.WEXITSTATUS(st2) == 0

sdk_lazy.shutdown()
print(json.dumps({{"pid1": pid1, "pid2": pid2, "gc_pid": gc_pid}}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    import json

    pids = json.loads(proc.stdout.strip().splitlines()[-1])
    # No child file created for already-shut SDK or unreopened child1
    assert not Path(derive_worker_path(base_shut, pid=pids["pid1"])).exists()
    assert not Path(derive_worker_path(base_lazy, pid=pids["pid1"])).exists()

    # Double-fork created clean `.pid-<pid2>.otlp` and `.pid-<gc_pid>.otlp` (no chained `.pid-.pid-`)
    c2_file = derive_worker_path(base_lazy, pid=pids["pid2"])
    gc_file = derive_worker_path(base_lazy, pid=pids["gc_pid"])
    assert Path(c2_file).is_file()
    assert Path(gc_file).is_file()
    assert [l["body"] for l in native.TestReader(base_lazy).drain_all()["logs"]] == [
        "parent-msg"
    ]
    assert [l["body"] for l in native.TestReader(c2_file).drain_all()["logs"]] == [
        "child2-msg"
    ]
    assert [l["body"] for l in native.TestReader(gc_file).drain_all()["logs"]] == [
        "grandchild-msg"
    ]


# ============================================================================
# 4. Explicit Gunicorn Hooks (`--preload` & Non-Preload) + Stale File Cleanup
# ============================================================================


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_gunicorn_hooks_preload_and_non_preload_flows(tmp_path: Path) -> None:
    """Tests `otlp_mmap_sdk.gunicorn` hooks with default `fork_strategy="noop"`
    for both `--preload` (reopen in `post_fork`, flush/close in `worker_exit`) and
    non-preload (per-PID `OTLP_MMAP_FILE` injected in `post_fork` before app init).
    """
    preload_base = str(tmp_path / "guni_preload.otlp")
    nonpreload_base = str(tmp_path / "guni_nonpreload.otlp")
    script = f"""
import json
import os
import sys
from types import SimpleNamespace
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber
from otlp_mmap_sdk.gunicorn import configure_gunicorn_hooks

# --- Flow A: --preload with DEFAULT fork_strategy="noop" + explicit Gunicorn hooks ---
hooks_a = configure_gunicorn_hooks(base_path={preload_base!r}, cleanup_on_child_exit=False)
sdk = OtlpMmapSdk({preload_base!r}, service_name="guni-preload", preset="edge")
logger = sdk.logger_provider.get_logger("guni.a", "1.0")
logger.emit(severity_number=SeverityNumber.INFO, body="master-preload")

pid_a = os.fork()
if pid_a == 0:
    worker = SimpleNamespace(pid=os.getpid(), age=1)
    # Before post_fork, default fork_strategy="noop" keeps child safely inactive!
    assert sdk.client.is_shutdown is True
    hooks_a["post_fork"](None, worker)
    # After post_fork, SDK is active on isolated worker file with gunicorn.worker.age!
    assert sdk.client.is_shutdown is False
    logger.emit(severity_number=SeverityNumber.INFO, body="worker-preload-ok")
    hooks_a["worker_exit"](None, worker)
    assert sdk.client.is_shutdown is True
    sys.exit(0)
_, st_a = os.waitpid(pid_a, 0)
assert os.WIFEXITED(st_a) and os.WEXITSTATUS(st_a) == 0
hooks_a["on_exit"](None)

# --- Flow B: Non-preload (app imported AFTER post_fork) ---
os.environ["OTLP_MMAP_FILE"] = {nonpreload_base!r}
os.environ.pop("OTLP_MMAP_BASE_FILE", None)
hooks_b = configure_gunicorn_hooks(preset="edge", cleanup_on_child_exit=False)

pid_b = os.fork()
if pid_b == 0:
    worker = SimpleNamespace(pid=os.getpid(), age=2)
    hooks_b["post_fork"](None, worker)
    # App initializes after post_fork using standard OTLP_MMAP_FILE env var!
    app_sdk = OtlpMmapSdk(
        os.environ["OTLP_MMAP_FILE"],
        service_name="guni-nonpreload",
        preset=os.environ.get("OTLP_MMAP_PRESET", "standard"),
    )
    app_logger = app_sdk.logger_provider.get_logger("guni.b", "1.0")
    app_logger.emit(severity_number=SeverityNumber.INFO, body="worker-nonpreload-ok")
    hooks_b["worker_exit"](None, worker)
    sys.exit(0)
_, st_b = os.waitpid(pid_b, 0)
assert os.WIFEXITED(st_b) and os.WEXITSTATUS(st_b) == 0

print(json.dumps({{"pid_a": pid_a, "pid_b": pid_b}}))
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    import json

    pids = json.loads(proc.stdout.strip().splitlines()[-1])

    # Flow A: master + worker both clean & CLOSED
    ra_master = native.TestReader(preload_base)
    assert ra_master.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert [l["body"] for l in ra_master.drain_all()["logs"]] == ["master-preload"]

    worker_a_path = derive_worker_path(preload_base, pid=pids["pid_a"])
    ra_worker = native.TestReader(worker_a_path)
    assert ra_worker.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    da_worker = ra_worker.drain_all()
    assert [l["body"] for l in da_worker["logs"]] == ["worker-preload-ok"]
    scope_a = ra_worker.dict_get_scope(da_worker["logs"][0]["scope_ref"])
    res_a = ra_worker.dict_get_resource(scope_a["resource_ref"])
    assert res_a["attributes"]["process.pid"] == pids["pid_a"]
    assert res_a["attributes"]["gunicorn.worker.age"] == 1

    # Flow B: non-preload worker file created with per-PID path & CLOSED
    worker_b_path = derive_worker_path(nonpreload_base, pid=pids["pid_b"])
    rb_worker = native.TestReader(worker_b_path)
    assert rb_worker.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert [l["body"] for l in rb_worker.drain_all()["logs"]] == ["worker-nonpreload-ok"]


def test_cleanup_stale_worker_files_safety_and_gc_rules(tmp_path: Path) -> None:
    """Verifies stale worker cleanup respects live PIDs, grace windows, header magic/PID
    checks, symlink/FIFO rejection (R-03/P-03), and socket-only `.sock` cleanup (R-15).
    """
    base_path = str(tmp_path / "svc.otlp")

    # Find an unused dead PID by spawning a short-lived child and waiting for it.
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_pid_old = dead_proc.pid
    dead_proc.wait()

    dead_proc2 = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_pid_recent = dead_proc2.pid
    dead_proc2.wait()

    dead_proc3 = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_pid_closed_seen = dead_proc3.pid
    dead_proc3.wait()

    # 1. Live PID file (our own PID) -> MUST NEVER be deleted even if old!
    live_path = Path(derive_worker_path(base_path, pid=os.getpid()))
    w_live = native.MmapWriter.create_conformance(
        str(live_path), 1_700_000_000_000_000_000, 1, os.getpid()
    )
    w_live.shutdown()

    # 2. Old dead PID file (simulates SIGKILL orphan past min_age_secs) + companion UDS socket
    old_dead_path = Path(derive_worker_path(base_path, pid=dead_pid_old))
    w_old = native.MmapWriter.create_conformance(
        str(old_dead_path), 1_700_000_000_000_000_000, 2, dead_pid_old
    )
    w_old.shutdown()
    old_sock_path = Path(f"{old_dead_path}.sock")
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    sock.bind(str(old_sock_path))
    sock.close()

    # 3. Recent dead PID file (within grace window, never attached by collector) -> MUST BE KEPT!
    recent_dead_path = Path(derive_worker_path(base_path, pid=dead_pid_recent))
    w_rec = native.MmapWriter.create_conformance(
        str(recent_dead_path), 1_700_000_000_000_000_000, 3, dead_pid_recent
    )
    w_rec.shutdown()

    # 4. Dead CLOSED file already attached by collector (TestReader sets collector_heartbeat_ns > 0)
    #    past closed_grace_secs (5s) but below min_age_secs (30s) -> SHOULD be reclaimed!
    seen_dead_path = Path(derive_worker_path(base_path, pid=dead_pid_closed_seen))
    w_seen = native.MmapWriter.create_conformance(
        str(seen_dead_path), 1_700_000_000_000_000_000, 4, dead_pid_closed_seen
    )
    w_seen.shutdown()
    _ = native.TestReader(str(seen_dead_path))  # stamps collector_heartbeat_ns > 0

    # 5. Adversarial symlink & bogus non-OTLP file matching pattern -> MUST NOT be unlinked!
    target_secret = tmp_path / "do_not_delete.txt"
    target_secret.write_text("important", encoding="utf-8")
    symlink_path = Path(derive_worker_path(base_path, pid=dead_pid_old + 500000))
    os.symlink(target_secret, symlink_path)

    bogus_path = Path(derive_worker_path(base_path, pid=dead_pid_old + 500001))
    bogus_path.write_bytes(b"NOT_OTLP_HEADER" + bytes(256))

    # Set deterministic mtimes
    now = time.time()
    os.utime(live_path, (now - 120, now - 120))
    os.utime(old_dead_path, (now - 60, now - 60))
    os.utime(recent_dead_path, (now - 1, now - 1))
    os.utime(seen_dead_path, (now - 10, now - 10))
    os.utime(bogus_path, (now - 120, now - 120))

    removed = mmap_gunicorn.cleanup_stale_worker_files(
        base_path, min_age_secs=30.0, closed_grace_secs=5.0, now_secs=now
    )
    assert sorted(removed) == sorted([str(old_dead_path), str(seen_dead_path)])
    assert not old_dead_path.exists()
    assert not old_sock_path.exists()
    assert not seen_dead_path.exists()
    assert live_path.exists()
    assert recent_dead_path.exists()
    assert symlink_path.is_symlink()
    assert target_secret.exists()
    assert bogus_path.exists()


def test_bind_gunicorn_hooks_populates_namespace() -> None:
    ns: dict[str, object] = {}
    hooks = mmap_gunicorn.bind_gunicorn_hooks(
        ns, base_path="/tmp/test_bind.otlp", preset="edge"
    )
    for name in ("post_fork", "worker_exit", "child_exit", "on_exit"):
        assert callable(ns[name])
        assert ns[name] is hooks[name]
