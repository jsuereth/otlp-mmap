"""Tests for ADR-015 named overflow profiles (Production default, Critical, drop_all) in Python SDK."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

import otlp_mmap_pybindings as native
from otlp_mmap_sdk import OtlpMmapClient, OtlpMmapSdk, OverflowConfig


def test_overflow_config_defaults_and_profiles() -> None:
    prod = OverflowConfig.production()
    assert prod == OverflowConfig()
    assert prod.metrics == "block_timeout"
    assert prod.traces == "block_timeout"
    assert prod.logs == "drop"
    assert prod.timeout_ms == 2
    assert prod.dead_collector_ms == 5000

    crit = OverflowConfig.critical()
    assert crit.metrics == "block"
    assert crit.traces == "block"
    assert crit.logs == "block"
    assert crit.dead_collector_ms == 5000

    drop_all = OverflowConfig.drop_all()
    assert drop_all.metrics == "drop"
    assert drop_all.traces == "drop"
    assert drop_all.logs == "drop"

    assert OverflowConfig.from_profile("production") == prod
    assert OverflowConfig.from_profile("critical") == crit
    assert OverflowConfig.from_profile("drop_all") == drop_all
    with pytest.raises(ValueError):
        OverflowConfig.from_profile("shed")


def test_overflow_config_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in (
        "OTLP_MMAP_OVERFLOW_PROFILE",
        "OTLP_MMAP_OVERFLOW_POLICY",
        "OTLP_MMAP_METRICS_OVERFLOW_POLICY",
        "OTLP_MMAP_TRACES_OVERFLOW_POLICY",
        "OTLP_MMAP_LOGS_OVERFLOW_POLICY",
        "OTLP_MMAP_OVERFLOW_TIMEOUT_MS",
        "OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS",
    ):
        monkeypatch.delenv(var, raising=False)

    # Empty env -> Production default
    with OtlpMmapClient(str(tmp_path / "default.otlp"), preset="minimal") as c:
        assert c.overflow_config() == {
            "metrics": "block_timeout",
            "traces": "block_timeout",
            "logs": "drop",
            "timeout_ms": 2,
            "dead_collector_ms": 5000,
        }

    # Profile=critical with per-lane override on logs=drop and timings
    monkeypatch.setenv("OTLP_MMAP_OVERFLOW_PROFILE", "critical")
    monkeypatch.setenv("OTLP_MMAP_LOGS_OVERFLOW_POLICY", "drop")
    monkeypatch.setenv("OTLP_MMAP_OVERFLOW_TIMEOUT_MS", "15")
    monkeypatch.setenv("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS", "0")
    assert OverflowConfig.from_env() == OverflowConfig(
        metrics="block",
        traces="block",
        logs="drop",
        timeout_ms=15,
        dead_collector_ms=0,
    )
    with OtlpMmapClient(str(tmp_path / "crit_env.otlp"), preset="minimal") as c:
        assert c.overflow_config() == {
            "metrics": "block",
            "traces": "block",
            "logs": "drop",
            "timeout_ms": 15,
            "dead_collector_ms": 0,
        }

    # Global POLICY overrides PROFILE; per-lane overrides global POLICY
    monkeypatch.setenv("OTLP_MMAP_OVERFLOW_POLICY", "drop")
    monkeypatch.setenv("OTLP_MMAP_METRICS_OVERFLOW_POLICY", "block_timeout")
    monkeypatch.delenv("OTLP_MMAP_LOGS_OVERFLOW_POLICY")
    with OtlpMmapClient(str(tmp_path / "pol_override.otlp"), preset="minimal") as c:
        assert c.overflow_config() == {
            "metrics": "block_timeout",
            "traces": "drop",
            "logs": "drop",
            "timeout_ms": 15,
            "dead_collector_ms": 0,
        }


def test_programmatic_overflow_and_collector_pid_zero_fast_fail(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "fast_fail.otlp")
    ov = OverflowConfig(
        metrics="block_timeout",
        traces="block",
        logs="drop",
        timeout_ms=500,
        dead_collector_ms=5000,
    )
    with OtlpMmapSdk(path, preset="minimal", overflow=ov) as sdk:
        assert sdk.client.overflow_config() == {
            "metrics": "block_timeout",
            "traces": "block",
            "logs": "drop",
            "timeout_ms": 500,
            "dead_collector_ms": 5000,
        }
        assert sdk.client.stats()["collector_pid"] == 0

        tracer = sdk.tracer_provider.get_tracer("overflow-test")
        t0 = time.monotonic()
        # Fill tiny 4 KiB trace ring with no collector attached (collector_pid == 0).
        # Even though traces=block, dead_collector_ms=5000 MUST fail open immediately!
        for i in range(80):
            span = tracer.start_span(f"span-{i}-" + ("x" * 120))
            span.end()
        elapsed = time.monotonic() - t0
        assert elapsed < 0.25, f"expected immediate fail-open, took {elapsed:.3f}s"
        st = sdk.client.stats()
        assert st["dropped_frames"] > 0
        assert st["backpressure_waits"] == 0

    # Verify with attached collector (TestReader sets collector_pid & heartbeat)
    path_live = str(tmp_path / "live_timeout.otlp")
    with OtlpMmapSdk(
        path_live,
        preset="minimal",
        overflow=OverflowConfig.production(timeout_ms=15, dead_collector_ms=5000),
    ) as sdk:
        reader = native.TestReader(path_live)
        assert sdk.client.stats()["collector_pid"] != 0
        tracer = sdk.tracer_provider.get_tracer("overflow-live")
        t0 = time.monotonic()
        for i in range(60):
            span = tracer.start_span(f"live-{i}-" + ("y" * 140))
            span.end()
            if sdk.client.stats()["dropped_frames"] > 0:
                break
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        st = sdk.client.stats()
        assert st["dropped_frames"] >= 1
        assert st["backpressure_waits"] >= 1
        assert 10.0 <= elapsed_ms < 2000.0, f"expected ~15ms wait, got {elapsed_ms:.1f}ms"
        del reader
