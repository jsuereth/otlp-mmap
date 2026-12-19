"""Tests verifying cumulative-to-delta tracking for Python async Sum instruments."""

from __future__ import annotations

import math
import time
from pathlib import Path

import otlp_mmap_pybindings as native
import pytest
from opentelemetry.metrics import CallbackOptions, Observation

from otlp_mmap_sdk import OtlpMmapSdk
from otlp_mmap_sdk.metrics import _MAX_TRACKED_ASYNC_SERIES


def _drain_by_name(reader: native.TestReader) -> dict[str, list[dict]]:
    drained = reader.drain_all()
    by_name: dict[str, list[dict]] = {}
    for row in drained["metrics"]:
        by_name.setdefault(row["metric_name"], []).append(row)
    return by_name


def test_observable_counter_emits_deltas_and_rejects_regressions(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "py_obs_counter.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="py-async-counter", preset="edge")
    meter = sdk.meter_provider.get_meter("async.test", "1.0.0")

    int_seq = [10, 10, 15, 12, -4, 20]
    int_idx = 0

    def int_cb(_opts: CallbackOptions):
        nonlocal int_idx
        if int_idx < len(int_seq):
            val = int_seq[int_idx]
            int_idx += 1
            return [Observation(val)]
        return []

    float_seq = [1.5, 1.5, 4.0, 3.0, float("nan"), float("inf"), -1.0, 6.25]
    float_idx = 0

    def float_cb(_opts: CallbackOptions):
        nonlocal float_idx
        if float_idx < len(float_seq):
            val = float_seq[float_idx]
            float_idx += 1
            return [Observation(val)]
        return []

    meter.create_observable_counter("test.obs.int_counter", callbacks=[int_cb])
    meter.create_observable_counter("test.obs.float_counter", callbacks=[float_cb])

    for _ in range(max(len(int_seq), len(float_seq))):
        sdk.meter_provider.collect()
    sdk.force_flush()

    reader = native.TestReader(mmap_file)
    by_name = _drain_by_name(reader)

    int_deltas = [r["value"] for r in by_name["test.obs.int_counter"]]
    assert int_deltas == [10, 0, 5, 5]
    assert sum(int_deltas) == 20

    float_deltas = [r["value"] for r in by_name["test.obs.float_counter"]]
    assert float_deltas == pytest.approx([1.5, 0.0, 2.5, 2.25])
    assert sum(float_deltas) == pytest.approx(6.25)

    sdk.shutdown()


def test_observable_up_down_counter_emits_signed_deltas(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "py_obs_updown.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="py-async-updown", preset="edge")
    meter = sdk.meter_provider.get_meter("async.test", "1.0.0")

    seq = [10, 14, 9, 9, -2]
    idx = 0

    def cb(_opts: CallbackOptions):
        nonlocal idx
        if idx < len(seq):
            val = seq[idx]
            idx += 1
            return [Observation(val)]
        return []

    meter.create_observable_up_down_counter("test.obs.updown", callbacks=[cb])

    for _ in range(len(seq)):
        sdk.meter_provider.collect()
    sdk.force_flush()

    reader = native.TestReader(mmap_file)
    by_name = _drain_by_name(reader)
    deltas = [r["value"] for r in by_name["test.obs.updown"]]
    assert deltas == [10, 4, -5, 0, -11]
    assert sum(deltas) == -2

    sdk.shutdown()


def test_multi_attribute_series_gauge_passthrough_and_remove_callback(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "py_obs_multi_gauge.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="py-async-multi", preset="edge")
    meter = sdk.meter_provider.get_meter("async.test", "1.0.0")

    step = 0

    def counter_cb(_opts: CallbackOptions):
        if step == 0:
            return [Observation(100, {"pool": "a"}), Observation(50, {"pool": "b"})]
        if step == 1:
            return [Observation(100, {"pool": "a"}), Observation(75, {"pool": "b"})]
        return [Observation(120, {"pool": "a"}), Observation(70, {"pool": "b"})]

    def updown_cb(_opts: CallbackOptions):
        if step == 0:
            return [Observation(10, {"pool": "a"}), Observation(20, {"pool": "b"})]
        if step == 1:
            return [Observation(14, {"pool": "a"}), Observation(15, {"pool": "b"})]
        return [Observation(9, {"pool": "a"}), Observation(15, {"pool": "b"})]

    gauge_values = [10, 14, 9]

    def gauge_cb(_opts: CallbackOptions):
        if step < len(gauge_values):
            return [Observation(gauge_values[step], {"pool": "a"})]
        return []

    obs_counter = meter.create_observable_counter("test.multi.counter", callbacks=[counter_cb])
    obs_updown = meter.create_observable_up_down_counter("test.multi.updown", callbacks=[updown_cb])
    obs_gauge = meter.create_observable_gauge("test.multi.gauge", callbacks=[gauge_cb])

    for i in range(3):
        step = i
        sdk.meter_provider.collect()

    # Detach callbacks via remove_callback and confirm subsequent collects emit nothing more
    obs_counter.remove_callback(counter_cb)
    obs_updown.remove_callback(updown_cb)
    obs_gauge.remove_callback(gauge_cb)
    step = 99
    sdk.meter_provider.collect()
    sdk.force_flush()

    reader = native.TestReader(mmap_file)
    by_name = _drain_by_name(reader)

    counter_sums: dict[str, int] = {}
    for row in by_name["test.multi.counter"]:
        pool = row["attributes"]["pool"]
        counter_sums[pool] = counter_sums.get(pool, 0) + row["value"]
    assert counter_sums == {"a": 120, "b": 75}

    updown_sums: dict[str, int] = {}
    for row in by_name["test.multi.updown"]:
        pool = row["attributes"]["pool"]
        updown_sums[pool] = updown_sums.get(pool, 0) + row["value"]
    assert updown_sums == {"a": 9, "b": 15}

    # Gauge MUST emit raw values unchanged!
    assert [r["value"] for r in by_name["test.multi.gauge"]] == [10, 14, 9]

    sdk.shutdown()


def test_bounded_async_series_cap_prevents_oom(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "py_obs_cap.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="py-async-cap",
        preset="standard",
        max_cached_attr_sets=64,
    )
    meter = sdk.meter_provider.get_meter("async.cap", "1.0.0")

    overflow = 50
    total = _MAX_TRACKED_ASYNC_SERIES + overflow

    def flood_cb(_opts: CallbackOptions):
        for i in range(total):
            yield Observation(1, {"series": f"s-{i}"})

    obs = meter.create_observable_counter("test.obs.bounded", callbacks=[flood_cb])
    sdk.meter_provider.collect()

    assert len(obs._last_values) == _MAX_TRACKED_ASYNC_SERIES
    assert sdk.client.sdk_dropped_count >= overflow
    assert math.isfinite(sdk.client.sdk_dropped_count)

    obs.remove_callback(flood_cb)
    sdk.shutdown()


def test_lazy_periodic_async_collection_flushes_without_manual_flush(
    tmp_path: Path,
) -> None:
    mmap_file = str(tmp_path / "py_lazy_periodic.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="py-lazy-periodic",
        preset="edge",
        async_collect_interval_secs=0.05,
    )
    # Thread must NOT start before any observable instrument is registered.
    assert sdk.meter_provider._collect_thread is None

    meter = sdk.meter_provider.get_meter("async.periodic", "1.0.0")
    ticks = 0

    def cb(_opts: CallbackOptions):
        nonlocal ticks
        ticks += 1
        yield Observation(ticks)

    meter.create_observable_counter("test.lazy.counter", callbacks=[cb])
    assert sdk.meter_provider._collect_thread is not None

    reader = native.TestReader(mmap_file)
    found: list[dict] = []
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        time.sleep(0.06)
        found.extend(
            r for r in reader.drain_all()["metrics"] if r["metric_name"] == "test.lazy.counter"
        )
        if len(found) >= 2:
            break

    assert len(found) >= 2, f"expected periodic flushed rows without manual flush, got {found}"
    sdk.shutdown()

    # Explicitly disabling with 0 spawns no thread even after registering an observable.
    disabled_file = str(tmp_path / "py_disabled_periodic.otlp")
    disabled_sdk = OtlpMmapSdk(
        disabled_file,
        service_name="py-disabled-periodic",
        preset="edge",
        async_collect_interval_secs=0,
    )
    disabled_sdk.meter_provider.get_meter("async.disabled").create_observable_gauge(
        "test.disabled.gauge",
        callbacks=[lambda _o: [Observation(1)]],
    )
    assert disabled_sdk.meter_provider._collect_thread is None
    disabled_sdk.shutdown()
