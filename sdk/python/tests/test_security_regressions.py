"""Security regression tests covering Threat Model Section 6.5 (P-01 .. P-06)."""

from __future__ import annotations

import collections.abc
import gc
import math
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import otlp_mmap_pybindings as native
import pytest
from opentelemetry.metrics import CallbackOptions, Observation
from opentelemetry.trace import Status, StatusCode

from otlp_mmap_sdk import OtlpMmapClient, OtlpMmapSdk, SeverityNumber


# ============================================================================
# P-01 [CRITICAL]: OTel No-Throw Guarantee, Huge Ints, Non-Str Keys,
#                  Bool Metric Values, DictionaryFull, Cyclic Containers,
#                  & Async Callback Resilience
# ============================================================================


def test_p01_out_of_range_ints_and_timestamps_no_overflow(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p01_ints.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="p01-svc",
        preset="standard",
        use_columnar_metrics=False,
    )
    tracer = sdk.tracer_provider.get_tracer("p01.tracer", "1.0")
    meter = sdk.meter_provider.get_meter("p01.meter", "1.0")
    logger = sdk.logger_provider.get_logger("p01.logger", "1.0")
    counter = meter.create_counter("p01.counter")
    updown = meter.create_up_down_counter("p01.updown")

    huge_pos = 1 << 100
    huge_neg = -(1 << 100)
    extreme_digits = 10**5000  # Exceeds Python 3.11+ int_max_str_digits (4300)

    # 1. Native writer direct calls: huge ints in attrs/body/metric/timestamps must not raise OverflowError
    w = sdk.client.writer
    scope = w.register_scope("p01.native", "1.0")
    mref = w.register_metric(scope, "p01.native.m")

    assert w.emit_log(
        scope,
        severity_number=9,
        body=huge_pos,
        time_unix_nano=-42,
        observed_time_unix_nano=1 << 100,
        attrs={"huge_pos": huge_pos, "huge_neg": huge_neg},
    ) is True
    # 5000-digit int exceeds frame/str budget -> drops cleanly with False, no exception!
    assert w.emit_log(scope, severity_number=9, body=extreme_digits) is False

    assert w.record_int(mref, huge_pos, None, -1) is True
    assert w.record_int(mref, huge_neg, None, 1 << 80) is True
    assert w.record_measurement(mref, huge_pos, time_unix_nano=-10) is True
    assert w.record_measurement(mref, huge_neg, time_unix_nano=1 << 90) is True

    # Out-of-range trace_id / span_id clamped cleanly without OverflowError
    tid, sid, ok = w.start_span(
        scope,
        "clamped-ids",
        trace_id=1 << 200,
        span_id=-5,
        timestamp_ns=-99,
        attrs={"big": huge_pos},
    )
    assert ok is True
    assert tid == (1 << 128) - 1
    assert sid == 0

    # 2. Python SDK paths: no exception on huge ints
    with tracer.start_as_current_span("sdk-big", attributes={"k": huge_pos}) as span:
        span.set_attribute("neg", huge_neg)
        span.set_attribute("extreme", extreme_digits)
    counter.add(huge_pos, {"k": huge_pos})
    updown.add(huge_neg, {"k": huge_neg})
    logger.emit(
        severity_number=SeverityNumber.INFO,
        body=huge_pos,
        attributes={"big": huge_pos},
        timestamp=-1,
    )

    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    # Huge int in log body was stringified losslessly
    native_logs = [l for l in drained["logs"] if l["body"] == str(huge_pos)]
    assert len(native_logs) >= 1
    assert native_logs[0]["attributes"]["huge_pos"] == str(huge_pos)
    assert native_logs[0]["attributes"]["huge_neg"] == str(huge_neg)
    assert native_logs[0]["time_unix_nano"] == 0
    assert native_logs[0]["observed_time_unix_nano"] == (1 << 64) - 1

    # Clamped i64 metrics
    native_metrics = [m["value"] for m in drained["metrics"] if m["metric_ref"] == mref]
    assert (1 << 63) - 1 in native_metrics
    assert -(1 << 63) in native_metrics


def test_p01_non_str_attr_keys_and_bool_metric_values(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p01_keys_bool.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="p01-keys",
        preset="standard",
        use_columnar_metrics=False,
    )
    w = sdk.client.writer
    scope = w.register_scope("p01.keys", "1.0")
    mref = w.register_metric(scope, "p01.bool.metric")

    # Non-str dict keys and tuple-list keys must be stringified consistently, never TypeError
    assert w.emit_log(
        scope,
        severity_number=9,
        body="non-str-keys",
        attrs={123: "int-key", (1, 2): "tuple-key"},
    ) is True
    assert w.emit_log(
        scope,
        severity_number=9,
        body="iter-keys",
        attrs=[(456, "iter-int-key")],
    ) is True

    # Bool metric values must be dropped cleanly without TypeError (and NOT recorded as 1/0)
    assert w.record_measurement(mref, True) is False
    assert w.record_measurement(mref, False) is False
    assert w.record_int(mref, True) is False  # type: ignore[arg-type]

    meter = sdk.meter_provider.get_meter("p01.m", "1.0")
    counter = meter.create_counter("p01.c")
    updown = meter.create_up_down_counter("p01.ud")
    hist = meter.create_histogram("p01.h")
    gauge = meter.create_gauge("p01.g")

    counter.add(True)  # type: ignore[arg-type]
    counter.add(False, {"nested": [1, 2]})  # type: ignore[arg-type]
    updown.add(True)  # type: ignore[arg-type]
    hist.record(True)  # type: ignore[arg-type]
    gauge.set(True)  # type: ignore[arg-type]

    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    assert len(drained["metrics"]) == 0
    assert len(drained["logs"]) == 2
    assert drained["logs"][0]["attributes"]["123"] == "int-key"
    assert drained["logs"][0]["attributes"]["(1, 2)"] == "tuple-key"
    assert drained["logs"][1]["attributes"]["456"] == "iter-int-key"


def test_p01_dictionary_full_no_throw_and_drop_accounting(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p01_dict_full.otlp")
    # Tight 512-byte dictionary budget so DictionaryFull triggers reliably.
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="dict-full-svc",
        preset="edge",
        max_dict_bytes=512,
        use_columnar_metrics=False,
    )
    tracer = sdk.tracer_provider.get_tracer("df.t", "1.0")
    meter = sdk.meter_provider.get_meter("df.m", "1.0")
    logger = sdk.logger_provider.get_logger("df.l", "1.0")
    counter = meter.create_counter("df.c")

    # Exhaust Dictionary v2 by interning unique keys until DictionaryFull triggers.
    for i in range(200):
        counter.add(1, {f"unique_attr_key_{i:04d}": f"val_{i}"})
        logger.emit(
            severity_number=SeverityNumber.INFO,
            body="msg",
            attributes={f"unique_log_key_{i:04d}": i},
        )
        with tracer.start_as_current_span(
            "op", attributes={f"unique_span_key_{i:04d}": i}
        ) as sp:
            sp.set_attribute(f"unique_set_key_{i:04d}", i)
            sp.add_event("ev", {f"unique_ev_key_{i:04d}": i})

    # Direct native writer write methods must return False (NOT raise RuntimeError) on DictionaryFull
    w = sdk.client.writer
    ok_log = w.emit_log(
        tracer._scope_ref,
        severity_number=9,
        event_name="brand_new_event_name_after_full_dict_xyz",
        body="hi",
        attrs={"brand_new_key_after_full_dict_xyz": 1},
    )
    assert ok_log is False
    _, _, ok_span = w.start_span(
        tracer._scope_ref,
        "after-full",
        attrs={"brand_new_span_key_after_full_xyz": 1},
    )
    assert ok_span is False
    ok_meas = w.record_measurement(
        counter.metric_ref,
        1,
        attrs={"brand_new_metric_key_after_full_xyz": 1},
    )
    assert ok_meas is False

    stats = w.stats()
    assert stats["dropped_frames"] > 0

    sdk.shutdown()


def test_p01_cyclic_containers_sdk_no_throw(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p01_cyclic.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="cyclic-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("cyc.t", "1.0")
    meter = sdk.meter_provider.get_meter("cyc.m", "1.0")
    logger = sdk.logger_provider.get_logger("cyc.l", "1.0")
    counter = meter.create_counter("cyc.c")

    cyc_list: list[Any] = []
    cyc_list.append(cyc_list)
    cyc_dict: dict[str, Any] = {}
    cyc_dict["self"] = cyc_dict

    # None of these may raise ValueError / RecursionError into host app code!
    with tracer.start_as_current_span("cyc-span", attributes={"c": cyc_list}) as sp:
        sp.set_attribute("d", cyc_dict)
        sp.add_event("cyc-ev", {"c": cyc_list})

    counter.add(1, {"c": cyc_list})
    logger.emit(severity_number=SeverityNumber.ERROR, body=cyc_list, attributes={"d": cyc_dict})

    assert sdk.client.sdk_dropped_count >= 4
    assert sdk.client.stats()["dropped_frames"] >= 4
    sdk.shutdown()


def test_p01_periodic_collect_survives_throwing_callback_and_shutdown_closes(
    tmp_path: Path,
) -> None:
    mmap_file = str(tmp_path / "p01_async_cb.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="async-resilience",
        preset="standard",
        async_collect_interval_secs=0.01,
    )
    meter = sdk.meter_provider.get_meter("async.m", "1.0")
    good_calls = 0

    def bad_cb(_opts: CallbackOptions):
        raise RuntimeError("callback exploded!")

    def good_cb(_opts: CallbackOptions):
        nonlocal good_calls
        good_calls += 1
        yield Observation(good_calls, {"ok": True})

    meter.create_observable_gauge("bad.gauge", callbacks=[bad_cb])
    meter.create_observable_gauge("good.gauge", callbacks=[good_cb])

    time.sleep(0.08)
    # Periodic collector thread must have survived bad_cb and run good_cb multiple times!
    assert good_calls >= 2
    assert sdk.client.sdk_dropped_count >= 2

    # shutdown() MUST NOT abort before self._client.shutdown() runs!
    sdk.shutdown()
    reader = native.TestReader(mmap_file)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    drained = reader.drain_all()
    good_rows = [m for m in drained["metrics"] if m["metric_name"] == "good.gauge"]
    assert len(good_rows) >= 2


# ============================================================================
# P-02 [HIGH]: NaN Cache Poisoning, Instrument Deduplication, & Bounded Caches
# ============================================================================


def test_p02_nan_cache_poisoning_and_signed_zero(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p02_nan.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="p02-nan", preset="standard")
    meter = sdk.meter_provider.get_meter("p02.m", "1.0")
    counter = meter.create_counter("p02.c")

    # Repeated NaN attribute values MUST hit 1 canonical cache slot (never poison 4096 slots!)
    for _ in range(500):
        counter.add(1, {"val": float("nan")})
    assert len(sdk.client._attr_set_cache) == 1
    dict_entries_after_nan = sdk.client.dict_num_entries()
    for _ in range(500):
        counter.add(1, {"val": float("nan")})
    assert len(sdk.client._attr_set_cache) == 1
    assert sdk.client.dict_num_entries() == dict_entries_after_nan

    # +0.0 and -0.0 remain distinct canonical float keys
    ref_pos, _ = sdk.client.resolve_metric_attributes({"z": 0.0})
    ref_neg, _ = sdk.client.resolve_metric_attributes({"z": -0.0})
    assert ref_pos is not None and ref_neg is not None
    assert ref_pos != ref_neg
    sdk.shutdown()


def test_p02_instrument_and_scope_deduplication_and_caps(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p02_dedup.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="p02-dedup", preset="standard")

    # Scopes with attributes deduplicate cleanly
    t1 = sdk.tracer_provider.get_tracer("dup.t", "1.0", attributes={"env": "prod"})
    dict_after_t1 = sdk.client.dict_num_entries()
    t2 = sdk.tracer_provider.get_tracer("dup.t", "1.0", attributes={"env": "prod"})
    assert t1 is t2
    assert sdk.client.dict_num_entries() == dict_after_t1

    # Meter instruments deduplicate by (name, unit, description, kind)
    meter = sdk.meter_provider.get_meter("dup.m", "1.0")
    c1 = meter.create_counter("dup.counter", unit="1", description="desc")
    entries_after_c1 = sdk.client.dict_num_entries()
    for _ in range(50):
        c2 = meter.create_counter("dup.counter", unit="1", description="desc")
        assert c2 is c1
    assert sdk.client.dict_num_entries() == entries_after_c1

    h1 = meter.create_histogram("dup.hist", unit="ms", description="lat")
    entries_after_h1 = sdk.client.dict_num_entries()
    assert meter.create_histogram("dup.hist", unit="ms", description="lat") is h1
    assert sdk.client.dict_num_entries() == entries_after_h1

    g1 = meter.create_gauge("dup.gauge", unit="1", description="g")
    entries_after_g1 = sdk.client.dict_num_entries()
    assert meter.create_gauge("dup.gauge", unit="1", description="g") is g1
    assert sdk.client.dict_num_entries() == entries_after_g1

    cb = lambda _opts: [Observation(1)]
    oc1 = meter.create_observable_counter("dup.oc", callbacks=[cb])
    entries_after_oc1 = sdk.client.dict_num_entries()
    oc2 = meter.create_observable_counter("dup.oc", callbacks=[cb])
    assert oc2 is oc1
    assert sdk.client.dict_num_entries() == entries_after_oc1
    assert len(sdk.meter_provider._async_instruments) == 1

    # Provider cache caps are enforced
    sdk.tracer_provider._max_cached_tracers = 10
    for i in range(25):
        sdk.tracer_provider.get_tracer(f"capped.tracer.{i}", "1.0")
    assert len(sdk.tracer_provider._tracers) <= 10

    sdk.meter_provider._max_cached_meters = 10
    for i in range(25):
        sdk.meter_provider.get_meter(f"capped.meter.{i}", "1.0")
    assert len(sdk.meter_provider._meters) <= 10

    sdk.logger_provider._max_cached_loggers = 10
    for i in range(25):
        sdk.logger_provider.get_logger(f"capped.logger.{i}", "1.0")
    assert len(sdk.logger_provider._loggers) <= 10

    sdk.shutdown()


# ============================================================================
# P-03 [HIGH]: TestReader Rejects Symlinks, FIFOs (Non-Blocking), & Directories
# ============================================================================


@pytest.mark.skipif(os.name != "posix", reason="POSIX symlink/FIFO test")
def test_p03_test_reader_rejects_symlink_fifo_and_dir(tmp_path: Path) -> None:
    real_file = tmp_path / "real.otlp"
    w = native.MmapWriter(str(real_file), service_name="p03-svc", preset="edge")
    w.shutdown()

    # 1. Symlink to valid .otlp file MUST be rejected (O_NOFOLLOW -> ELOOP)
    symlink_path = tmp_path / "link.otlp"
    os.symlink(real_file, symlink_path)
    with pytest.raises(OSError):
        native.TestReader(str(symlink_path))

    # 2. FIFO (named pipe) MUST be rejected immediately without blocking (O_NONBLOCK + is_file)
    fifo_path = tmp_path / "pipe.otlp"
    os.mkfifo(fifo_path)
    start = time.monotonic()
    with pytest.raises(OSError):
        native.TestReader(str(fifo_path))
    assert time.monotonic() - start < 1.0

    # 3. Directory MUST be rejected
    with pytest.raises(OSError):
        native.TestReader(str(tmp_path))

    # 4. Regular file succeeds
    reader = native.TestReader(str(real_file))
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED


# ============================================================================
# P-04 [HIGH]: Post-Shutdown Writes, TL_STATE Cross-Writer Isolation,
#              Non-Blocking Drop under GIL, & os.fork() Safety
# ============================================================================


def test_p04_post_shutdown_writes_are_noops(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p04_shutdown.otlp")
    w = native.MmapWriter(
        mmap_file,
        service_name="p04-sd",
        preset="edge",
        use_columnar_metrics=True,
    )
    scope = w.register_scope("p04.s", "1.0")
    mref = w.register_metric(scope, "p04.m")
    w.shutdown()

    dict_end_closed = w.dict_end()
    dict_entries_closed = w.dict_num_entries()

    # All post-shutdown write/intern/flush calls must safely no-op!
    assert w.intern_string("after.shutdown.str") == 0
    assert w.write_resource({"k": "v"}) == 0
    assert w.register_scope("after.shutdown.scope", "1.0") == 0
    assert w.register_metric(scope, "after.shutdown.metric") == 0
    assert w.intern_attribute_set({"k": "v"}) == 0
    assert w.record_measurement(mref, 1) is False
    assert w.record_int(mref, 1) is False
    assert w.record_float(mref, 1.5) is False
    _, _, started = w.start_span(scope, "after-shutdown")
    assert started is False
    assert w.end_span(scope, 1, 1) is False
    assert w.change_span_name(scope, 1, 1, "renamed") is False
    assert w.update_span_attributes(scope, 1, 1, {"k": "v"}) is False
    assert w.add_span_link(scope, 1, 1, [(1, 2)]) is False
    assert w.set_span_status(scope, 1, 1, 1) is False
    assert w.add_span_event(scope, 1, 1, "ev") is False
    assert w.emit_log(scope, severity_number=9, body="late") is False
    w.flush()

    assert w.dict_end() == dict_end_closed
    assert w.dict_num_entries() == dict_entries_closed

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    assert drained["metrics"] == []
    assert drained["spans"] == []
    assert drained["logs"] == []


def test_p04_concurrent_writers_same_file_generation_no_tl_collision(
    tmp_path: Path,
) -> None:
    f1 = str(tmp_path / "gen_a.otlp")
    f2 = str(tmp_path / "gen_b.otlp")
    same_gen = 0xDEAD_BEEF_CAFE_BABE

    w1 = native.MmapWriter.create_conformance(f1, 1_700_000_000_000_000_000, same_gen, 1001)
    w2 = native.MmapWriter.create_conformance(f2, 1_700_000_000_000_000_000, same_gen, 1002)

    s1 = w1.register_scope("scope-a", "1.0")
    s2 = w2.register_scope("scope-b", "1.0")

    for i in range(10):
        assert w1.emit_log(s1, severity_number=9, body=f"from-w1-{i}") is True
        assert w2.emit_log(s2, severity_number=9, body=f"from-w2-{i}") is True

    w1.shutdown()
    w2.shutdown()

    d1 = native.TestReader(f1).drain_all()
    d2 = native.TestReader(f2).drain_all()
    assert [l["body"] for l in d1["logs"]] == [f"from-w1-{i}" for i in range(10)]
    assert [l["body"] for l in d2["logs"]] == [f"from-w2-{i}" for i in range(10)]


def test_p04_gc_drop_without_shutdown_does_not_deadlock(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p04_gc.otlp")
    w = native.MmapWriter(
        mmap_file,
        service_name="p04-gc",
        preset="edge",
        use_columnar_metrics=True,
        metrics_flush_interval_ms=2.0,
    )
    scope = w.register_scope("gc", "1.0")
    mref = w.register_metric(scope, "gc.m")
    assert w.record_int(mref, 42) is True
    # Drop without calling shutdown() while GC holds the GIL
    del w
    gc.collect()
    time.sleep(0.02)

    reader = native.TestReader(mmap_file)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_p04_forked_child_safely_noops_without_corrupting_parent(
    tmp_path: Path,
) -> None:
    mmap_file = str(tmp_path / "p04_fork.otlp")
    script = f"""
import os
import otlp_mmap_pybindings as native
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber

sdk = OtlpMmapSdk({mmap_file!r}, service_name="fork-parent", preset="edge", use_columnar_metrics=False)
logger = sdk.logger_provider.get_logger("fork.l", "1.0")
logger.emit(severity_number=SeverityNumber.INFO, body="parent-before")

pid = os.fork()
if pid == 0:
    # Child process must detect PID change and no-op safely (never corrupt parent or close parent)
    assert sdk.client.is_shutdown is True
    ok = sdk.client.writer.emit_log(logger._scope_ref, severity_number=9, body="child-must-not-write")
    assert ok is False
    logger.emit(severity_number=SeverityNumber.INFO, body="child-sdk-must-not-write")
    sdk.shutdown()
    os._exit(0)

_, status = os.waitpid(pid, 0)
assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0

# Parent must still be ACTIVE and able to emit!
assert sdk.client.is_shutdown is False
assert sdk.client.stats()["producer_state"] == native.PRODUCER_STATE_ACTIVE
logger.emit(severity_number=SeverityNumber.INFO, body="parent-after")
sdk.shutdown()
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    drained = native.TestReader(mmap_file).drain_all()
    bodies = [l["body"] for l in drained["logs"]]
    assert bodies == ["parent-before", "parent-after"]


# ============================================================================
# P-05 [MEDIUM]: sys.maxsize __len__, Pre-Bounds Budget, & max_dict_bytes
# ============================================================================


class _AdversarialMaxsizeSeq(collections.abc.Sequence):
    """Sequence claiming sys.maxsize length to trigger Vec::with_capacity panics if uncapped."""

    def __len__(self) -> int:
        return sys.maxsize

    def __getitem__(self, index: int) -> int:
        return index


def test_p05_adversarial_maxsize_len_no_rust_panic(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p05_maxsize.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="p05-svc", preset="minimal")
    w = sdk.client.writer
    scope = w.register_scope("p05", "1.0")
    dict_before = w.dict_end()

    # Must NOT panic (PanicException) or OOM — must drop cleanly returning False!
    ok = w.emit_log(scope, severity_number=9, body=_AdversarialMaxsizeSeq())
    assert ok is False
    assert w.dict_end() == dict_before
    assert w.stats()["dropped_frames"] >= 1

    # Also test huge 10 MiB string & infinite link generator
    assert w.emit_log(scope, severity_number=9, body="A" * (10 * 1024 * 1024)) is False
    _, _, ok_span = w.start_span(scope, "S" * (10 * 1024 * 1024))
    assert ok_span is False

    def _infinite_links():
        while True:
            yield (1, 2)

    ok_links = w.add_span_link(scope, 1, 1, _infinite_links())
    assert ok_links is False

    sdk.shutdown()


def test_p05_max_dict_bytes_validation(tmp_path: Path) -> None:
    for invalid in (1, 16, 63):
        with pytest.raises(ValueError, match="max_dict_bytes"):
            native.MmapWriter(
                str(tmp_path / f"bad_{invalid}.otlp"),
                preset="edge",
                max_dict_bytes=invalid,
            )

    # 0 (spec default 64 MiB) and >= 64 are accepted
    w0 = native.MmapWriter(
        str(tmp_path / "ok_0.otlp"), preset="edge", max_dict_bytes=0
    )
    w0.shutdown()
    w64 = native.MmapWriter(
        str(tmp_path / "ok_4096.otlp"), preset="edge", max_dict_bytes=4096
    )
    w64.shutdown()


# ============================================================================
# P-06 [MEDIUM]: NaN/Inf Metrics, Boundary/Quantile Validation, MmapSpan Lock,
#                & Exception Stacktrace Truncation
# ============================================================================


def test_p06_nan_inf_negative_metrics_and_register_metric_validation(
    tmp_path: Path,
) -> None:
    mmap_file = str(tmp_path / "p06_metrics.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="p06-m",
        preset="standard",
        use_columnar_metrics=False,
    )
    meter = sdk.meter_provider.get_meter("p06.m", "1.0")
    counter = meter.create_counter("p06.counter")
    hist = meter.create_histogram("p06.hist")
    aset = counter.bind({"env": "test"})

    for bad in (float("nan"), float("inf"), float("-inf"), -1, -0.001):
        counter.add(bad, {"env": "test"})
        counter.add_bound(bad, aset)
        hist.record(bad, {"env": "test"})
        hist.record_bound(bad, aset)

    # Valid finite non-negative values still succeed
    counter.add(5, {"env": "test"})
    hist.record(2.5, {"env": "test"})

    # Direct native register_metric MUST reject non-finite/unsorted boundaries & invalid quantiles
    w = sdk.client.writer
    scope = w.register_scope("p06.val", "1.0")
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.b.nan", agg_kind="explicit_histogram", boundaries=[0.0, float("nan")]
        )
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.b.inf", agg_kind="explicit_histogram", boundaries=[0.0, float("inf")]
        )
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.b.unsorted", agg_kind="explicit_histogram", boundaries=[10.0, 5.0]
        )
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.b.dup", agg_kind="explicit_histogram", boundaries=[5.0, 5.0]
        )
    with pytest.raises(ValueError):
        w.register_metric(scope, "bad.q.range", agg_kind="summary", quantiles=[-0.1, 0.5])
    with pytest.raises(ValueError):
        w.register_metric(scope, "bad.q.high", agg_kind="summary", quantiles=[0.5, 1.5])
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.q.nan", agg_kind="summary", quantiles=[0.5, float("nan")]
        )
    with pytest.raises(ValueError):
        w.register_metric(
            scope, "bad.q.unsorted", agg_kind="summary", quantiles=[0.9, 0.5]
        )
    with pytest.raises(ValueError):
        w.register_metric(
            scope,
            "bad.exp.zt",
            agg_kind="exponential_histogram",
            zero_threshold=-1.0,
        )

    # SDK create_histogram handles invalid boundaries cleanly (no-throw!)
    bad_hist = meter.create_histogram(
        "p06.bad.sdk.hist", explicit_bucket_boundaries_advisory=[10.0, 1.0]
    )
    bad_hist.record(3.0)

    sdk.shutdown()

    drained = native.TestReader(mmap_file).drain_all()
    assert len(drained["metrics"]) == 2
    values = {m["metric_name"]: m["value"] for m in drained["metrics"]}
    assert values["p06.counter"] == 5
    assert values["p06.hist"] == pytest.approx(2.5)


def test_p06_mmap_span_recording_lock_prevents_post_end_writes(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p06_span_lock.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="p06-span", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("p06.t", "1.0")

    for _ in range(20):
        span = tracer.start_span("race-span")
        barrier = threading.Barrier(3)

        def mutator() -> None:
            barrier.wait()
            for j in range(30):
                span.set_attribute("k", j)
                span.add_event("ev")
                span.set_status(Status(StatusCode.OK))

        def ender() -> None:
            barrier.wait()
            span.end()

        t1 = threading.Thread(target=mutator)
        t2 = threading.Thread(target=ender)
        t1.start()
        t2.start()
        barrier.wait()
        t1.join()
        t2.join()
        assert span.is_recording() is False

    sdk.shutdown()

    # For every span, no event (kind != 2) may appear AFTER its EndSpan (kind == 2)!
    drained = native.TestReader(mmap_file).drain_all()
    ended_spans: set[int] = set()
    for ev in drained["spans"]:
        sid = ev["span_id"]
        assert sid not in ended_spans, f"event kind {ev['event_kind']} emitted after EndSpan!"
        if ev["event_kind"] == 2:
            ended_spans.add(sid)
    assert len(ended_spans) == 20


def test_p06_long_traceback_truncated_and_preserved(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "p06_tb.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="p06-tb", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("p06.tb", "1.0")
    logger = sdk.logger_provider.get_logger("p06.tb", "1.0")

    def deep_recurse(n: int) -> None:
        if n <= 0:
            raise ValueError("M" * 2000)
        deep_recurse(n - 1)

    captured: ValueError | None = None
    try:
        deep_recurse(120)
    except ValueError as exc:
        captured = exc

    assert captured is not None

    with tracer.start_as_current_span("deep-exc") as sp:
        sp.record_exception(captured, escaped=True)

    logger.emit(
        event_name="deep.exc.log",
        severity_number=SeverityNumber.ERROR,
        body="caught deep exception",
        exception=captured,
    )

    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    assert reader.stats()["dropped_frames"] == 0
    drained = reader.drain_all()

    exc_events = [
        ev for ev in drained["spans"] if ev["event_kind"] == 7 and ev["name"] == "exception"
    ]
    assert len(exc_events) == 1
    tb_span = exc_events[0]["attributes"]["exception.stacktrace"]
    assert len(tb_span) <= 1024
    assert "(truncated)" in tb_span
    assert len(exc_events[0]["attributes"]["exception.message"]) <= 512

    assert len(drained["logs"]) == 1
    tb_log = drained["logs"][0]["attributes"]["exception.stacktrace"]
    assert len(tb_log) <= 1024
    assert "(truncated)" in tb_log
    assert len(drained["logs"][0]["attributes"]["exception.message"]) <= 512
