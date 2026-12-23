"""Comprehensive pytest suite for OTLP-MMAP v2 Python PyO3 SDK."""

from __future__ import annotations

import inspect
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import otlp_mmap_pybindings as native
import pytest
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.metrics import CallbackOptions, Observation
from opentelemetry.trace import (
    Link,
    NonRecordingSpan,
    SpanContext,
    SpanKind,
    Status,
    StatusCode,
    TraceFlags,
    TraceState,
)

from otlp_mmap_sdk import (
    LogRecord,
    OtlpMmapClient,
    OtlpMmapSdk,
    SeverityNumber,
    otel_logs,
)


def _hex(s: str) -> bytes:
    return bytes.fromhex("".join(s.split()))


# ============================================================================
# 1. Normative Conformance Vectors (spec/CONFORMANCE_VECTORS.md)
# ============================================================================

START_TS = 1_700_000_000_000_000_000
T1 = 1_700_000_001_000_000_000
T2 = 1_700_000_001_000_500_000
T3 = 1_700_000_001_001_000_000
TRACE_ID_BYTES = bytes(range(1, 17))
SPAN_ID_BYTES = bytes([0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8])
PARENT_SPAN_ID_BYTES = bytes([0xB1, 0xB2, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7, 0xB8])


def test_conformance_vectors_end_to_end(tmp_path: Path) -> None:
    """Verifies Vectors 1, 2, 3, 4a, 4b, 5a, 5b, 5c, 6, and 7 byte-for-byte."""
    mmap_file = str(tmp_path / "conformance.otlp")
    w = native.MmapWriter.create_conformance(
        mmap_file,
        start_time_unix_nano=START_TS,
        file_generation=0x0102_0304_0506_0708,
        producer_pid=4242,
        use_columnar_metrics=False,
    )

    # Vector 1: Exact 256-byte File Header
    expected_v1 = _hex(
        "4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00"
        "00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00"
        "00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00"
        "08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00"
        "00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00"
    ) + bytes(256 - 80)
    assert w.raw_header_bytes() == expected_v1

    # Vector 2: Exact 64-byte Metrics Lane Descriptor
    expected_v2 = _hex(
        "01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00"
        "00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00"
        "00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00"
        "00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00"
    )
    assert w.raw_lane_descriptor_bytes(0) == expected_v2

    # Vector 3: Dictionary v2 Entries at exact offsets
    assert w.intern_string("service.name") == 64
    assert w.intern_string("otlp.demo") == 88
    assert w.intern_string("1.0.0") == 112
    assert w.intern_string("http.req.count") == 128
    assert w.intern_string("{req}") == 152
    assert w.intern_string("http.method") == 168
    assert w.intern_string("http.status") == 192

    res_ref = w.write_resource({"service.name": "checkout"})
    assert res_ref == 216

    scope_ref = w.register_scope("otlp.demo", "1.0.0", resource_ref=res_ref)
    assert scope_ref == 256

    metric_ref = w.register_metric(
        scope_ref,
        "http.req.count",
        unit="{req}",
        agg_kind="sum",
        temporality="cumulative",
        is_monotonic=True,
    )
    assert metric_ref == 288

    attr_set_ref = w.intern_attribute_set({"http.method": "GET", "http.status": 200})
    assert attr_set_ref == 328
    assert w.dict_end() == 360
    assert w.dict_num_entries() == 11

    # Vector 4a: Steady-state Measurement using attr_set_ref
    assert w.record_measurement(
        metric_ref, 42, time_unix_nano=T1, attr_set_ref=attr_set_ref
    )
    # Vector 4b: Double 14.25 + 2 inline attrs
    assert w.record_measurement(
        metric_ref,
        14.25,
        time_unix_nano=T1,
        attrs=[("http.method", "GET"), ("http.status", 200)],
    )

    # Vector 5a: StartSpan
    tid, sid, ok = w.start_span(
        scope_ref,
        "GET /",
        span_kind=2,
        trace_id=TRACE_ID_BYTES,
        span_id=SPAN_ID_BYTES,
        parent_span_id=PARENT_SPAN_ID_BYTES,
        flags=1,
        timestamp_ns=T1,
        attrs=[("http.method", "GET")],
    )
    assert ok
    assert tid == int.from_bytes(TRACE_ID_BYTES, "big")
    assert sid == int.from_bytes(SPAN_ID_BYTES, "big")

    # Vector 5b: AddEvent
    assert w.add_span_event(
        scope_ref,
        TRACE_ID_BYTES,
        SPAN_ID_BYTES,
        "db.ok",
        timestamp_ns=T2,
        attrs=[("http.status", 200)],
    )

    # Vector 5c: EndSpan
    assert w.end_span(
        scope_ref,
        TRACE_ID_BYTES,
        SPAN_ID_BYTES,
        status_code=1,
        timestamp_ns=T3,
    )

    # Vector 6: LogEvent
    assert w.emit_log(
        scope_ref,
        severity_number=9,
        severity_text="INFO",
        body="hello",
        time_unix_nano=T1,
        observed_time_unix_nano=T1 + 100,
        span_context=(TRACE_ID_BYTES, SPAN_ID_BYTES, 1),
        attrs=[("http.status", 200)],
    )

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()

    # Exact payload checks (frame minus 8-byte envelope & trailing alignment pad)
    raw = drained["raw_frames"]
    # Drain order in MmapReader: Traces (3), Logs (1), Metrics (2)
    assert len(raw) == 6
    v5a_expected_payload = _hex(
        "01 01 01 00 00 01 00 00"
        "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
        "A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17"
        "02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8"
        "05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54"
    )
    v5b_expected_payload = _hex(
        "07 00 01 00 00 01 00 00"
        "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
        "A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17"
        "05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00"
    )
    v5c_expected_payload = _hex(
        "02 00 00 00 00 01 00 00"
        "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
        "A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17"
        "01 00 00 00"
    )
    v6_expected_payload = _hex(
        "1D 09 01 00 00 01 00 00"
        "00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17"
        "01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10"
        "A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E"
        "46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00"
        "00 00"
    )
    v4a_expected_payload = _hex(
        "04 00 00 00 20 01 00 00"
        "00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00"
        "48 01 00 00"
    )
    v4b_expected_payload = _hex(
        "01 02 00 00 20 01 00 00"
        "00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40"
        "81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00"
        "00 00"
    )

    assert raw[0] == (0x01, 2, v5a_expected_payload)
    assert raw[1] == (0x01, 2, v5b_expected_payload)
    assert raw[2] == (0x01, 2, v5c_expected_payload)
    assert raw[3] == (0x01, 3, v6_expected_payload)
    assert raw[4] == (0x01, 1, v4a_expected_payload)
    assert raw[5] == (0x01, 1, v4b_expected_payload)

    # Verify dictionary readback
    assert reader.dict_get_resource(res_ref)["attributes"] == {
        "service.name": "checkout"
    }
    assert reader.dict_get_scope(scope_ref)["name"] == "otlp.demo"
    assert reader.dict_get_metric_ref(metric_ref)["name"] == "http.req.count"
    assert reader.dict_get_attribute_set(attr_set_ref) == {
        "http.method": "GET",
        "http.status": 200,
    }
    w.shutdown()


def test_conformance_vector7_columnar_soa_metrics(tmp_path: Path) -> None:
    """Verifies Vector 7 Codec 0x02 Columnar SoA Metrics payload byte-for-byte."""
    mmap_file = str(tmp_path / "vector7.otlp")
    w = native.MmapWriter.create_conformance(
        mmap_file,
        start_time_unix_nano=START_TS,
        file_generation=0x0102_0304_0506_0708,
        producer_pid=4242,
        use_columnar_metrics=True,
    )
    for s in (
        "service.name",
        "otlp.demo",
        "1.0.0",
        "http.req.count",
        "{req}",
        "http.method",
        "http.status",
    ):
        w.intern_string(s)
    res_ref = w.write_resource({"service.name": "checkout"})
    scope_ref = w.register_scope("otlp.demo", "1.0.0", resource_ref=res_ref)
    metric_ref = w.register_metric(
        scope_ref,
        "http.req.count",
        unit="{req}",
        agg_kind="sum",
        temporality="cumulative",
        is_monotonic=True,
    )
    assert metric_ref == 288

    assert w.record_measurement(
        metric_ref,
        10,
        time_unix_nano=T1,
        attrs=[("http.method", "GET"), ("http.status", 200)],
    )
    assert w.record_measurement(
        metric_ref,
        2.5,
        time_unix_nano=T1 + 1000,
        attrs=[("http.method", "GET"), ("http.status", 201)],
    )
    w.flush()

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    assert len(drained["raw_frames"]) == 1
    codec, sig, payload = drained["raw_frames"][0]
    assert (codec, sig) == (0x02, 1)

    v7_expected_payload = _hex(
        "02 00 03 00 20 01 00 00"
        "00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00"
        "00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00"
        "00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00"
        "00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00"
        "C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00"
        "C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45"
        "54"
    )
    assert payload == v7_expected_payload
    assert len(drained["metrics"]) == 2
    assert drained["metrics"][0]["value"] == 10
    assert drained["metrics"][0]["attributes"] == {
        "http.method": "GET",
        "http.status": 200,
    }
    assert drained["metrics"][1]["value"] == pytest.approx(2.5)
    assert drained["metrics"][1]["attributes"] == {
        "http.method": "GET",
        "http.status": 201,
    }
    w.shutdown()


# ============================================================================
# 2. Protocol Invariants: No start_time_unix_nano on record_measurement & Fast PRNG
# ============================================================================


def test_record_measurement_has_no_start_time_param(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "no_start_time.otlp")
    w = native.MmapWriter(mmap_file, service_name="svc", preset="edge")
    scope = w.register_scope("test", "1.0")
    mref = w.register_metric(scope, "m.count")
    with pytest.raises(TypeError):
        w.record_measurement(mref, 1, start_time_unix_nano=12345)  # type: ignore[call-arg]
    w.shutdown()


def test_fast_rust_prng_trace_and_span_ids() -> None:
    tids = {native.next_trace_id() for _ in range(1000)}
    sids = {native.next_span_id() for _ in range(1000)}
    assert len(tids) == 1000
    assert len(sids) == 1000
    assert 0 not in tids
    assert 0 not in sids
    assert len(native.next_trace_id_bytes()) == 16
    assert len(native.next_span_id_bytes()) == 8


# ============================================================================
# 3. OpenTelemetry Traces API (All 7 SpanEvent Kinds + Crash-Immediate 0x01)
# ============================================================================


def test_traces_all_7_span_events_and_crash_immediate(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "traces.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="trace-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("my.tracer", "1.2.3")

    remote_link_ctx = SpanContext(
        trace_id=0x11112222333344445555666677778888,
        span_id=0x1122334455667788,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=TraceState([("vendor", "v1")]),
    )

    with tracer.start_as_current_span(
        "parent-op",
        kind=SpanKind.SERVER,
        attributes={"http.method": "POST", "nested": {"k": [1, 2, 3]}},
        links=[Link(remote_link_ctx, {"link.idx": 0})],
    ) as parent:
        parent.update_name("parent-op-renamed")
        parent.set_attribute("http.status_code", 201)
        parent.set_attributes({"custom.flag": True, "custom.rate": 0.75})
        parent.add_event("checkpoint", {"step": 1})
        parent.add_link(remote_link_ctx, {"link.idx": 1})

        with tracer.start_as_current_span("child-op", kind=SpanKind.CLIENT) as child:
            try:
                raise RuntimeError("boom")
            except RuntimeError as exc:
                child.record_exception(exc, escaped=False)
                child.set_status(Status(StatusCode.ERROR, "failed"))

        parent.set_status(Status(StatusCode.OK))
        # Per OTel spec, ERROR cannot override OK
        parent.set_status(Status(StatusCode.ERROR, "ignored"))

    # Crash-immediate Codec 0x01: read back BEFORE flush/shutdown!
    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    spans = drained["spans"]
    assert all(ev["codec_id"] == 0x01 for ev in spans)

    kinds = [ev["event_kind"] for ev in spans]
    # All 7 SpanEvent kinds present: 1=Start, 2=End, 3=Rename, 4=UpdateAttrs, 5=AddLink, 6=SetStatus, 7=AddEvent
    for k in (1, 2, 3, 4, 5, 6, 7):
        assert k in kinds, f"Missing SpanEvent kind {k} in {kinds}"

    starts = [ev for ev in spans if ev["event_kind"] == 1]
    assert len(starts) == 2
    p_start, c_start = starts[0], starts[1]
    assert p_start["name"] == "parent-op"
    assert p_start["span_kind"] == 2  # SERVER
    assert p_start["attributes"]["nested"] == {"k": [1, 2, 3]}
    assert c_start["trace_id"] == p_start["trace_id"]
    assert c_start["parent_span_id"] == p_start["span_id"]
    assert c_start["span_kind"] == 3  # CLIENT

    ends = [ev for ev in spans if ev["event_kind"] == 2]
    assert len(ends) == 2
    # Child ended first (ERROR), parent ended second (OK)
    assert ends[0]["status_code"] == 2
    assert ends[0]["status_message"] == "failed"
    assert ends[1]["status_code"] == 1

    # Verify exception event recorded on child
    exc_events = [
        ev for ev in spans if ev["event_kind"] == 7 and ev["name"] == "exception"
    ]
    assert len(exc_events) == 1
    assert exc_events[0]["attributes"]["exception.type"] == "RuntimeError"
    assert exc_events[0]["attributes"]["exception.message"] == "boom"

    sdk.shutdown()


# ============================================================================
# 4. OpenTelemetry Metrics API (Sync + Async + AttributeSet Interning + 0x02 Batching)
# ============================================================================


def test_metrics_sync_async_attr_set_and_columnar_batching(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "metrics.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="metrics-svc",
        preset="standard",
        metrics_batch_rows=16,
        metrics_flush_interval_ms=2.0,
    )
    meter = sdk.meter_provider.get_meter("my.meter", "0.2.0")

    counter = meter.create_counter("app.requests", unit="{req}", description="Requests")
    updown = meter.create_up_down_counter("app.inflight", unit="{req}")
    hist = meter.create_histogram(
        "app.latency",
        unit="ms",
        explicit_bucket_boundaries_advisory=[1.0, 5.0, 10.0, 50.0],
    )
    gauge = meter.create_gauge("app.cpu_temp", unit="Cel")

    # Async instruments
    def obs_counter_cb(_opts: CallbackOptions):
        yield Observation(42, {"pool": "main"})

    def obs_updown_cb(_opts: CallbackOptions):
        return [Observation(-3, {"pool": "main"})]

    def obs_gauge_cb(_opts: CallbackOptions):
        yield Observation(0.65, {"core": 0})

    meter.create_observable_counter("async.total", callbacks=[obs_counter_cb])
    meter.create_observable_up_down_counter("async.delta", callbacks=[obs_updown_cb])
    meter.create_observable_gauge("async.load", callbacks=[obs_gauge_cb])

    # Verify AttributeSet interning: repeating the same attrs must NOT grow dictionary!
    attrs = {"http.method": "GET", "http.route": "/health"}
    counter.add(1, attrs)
    dict_entries_after_first = sdk.client.dict_num_entries()
    dict_end_after_first = sdk.client.dict_end()

    for _ in range(19):
        counter.add(1, attrs)
    assert sdk.client.dict_num_entries() == dict_entries_after_first
    assert sdk.client.dict_end() == dict_end_after_first

    # Record negative & positive UpDownCounter, Histogram, Gauge
    updown.add(5, {"queue": "jobs"})
    updown.add(-2, {"queue": "jobs"})
    hist.record(12.5, attrs)
    gauge.set(61.5, {"sensor": "pkg0"})

    # Verify bounded <= 2 ms background flush delivers pending Codec 0x02 rows without manual flush!
    time.sleep(0.03)
    reader = native.TestReader(mmap_file)
    batch1 = reader.drain_all()
    assert len(batch1["metrics"]) == 24
    assert all(m["codec_id"] == 0x02 for m in batch1["metrics"])
    # Verify AttributeSet ref was used (inline_attributes empty, resolved attributes populated)
    counter_rows = [m for m in batch1["metrics"] if m["metric_name"] == "app.requests"]
    assert len(counter_rows) == 20
    assert len({m["attr_set_ref"] for m in counter_rows}) == 1
    assert counter_rows[0]["attr_set_ref"] is not None
    assert counter_rows[0]["inline_attributes"] == {}
    assert counter_rows[0]["attributes"] == attrs

    # Collect async instruments + exemplar with active span context
    tracer = sdk.tracer_provider.get_tracer("my.tracer", "0.2.0")
    with tracer.start_as_current_span("metric-exemplar") as span:
        ctx = trace.set_span_in_context(span)
        hist.record(7.25, attrs, context=ctx)
        expected_tid = span.get_span_context().trace_id
        expected_sid = span.get_span_context().span_id

    sdk.meter_provider.collect()
    sdk.shutdown()

    batch2 = reader.drain_all()
    by_name: dict[str, list[dict]] = {}
    for m in batch2["metrics"]:
        by_name.setdefault(m["metric_name"], []).append(m)

    assert by_name["async.total"][0]["value"] == 42
    assert by_name["async.delta"][0]["value"] == -3
    assert by_name["async.load"][0]["value"] == pytest.approx(0.65)
    ex_row = by_name["app.latency"][0]
    assert ex_row["span_context"] is not None
    assert ex_row["span_context"]["trace_id"] == expected_tid
    assert ex_row["span_context"]["span_id"] == expected_sid

    # Verify clean shutdown marked producer_state == CLOSED (3)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED


# ============================================================================
# 5. OpenTelemetry Logs API (Dual-Compat >= 1.46 context LogRecord + enabled())
# ============================================================================


def test_logs_dual_compat_enabled_and_context_correlation(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "logs.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="logs-svc",
        preset="standard",
        min_log_severity=SeverityNumber.INFO,
    )
    tracer = sdk.tracer_provider.get_tracer("log.tracer", "1.0")
    logger = sdk.logger_provider.get_logger("log.scope", "1.0")

    # Verify enabled() honors min_severity
    assert logger.enabled(severity_number=SeverityNumber.INFO, event_name="ev") is True
    assert logger.enabled(severity_number=SeverityNumber.WARN) is True
    assert logger.enabled(severity_number=SeverityNumber.DEBUG) is False

    # Below-threshold log should be filtered out
    logger.emit(
        event_name="filtered.debug",
        severity_number=SeverityNumber.DEBUG,
        severity_text="DEBUG",
        body="should not appear",
    )

    with tracer.start_as_current_span("log-span") as span:
        active_ctx = trace.set_span_in_context(span)
        expected_tid = span.get_span_context().trace_id
        expected_sid = span.get_span_context().span_id

        # 1. Modern >= 1.46 LogRecord with context=
        lr_params = inspect.signature(LogRecord.__init__).parameters
        if "context" in lr_params:
            rec = LogRecord(
                context=active_ctx,
                severity_number=SeverityNumber.INFO,
                severity_text="INFO",
                event_name="modern.record",
                body={"msg": "structured", "items": [1, True, 3.5]},
                attributes={"demo.lang": "python"},
            )
        else:
            rec = LogRecord(
                trace_id=expected_tid,
                span_id=expected_sid,
                trace_flags=TraceFlags(TraceFlags.SAMPLED),
                severity_number=SeverityNumber.INFO,
                severity_text="INFO",
                body={"msg": "structured", "items": [1, True, 3.5]},
                attributes={"demo.lang": "python"},
            )
        logger.emit(rec)

        # 2. Direct keyword-argument emit with exception
        try:
            raise ValueError("bad input")
        except ValueError as err:
            logger.emit(
                event_name="kwarg.error",
                severity_number=SeverityNumber.ERROR,
                severity_text="ERROR",
                body="failed to parse",
                context=active_ctx,
                exception=err,
                attributes={"field": "age"},
            )

    # 3. Legacy < 1.46 duck-typed LogRecord with trace_id/span_id fields
    class _LegacyRecord:
        timestamp = None
        observed_timestamp = None
        severity_number = SeverityNumber.WARN
        severity_text = "WARN"
        event_name = "legacy.record"
        body = "legacy body"
        attributes = {"legacy": True}
        trace_id = 0xAABBCCDDEEFF00112233445566778899
        span_id = 0x1122334455667788
        trace_flags = 1

    logger.emit(_LegacyRecord())  # type: ignore[arg-type]

    # Crash-immediate Codec 0x01: readable BEFORE flush/shutdown!
    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    logs = drained["logs"]
    assert len(logs) == 3
    assert all(l["codec_id"] == 0x01 for l in logs)

    assert logs[0]["body"] == {"msg": "structured", "items": [1, True, 3.5]}
    assert logs[0]["span_context"]["trace_id"] == expected_tid
    assert logs[0]["span_context"]["span_id"] == expected_sid

    assert logs[1]["event_name"] == "kwarg.error"
    assert logs[1]["severity_number"] == int(SeverityNumber.ERROR.value)
    assert logs[1]["attributes"]["exception.type"] == "ValueError"
    assert logs[1]["attributes"]["exception.message"] == "bad input"
    assert logs[1]["attributes"]["field"] == "age"

    assert logs[2]["event_name"] == "legacy.record"
    assert logs[2]["span_context"]["trace_id"] == 0xAABBCCDDEEFF00112233445566778899
    assert logs[2]["span_context"]["span_id"] == 0x1122334455667788

    sdk.shutdown()
    assert logger.enabled(severity_number=SeverityNumber.ERROR) is False


# ============================================================================
# 6. Security Boundaries: Oversize Drop + ZERO Dictionary Spilling + TLV Depth 64
# ============================================================================


def test_security_oversize_drop_zero_dict_spilling(tmp_path: Path) -> None:
    """Oversized frames MUST drop cleanly and spill 0 bytes into Dictionary v2."""
    mmap_file = str(tmp_path / "security.otlp")
    # minimal preset: max_frame_size = 512 B on all 3 lanes!
    w = native.MmapWriter(
        mmap_file,
        service_name="sec-svc",
        preset="minimal",
        use_columnar_metrics=False,
    )
    scope = w.register_scope("sec.scope", "1.0")
    mref = w.register_metric(scope, "sec.metric")

    dict_end_before = w.dict_end()
    dict_entries_before = w.dict_num_entries()

    # 1. Oversized Log (2 KiB body + brand-new keys that must NOT be interned!)
    ok_log = w.emit_log(
        scope,
        severity_number=9,
        severity_text="INFO",
        event_name="brand.new.oversize.event.name",
        body="X" * 2048,
        attrs={"brand.new.log.key.1": "val", "brand.new.log.key.2": 123},
    )
    assert ok_log is False

    # 2. Oversized StartSpan (brand-new attribute key + 1 KiB value)
    _, _, ok_span = w.start_span(
        scope,
        "oversize-span",
        attrs={"brand.new.span.key": "Y" * 1024},
    )
    assert ok_span is False

    # 3. Oversized Measurement (brand-new attribute key + 1 KiB value)
    ok_meas = w.record_measurement(
        mref,
        1,
        attrs={"brand.new.metric.key": "Z" * 1024},
    )
    assert ok_meas is False

    # ZERO bytes spilled into Dictionary v2!
    assert w.dict_end() == dict_end_before
    assert w.dict_num_entries() == dict_entries_before

    # Drop counters incremented accurately on all 3 lanes!
    stats = w.stats()
    assert stats["dropped_frames"] == 3
    assert stats["dropped_bytes"] >= 4096
    assert stats["lane_dropped_frames"] == [1, 1, 1]

    # Subsequent valid events still succeed!
    assert w.emit_log(scope, severity_number=9, body="ok")
    _, _, ok_valid_span = w.start_span(scope, "ok-span")
    assert ok_valid_span is True
    assert w.record_measurement(mref, 7) is True

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    assert len(drained["logs"]) == 1
    assert len(drained["spans"]) == 1
    assert len(drained["metrics"]) == 1
    w.shutdown()


def test_security_tlv_max_depth_64_enforced(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "depth.otlp")
    w = native.MmapWriter(mmap_file, service_name="depth-svc", preset="standard")
    scope = w.register_scope("depth", "1.0")

    # Depth 65 MUST be rejected cleanly with ValueError
    deep: object = "leaf"
    for _ in range(65):
        deep = [deep]
    with pytest.raises(ValueError, match="depth"):
        w.emit_log(scope, severity_number=9, body=deep)

    # Depth 10 succeeds and round-trips cleanly
    nested: object = "ok"
    for _ in range(10):
        nested = [nested]
    assert w.emit_log(scope, severity_number=9, body=nested) is True
    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    assert drained["logs"][0]["body"] == nested
    w.shutdown()


# ============================================================================
# 7. Multi-Threaded GIL Release + Clean Shutdown
# ============================================================================


def test_multithreaded_gil_release_and_clean_shutdown(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "mt.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="mt-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("mt", "1.0")
    meter = sdk.meter_provider.get_meter("mt", "1.0")
    logger = sdk.logger_provider.get_logger("mt", "1.0")
    counter = meter.create_counter("mt.ops")

    num_threads = 4
    per_thread = 100
    errors: list[BaseException] = []

    def worker(tid: int) -> None:
        try:
            aset = counter.bind({"worker": tid})
            for i in range(per_thread):
                span = tracer.start_span(
                    f"t{tid}-s{i}", attributes={"worker": tid, "seq": i}
                )
                span.set_status(Status(StatusCode.OK))
                span.end()
                counter.add_bound(1, aset)
                logger.emit(
                    event_name="mt.log",
                    severity_number=SeverityNumber.INFO,
                    body=f"worker {tid} iter {i}",
                    attributes={"worker": tid},
                )
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert reader.stats()["dropped_frames"] == 0

    drained = reader.drain_all(max_frames_per_lane=100000)
    # 3 SpanEvents (StartSpan + SetStatus + EndSpan) per span
    assert len(drained["spans"]) == num_threads * per_thread * 3
    assert len(drained["metrics"]) == num_threads * per_thread
    assert len(drained["logs"]) == num_threads * per_thread


# ============================================================================
# 8. Demo Container Contract Verification (normal mode)
# ============================================================================


def test_demo_script_normal_mode(tmp_path: Path) -> None:
    mmap_file = str(tmp_path / "demo_python.otlp")
    demo_py = Path(__file__).resolve().parent.parent / "demo.py"
    env = os.environ.copy()
    env.update(
        {
            "OTLP_MMAP_FILE": mmap_file,
            "OTLP_MMAP_DEMO_SERVICE": "demo-python",
            "OTLP_MMAP_DEMO_SPANS": "10",
            "OTLP_MMAP_DEMO_METRICS": "20",
            "OTLP_MMAP_DEMO_LOGS": "10",
            "OTLP_MMAP_DEMO_MODE": "normal",
        }
    )
    proc = subprocess.run(
        [sys.executable, str(demo_py)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.returncode == 0

    reader = native.TestReader(mmap_file)
    assert reader.stats()["producer_state"] == native.PRODUCER_STATE_CLOSED
    assert reader.stats()["dropped_frames"] == 0

    drained = reader.drain_all()
    starts = [s for s in drained["spans"] if s["event_kind"] == 1]
    events = [s for s in drained["spans"] if s["event_kind"] == 7]
    ends = [s for s in drained["spans"] if s["event_kind"] == 2]
    assert len(starts) == 10
    assert len(events) == 10
    assert len(ends) == 10
    assert all(e["name"] == "work.done" for e in events)
    assert all(e["status_code"] == 1 for e in ends)

    req_rows = [m for m in drained["metrics"] if m["metric_name"] == "demo.requests"]
    lat_rows = [m for m in drained["metrics"] if m["metric_name"] == "demo.latency_ms"]
    assert len(req_rows) == 20
    assert len(lat_rows) == 20
    assert req_rows[0]["attributes"] == {"demo.lang": "python", "http.method": "GET"}

    assert len(drained["logs"]) == 10
    assert all(l["event_name"] == "demo.log" for l in drained["logs"])
    assert all(l["severity_number"] == 9 for l in drained["logs"])
    assert all(l["body"].startswith("hello from python ") for l in drained["logs"])


def test_metric_array_attributes_interned_and_decoded_as_array(tmp_path: Path) -> None:
    """Array-valued metric attributes must intern into AttributeSet and decode as TLV Arrays."""
    mmap_file = str(tmp_path / "metric_arrays.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="arr-svc", preset="standard")
    meter = sdk.meter_provider.get_meter("arr.meter", "1.0")
    ctr = meter.create_counter("arr.counter")

    attrs = {
        "str_arr": ["one", "two", ""],
        "bool_arr": [True, False, True],
        "int_arr": [-1, 0, 42],
        "float_arr": [-1.5, 0.0, 2.25],
    }
    ctr.add(1, attrs)
    entries_after_first = sdk.client.dict_num_entries()
    # Equivalent tuple/list sequence must hit the same AttributeSet cache entry
    ctr.add(
        2,
        {
            "str_arr": ("one", "two", ""),
            "bool_arr": (True, False, True),
            "int_arr": (-1, 0, 42),
            "float_arr": (-1.5, 0.0, 2.25),
        },
    )
    assert sdk.client.dict_num_entries() == entries_after_first
    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()
    rows = drained["metrics"]
    assert len(rows) == 2
    assert rows[0]["codec_id"] == 0x02
    assert rows[0]["attr_set_ref"] is not None
    assert rows[0]["attr_set_ref"] == rows[1]["attr_set_ref"]
    assert rows[0]["inline_attributes"] == {}

    decoded = rows[0]["attributes"]
    assert decoded["str_arr"] == ["one", "two", ""]
    assert decoded["bool_arr"] == [True, False, True]
    assert all(type(v) is bool for v in decoded["bool_arr"])
    assert decoded["int_arr"] == [-1, 0, 42]
    assert all(type(v) is int for v in decoded["int_arr"])
    assert decoded["float_arr"] == pytest.approx([-1.5, 0.0, 2.25])

    # Also verify Codec 0x02 inline path (cache disabled) still decodes as list, not bytes.
    inline_file = str(tmp_path / "metric_arrays_inline.otlp")
    sdk_inline = OtlpMmapSdk(
        inline_file,
        service_name="arr-inline-svc",
        preset="standard",
        max_cached_attr_sets=0,
    )
    sdk_inline.meter_provider.get_meter("arr.meter").create_counter("arr.inline").add(
        1, {"tags": ["a", "b"], "nums": [1, 2, 3]}
    )
    sdk_inline.shutdown()

    inline_rows = native.TestReader(inline_file).drain_all()["metrics"]
    assert len(inline_rows) == 1
    assert inline_rows[0]["codec_id"] == 0x02
    assert inline_rows[0]["attr_set_ref"] is None
    assert inline_rows[0]["attributes"] == {"tags": ["a", "b"], "nums": [1, 2, 3]}


def test_span_flags_has_is_remote_for_root_local_and_remote_parent(tmp_path: Path) -> None:
    """Root spans emit 0x103 (SAMPLED|RANDOM); children propagate parent SAMPLED & RANDOM bits."""
    mmap_file = str(tmp_path / "span_flags.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="flags-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("flags.tracer", "1.0")

    # 1. Root span (no parent) -> HAS_IS_REMOTE | SAMPLED | RANDOM = 0x103 (259)
    root = tracer.start_span("root-span")
    assert int(root.get_span_context().trace_flags) == 0x03
    root_ctx = trace.set_span_in_context(root)

    # 2. Local child of root (inherits 0x03) -> HAS_IS_REMOTE | SAMPLED | RANDOM = 0x103 (259)
    local_child = tracer.start_span("local-child", context=root_ctx)
    assert int(local_child.get_span_context().trace_flags) == 0x03
    local_child.end()
    root.end()

    # 3. Remote parent with SAMPLED only (0x01) -> HAS_IS_REMOTE | IS_REMOTE | SAMPLED = 0x301 (769)
    remote_parent = SpanContext(
        trace_id=0x0102030405060708090A0B0C0D0E0F10,
        span_id=0x0102030405060708,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    remote_ctx = trace.set_span_in_context(trace.NonRecordingSpan(remote_parent))
    remote_child = tracer.start_span("remote-child", context=remote_ctx)
    assert int(remote_child.get_span_context().trace_flags) == 0x01
    remote_child.end()

    # 4. Local parent with SAMPLED only (0x01) -> does NOT fabricate RANDOM (0x02)
    local_01_parent = SpanContext(
        trace_id=0x1112131415161718191A1B1C1D1E1F20,
        span_id=0x1112131415161718,
        is_remote=False,
        trace_flags=TraceFlags(0x01),
    )
    local_01_child = tracer.start_span(
        "local-0x01-child",
        context=trace.set_span_in_context(trace.NonRecordingSpan(local_01_parent)),
    )
    assert int(local_01_child.get_span_context().trace_flags) == 0x01
    local_01_child.end()

    # 5. Remote parent with SAMPLED | RANDOM (0x03) -> 0x303 (771)
    remote_03_parent = SpanContext(
        trace_id=0x2122232425262728292A2B2C2D2E2F30,
        span_id=0x2122232425262728,
        is_remote=True,
        trace_flags=TraceFlags(0x03),
    )
    remote_03_child = tracer.start_span(
        "remote-0x03-child",
        context=trace.set_span_in_context(trace.NonRecordingSpan(remote_03_parent)),
    )
    assert int(remote_03_child.get_span_context().trace_flags) == 0x03
    remote_03_child.end()

    # 6. Unsampled local parent (0x00) -> MUST NOT force SAMPLED (0x01) -> 0x100 (256)
    unsampled_00_parent = SpanContext(
        trace_id=0x3132333435363738393A3B3C3D3E3F40,
        span_id=0x3132333435363738,
        is_remote=False,
        trace_flags=TraceFlags(0x00),
    )
    unsampled_00_child = tracer.start_span(
        "unsampled-local-0x00",
        context=trace.set_span_in_context(trace.NonRecordingSpan(unsampled_00_parent)),
    )
    assert int(unsampled_00_child.get_span_context().trace_flags) == 0x00
    assert not unsampled_00_child.get_span_context().trace_flags.sampled
    unsampled_00_child.end()

    # 7. Unsampled + RANDOM remote parent (0x02) -> preserves 0x02 without forcing SAMPLED -> 0x302 (770)
    unsampled_02_parent = SpanContext(
        trace_id=0x4142434445464748494A4B4C4D4E4F50,
        span_id=0x4142434445464748,
        is_remote=True,
        trace_flags=TraceFlags(0x02),
    )
    unsampled_02_child = tracer.start_span(
        "unsampled-remote-0x02",
        context=trace.set_span_in_context(trace.NonRecordingSpan(unsampled_02_parent)),
    )
    assert int(unsampled_02_child.get_span_context().trace_flags) == 0x02
    assert not unsampled_02_child.get_span_context().trace_flags.sampled
    unsampled_02_child.end()

    sdk.shutdown()

    starts = {
        ev["name"]: ev
        for ev in native.TestReader(mmap_file).drain_all()["spans"]
        if ev["event_kind"] == 1
    }
    assert starts["root-span"]["flags"] == 0x103
    assert starts["local-child"]["flags"] == 0x103
    assert starts["remote-child"]["flags"] == 0x301
    assert starts["local-0x01-child"]["flags"] == 0x101
    assert starts["remote-0x03-child"]["flags"] == 0x303
    assert starts["unsampled-local-0x00"]["flags"] == 0x100
    assert starts["unsampled-remote-0x02"]["flags"] == 0x302


def test_observable_instruments_set_is_asynchronous_flag(tmp_path: Path) -> None:
    """All observable instruments must register MetricRef with is_async=True (agg_flags bit 0x04)."""
    mmap_file = str(tmp_path / "async_flags.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="async-flag-svc", preset="standard")
    meter = sdk.meter_provider.get_meter("async.flag.meter", "1.0")

    sync_gauge = meter.create_gauge("sync.gauge")
    sync_counter = meter.create_counter("sync.counter")
    sync_updown = meter.create_up_down_counter("sync.updown")
    async_gauge = meter.create_observable_gauge(
        "async.gauge",
        callbacks=[lambda _opts: [Observation(10, {"host": "a"})]],
    )
    async_counter = meter.create_observable_counter(
        "async.counter",
        callbacks=[lambda _opts: [Observation(20, {"host": "a"})]],
    )
    async_updown = meter.create_observable_up_down_counter(
        "async.updown",
        callbacks=[lambda _opts: [Observation(-5, {"host": "a"})]],
    )
    # Verify post-fork re-registration kwargs preserve is_async=True
    assert async_gauge._register_kwargs is not None
    assert async_gauge._register_kwargs.get("is_async") is True
    assert async_counter._register_kwargs is not None
    assert async_counter._register_kwargs.get("is_async") is True
    assert async_updown._register_kwargs is not None
    assert async_updown._register_kwargs.get("is_async") is True
    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    assert reader.dict_get_metric_ref(async_gauge.metric_ref)["is_async"] is True
    assert reader.dict_get_metric_ref(async_counter.metric_ref)["is_async"] is True
    assert reader.dict_get_metric_ref(async_updown.metric_ref)["is_async"] is True
    assert reader.dict_get_metric_ref(sync_gauge.metric_ref)["is_async"] is False
    assert reader.dict_get_metric_ref(sync_counter.metric_ref)["is_async"] is False
    assert reader.dict_get_metric_ref(sync_updown.metric_ref)["is_async"] is False


def test_record_exception_emits_exception_escaped(tmp_path: Path) -> None:
    """Span.record_exception must emit exception.escaped ('False' / 'True') matching OTel Python SDK."""
    mmap_file = str(tmp_path / "record_exception_escaped.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="exc-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("exc.tracer", "1.0")

    span = tracer.start_span("exc-span")
    span.record_exception(RuntimeError("handled"))
    span.record_exception(ValueError("escaped-err"), escaped=True)
    span.end()
    sdk.shutdown()

    exc_events = [
        ev
        for ev in native.TestReader(mmap_file).drain_all()["spans"]
        if ev["event_kind"] == 7 and ev["name"] == "exception"
    ]
    assert len(exc_events) == 2
    assert exc_events[0]["attributes"]["exception.type"] == "RuntimeError"
    assert exc_events[0]["attributes"]["exception.message"] == "handled"
    assert exc_events[0]["attributes"]["exception.escaped"] == "False"
    assert exc_events[1]["attributes"]["exception.type"] == "ValueError"
    assert exc_events[1]["attributes"]["exception.message"] == "escaped-err"
    assert exc_events[1]["attributes"]["exception.escaped"] == "True"


def test_metrics_ambient_exemplar_capture_and_precedence(tmp_path: Path) -> None:
    """Sync instruments capture ambient active SpanContext when context= is omitted (#179)."""
    mmap_file = str(tmp_path / "ambient_exemplars.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="ambient-ex-svc", preset="standard")
    tracer = sdk.tracer_provider.get_tracer("ambient.tracer", "1.0")
    meter = sdk.meter_provider.get_meter("ambient.meter", "1.0")

    counter = meter.create_counter("ex.counter")
    updown = meter.create_up_down_counter("ex.updown")
    hist = meter.create_histogram("ex.hist")
    gauge = meter.create_gauge("ex.gauge")
    meter.create_observable_gauge(
        "ex.async_gauge",
        callbacks=[lambda _opts: [Observation(7.0, {"src": "async"})]],
    )

    # 1. Recording outside any active span emits cleanly with no exemplar span context.
    counter.add(1, {"phase": "outside"})
    updown.add(2, {"phase": "outside"})
    hist.record(3.5, {"phase": "outside"})
    gauge.set(4.0, {"phase": "outside"})

    # 2. Recording inside start_as_current_span WITHOUT context= captures ambient SpanContext
    #    for all 4 synchronous instrument types, and explicit context= takes precedence.
    explicit_sc = SpanContext(
        trace_id=0x11223344556677889900AABBCCDDEEFF,
        span_id=0x0102030405060708,
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    explicit_ctx = trace.set_span_in_context(NonRecordingSpan(explicit_sc), Context())

    with tracer.start_as_current_span("ambient-op") as span:
        ambient_sc = span.get_span_context()

        counter.add(10, {"phase": "ambient"})
        updown.add(-5, {"phase": "ambient"})
        hist.record(42.5, {"phase": "ambient"})
        gauge.set(99.0, {"phase": "ambient"})

        # Explicit context= overrides ambient span context.
        counter.add(11, {"phase": "explicit"}, context=explicit_ctx)
        updown.add(6, {"phase": "explicit"}, context=explicit_ctx)
        hist.record(12.25, {"phase": "explicit"}, context=explicit_ctx)
        gauge.set(88.0, {"phase": "explicit"}, context=explicit_ctx)

        # Explicit empty Context() suppresses ambient span capture.
        counter.add(12, {"phase": "explicit_empty"}, context=Context())

        # Async collection triggered while a span is active must NOT attach ambient span.
        sdk.meter_provider.collect()

    # 3. Ambient unsampled valid SpanContext preserves trace_id, span_id, and unsampled trace_flags
    #    so collector-side ExemplarFilter::AlwaysOn vs TraceBased works accurately.
    unsampled_sc = SpanContext(
        trace_id=0xAABBCCDDEEFF00112233445566778899,
        span_id=0x0A0B0C0D0E0F1011,
        is_remote=False,
        trace_flags=TraceFlags(0),
    )
    with trace.use_span(NonRecordingSpan(unsampled_sc), end_on_exit=False):
        counter.add(13, {"phase": "ambient_unsampled"})

    sdk.shutdown()

    rows = native.TestReader(mmap_file).drain_all()["metrics"]
    by_key = {(r["metric_name"], r["attributes"].get("phase")): r for r in rows}

    # Outside any span -> no span_context
    for name in ("ex.counter", "ex.updown", "ex.hist", "ex.gauge"):
        assert by_key[(name, "outside")]["span_context"] is None

    # Inside ambient active span -> captures ambient trace_id, span_id, and SAMPLED flag
    for name in ("ex.counter", "ex.updown", "ex.hist", "ex.gauge"):
        sc = by_key[(name, "ambient")]["span_context"]
        assert sc is not None, f"{name} did not capture ambient SpanContext"
        assert sc["trace_id"] == ambient_sc.trace_id
        assert sc["span_id"] == ambient_sc.span_id
        assert (sc["flags"] & 0x01) == 0x01

    # Explicit context= takes precedence over ambient active span
    for name in ("ex.counter", "ex.updown", "ex.hist", "ex.gauge"):
        sc = by_key[(name, "explicit")]["span_context"]
        assert sc is not None, f"{name} missing explicit SpanContext"
        assert sc["trace_id"] == explicit_sc.trace_id
        assert sc["span_id"] == explicit_sc.span_id
        assert (sc["flags"] & 0x01) == 0x01

    # Explicit empty Context() suppresses ambient span capture
    assert by_key[("ex.counter", "explicit_empty")]["span_context"] is None

    # Ambient unsampled SpanContext is preserved with SAMPLED bit unset (0)
    unsampled_row_sc = by_key[("ex.counter", "ambient_unsampled")]["span_context"]
    assert unsampled_row_sc is not None
    assert unsampled_row_sc["trace_id"] == unsampled_sc.trace_id
    assert unsampled_row_sc["span_id"] == unsampled_sc.span_id
    assert (unsampled_row_sc["flags"] & 0x01) == 0

    # Async observations collected inside an active span do not inherit ambient span
    async_rows = [r for r in rows if r["metric_name"] == "ex.async_gauge"]
    assert len(async_rows) >= 1
    assert all(r["span_context"] is None for r in async_rows)


def test_log_timestamps_consistent_all_four_combinations(tmp_path: Path) -> None:
    """Unspecified log Timestamp / ObservedTimestamp must be populated consistently."""
    mmap_file = str(tmp_path / "log_timestamps.otlp")
    sdk = OtlpMmapSdk(mmap_file, service_name="log-ts-svc", preset="standard")
    logger = sdk.logger_provider.get_logger("log.ts", "1.0")

    explicit_ts = 1_700_000_000_111_000_000
    explicit_obs = 1_700_000_000_222_000_000

    before = time.time_ns()

    # 1. Neither specified -> single emit-time clock read for both
    logger.emit(event_name="ts.neither", body="neither")
    # 2. Timestamp only -> preserve Timestamp, populate ObservedTimestamp = now
    logger.emit(event_name="ts.only", timestamp=explicit_ts, body="ts-only")
    # 3. ObservedTimestamp only -> populate Timestamp = now, preserve ObservedTimestamp
    logger.emit(event_name="obs.only", observed_timestamp=explicit_obs, body="obs-only")
    # 4. Both specified -> preserve both untouched
    logger.emit(
        event_name="ts.both",
        timestamp=explicit_ts,
        observed_timestamp=explicit_obs,
        body="both",
    )

    after = time.time_ns()
    sdk.shutdown()

    logs = native.TestReader(mmap_file).drain_all()["logs"]
    assert len(logs) == 4
    by_name = {entry["event_name"]: entry for entry in logs}

    neither = by_name["ts.neither"]
    assert before <= neither["time_unix_nano"] <= after
    assert neither["observed_time_unix_nano"] == neither["time_unix_nano"]

    ts_only = by_name["ts.only"]
    assert ts_only["time_unix_nano"] == explicit_ts
    assert before <= ts_only["observed_time_unix_nano"] <= after

    obs_only = by_name["obs.only"]
    assert before <= obs_only["time_unix_nano"] <= after
    assert obs_only["observed_time_unix_nano"] == explicit_obs

    both = by_name["ts.both"]
    assert both["time_unix_nano"] == explicit_ts
    assert both["observed_time_unix_nano"] == explicit_obs
