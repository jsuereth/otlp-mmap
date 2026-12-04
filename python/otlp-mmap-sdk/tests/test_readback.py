import os
import tempfile
import pytest

import otlp_mmap_internal
from opentelemetry import trace
from opentelemetry._logs import LogRecord, SeverityNumber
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
from otlp_mmap_sdk.logs import MmapLoggerProvider
from otlp_mmap_sdk.metrics import DEFAULT_HISTOGRAM_BUCKET_BOUNDARIES, MmapMeterProvider
from otlp_mmap_sdk.trace import MmapTracerProvider


@pytest.fixture
def mmap_file():
    f = tempfile.NamedTemporaryFile(delete=False)
    path = f.name
    f.close()
    yield path
    try:
        os.remove(path)
    except OSError:
        pass


def _drain_span_events(reader):
    events = []
    while True:
        ev = reader.read_span_event()
        if not ev:
            break
        events.append(ev)
    return events


def _drain_measurements(reader):
    items = []
    while True:
        m = reader.read_measurement()
        if not m:
            break
        items.append(m)
    return items


def _drain_events(reader):
    items = []
    while True:
        ev = reader.read_event()
        if not ev:
            break
        items.append(ev)
    return items


def test_readback_nested_spans_and_trace_state(mmap_file):
    provider = MmapTracerProvider(
        mmap_file,
        resource_attributes={"service.name": "svc", "service.tags": ["a", "b"]},
        resource_schema_url="https://opentelemetry.io/schemas/1.26.0",
    )
    tracer = provider.get_tracer(
        "my.tracer",
        "2.0.0",
        schema_url="https://opentelemetry.io/schemas/1.27.0",
        attributes={"scope.k": "scope.v"},
    )

    remote_parent_ctx = SpanContext(
        trace_id=0x11223344556677889900AABBCCDDEEFF,
        span_id=0x0102030405060708,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=TraceState([("vendor", "val1"), ("other", "val2")]),
    )
    parent_context = trace.set_span_in_context(NonRecordingSpan(remote_parent_ctx))

    with tracer.start_as_current_span(
        "parent-span",
        context=parent_context,
        kind=SpanKind.SERVER,
        attributes={"init": True, "nested": {"x": [1, 2]}},
    ) as parent:
        with tracer.start_as_current_span("child-span", kind=SpanKind.INTERNAL) as child:
            assert child.get_span_context().trace_id == remote_parent_ctx.trace_id
            assert child.get_span_context().trace_state == remote_parent_ctx.trace_state

    reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
    events = _drain_span_events(reader)
    starts = [e for e in events if e["event_type"] == "start"]
    assert len(starts) == 2

    p_start, c_start = starts
    assert p_start["start"]["name"] == "parent-span"
    assert p_start["trace_id"] == remote_parent_ctx.trace_id.to_bytes(16, "big")
    assert p_start["start"]["parent_span_id"] == remote_parent_ctx.span_id.to_bytes(8, "big")
    assert p_start["start"]["trace_state"] == "vendor=val1,other=val2"
    # Remote parent => flags has SAMPLED (0x1) | HAS_IS_REMOTE (0x100) | IS_REMOTE (0x200)
    assert p_start["start"]["flags"] == 0x301
    assert p_start["start"]["attributes"] == {"init": True, "nested": {"x": [1, 2]}}

    assert c_start["start"]["name"] == "child-span"
    assert c_start["trace_id"] == p_start["trace_id"]
    assert c_start["start"]["parent_span_id"] == p_start["span_id"]
    assert c_start["start"]["trace_state"] == "vendor=val1,other=val2"
    # Local parent => flags has SAMPLED (0x1) | HAS_IS_REMOTE (0x100)
    assert c_start["start"]["flags"] == 0x101

    # Verify scope and resource schema_url
    scope_info = reader.read_scope(p_start["scope_ref"])
    assert scope_info["name"] == "my.tracer"
    assert scope_info["version"] == "2.0.0"
    assert scope_info["schema_url"] == "https://opentelemetry.io/schemas/1.27.0"
    assert scope_info["attributes"] == {"scope.k": "scope.v"}

    res_info = reader.read_resource(scope_info["resource_ref"])
    assert res_info["schema_url"] == "https://opentelemetry.io/schemas/1.26.0"
    assert res_info["attributes"] == {"service.name": "svc", "service.tags": ["a", "b"]}

    provider.shutdown()


def test_readback_span_lifecycle_status_links_events_and_exceptions(mmap_file):
    # Configure a larger spans_buffer_size security boundary so full Python stacktraces fit inline.
    provider = MmapTracerProvider(mmap_file, spans_buffer_size=4096)
    tracer = provider.get_tracer("lifecycle.tracer")

    link_ctx = SpanContext(
        trace_id=0xAAAABBBBCCCCDDDD1111222233334444,
        span_id=0x1122334455667788,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=TraceState([("lk", "lv")]),
    )

    span = tracer.start_span(
        "orig-name",
        links=[Link(link_ctx, {"from": "start"})],
    )
    assert span.is_recording() is True
    span.update_name("updated-name")
    span.set_attribute("k1", "v1")
    span.set_attributes({"k2": 123, "k3": False})
    span.add_event("custom.event", {"step": 1, "tags": ["x", "y"]}, timestamp=55555)
    span.add_link(link_ctx, {"from": "add_link"})

    # Test OTel status precedence:
    # 1. Setting UNSET is ignored
    span.set_status(Status(StatusCode.UNSET))
    # 2. Setting ERROR succeeds
    span.set_status(Status(StatusCode.ERROR, "err1"))
    # 3. Setting UNSET after ERROR is ignored
    span.set_status(Status(StatusCode.UNSET))
    # 4. Setting OK overwrites ERROR (description ignored for OK)
    span.set_status(Status(StatusCode.OK, "ignored"))
    # 5. Setting ERROR after OK is ignored
    span.set_status(Status(StatusCode.ERROR, "err2"))

    # Record exception (including escaped=True; stored inline within spans_buffer_size=4096)
    try:
        raise RuntimeError("something broke")
    except RuntimeError as exc:
        span.record_exception(exc, attributes={"extra": "ctx"}, timestamp=66666, escaped=True)

    span.end(end_time=99999)
    assert span.is_recording() is False

    # Post-end mutations must be ignored
    span.update_name("post-end-name")
    span.set_attribute("post", "ignored")
    span.add_event("post-end-event")
    span.set_status(Status(StatusCode.ERROR, "post-end"))
    span.end(end_time=100000)

    reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
    events = _drain_span_events(reader)
    types = [e["event_type"] for e in events]
    assert types == [
        "start",
        "link",
        "name",
        "attributes",
        "attributes",
        "add_event",
        "link",
        "set_status",  # ERROR
        "set_status",  # OK
        "add_event",  # exception
        "end",
    ]

    assert events[1]["link"]["links"][0]["attributes"] == {"from": "start"}
    assert events[1]["link"]["links"][0]["trace_state"] == "lk=lv"
    assert events[2]["name"]["name"] == "updated-name"
    assert events[3]["attributes"]["attributes"] == {"k1": "v1"}
    assert events[4]["attributes"]["attributes"] == {"k2": 123, "k3": False}
    assert events[4]["attributes"]["attributes"]["k3"] is False
    assert events[5]["add_event"]["name"] == "custom.event"
    assert events[5]["add_event"]["time_unix_nano"] == 55555
    assert events[5]["add_event"]["attributes"] == {"step": 1, "tags": ["x", "y"]}
    assert events[6]["link"]["links"][0]["attributes"] == {"from": "add_link"}

    assert events[7]["set_status"]["status"] == {"code": 2, "message": "err1"}
    assert events[8]["set_status"]["status"] == {"code": 1, "message": ""}

    exc_ev = events[9]["add_event"]
    assert exc_ev["name"] == "exception"
    assert exc_ev["time_unix_nano"] == 66666
    assert exc_ev["attributes"]["exception.type"] == "RuntimeError"
    assert exc_ev["attributes"]["exception.message"] == "something broke"
    assert "RuntimeError: something broke" in exc_ev["attributes"]["exception.stacktrace"]
    assert exc_ev["attributes"]["exception.escaped"] is True
    assert exc_ev["attributes"]["extra"] == "ctx"

    end_ev = events[10]["end"]
    assert end_ev["end_time_unix_nano"] == 99999
    assert end_ev["status"] == {"code": 1, "message": ""}

    # Ensure span.add_event did NOT write to the log/events ring buffer
    assert _drain_events(reader) == []


def test_readback_span_escaped_exception(mmap_file):
    provider = MmapTracerProvider(mmap_file, spans_buffer_size=4096)
    tracer = provider.get_tracer("exc.tracer")

    with pytest.raises(KeyError):
        with tracer.start_as_current_span("failing-span"):
            raise KeyError("missing")

    reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
    events = _drain_span_events(reader)
    exc_events = [e for e in events if e["event_type"] == "add_event" and e["add_event"]["name"] == "exception"]
    assert len(exc_events) == 1
    assert exc_events[0]["add_event"]["attributes"]["exception.type"] == "KeyError"
    assert exc_events[0]["add_event"]["attributes"]["exception.message"] == "'missing'"
    assert "KeyError: 'missing'" in exc_events[0]["add_event"]["attributes"]["exception.stacktrace"]

    end_events = [e for e in events if e["event_type"] == "end"]
    assert len(end_events) == 1
    assert end_events[0]["end"]["status"]["code"] == 2


def test_readback_metrics_int_float_gauge_histogram_and_exemplars(mmap_file):
    tracer_provider = MmapTracerProvider(mmap_file)
    meter_provider = MmapMeterProvider(mmap_file)
    try:
        tracer = tracer_provider.get_tracer("metrics.tracer")
        meter = meter_provider.get_meter(
            "my.meter",
            version="1.2.3",
            schema_url="https://opentelemetry.io/schemas/1.28.0",
        )
        counter = meter.create_counter("my.counter", unit="1", description="Counter desc")
        gauge = meter.create_gauge("my.gauge", unit="ms", description="Gauge desc")
        hist_default = meter.create_histogram("my.hist.default")
        hist_custom = meter.create_histogram(
            "my.hist.custom",
            explicit_bucket_boundaries_advisory=[0.1, 0.5, 1.0],
        )

        # Outside span: no exemplar span_context
        counter.add(10, {"kind": "int"})
        counter.add(-5, {"kind": "ignored"})  # Negative ignored for monotonic counter
        counter.add(2.5, {"kind": "float"})

        # Inside active sampled span: exemplar span_context attached!
        with tracer.start_as_current_span("metric-span") as span:
            expected_sc = span.get_span_context()
            gauge.set(42, {"g": "int"})
            gauge.set(3.5, {"g": "float"})
            hist_default.record(12.5, {"h": "default"})
            hist_custom.record(0.25, {"h": "custom"})

        reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
        measurements = _drain_measurements(reader)
        assert len(measurements) == 6

        # 1. Counter int
        assert measurements[0]["value"] == 10 and type(measurements[0]["value"]) is int
        assert measurements[0]["attributes"] == {"kind": "int"}
        assert measurements[0]["span_context"] is None

        # 2. Counter float
        assert measurements[1]["value"] == 2.5 and type(measurements[1]["value"]) is float
        assert measurements[1]["attributes"] == {"kind": "float"}
        assert measurements[1]["span_context"] is None

        # 3. Sync gauge int with exemplar
        assert measurements[2]["value"] == 42 and type(measurements[2]["value"]) is int
        assert measurements[2]["span_context"]["trace_id"] == expected_sc.trace_id.to_bytes(16, "big")
        assert measurements[2]["span_context"]["span_id"] == expected_sc.span_id.to_bytes(8, "big")
        assert measurements[2]["span_context"]["flags"] == 1

        # 4. Sync gauge float with exemplar
        assert measurements[3]["value"] == 3.5 and type(measurements[3]["value"]) is float
        assert measurements[3]["span_context"]["trace_id"] == expected_sc.trace_id.to_bytes(16, "big")

        # Verify metric definitions & scope schema_url
        counter_def = reader.read_metric(measurements[0]["metric_ref"])
        assert counter_def["name"] == "my.counter"
        assert counter_def["description"] == "Counter desc"
        assert counter_def["unit"] == "1"

        gauge_def = reader.read_metric(measurements[2]["metric_ref"])
        assert gauge_def["name"] == "my.gauge"
        assert gauge_def["aggregation"] == {"gauge": {}}

        hist_def = reader.read_metric(measurements[4]["metric_ref"])
        assert hist_def["aggregation"]["histogram"]["bucket_boundaries"] == DEFAULT_HISTOGRAM_BUCKET_BOUNDARIES

        hist_custom_def = reader.read_metric(measurements[5]["metric_ref"])
        assert hist_custom_def["aggregation"]["histogram"]["bucket_boundaries"] == [0.1, 0.5, 1.0]

        scope_def = reader.read_scope(counter_def["instrumentation_scope_ref"])
        assert scope_def["schema_url"] == "https://opentelemetry.io/schemas/1.28.0"
    finally:
        meter_provider.shutdown()
        tracer_provider.shutdown()


def test_readback_logs_body_event_name_and_observed_timestamp(mmap_file):
    # Configure events_buffer_size=2048 so the 1024-byte body fits inline without spilling.
    provider = MmapLoggerProvider(mmap_file, events_buffer_size=2048)
    try:
        logger = provider.get_logger(
            "my.logger",
            version="3.0",
            schema_url="https://opentelemetry.io/schemas/1.29.0",
        )

        assert logger.enabled() is True

        # Plain log record (body must NOT overwrite event_name)
        r1 = LogRecord(
            timestamp=1000001,
            observed_timestamp=1000099,
            trace_id=0x0102030405060708090A0B0C0D0E0F10,
            span_id=0x1112131415161718,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            severity_text="WARN",
            severity_number=SeverityNumber.WARN,
            body="disk almost full",
            attributes={"disk": "/dev/sda1", "pct": 92.5},
        )
        logger.emit(r1)

        # Structured body with explicit event_name
        r2 = LogRecord(
            timestamp=2000001,
            observed_timestamp=2000050,
            trace_id=0,
            span_id=0,
            trace_flags=None,
            severity_text="INFO",
            severity_number=SeverityNumber.INFO,
            body={"action": "purchase", "items": [1, 2], "ok": True},
            attributes={"env": "prod"},
        )
        r2.event_name = "checkout.completed"
        logger.emit(r2)

        # Keyword-arg emit with large body (fits inline within configured events_buffer_size=2048)
        large_body = "x" * 1024
        logger.emit(
            timestamp=3000001,
            observed_timestamp=3000050,
            severity_number=SeverityNumber.ERROR,
            severity_text="ERROR",
            body=large_body,
            event_name="large.payload",
            attributes={"size": 1024},
        )

        reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
        events = _drain_events(reader)
        assert len(events) == 3

        e1, e2, e3 = events
        assert e1["event_name"] == ""
        assert e1["body"] == "disk almost full"
        assert e1["time_unix_nano"] == 1000001
        assert e1["observed_time_unix_nano"] == 1000099
        assert e1["severity_number"] == int(SeverityNumber.WARN.value)
        assert e1["severity_text"] == "WARN"
        assert e1["attributes"] == {"disk": "/dev/sda1", "pct": 92.5}
        assert e1["span_context"] == {
            "trace_id": (0x0102030405060708090A0B0C0D0E0F10).to_bytes(16, "big"),
            "span_id": (0x1112131415161718).to_bytes(8, "big"),
            "flags": 1,
        }

        assert e2["event_name"] == "checkout.completed"
        assert e2["body"] == {"action": "purchase", "items": [1, 2], "ok": True}
        assert e2["observed_time_unix_nano"] == 2000050
        assert e2["span_context"] is None

        assert e3["event_name"] == "large.payload"
        assert e3["body"] == large_body
        assert e3["observed_time_unix_nano"] == 3000050
        assert e3["attributes"] == {"size": 1024}

        scope_info = reader.read_scope(e1["scope_ref"])
        assert scope_info["name"] == "my.logger"
        assert scope_info["version"] == "3.0"
        assert scope_info["schema_url"] == "https://opentelemetry.io/schemas/1.29.0"
    finally:
        provider.shutdown()
        assert logger.enabled() is False


def test_oversized_events_dropped_without_dictionary_spill(mmap_file):
    # Strict 256-byte security boundary on both logs and spans ring buffers.
    logger_provider = MmapLoggerProvider(
        mmap_file,
        events_buffer_size=256,
        spans_buffer_size=256,
    )
    tracer_provider = MmapTracerProvider(mmap_file)
    try:
        logger = logger_provider.get_logger("boundary.logger")
        tracer = tracer_provider.get_tracer("boundary.tracer")

        # Intern all keys first, then snapshot file size to verify oversized payloads never spill
        # into the dictionary.
        logger.emit(
            timestamp=1,
            severity_number=SeverityNumber.INFO,
            severity_text="INFO",
            body="ok-before",
            event_name="small.event",
            attributes={"k": "v"},
        )
        file_size_before = os.path.getsize(mmap_file)

        # Oversized log body (> 256B) must be dropped cleanly without growing the dictionary.
        logger.emit(
            timestamp=2,
            severity_number=SeverityNumber.ERROR,
            severity_text="ERROR",
            body="Z" * 8192,
            event_name="small.event",
            attributes={"k": "v"},
        )
        # Subsequent normal event must still succeed (ring buffer not wedged).
        logger.emit(
            timestamp=3,
            severity_number=SeverityNumber.INFO,
            severity_text="INFO",
            body="ok-after",
            event_name="small.event",
            attributes={"k": "v"},
        )

        # Oversized span event (> 256B) must also be dropped cleanly without dictionary spill.
        span = tracer.start_span("small-span")
        span.add_event("huge.event", {"k": "Y" * 8192}, timestamp=10)
        span.end(end_time=20)

        assert os.path.getsize(mmap_file) == file_size_before
        assert logger_provider._exporter.dropped_oversized_events() == 2

        reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
        log_events = _drain_events(reader)
        assert [e["body"] for e in log_events] == ["ok-before", "ok-after"]

        span_events = _drain_span_events(reader)
        assert [e["event_type"] for e in span_events] == ["start", "end"]
    finally:
        logger_provider.shutdown()
        tracer_provider.shutdown()


def test_span_attributes_split_across_events_within_security_boundary(mmap_file):
    # Tight 128-byte slot limit forces multi-attribute writes to split across multiple
    # UpdateAttributes events, while dropping any single attribute that alone exceeds 128B.
    provider = MmapTracerProvider(mmap_file, spans_buffer_size=128)
    try:
        tracer = provider.get_tracer("split.tracer")
        span = tracer.start_span(
            "split-span",
            attributes={
                "a1": "1" * 40,
                "a2": "2" * 40,
                "a3": "3" * 40,
            },
        )
        span.set_attributes(
            {
                "b1": "4" * 40,
                "b2": "5" * 40,
                "too_big": "X" * 200,
            }
        )
        span.end(end_time=500)

        assert provider._exporter.dropped_oversized_events() == 1

        reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
        events = _drain_span_events(reader)
        assert events[0]["event_type"] == "start"
        assert events[-1]["event_type"] == "end"

        attr_events = [e for e in events if e["event_type"] == "attributes"]
        assert len(attr_events) >= 3  # split into multiple smaller events

        merged = dict(events[0]["start"]["attributes"])
        total_dropped = 0
        for ev in attr_events:
            merged.update(ev["attributes"]["attributes"])
            total_dropped += ev["attributes"]["dropped_attributes_count"]

        assert merged == {
            "a1": "1" * 40,
            "a2": "2" * 40,
            "a3": "3" * 40,
            "b1": "4" * 40,
            "b2": "5" * 40,
        }
        assert total_dropped == 1
    finally:
        provider.shutdown()


def test_max_attribute_value_length_truncates_strings(mmap_file):
    provider = MmapTracerProvider(mmap_file, max_attribute_value_length=16)
    try:
        tracer = provider.get_tracer("trunc.tracer")
        span = tracer.start_span("trunc-span", attributes={"msg": "abcdefghijklmnopqrstuvwxyz"})
        span.end(end_time=100)

        reader = otlp_mmap_internal.create_test_otlp_mmap_reader(mmap_file)
        events = _drain_span_events(reader)
        assert events[0]["start"]["attributes"]["msg"] == "abcdefghijklmnop"
    finally:
        provider.shutdown()
