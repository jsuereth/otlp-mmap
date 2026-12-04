import pytest
import tempfile
import os
from opentelemetry._logs import LogRecord
from opentelemetry.metrics import Observation
from opentelemetry.trace import Link, SpanContext, Status, StatusCode, TraceFlags, TraceState
from otlp_mmap_sdk.metrics import MmapMeterProvider
from otlp_mmap_sdk.trace import MmapTracerProvider
from otlp_mmap_sdk.logs import MmapLoggerProvider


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


def test_metrics(mmap_file):
    provider = MmapMeterProvider(mmap_file)
    try:
        meter = provider.get_meter("my.meter", version="1.0", schema_url="https://example.com/s")
        counter = meter.create_counter("my.counter", unit="1", description="A counter")
        counter.add(10, {"attr": "val"})
        counter.add(1.5, {"attr": "val"})

        ud = meter.create_up_down_counter("my.ud")
        ud.add(-5, {"attr": "val"})

        gauge = meter.create_gauge("my.gauge", unit="C", description="Temp")
        gauge.set(22.5, {"room": "lab"})
        gauge.set(23, {"room": "lab"})

        hist = meter.create_histogram(
            "my.hist",
            explicit_bucket_boundaries_advisory=[1.0, 10.0, 100.0],
        )
        hist.record(42.0, {"route": "/api"})
        assert provider.force_flush() is True
    finally:
        provider.shutdown()


def test_async_metrics(mmap_file):
    provider = MmapMeterProvider(mmap_file)
    try:
        meter = provider.get_meter("my.meter")

        def observable_callback(options):
            yield Observation(42, {"async": "true"})

        meter.create_observable_counter("my.async.counter", callbacks=[observable_callback])
        meter.create_observable_gauge("my.async.gauge", callbacks=[observable_callback])
        meter.create_observable_up_down_counter("my.async.ud", callbacks=[observable_callback])

        assert provider.force_flush() is True
    finally:
        provider.shutdown()


def test_tracing(mmap_file):
    provider = MmapTracerProvider(mmap_file)
    try:
        tracer = provider.get_tracer("my.tracer", "1.0", schema_url="https://example.com/s")
        link_ctx = SpanContext(
            trace_id=0x12345678901234567890123456789012,
            span_id=0x1234567890123456,
            is_remote=True,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            trace_state=TraceState([("k", "v")]),
        )
        with tracer.start_as_current_span(
            "parent-span",
            links=[Link(link_ctx, {"link_attr": "x"})],
        ) as parent:
            assert parent.is_recording() is True
            parent.update_name("renamed-parent")
            parent.set_attribute("key", "value")
            parent.set_attributes({"count": 3, "ok": True})
            parent.add_event("something happened", {"detail": [1, 2]})
            parent.add_link(link_ctx, {"added_later": True})
            parent.set_status(Status(StatusCode.ERROR, "transient"))
            parent.set_status(Status(StatusCode.OK))
            try:
                raise ValueError("boom")
            except ValueError as exc:
                parent.record_exception(exc, escaped=False)

            with tracer.start_as_current_span("child-span") as child:
                assert child.get_span_context().trace_id == parent.get_span_context().trace_id

        assert parent.is_recording() is False
        assert provider.force_flush() is True
    finally:
        provider.shutdown()


def test_logging(mmap_file):
    provider = MmapLoggerProvider(mmap_file)
    try:
        logger = provider.get_logger("my.logger", "1.0", schema_url="https://example.com/s")

        record = LogRecord(
            timestamp=123456789,
            observed_timestamp=123456999,
            trace_id=0,
            span_id=0,
            trace_flags=None,
            severity_text="INFO",
            severity_number=9,
            body="hello",
            attributes={"a": "b"},
        )
        logger.emit(record)
        assert provider.force_flush() is True
    finally:
        provider.shutdown()
