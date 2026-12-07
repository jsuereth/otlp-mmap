#!/usr/bin/env python3
"""OTLP-MMAP v2 Python Polyglot Demo Producer.

Honors the normative Polyglot Demo Container Contract:
  - OTLP_MMAP_FILE (default /otlp/export/telemetry.otlp)
  - OTLP_MMAP_DEMO_SERVICE (default demo-python)
  - OTLP_MMAP_DEMO_SPANS (default 50)
  - OTLP_MMAP_DEMO_METRICS (default 100)
  - OTLP_MMAP_DEMO_LOGS (default 50)
  - OTLP_MMAP_DEMO_MODE: normal | crash | sustained
  - OTLP_MMAP_DEMO_DURATION_SECS (default 10, sustained mode)
  - OTLP_MMAP_DEMO_READY_FILE (optional path touched in crash mode)
"""

from __future__ import annotations

import os
import sys
import time

from opentelemetry.trace import SpanKind, Status, StatusCode

from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def run_demo() -> int:
    mmap_file = os.environ.get("OTLP_MMAP_FILE", "/otlp/export/telemetry.otlp")
    service_name = os.environ.get("OTLP_MMAP_DEMO_SERVICE", "demo-python")
    num_spans = _env_int("OTLP_MMAP_DEMO_SPANS", 50)
    num_metrics = _env_int("OTLP_MMAP_DEMO_METRICS", 100)
    num_logs = _env_int("OTLP_MMAP_DEMO_LOGS", 50)
    mode = os.environ.get("OTLP_MMAP_DEMO_MODE", "normal").strip().lower()
    duration_secs = _env_int("OTLP_MMAP_DEMO_DURATION_SECS", 10)
    ready_file = os.environ.get("OTLP_MMAP_DEMO_READY_FILE")

    sdk = OtlpMmapSdk(
        mmap_file,
        service_name=service_name,
        preset="standard",
    )

    tracer = sdk.tracer_provider.get_tracer("otlp-mmap-python-demo", "0.2.0")
    meter = sdk.meter_provider.get_meter("otlp-mmap-python-demo", "0.2.0")
    logger = sdk.logger_provider.get_logger("otlp-mmap-python-demo", "0.2.0")

    counter = meter.create_counter(
        "demo.requests",
        unit="{request}",
        description="Total demo requests",
    )
    histogram = meter.create_histogram(
        "demo.latency_ms",
        unit="ms",
        description="Demo request latency",
        explicit_bucket_boundaries_advisory=[5.0, 10.0, 25.0, 50.0, 100.0],
    )
    metric_attr_set = sdk.client.intern_attribute_set(
        {"demo.lang": "python", "http.method": "GET"}
    )

    if mode == "sustained":
        deadline = time.monotonic() + max(1, duration_secs)
        count = 0
        while time.monotonic() < deadline:
            with tracer.start_as_current_span(
                f"span-{count}",
                kind=SpanKind.SERVER,
                attributes={"demo.lang": "python", "demo.seq": count},
            ) as span:
                span.add_event("work.done")
                span.set_status(Status(StatusCode.OK))
                logger.emit(
                    event_name="demo.log",
                    severity_number=SeverityNumber.INFO,
                    severity_text="INFO",
                    body=f"hello from python {count}",
                    attributes={"demo.lang": "python"},
                )

            counter.add_bound(1, metric_attr_set)
            histogram.record_bound(1.0 + (count % 50), metric_attr_set)

            count += 1
            time.sleep(0.01)

        sdk.force_flush()
        sdk.shutdown()
        print(
            f"SUSTAINED_DONE spans={count} metrics={count} logs={count}",
            flush=True,
        )
        return 0

    if mode == "crash":
        for i in range(num_spans):
            span = tracer.start_span(
                f"span-{i}",
                kind=SpanKind.SERVER,
                attributes={"demo.lang": "python", "demo.seq": i},
            )
            span.add_event("work.done")
            span.set_status(Status(StatusCode.OK))
            span.end()

        for i in range(num_logs):
            logger.emit(
                event_name="demo.log",
                severity_number=SeverityNumber.INFO,
                severity_text="INFO",
                body=f"hello from python {i}",
                attributes={"demo.lang": "python"},
            )

        for i in range(num_metrics):
            counter.add_bound(1, metric_attr_set)
            histogram.record_bound(1.0 + (i % 50), metric_attr_set)

        # Traces and Logs are already committed in mmap via crash-immediate Codec 0x01;
        # signal E2E harness and sleep WITHOUT shutting down so SIGKILL can terminate us.
        if ready_file:
            with open(ready_file, "w", encoding="utf-8") as fh:
                fh.write("READY_FOR_SIGKILL\n")
        print("READY_FOR_SIGKILL", flush=True)
        time.sleep(30)
        return 0

    # Default: normal mode
    for i in range(num_spans):
        span = tracer.start_span(
            f"span-{i}",
            kind=SpanKind.SERVER,
            attributes={"demo.lang": "python", "demo.seq": i},
        )
        span.add_event("work.done")
        span.set_status(Status(StatusCode.OK))
        span.end()

    for i in range(num_metrics):
        counter.add_bound(1, metric_attr_set)
        histogram.record_bound(1.0 + (i % 50), metric_attr_set)

    for i in range(num_logs):
        logger.emit(
            event_name="demo.log",
            severity_number=SeverityNumber.INFO,
            severity_text="INFO",
            body=f"hello from python {i}",
            attributes={"demo.lang": "python"},
        )

    sdk.force_flush()
    sdk.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(run_demo())
