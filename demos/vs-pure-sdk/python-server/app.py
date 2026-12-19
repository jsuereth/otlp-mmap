#!/usr/bin/env python3
"""Flask + Waitress HTTP server for head-to-head comparison of:
  - OTEL_MODE=pure : Traditional OpenTelemetry Python SDK (OTLP/gRPC batching)
  - OTEL_MODE=mmap : OTLP-MMAP v2 Python PyO3 SDK + out-of-band collector sidecar

Endpoints (identical telemetry emitted in both modes):
  - GET /health         : uninstrumented readiness probe
  - GET /hello          : lightweight greeting (Span + Counter + Histogram + Log)
  - GET /fib?n=15       : recursive Fibonacci (Span + Counter + Histogram + Log)
  - GET /fib/<int:n>    : path-param alias for /fib?n=<n>
  - GET/POST /flush     : triggers SDK force_flush for clean benchmark verification
"""

from __future__ import annotations

import atexit
import logging
import os
import signal
import sys
import time
from typing import Any, Callable

from flask import Flask, request
from opentelemetry.trace import SpanKind, Status, StatusCode

try:
    from opentelemetry.logs import SeverityNumber
except ImportError:
    from opentelemetry._logs import SeverityNumber  # type: ignore[no-redef]


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw.strip()) if raw and raw.strip() else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    norm = raw.strip().lower()
    if norm in ("1", "true", "yes"):
        return True
    if norm in ("0", "false", "no"):
        return False
    return default


def _fib(n: int) -> int:
    if n <= 1:
        return n
    return _fib(n - 1) + _fib(n - 2)


def _init_pure_otel(
    service_name: str,
    instance_id: str,
    endpoint: str,
    bsp_delay_ms: int,
    metric_interval_ms: int,
    blrp_delay_ms: int,
) -> tuple[Any, Any, Any, Any, Callable[[], None], Callable[[], None]]:
    """Lazy-imports and initializes Traditional OpenTelemetry Python SDK + OTLP/gRPC."""
    from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    try:
        from opentelemetry.sdk.logs import LoggerProvider
        from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
    except ImportError:
        from opentelemetry.sdk._logs import LoggerProvider  # type: ignore[no-redef]
        from opentelemetry.sdk._logs.export import (  # type: ignore[no-redef]
            BatchLogRecordProcessor,
        )

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.instance.id": instance_id,
        }
    )

    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(endpoint=endpoint, insecure=True),
            max_queue_size=8192,
            schedule_delay_millis=bsp_delay_ms,
            max_export_batch_size=512,
        )
    )

    metric_reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(endpoint=endpoint, insecure=True),
        export_interval_millis=metric_interval_ms,
    )
    meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])

    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(
        BatchLogRecordProcessor(
            OTLPLogExporter(endpoint=endpoint, insecure=True),
            max_queue_size=8192,
            schedule_delay_millis=blrp_delay_ms,
            max_export_batch_size=512,
        )
    )

    tracer = tracer_provider.get_tracer("bench.http.server", "0.2.0")
    meter = meter_provider.get_meter("bench.http.server", "0.2.0")
    otel_logger = logger_provider.get_logger("bench.http.server", "0.2.0")

    def flush() -> None:
        tracer_provider.force_flush(timeout_millis=5000)
        meter_provider.force_flush(timeout_millis=5000)
        logger_provider.force_flush(timeout_millis=5000)

    def shutdown() -> None:
        flush()
        tracer_provider.shutdown()
        meter_provider.shutdown()
        logger_provider.shutdown()

    return tracer, meter, otel_logger, meter_provider, flush, shutdown


def _init_mmap_otel(
    service_name: str,
    instance_id: str,
    mmap_file: str,
    preset: str,
    metric_interval_ms: int,
) -> tuple[Any, Any, Any, Any, Callable[[], None], Callable[[], None]]:
    """Lazy-imports and initializes OTLP-MMAP v2 Python PyO3 SDK."""
    from otlp_mmap_sdk import OtlpMmapSdk

    sdk = OtlpMmapSdk(
        mmap_file,
        service_name=service_name,
        preset=preset,
        resource_attributes={"service.instance.id": instance_id},
        async_collect_interval_secs=max(0.05, metric_interval_ms / 1000.0),
    )

    tracer = sdk.tracer_provider.get_tracer("bench.http.server", "0.2.0")
    meter = sdk.meter_provider.get_meter("bench.http.server", "0.2.0")
    otel_logger = sdk.logger_provider.get_logger("bench.http.server", "0.2.0")

    def flush() -> None:
        sdk.force_flush()

    def shutdown() -> None:
        sdk.force_flush()
        sdk.shutdown()

    return tracer, meter, otel_logger, sdk.meter_provider, flush, shutdown


def _make_log_emitter(otel_logger: Any, mode: str) -> Callable[[str, str, dict[str, Any]], None]:
    """Builds a fast per-request log emitter compatible with both pure OTel SDK and MMAP SDK."""
    if mode == "mmap":
        def emit_mmap(event_name: str, body: str, attrs: dict[str, Any]) -> None:
            otel_logger.emit(
                event_name=event_name,
                severity_number=SeverityNumber.INFO,
                severity_text="INFO",
                body=body,
                attributes=attrs,
            )

        return emit_mmap

    # Pure OTel Python SDK: check whether logger.emit supports kwargs directly or LogRecord
    try:
        from opentelemetry.logs import LogRecord as ApiLogRecord
    except ImportError:
        from opentelemetry._logs import LogRecord as ApiLogRecord  # type: ignore[no-redef]

    def emit_pure(event_name: str, body: str, attrs: dict[str, Any]) -> None:
        now_ns = time.time_ns()
        try:
            otel_logger.emit(
                ApiLogRecord(
                    timestamp=now_ns,
                    observed_timestamp=now_ns,
                    severity_number=SeverityNumber.INFO,
                    severity_text="INFO",
                    body=body,
                    attributes=attrs,
                    event_name=event_name,
                )
            )
        except TypeError:
            otel_logger.emit(
                timestamp=now_ns,
                observed_timestamp=now_ns,
                severity_number=SeverityNumber.INFO,
                severity_text="INFO",
                body=body,
                attributes=attrs,
                event_name=event_name,
            )

    return emit_pure


def create_app() -> tuple[Flask, Callable[[], None]]:
    mode = os.environ.get("OTEL_MODE", "mmap").strip().lower()
    service_name = os.environ.get("OTEL_SERVICE_NAME", f"bench-python-{mode}")
    instance_id = os.environ.get("HOSTNAME", f"python-{mode}")
    metric_interval_ms = _env_int("OTEL_METRIC_EXPORT_INTERVAL_MS", 1000)
    enable_runtime_metrics = _env_bool("OTLP_MMAP_ENABLE_RUNTIME_METRICS", True)

    if mode == "pure":
        endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")
        bsp_delay_ms = _env_int("OTEL_BSP_SCHEDULE_DELAY_MS", 1000)
        blrp_delay_ms = _env_int("OTEL_BLRP_SCHEDULE_DELAY_MS", 1000)
        print(
            f"Starting Python Benchmark Server: mode=pure endpoint={endpoint} service={service_name} runtime_metrics={enable_runtime_metrics}",
            flush=True,
        )
        tracer, meter, otel_logger, meter_provider, flush_fn, raw_shutdown_fn = _init_pure_otel(
            service_name,
            instance_id,
            endpoint,
            bsp_delay_ms,
            metric_interval_ms,
            blrp_delay_ms,
        )
    elif mode == "mmap":
        mmap_file = os.environ.get("OTLP_MMAP_FILE", "/otlp/export/python.otlp")
        preset = os.environ.get("OTLP_MMAP_PRESET", "standard")
        print(
            f"Starting Python Benchmark Server: mode=mmap file={mmap_file} preset={preset} service={service_name} runtime_metrics={enable_runtime_metrics}",
            flush=True,
        )
        tracer, meter, otel_logger, meter_provider, flush_fn, raw_shutdown_fn = _init_mmap_otel(
            service_name,
            instance_id,
            mmap_file,
            preset,
            metric_interval_ms,
        )
    else:
        raise ValueError(f"Unsupported OTEL_MODE={mode!r} (expected 'pure' or 'mmap')")

    system_metrics_instrumentor: Any = None
    if enable_runtime_metrics:
        from opentelemetry.instrumentation.system_metrics import (
            SystemMetricsInstrumentor,
        )

        system_metrics_instrumentor = SystemMetricsInstrumentor()
        system_metrics_instrumentor.instrument(meter_provider=meter_provider)

    shut_down = False

    def shutdown_fn() -> None:
        nonlocal shut_down
        if shut_down:
            return
        shut_down = True
        if system_metrics_instrumentor is not None:
            try:
                system_metrics_instrumentor.uninstrument()
            except Exception:
                pass
        raw_shutdown_fn()

    atexit.register(shutdown_fn)

    requests_counter = meter.create_counter(
        "http.server.requests",
        unit="{request}",
        description="Total HTTP requests handled",
    )
    duration_histogram = meter.create_histogram(
        "http.server.duration_ms",
        unit="ms",
        description="HTTP request handling duration in milliseconds",
    )
    emit_log = _make_log_emitter(otel_logger, mode)

    hello_metric_attrs = {
        "http.request.method": "GET",
        "http.route": "/hello",
        "http.response.status_code": 200,
    }
    fib_metric_attrs = {
        "http.request.method": "GET",
        "http.route": "/fib",
        "http.response.status_code": 200,
    }
    hello_log_attrs = {"http.route": "/hello", "http.response.status_code": 200}

    app = Flask(__name__)
    logging.getLogger("werkzeug").setLevel(logging.ERROR)

    @app.route("/health")
    def health() -> tuple[str, int]:
        return "ok\n", 200

    @app.route("/flush", methods=["GET", "POST"])
    def flush_endpoint() -> tuple[str, int]:
        flush_fn()
        return "flushed\n", 200

    @app.route("/hello")
    def hello() -> tuple[str, int]:
        t0 = time.perf_counter()
        with tracer.start_as_current_span(
            "GET /hello",
            kind=SpanKind.SERVER,
            attributes=hello_metric_attrs,
        ) as span:
            span.add_event("request.handled")
            span.set_status(Status(StatusCode.OK))
            emit_log("http.request.completed", "handled GET /hello", hello_log_attrs)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        requests_counter.add(1, hello_metric_attrs)
        duration_histogram.record(elapsed_ms, hello_metric_attrs)
        return "Hello, World!\n", 200

    def _handle_fib(n: int) -> tuple[str, int]:
        n = max(0, min(30, n))
        t0 = time.perf_counter()
        with tracer.start_as_current_span(
            "GET /fib",
            kind=SpanKind.SERVER,
            attributes={
                "http.request.method": "GET",
                "http.route": "/fib",
                "http.response.status_code": 200,
                "fib.n": n,
            },
        ) as span:
            result = _fib(n)
            span.set_attribute("fib.result", result)
            span.add_event("fib.computed")
            span.set_status(Status(StatusCode.OK))
            emit_log(
                "http.request.completed",
                f"computed fib({n})={result}",
                {
                    "http.route": "/fib",
                    "http.response.status_code": 200,
                    "fib.n": n,
                },
            )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        requests_counter.add(1, fib_metric_attrs)
        duration_histogram.record(elapsed_ms, fib_metric_attrs)
        return f"Fibonacci({n}) = {result}\n", 200

    @app.route("/fib")
    def fib_query() -> tuple[str, int]:
        raw = request.args.get("n", "15")
        try:
            n = int(raw)
        except ValueError:
            n = 15
        return _handle_fib(n)

    @app.route("/fib/<int:n>")
    def fib_path(n: int) -> tuple[str, int]:
        return _handle_fib(n)

    return app, shutdown_fn


def main() -> int:
    from waitress import serve

    port = _env_int("HTTP_PORT", 8080)
    threads = _env_int("HTTP_THREADS", 8)
    app, shutdown_fn = create_app()

    def _handle_sigterm(_signum: int, _frame: Any) -> None:
        shutdown_fn()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _handle_sigterm)
    print(f"Python Benchmark Server READY on :{port} (threads={threads})", flush=True)
    serve(app, host="0.0.0.0", port=port, threads=threads, ident=None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
