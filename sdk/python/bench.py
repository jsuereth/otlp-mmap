#!/usr/bin/env python3
"""Steady-state throughput benchmark for OTLP-MMAP v2 Python PyO3 SDK."""

from __future__ import annotations

import os
import tempfile
import threading
import time
from pathlib import Path

import otlp_mmap_pybindings as native
from opentelemetry.trace import SpanKind, Status, StatusCode

from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber


def _drain_loop(path: str, stop_event: threading.Event, counts: list[int]) -> None:
    reader = native.TestReader(path)
    total = 0
    while not stop_event.is_set():
        frames = reader.drain_raw(4096, 1024 * 1024)
        if frames:
            total += len(frames)
        else:
            time.sleep(0.0002)
    # Final drain
    while True:
        frames = reader.drain_raw(4096, 1024 * 1024)
        if not frames:
            break
        total += len(frames)
    counts[0] = total


def _run_bench(name: str, iterations: int, fn) -> tuple[float, float]:
    # Warmup
    fn(min(1000, iterations // 10))
    t0 = time.perf_counter_ns()
    fn(iterations)
    t1 = time.perf_counter_ns()
    elapsed_s = (t1 - t0) / 1e9
    ops_sec = iterations / elapsed_s
    ns_op = (t1 - t0) / iterations
    print(f"{name:<42} {ops_sec:>13,.0f} ops/s  ({ns_op:>8.1f} ns/op)")
    return ops_sec, ns_op


def main() -> None:
    iters = int(os.environ.get("OTLP_MMAP_BENCH_ITERS", "100000"))
    with tempfile.TemporaryDirectory(prefix="otlp-mmap-py-bench-") as tmpdir:
        mmap_path = str(Path(tmpdir) / "bench.otlp")
        sdk = OtlpMmapSdk(
            mmap_path,
            service_name="bench-python",
            preset="high_throughput",
            metrics_batch_rows=64,
        )
        stop_event = threading.Event()
        drained_frames = [0]
        drainer = threading.Thread(
            target=_drain_loop,
            args=(mmap_path, stop_event, drained_frames),
            daemon=True,
        )
        drainer.start()

        tracer = sdk.tracer_provider.get_tracer("bench", "0.2.0")
        meter = sdk.meter_provider.get_meter("bench", "0.2.0")
        logger = sdk.logger_provider.get_logger("bench", "0.2.0")

        counter = meter.create_counter("bench.requests", unit="{req}")
        histogram = meter.create_histogram("bench.latency_ms", unit="ms")
        attr_set = counter.bind({"http.method": "GET", "http.route": "/items"})
        attrs_dict = {"http.method": "GET", "http.route": "/items"}
        span_attrs = {"http.method": "GET", "http.status_code": 200}
        log_attrs = {"demo.lang": "python", "component": "bench"}

        print(f"=== OTLP-MMAP v2 Python SDK Benchmark (N={iters:,}) ===")
        _run_bench(
            "metrics_counter_bound (Codec 0x02+AttrSet)",
            iters,
            lambda n: [counter.add_bound(1, attr_set) for _ in range(n)],
        )
        _run_bench(
            "metrics_counter_dict (cached AttrSet)",
            iters,
            lambda n: [counter.add(1, attrs_dict) for _ in range(n)],
        )
        _run_bench(
            "metrics_histogram_bound (Codec 0x02)",
            iters,
            lambda n: [histogram.record_bound(12.5, attr_set) for _ in range(n)],
        )

        def _bench_spans(n: int) -> None:
            for _ in range(n):
                s = tracer.start_span(
                    "GET /items", kind=SpanKind.SERVER, attributes=span_attrs
                )
                s.set_status(Status(StatusCode.OK))
                s.end()

        _run_bench("trace_span_lifecycle (Codec 0x01)", iters // 2, _bench_spans)

        def _bench_logs(n: int) -> None:
            for _ in range(n):
                logger.emit(
                    event_name="bench.log",
                    severity_number=SeverityNumber.INFO,
                    severity_text="INFO",
                    body="request completed successfully",
                    attributes=log_attrs,
                )

        _run_bench("log_emit (Codec 0x01)", iters // 2, _bench_logs)

        _run_bench(
            "prng_trace_id_gen (Rust xorshift64*)",
            iters,
            lambda n: [native.next_trace_id() for _ in range(n)],
        )

        sdk.force_flush()
        sdk.shutdown()
        stop_event.set()
        drainer.join(timeout=5.0)
        stats = sdk.client.stats()
        print(
            f"Summary: drained_frames={drained_frames[0]:,} "
            f"dropped_frames={stats['dropped_frames']} "
            f"dict_entries={sdk.client.dict_num_entries()}"
        )


if __name__ == "__main__":
    main()
