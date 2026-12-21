# Using OTLP-MMAP with Python

The Python SDK provides OpenTelemetry-compatible tracing, metrics, and logging over a local shared-memory file instead of `grpcio` and protobuf. Telemetry writes stay fast, survive process crashes, and buffer through collector restarts while moving metric aggregation and network export out of your Python process.

## Requirements

- Python 3.13 or 3.14 on Linux (`x86_64` or `aarch64`)

## Install

Install the prebuilt wheels from the GitHub-hosted package index (no compiler or authentication required):

```bash
pip install --extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/ otlp-mmap-sdk==0.2.0
```

Or add it to your `requirements.txt`:

```text
--extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/
otlp-mmap-sdk==0.2.0
```

<details>
<summary>Building from source instead</summary>

Requires a Rust toolchain and `maturin` (see [`sdk/python/Dockerfile`](../../sdk/python/Dockerfile) for a complete multi-stage container build):

```bash
git clone https://github.com/jsuereth/otlp-mmap.git
cd otlp-mmap
maturin build --release -m rust/crates/otlp-mmap-pybindings/Cargo.toml --out dist
pip install dist/otlp_mmap_pybindings-*.whl ./sdk/python
```

</details>

## Initialize and Instrument Your Service

Create one `OtlpMmapSdk` instance when your worker starts, and call `force_flush()` and `shutdown()` when it exits:

```python
import os
from opentelemetry.trace import SpanKind, Status, StatusCode
from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber

mmap_file = os.environ.get("OTLP_MMAP_FILE", "/otlp/export/my-python-service.otlp")

sdk = OtlpMmapSdk(
    mmap_file,
    service_name="my-python-service",
    preset="standard",  # "edge", "standard", "high_throughput", or "extreme"
)

tracer = sdk.tracer_provider.get_tracer("my-python-service", "1.0.0")
meter = sdk.meter_provider.get_meter("my-python-service", "1.0.0")
logger = sdk.logger_provider.get_logger("my-python-service", "1.0.0")

requests = meter.create_counter("http.server.requests", unit="{request}")
duration = meter.create_histogram(
    "http.server.duration_ms",
    unit="ms",
    explicit_bucket_boundaries_advisory=[5.0, 10.0, 25.0, 50.0, 100.0],
)

# Optional: pre-register common attribute sets once for reuse on hot paths
hello_attrs = sdk.client.intern_attribute_set(
    {"http.method": "GET", "http.route": "/hello"}
)

def handle_hello():
    with tracer.start_as_current_span(
        "GET /hello",
        kind=SpanKind.SERVER,
        attributes={"http.method": "GET", "http.route": "/hello"},
    ) as span:
        requests.add_bound(1, hello_attrs)
        duration.record_bound(1.2, hello_attrs)
        logger.emit(
            event_name="request.handled",
            severity_number=SeverityNumber.INFO,
            severity_text="INFO",
            body="Handled /hello",
        )
        span.set_status(Status(StatusCode.OK))

# On shutdown:
sdk.force_flush()
sdk.shutdown()
```

## Python & System Runtime Metrics

Because `OtlpMmapSdk.meter_provider` implements the standard OpenTelemetry `MeterProvider` API, you can attach the official OpenTelemetry Python system and CPython runtime metrics instrumentation library directly:

```bash
pip install opentelemetry-instrumentation-system-metrics
```

```python
from opentelemetry.instrumentation.system_metrics import SystemMetricsInstrumentor

instrumentor = SystemMetricsInstrumentor()
instrumentor.instrument(meter_provider=sdk.meter_provider)

# On shutdown:
instrumentor.uninstrument()
sdk.force_flush()
sdk.shutdown()
```

Asynchronous callbacks are collected automatically on a background daemon thread once an observable instrument is registered (default `5.0` seconds). Pass `async_collect_interval_secs` to `OtlpMmapSdk(...)` to customize the interval, or `0` to collect only on manual `force_flush()`.

## Multi-Process Servers (Gunicorn, uWSGI, `os.fork()`)

Each worker process must write to its own `.otlp` file rather than sharing a parent file across `os.fork()`. By default (`fork_strategy="noop"`), forked child processes safely drop writes so they never corrupt the parent process's buffers.

### Gunicorn Hooks (Recommended)

Add the built-in hooks from `otlp_mmap_sdk.gunicorn` to `gunicorn.conf.py`:

```python
from otlp_mmap_sdk.gunicorn import bind_gunicorn_hooks

bind_gunicorn_hooks(
    globals(),
    base_path="/otlp/export/my-python-service.otlp",
    preset="edge",
)
```

These hooks handle both non-preload and `--preload` Gunicorn deployments:

- **`post_fork`**: Gives each worker an isolated `.pid-<pid>.otlp` file (reopening pre-initialized SDKs in `--preload` mode and setting `OTLP_MMAP_FILE` before app import in non-preload mode) and sets `process.pid` on the worker's resource so metrics from sibling workers stay distinct.
- **`worker_exit`**: Flushes buffered metrics and cleanly closes the worker's `.otlp` file before exit.
- **`child_exit` / `on_exit`**: Safely removes stale dead-worker `.otlp` files after a grace period so worker recycling (`--max-requests`) and crashes never fill your shared memory volume.

Alternatively, for `--preload` apps without custom Gunicorn hooks, pass `fork_strategy="reopen_per_pid"` (or set `OTLP_MMAP_FORK_STRATEGY=reopen_per_pid`) to reopen an isolated per-PID file lazily in each worker, or embed `{pid}` in the path (for example `/otlp/export/my-service-{pid}.otlp`).

### Sizing for Multi-Worker Deployments

- **Preset**: For single-threaded workers (`sync`, `gevent`, `uvicorn`), use `preset="edge"` (`2 MiB` per worker) instead of `standard` (`8 MiB`). Use `standard` only for multi-threaded `gthread` workers (`--threads >= 4`).
- **Shared memory volume**: Size your shared memory mount to at least `2 × workers × preset` plus headroom for dictionary growth (for example, `64Mi` for 8 `edge` workers) to accommodate overlap during `--max-requests` rolling restarts.
- **Collector subdirectory file limit**: When using the per-node DaemonSet collector (`--watch-subdirs`), increase `--max-files-per-subdir` (default `4`) to at least `2 × workers + 2` so all Gunicorn workers are watched.

## Further Reading

- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full examples: [`sdk/python/demo.py`](../../sdk/python/demo.py) and [`demos/vs-pure-sdk/python-server/app.py`](../../demos/vs-pure-sdk/python-server/app.py).
