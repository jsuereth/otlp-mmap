# Using OTLP-MMAP with Python

The Python SDK provides OpenTelemetry-compatible tracing, metrics, and logging backed by a native Rust extension that releases the Python GIL during shared-memory writes. This removes protobuf serialization, metric aggregation, and `grpcio` networking overhead from your Python application.

## Requirements & Installation

- **Python 3.13 or 3.14** on Linux (`x86_64` or `aarch64`)

Install the prebuilt wheels directly from the GitHub-hosted package index (no Rust compiler or authentication required):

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

Requires a Rust toolchain and `maturin` (see `sdk/python/Dockerfile` for a complete multi-stage container build):

```bash
git clone https://github.com/jsuereth/otlp-mmap.git
cd otlp-mmap
maturin build --release -m rust/crates/otlp-mmap-pybindings/Cargo.toml --out dist
pip install dist/otlp_mmap_pybindings-*.whl ./sdk/python
```

</details>

## Initialize and Instrument Your Service

Create one `OtlpMmapSdk` instance when your worker starts, and call `shutdown()` when it exits:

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

# Optional fast path: pre-register common attribute sets once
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

## Notes for Python Services

- **Multi-process servers (Gunicorn / uWSGI / `os.fork()`)**: Initialize `OtlpMmapSdk` **after** forking (for example in a Gunicorn `post_fork` hook) and give each worker process its own filename (such as `/otlp/export/my-service-<pid>.otlp`). Do not create a single SDK instance in the parent process and share it across forked children.
- **Full example**: See [`sdk/python/demo.py`](../../sdk/python/demo.py) and [`demos/vs-pure-sdk/python-server/server.py`](../../demos/vs-pure-sdk/python-server/server.py).
