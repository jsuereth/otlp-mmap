# OTLP-MMAP v2 vs Traditional OpenTelemetry SDK Benchmark Demo

Self-contained, reproducible Docker head-to-head comparison between:

1. **Traditional OpenTelemetry SDK (`OTEL_MODE=pure`)**: Official `opentelemetry-sdk` + OTLP/gRPC exporter (`BatchSpanProcessor` + `PeriodicMetricReader`/`PeriodicExportingMetricReader` + `BatchLogRecordProcessor`).
2. **OTLP-MMAP v2 (`OTEL_MODE=mmap`)**: Native OTLP-MMAP v2 SDK (Java 25 FFM `MemorySegment`, Pure Go, Python 3.14 PyO3 Rust bindings, Node.js 24 C++20 N-API) writing into a shared tmpfs file drained out-of-band by the `otlp-mmap-collector` Rust sidecar.

Both modes run the **exact same HTTP server code** (`/hello` and `/fib?n=15` emitting a Server Span + `http.server.requests` Counter + `http.server.duration_ms` Histogram + trace-correlated `INFO` Log record on every request) and deliver telemetry to the **exact same downstream OpenTelemetry Collector** (`otel/opentelemetry-collector-contrib:0.161.0`).

See **[RESULTS.md](./RESULTS.md)** for full live measured numbers, exact `%` deltas (App-only and Total App+Sidecar), and engineering analysis.

---

## Directory Layout

| Path | Purpose |
|---|---|
| `run_comparison.sh` | Controlled, sequential, CPU-isolated Docker benchmark runner (Saturation + Fixed-Rate, cgroup v2 CPU/RAM accounting, downstream OTel Collector verification) |
| `RESULTS.md` | Real measured benchmark results, raw tables, `%` deltas, and tradeoff analysis |
| `docker-compose.yml` | Interactive side-by-side Docker Compose stack running all 8 servers (Java, Python, Go, Node.js × pure/mmap) + collectors |
| `otel-collector-config.yaml` | Downstream OTel Collector config (`otlp` gRPC -> `batch` -> `nop` + Prometheus `:8888/metrics`) |
| `java-server/` | Pure Java 25 HTTP server (`com.sun.net.httpserver.HttpServer`) supporting `OTEL_MODE=pure` and `OTEL_MODE=mmap` |
| `python-server/` | Python 3.14 Flask + Waitress HTTP server supporting `OTEL_MODE=pure` and `OTEL_MODE=mmap` |
| `go-server/` | Pure Go `net/http` server supporting `OTEL_MODE=pure` and `OTEL_MODE=mmap` |
| `nodejs-server/` | Node.js 24 `node:http` server supporting `OTEL_MODE=pure` and `OTEL_MODE=mmap` |
| `loadgen/` | Lightweight compiled Go HTTP/1.1 keep-alive load generator supporting `saturation` and `fixed-rate` modes |

---

## Reproduce the Controlled Head-to-Head Benchmark

Run the full automated suite (builds all images, runs all 16 isolated trials sequentially — Java, Python, Go, & Node.js, `pure` & `mmap`, `saturation` & `fixed-rate`, 5s warmup + 20s measured each — verifies downstream OTel Collector counts, and prints full raw + `% change` Markdown tables):

```bash
# Fixed-rate + saturation (16 trials across all 4 languages):
./demos/vs-pure-sdk/run_comparison.sh

# Full suite + 4-language concurrency scaling sweep (c = 1, 4, 16, 32 — 48 trials) + results.json:
JSON_OUT=demos/vs-pure-sdk/results.json ./demos/vs-pure-sdk/run_comparison.sh --sweep

# Concurrency scaling sweep only (reusing built images):
./demos/vs-pure-sdk/run_comparison.sh --sweep-only --skip-build
```

### Useful Environment Overrides

```bash
# Reuse already-built Docker images and export full raw JSON metrics:
SKIP_BUILD=1 JSON_OUT=/tmp/vs-pure-results.json ./demos/vs-pure-sdk/run_comparison.sh

# Run a subset of languages:
SKIP_BUILD=1 LANGUAGES="go nodejs" ./demos/vs-pure-sdk/run_comparison.sh
SKIP_BUILD=1 LANGUAGES="java python" ./demos/vs-pure-sdk/run_comparison.sh

# Run only Fixed-Rate sustained comparison with custom rates/durations:
SKIP_BUILD=1 CASES="fixed-rate" DURATION_SECS=30 JAVA_FIXED_RPS=4000 PYTHON_FIXED_RPS=350 GO_FIXED_RPS=8000 NODEJS_FIXED_RPS=2000 \
  ./demos/vs-pure-sdk/run_comparison.sh

# Adjust container limits or OTLP-MMAP sizing preset (edge | standard | high_throughput):
SKIP_BUILD=1 APP_CPUS=2 APP_MEM=1g COLLECTOR_CPUS=1 COLLECTOR_MEM=256m MMAP_PRESET=standard \
  ./demos/vs-pure-sdk/run_comparison.sh
```

---

## Interactive Docker Compose Demo

To explore all eight instrumented servers interactively at the same time:

```bash
docker compose -f demos/vs-pure-sdk/docker-compose.yml up --build
```

In another terminal:

```bash
# Java 25 — Traditional OTel SDK (:8081) vs OTLP-MMAP v2 (:8082)
curl http://localhost:8081/hello
curl "http://localhost:8081/fib?n=15"
curl http://localhost:8082/hello
curl "http://localhost:8082/fib?n=15"

# Python 3.14 — Traditional OTel SDK (:8083) vs OTLP-MMAP v2 (:8084)
curl http://localhost:8083/hello
curl "http://localhost:8083/fib?n=15"
curl http://localhost:8084/hello
curl "http://localhost:8084/fib?n=15"

# Go — Traditional OTel SDK (:8085) vs OTLP-MMAP v2 (:8086)
curl http://localhost:8085/hello
curl "http://localhost:8085/fib?n=15"
curl http://localhost:8086/hello
curl "http://localhost:8086/fib?n=15"

# Node.js 24 — Traditional OTel SDK (:8087) vs OTLP-MMAP v2 (:8088)
curl http://localhost:8087/hello
curl "http://localhost:8087/fib?n=15"
curl http://localhost:8088/hello
curl "http://localhost:8088/fib?n=15"

# Verify downstream OpenTelemetry Collector received spans, metric points, and logs:
curl -s http://localhost:8888/metrics | grep -E "otelcol_receiver_accepted_(spans|metric_points|log_records)"

# Tear down cleanly:
docker compose -f demos/vs-pure-sdk/docker-compose.yml down -v
```
