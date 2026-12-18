# OTLP-MMAP Demos & E2E Guide

This directory contains a 5-language demo stack (Rust, Java, Go, Python, and Node.js) that writes telemetry over shared memory into a `tmpfs` volume, where `otlp-mmap-collector` drains it and exports via OTLP/gRPC to OpenTelemetry Collector Contrib.

For the 4-language head-to-head benchmark comparing the official OpenTelemetry SDKs against OTLP-MMAP, see [`vs-pure-sdk/README.md`](vs-pure-sdk/README.md) and [`vs-pure-sdk/RESULTS.md`](vs-pure-sdk/RESULTS.md).

## Architecture

```text
  demo-rust   (/otlp/export/rust.otlp)   ─┐
  demo-java   (/otlp/export/java.otlp)   ─┤   shared tmpfs (/otlp/export)
  demo-go     (/otlp/export/go.otlp)     ─┼──► otlp-mmap-collector ──(OTLP/gRPC :4317)──► otel-collector
  demo-python (/otlp/export/python.otlp) ─┤                                                  └─► /otel-output/otlp-output.json
  demo-nodejs (/otlp/export/nodejs.otlp) ─┘
```

## Quickstart (Docker Compose)

Run all 5 language producers alongside `otlp-mmap-collector` and `otel-collector`:

```bash
docker compose -f demos/docker-compose.yml up --build
```

All 5 demo containers emit their configured spans, metrics, and logs into `/otlp/export/<lang>.otlp`, flush cleanly, and exit `0`. The `otlp-mmap-collector` continuously drains all `*.otlp` files and exports OTLP/gRPC to `otel-collector:4317`, which writes JSON lines to `/otel-output/otlp-output.json` and logs summaries via the `debug` exporter.

To tear down the stack and release the `tmpfs` volumes:

```bash
docker compose -f demos/docker-compose.yml down -v
```

## Automated End-to-End Suites

### 1. Docker E2E Suite (All 4 ADR-008 Scenarios)

Runs the 5-language interop matrix, `SIGKILL` crash-durability test, 3-second collector restart outage-survival test, and cross-container shared `futex` wakeup latency test:

```bash
./deploy/e2e/test_docker_e2e.sh
```

Filter to a subset of languages or scenarios:

```bash
LANGUAGES="rust go" SCENARIOS="interop sigkill" ./deploy/e2e/test_docker_e2e.sh
```

### 2. Kubernetes Native-Sidecar E2E Suite

Spins up a real Kubernetes cluster (`kind` if installed, or an ephemeral single-node `rancher/k3s` container in Docker), imports the locally built images, applies `deploy/e2e/k8s/` (Kustomize), waits for all 5 native-sidecar Jobs to complete, and verifies `/otel-output/otlp-output.json` via `deploy/e2e/verify_otlp_output.py`:

```bash
./deploy/e2e/test_k8s_e2e.sh
```

### 3. Cross-Language Throughput Comparison

Compare producer throughput across all 5 languages (either inside Docker containers on shared `tmpfs` or using each language's native host benchmark suite):

```bash
# Containerized end-to-end throughput comparison on shared tmpfs
./demos/bench-compare.sh --docker

# Host native micro-benchmarks (runs each available toolchain)
./demos/bench-compare.sh --native

# Subset of languages with custom volume
LANGUAGES="rust go nodejs" BENCH_SPANS=2000 BENCH_METRICS=10000 BENCH_LOGS=2000 ./demos/bench-compare.sh --docker
```

## Polyglot Demo Container Contract

Every language demo container honors the following environment variables:

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `OTLP_MMAP_FILE` | `/otlp/export/telemetry.otlp` | Path to the shared-memory `.otlp` file |
| `OTLP_MMAP_DEMO_SERVICE` | `demo-<lang>` | `service.name` resource attribute (`demo-rust`, `demo-java`, `demo-go`, `demo-python`, `demo-nodejs`) |
| `OTLP_MMAP_DEMO_SPANS` | `50` | Emits `span-0..span-(N-1)` with `demo.lang`, `demo.seq`, event `work.done`, and status `OK` |
| `OTLP_MMAP_DEMO_METRICS` | `100` | Records monotonic Counter `demo.requests` (`+1`) and Histogram `demo.latency_ms` with `demo.lang`, `http.method="GET"` |
| `OTLP_MMAP_DEMO_LOGS` | `50` | Emits `event_name="demo.log"`, `severity=INFO`, body `"hello from <lang> <i>"`, and `demo.lang` |
| `OTLP_MMAP_DEMO_MODE` | `normal` | `normal` (emit + clean shutdown), `crash` (emit + print `READY_FOR_SIGKILL` + sleep 30s), or `sustained` (continuous load) |
| `OTLP_MMAP_DEMO_DURATION_SECS` | `10` | Emission duration in seconds when `OTLP_MMAP_DEMO_MODE=sustained` |

### Collector Environment Variables (`otlp-mmap-collector`)

| Environment Variable | Default / Example | Description |
| :--- | :--- | :--- |
| `OTLP_MMAP_DIR` | `/otlp/export` | Directory watched for all `*.otlp` files (supports concurrent producers and `file_generation` rotation) |
| `OTLP_MMAP_FILE` | *(optional)* | Single `.otlp` file path (alternative to `OTLP_MMAP_DIR`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4317` | Downstream OTLP/gRPC or OTAP endpoint |
| `OTLP_MMAP_EXPORT_PROTOCOL` | `otlp` | Wire export protocol (`otlp` or `otap`) |
| `OTEL_EXPORTER_OTLP_COMPRESSION` | `none` | Wire compression for OTLP/gRPC (`none`, `gzip`, or `zstd`) |
| `OTLP_MMAP_OTAP_IPC_COMPRESSION` | `zstd` | Arrow IPC buffer compression in OTAP mode (`zstd`, `lz4`, or `none`) |
| `OTLP_MMAP_OTAP_GRPC_COMPRESSION` | `zstd` | Wire gRPC stream compression in OTAP mode (`zstd`, `gzip`, or `none`) |
| `OTLP_MMAP_FLUSH_INTERVAL_MS` | `1000` | Trace/log batch flush interval in milliseconds |
| `OTLP_MMAP_METRIC_INTERVAL_MS` | `1000` | Metric aggregation export interval in milliseconds |
| `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` | `0` *(e.g. `3000` in K8s)* | Grace window (ms) after `SIGTERM`/`SIGINT` to keep draining active files before final flush (exits early when all files close) |
