# OTLP-MMAP vs. Traditional OpenTelemetry SDK Benchmark

Self-contained, reproducible Docker comparison between three compressed telemetry export stacks:

1. **OTel SDK (`OTEL_MODE=pure`, OTLP+gzip)**: Official OpenTelemetry SDK with standard batching (`BatchSpanProcessor`, `PeriodicMetricReader`, `BatchLogRecordProcessor`) exporting compressed OTLP/gRPC (`OTEL_EXPORTER_OTLP_COMPRESSION=gzip`).
2. **OTLP-MMAP + OTLP (`mmap`, OTLP+gzip)**: OTLP-MMAP SDK writing to a shared tmpfs file drained asynchronously by `otlp-mmap-collector` over compressed OTLP/gRPC (`gzip`).
3. **OTLP-MMAP + OTAP (`mmap-otap`, OTAP+zstd)**: OTLP-MMAP SDK with `otlp-mmap-collector` exporting Apache Arrow streams over OTAP (`zstd`) into the upstream OpenTelemetry Collector `otelarrow` receiver.

All three modes run the **same HTTP server code** (`/hello` and `/fib?n=15`, emitting 1 Server Span, 1 Counter, 1 Histogram, and 1 trace-correlated `INFO` Log per request) and deliver telemetry to `otel/opentelemetry-collector-contrib:0.161.0`.

See **[RESULTS.md](./RESULTS.md)** for measured throughput, latency, CPU, memory, and apples-to-apples network bandwidth results.

---

## Directory Layout

| Path | Purpose |
|---|---|
| `run_comparison.sh` | Sequential, CPU-isolated Docker benchmark runner (Fixed-Rate, Saturation, Concurrency Sweep, cgroup v2 CPU/RAM, Docker NIC network bytes, delivery verification, and `--merge-into` partial re-runs) |
| `generate_charts.py` | Generates `charts/{throughput,delivery,cpu,memory,network}-comparison.svg` from `results.json` |
| `RESULTS.md` | Measured 3-way benchmark results, compression isolation matrix, and analysis |
| `results.json` | Machine-readable dataset for all 72 benchmark trials + 10-trial compression isolation matrix |
| `otel-collector-config.yaml` | Downstream OTel Collector config for OTLP/gRPC (`otlp -> batch -> nop` + `:8888/metrics`) |
| `otel-collector-otap-config.yaml` | Downstream OTel Collector config for OTAP/Arrow (`otelarrow -> batch -> nop` + `:8888/metrics`) |
| `docker-compose.yml` | Interactive side-by-side Docker Compose stack running all 4 languages (`pure` & `mmap`) |
| `java-server/`, `go-server/`, `python-server/`, `nodejs-server/` | Benchmark HTTP servers supporting `OTEL_MODE=pure` and `OTEL_MODE=mmap` |
| `loadgen/` | Compiled Go HTTP/1.1 keep-alive load generator (`fixed-rate` and `saturation` modes) |

---

## Running the Benchmark

```bash
# One-command full refresh (fixed-rate + saturation + concurrency sweep + compression matrix + all 5 SVGs):
./demos/run_all_benchmarks.sh --suite vs-pure-sdk

# Fixed-rate + saturation across all 4 languages and all 3 modes (24 trials):
./demos/vs-pure-sdk/run_comparison.sh

# Full suite + 4-language concurrency scaling sweep (c = 1, 4, 16, 32 — 72 trials) + 10-trial compression matrix + results.json:
JSON_OUT=demos/vs-pure-sdk/results.json ./demos/vs-pure-sdk/run_comparison.sh --sweep --compression-isolation

# Regenerate all 5 SVG charts from results.json without re-running Docker load tests:
./demos/run_all_benchmarks.sh --suite vs-pure-sdk --charts-only
```

### Targeted Re-Runs & Compression Overrides

```bash
# Re-run only specific languages/cases and merge cleanly into an existing results.json:
SKIP_BUILD=1 LANGUAGES="go" CASES="saturation" \
  ./demos/vs-pure-sdk/run_comparison.sh --merge-into demos/vs-pure-sdk/results.json

# Re-run only specific concurrency points in the sweep:
SKIP_BUILD=1 LANGUAGES="nodejs" SWEEP_CONCURRENCIES="16 32" \
  ./demos/vs-pure-sdk/run_comparison.sh --sweep-only --merge-into demos/vs-pure-sdk/results.json

# Compare uncompressed OTLP vs. uncompressed OTAP on Go:
SKIP_BUILD=1 LANGUAGES="go" CASES="fixed-rate" \
  OTLP_COMPRESSION=none OTAP_IPC_COMPRESSION=none OTAP_GRPC_COMPRESSION=none \
  ./demos/vs-pure-sdk/run_comparison.sh

# Compare collector OTLP+zstd vs. OTAP+zstd on Go:
SKIP_BUILD=1 LANGUAGES="go" MODES="mmap mmap-otap" CASES="fixed-rate" \
  OTLP_COMPRESSION=zstd OTAP_IPC_COMPRESSION=none OTAP_GRPC_COMPRESSION=zstd \
  ./demos/vs-pure-sdk/run_comparison.sh
```

---

## Interactive Docker Compose Demo

To explore all eight instrumented servers interactively:

```bash
docker compose -f demos/vs-pure-sdk/docker-compose.yml up --build
```

In another terminal:

```bash
# Java (:8081 pure / :8082 mmap), Python (:8083 / :8084), Go (:8085 / :8086), Node.js (:8087 / :8088)
curl http://localhost:8081/hello
curl "http://localhost:8082/fib?n=15"

# Verify downstream OpenTelemetry Collector received spans, metric points, and logs:
curl -s http://localhost:8888/metrics | grep -E "otelcol_receiver_accepted_(spans|metric_points|log_records)"

# Tear down cleanly:
docker compose -f demos/vs-pure-sdk/docker-compose.yml down -v
```
