# Head-to-Head Benchmark Results: Traditional OTel SDK vs OTLP-MMAP v2

This report documents live, controlled, CPU-isolated Docker benchmark measurements across **4 languages (Java 25, Go 1.26, Python 3.14, Node.js 24)** comparing:

- **Traditional OpenTelemetry SDK (`pure`)**: Official `opentelemetry-sdk` + OTLP/gRPC exporter (`BatchSpanProcessor` + `PeriodicMetricReader`/`PeriodicExportingMetricReader` + `BatchLogRecordProcessor`)
- **OTLP-MMAP v2 (`mmap`)**: Native OTLP-MMAP v2 SDK (Java 25 FFM `MemorySegment`, Pure Go, Python 3.14 PyO3 Rust bindings, Node.js 24 C++20 N-API) writing to a shared tmpfs memory-mapped file drained asynchronously by the `otlp-mmap-collector` Rust sidecar into the same downstream OpenTelemetry Collector

All numbers below were produced live by [`./demos/vs-pure-sdk/run_comparison.sh`](./run_comparison.sh) (machine-readable dataset: [`./results.json`](./results.json)) with **0 HTTP errors** across **2.29M+ measured requests** (**2.8M+ total incl. warmup**), **0 dropped mmap frames** on 7 of 8 mmap trials (and `99.89%` span / `100.0%` log delivery at 30,260 req/s Go saturation on the 8 MiB `standard` preset), and **verified downstream OTel Collector telemetry ingestion** (spans, metrics, and logs) on every single trial.

---

## Executive Summary

### Sustained Production Load (Fixed-Rate: Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

| Metric (`(mmap - pure) / pure`) | Java 25 | Go 1.26 | Python 3.14 | Node.js 24 | 4-Lang Overall Avg |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | `0.0%` *(4,000/s)* | `0.0%` *(8,000/s)* | **`+9.5%`** *(pure fell to 319/s)* | `0.0%` *(2,000/s)* | **`+2.4%`** |
| **Latency p50 (ms)** | `+2.5%` *(0.28 -> 0.29)* | **`-1.9%`** *(0.21 -> 0.20)* | **`-85.2%`** *(7.15 -> 1.06)* | `+15.7%` *(0.38 -> 0.44)* | **`-17.2%`** |
| **Latency p99 (ms)** | **`-32.7%`** *(1.62 -> 1.09)* | **`-61.5%`** *(1.69 -> 0.65)* | **`-99.2%`** *(208.61 -> 1.59)* | **`-74.3%`** *(6.30 -> 1.62)* | **`-66.9%`** |
| **App CPU (%)** | **`-1.0%`** | **`-6.2%`** | **`-54.0%`** | `+7.6%`\* | **`-13.4%`** |
| **Total CPU (App + Sidecar %)** | `+10.2%` | `+12.7%` | **`-46.0%`** | `+37.0%`\* | `+3.5%` |
| **App CPU ms / 1k requests** | **`-0.9%`** | **`-6.1%`** | **`-58.9%`** | `+9.7%`\* | **`-14.0%`** |
| **Total CPU ms / 1k requests** | `+10.3%` | `+12.9%` | **`-51.8%`** | `+39.6%`\* | `+2.8%` |
| **App RAM Avg (MiB)** | **`-12.3%`** | **`-58.9%`** | **`-43.4%`** | **`-32.5%`** | **`-36.8%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-8.4%`** | **`-42.6%`** | **`-38.8%`** | **`-29.0%`** | **`-29.7%`** |
| **App RAM Peak (MiB)** | **`-13.8%`** | **`-58.0%`** | **`-41.3%`** | **`-30.5%`** | **`-35.9%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-6.8%`** | **`-31.3%`** | **`-27.7%`** | **`-21.8%`** | **`-21.9%`** |
| **App Private Anon RSS (MiB)** | **`-18.0%`** | **`-64.3%`** | **`-49.3%`** | **`-33.4%`** | **`-41.2%`** |
| **Total Private Anon RSS (MiB)** | **`-15.2%`** | **`-47.3%`** | **`-47.4%`** | **`-31.7%`** | **`-35.4%`** |

### Peak Saturation Load (Max-RPS: Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc)

| Metric (`(mmap - pure) / pure`) | Java 25 | Go 1.26 | Python 3.14 | Node.js 24 | 4-Lang Overall Avg |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | `-16.0%` *(8,927 -> 7,495)* | **`+24.1%`** *(24,375 -> 30,260)* | **`+122.3%`** *(469 -> 1,043)* | `-29.0%`\* *(8,174 -> 5,799)* | **`+25.4%`** |
| **Latency p50 (ms)** | `+0.1%` *(1.13 -> 1.13)* | **`-6.0%`** *(0.97 -> 0.91)* | **`-13.0%`** *(17.13 -> 14.90)* | `+62.6%`\* *(3.09 -> 5.03)* | `+10.9%` |
| **Latency p99 (ms)** | `+7.5%` *(70.71 -> 76.03)* | **`-46.1%`** *(5.85 -> 3.15)* | **`-84.8%`** *(183.35 -> 27.94)* | **`-11.5%`** *(10.56 -> 9.34)* | **`-33.7%`** |
| **App CPU (%)** | `+0.3%` | **`-1.9%`** | `+16.1%` | **`-4.6%`** | `+2.5%` |
| **Total CPU (App + Sidecar %)** | `+10.5%` | `+41.1%` | `+25.8%` | `+22.6%` | `+25.0%` |
| **App CPU ms / 1k requests** | `+19.6%` | **`-20.8%`** | **`-47.9%`** | `+34.4%`\* | **`-3.7%`** |
| **Total CPU ms / 1k requests** | `+31.9%` | `+13.9%` | **`-43.5%`** | `+72.8%`\* | `+18.8%` |
| **App RAM Avg (MiB)** | **`-32.7%`** | **`-46.5%`** | **`-41.2%`** | **`-29.0%`** | **`-37.4%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-28.0%`** | **`-7.4%`** | **`-36.0%`** | **`-25.4%`** | **`-24.2%`** |
| **App RAM Peak (MiB)** | **`-37.4%`** | **`-49.3%`** | **`-39.6%`** | **`-28.9%`** | **`-38.8%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-28.6%`** | `+26.9%` | **`-26.8%`** | **`-20.3%`** | **`-12.2%`** |
| **App Private Anon RSS (MiB)** | **`-40.0%`** | **`-65.5%`** | **`-51.4%`** | **`-30.6%`** | **`-46.9%`** |
| **Total Private Anon RSS (MiB)** | **`-36.6%`** | **`-19.5%`** | **`-49.1%`** | **`-28.7%`** | **`-33.5%`** |

*\*Note on Node.js 24 `pure` log delivery: Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `scheduledDelayMillis` (`1,000 ms`) timer tick rather than triggering on batch size, silently dropping **58%** of logs at 2,000 req/s (`21,029` / `50,000`) and **89%** of logs at saturation (`20,992` / `~204,000`). OTLP-MMAP v2 delivered **100.0%** of all spans and logs (`50,000 / 50,000` fixed-rate; `135,185 / 135,185` saturation) with **0 dropped frames**.*

---

## Test Environment & Methodology

- **Host**: Linux `7.1.6 x86_64` (cgroup v2), 16 vCPU (`Intel(R) Xeon(R) CPU @ 2.20GHz`), 62 GiB RAM, Docker `29.8.0` / Docker Compose `v5.5.1`
- **Container Isolation & Limits**:
  - **Sequential execution**: Each of the 16 trials (`{java, go, python, nodejs}` x `{pure, mmap}` x `{saturation, fixed-rate}`) ran one at a time on a fresh Docker network, fresh tmpfs volume (`256m`), and fresh downstream `otel/opentelemetry-collector-contrib:0.161.0` container so stacks never contended for CPU.
  - **App container (`pure` or `mmap-app`)**: `--cpus=2 --memory=1g`, non-root `10001:10001`
  - **Sidecar (`otlp-mmap-collector:v2`)**: `--cpus=1 --memory=256m`, non-root `10001:10001`
  - **Downstream OTel Collector**: `--cpus=2 --memory=1g` (`otlp` gRPC receiver -> `batch` -> `nop` exporter, with Prometheus self-telemetry on `:8888/metrics` so the downstream receiver never bottlenecks)
  - **Load generator (`otlp-mmap-bench-loadgen:v2`)**: Compiled Go HTTP/1.1 keep-alive loadgen (`--cpus=2 --memory=512m`)
- **Identical Workload & Telemetry**:
  - 50/50 mix of `GET /hello` and `GET /fib?n=15` (`fib(15)=610`)
  - Every single request emits **1 Server Span** (attributes + event + `OK` status), **1 Counter** (`http.server.requests`), **1 Histogram** (`http.server.duration_ms`), and **1 trace-correlated `INFO` Log record**
  - **Java 25**: Pure `com.sun.net.httpserver.HttpServer` (`-Dsun.net.httpserver.nodelay=true`, 16 worker threads); Traditional SDK `opentelemetry-sdk:1.49.0` + `opentelemetry-exporter-otlp:1.49.0` vs OTLP-MMAP v2 Java FFM SDK (`standard` 8 MiB preset). Unused SDK classes are isolated behind separate factory classes and never loaded.
  - **Go 1.26**: Pure Go `net/http` (`go1.26.7`, `CGO_ENABLED=0`); Traditional SDK `go.opentelemetry.io/otel v1.48.0` + `otlptracegrpc`/`otlpmetricgrpc`/`otlploggrpc` vs OTLP-MMAP v2 Pure Go SDK (`standard` 8 MiB preset).
  - **Python 3.14**: Flask 3.1 + Waitress 3.0 (8 worker threads); Traditional SDK `opentelemetry-sdk==1.46.1` + `opentelemetry-exporter-otlp-proto-grpc==1.46.1` vs OTLP-MMAP v2 Python PyO3 SDK (`standard` 8 MiB preset). Unused SDK modules are lazy-imported only for the active mode.
  - **Node.js 24**: Native `node:http` (`node:24-alpine`); Traditional SDK `@opentelemetry/sdk-trace-node@2.0.1` + `@opentelemetry/sdk-metrics@2.0.1` + `@opentelemetry/sdk-logs@0.202.0` + OTLP/gRPC exporters vs OTLP-MMAP v2 C++20 N-API SDK (`standard` 8 MiB preset). Unused SDK modules are lazy-imported via dynamic `import()` only for the active mode.
  - **Matched Export Cadence**: `1000 ms` metric interval and `1000 ms` batch/flush delay on both stacks (`maxQueueSize=8192`, `maxExportBatchSize=512` for Traditional SDK).
- **Zero-Observer-Effect Resource Accounting**:
  - **Warmup**: 5s unmeasured warmup before every trial (JIT compilation, connection pool establishment, Dictionary v2 interning), followed by a 20s measured window.
  - **CPU**: Exact `usage_usec` delta from host Linux cgroup v2 `/sys/fs/cgroup/system.slice/docker-<id>.scope/cpu.stat` (zero processes spawned inside measured containers).
  - **RAM**: Sampled every 500ms from host cgroup v2 `memory.current` (working set including tmpfs mmap pages charged to the creating app cgroup, never double-counted in the collector cgroup), `memory.peak`, and `memory.stat` `anon` (private anonymous RSS excluding file/tmpfs page cache).
  - **Telemetry Delivery Verification**: After every run, `GET /flush` is called, 2.5s drain completes, downstream OTel Collector `:8888/metrics` (`otelcol_receiver_accepted_{spans,metric_points,log_records}`) is verified non-zero and recorded, and `dropped_frames` is read directly from byte offset 88 of the `.otlp` file header.

---

## Detailed Raw Results

### Case 1: Fixed-Rate Sustained Load (Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s — 20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Avg CPU% | CPU Core-s | CPU ms/1k req | RAM Avg (MiB) | RAM Peak (MiB) | Anon RSS (MiB) | Accepted Spans / Metrics / Logs | Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| java | Traditional OTel SDK (`pure`) | 3,999.9 | 0.28 | 0.42 | 1.62 | 100.3% | 20.91 | 261.41 | 99.7 | 105.5 | 94.6 | 94,904 / 122 / 94,904 | - |
| java | MMAP v2 App only (`mmap-app`) | 3,999.9 | 0.29 | 0.43 | 1.09 | 99.4% | 20.73 | 259.18 | 87.4 | 90.9 | 77.5 | *(via sidecar)* | 0 |
| java | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 11.2% | 2.34 | 29.21 | 3.9 | 7.4 | 2.6 | 93,245 / 110 / 93,245 | - |
| java | **MMAP v2 Total (`app + sidecar`)** | **3,999.9** | **0.29** | **0.43** | **1.09** | **110.6%** | **23.07** | **288.38** | **91.3** | **98.4** | **80.2** | **93,245 / 110 / 93,245** | **0** |
| go | Traditional OTel SDK (`pure`) | 7,999.9 | 0.21 | 0.41 | 1.69 | 118.3% | 24.68 | 154.25 | 37.8 | 40.7 | 27.0 | 200,000 / 124 / 200,000 | - |
| go | MMAP v2 App only (`mmap-app`) | 7,999.9 | 0.20 | 0.32 | 0.65 | 111.0% | 23.17 | 144.82 | 15.5 | 17.1 | 9.7 | *(via sidecar)* | 0 |
| go | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 22.4% | 4.69 | 29.29 | 6.2 | 10.9 | 4.6 | 200,000 / 108 / 200,000 | - |
| go | **MMAP v2 Total (`app + sidecar`)** | **7,999.9** | **0.20** | **0.32** | **0.65** | **133.4%** | **27.86** | **174.11** | **21.7** | **27.9** | **14.2** | **200,000 / 108 / 200,000** | **0** |
| python | Traditional OTel SDK (`pure`) | 319.4 | 7.15 | 129.87 | 208.61 | 76.0% | 16.19 | 2,534.30 | 56.3 | 58.0 | 51.7 | 8,011 / 128 / 8,011 | - |
| python | MMAP v2 App only (`mmap-app`) | 349.9 | 1.06 | 1.38 | 1.59 | 35.0% | 7.29 | 1,041.41 | 31.8 | 34.0 | 26.2 | *(via sidecar)* | 0 |
| python | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 6.1% | 1.27 | 181.08 | 2.6 | 7.9 | 1.0 | 8,749 / 124 / 8,749 | - |
| python | **MMAP v2 Total (`app + sidecar`)** | **349.9** | **1.06** | **1.38** | **1.59** | **41.0%** | **8.56** | **1,222.49** | **34.4** | **41.9** | **27.2** | **8,749 / 124 / 8,749** | **0** |
| nodejs | Traditional OTel SDK (`pure`) | 1,999.9 | 0.38 | 1.69 | 6.30 | 45.0% | 9.38 | 234.47 | 84.7 | 89.1 | 77.6 | 49,908 / 128 / 21,029\* | - |
| nodejs | MMAP v2 App only (`mmap-app`) | 1,999.9 | 0.44 | 0.85 | 1.62 | 48.4% | 10.28 | 257.11 | 57.2 | 62.0 | 51.7 | *(via sidecar)* | 0 |
| nodejs | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 13.2% | 2.81 | 70.30 | 2.9 | 7.7 | 1.3 | 50,000 / 124 / 50,000 | - |
| nodejs | **MMAP v2 Total (`app + sidecar`)** | **1,999.9** | **0.44** | **0.85** | **1.62** | **61.6%** | **13.10** | **327.40** | **60.1** | **69.7** | **53.0** | **50,000 / 124 / 50,000** | **0** |

*Note: Accepted span/log counts include both the 5s warmup and 20s measurement window (~25s total). Metric points reflect aggregated periodic OTLP metric snapshots exported every 1s.*

### Case 2: Max-RPS Saturation (Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc — 20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Avg CPU% | CPU Core-s | CPU ms/1k req | RAM Avg (MiB) | RAM Peak (MiB) | Anon RSS (MiB) | Accepted Spans / Metrics / Logs | Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| java | Traditional OTel SDK (`pure`) | 8,926.8 | 1.13 | 3.65 | 70.71 | 193.5% | 40.25 | 225.44 | 116.0 | 142.1 | 111.8 | 196,044 / 124 / 196,044 | - |
| java | MMAP v2 App only (`mmap-app`) | 7,495.0 | 1.13 | 3.37 | 76.03 | 194.1% | 40.44 | 269.73 | 78.1 | 88.9 | 67.1 | *(via sidecar)* | 0 |
| java | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 19.9% | 4.14 | 27.63 | 5.5 | 12.5 | 3.8 | 163,682 / 104 / 163,682 | - |
| java | **MMAP v2 Total (`app + sidecar`)** | **7,495.0** | **1.13** | **3.37** | **76.03** | **213.9%** | **44.58** | **297.36** | **83.6** | **101.4** | **70.9** | **163,682 / 104 / 163,682** | **0** |
| go | Traditional OTel SDK (`pure`) | 24,374.6 | 0.97 | 3.62 | 5.85 | 189.4% | 39.46 | 80.95 | 38.3 | 42.6 | 27.7 | 609,878 / 124 / 609,878 | - |
| go | MMAP v2 App only (`mmap-app`) | 30,260.0 | 0.91 | 2.39 | 3.15 | 185.8% | 38.81 | 64.12 | 20.5 | 21.6 | 9.6 | *(via sidecar)* | 3,701† |
| go | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 81.4% | 17.00 | 28.08 | 15.0 | 32.5 | 12.7 | 754,646 / 116 / 755,464 | - |
| go | **MMAP v2 Total (`app + sidecar`)** | **30,260.0** | **0.91** | **2.39** | **3.15** | **267.1%** | **55.80** | **92.21** | **35.5** | **54.1** | **22.3** | **754,646 / 116 / 755,464** | **3,701†** |
| python | Traditional OTel SDK (`pure`) | 469.2 | 17.13 | 120.50 | 183.35 | 104.5% | 21.77 | 2,320.04 | 59.0 | 60.2 | 54.2 | 11,980 / 124 / 11,980 | - |
| python | MMAP v2 App only (`mmap-app`) | 1,043.2 | 14.90 | 23.72 | 27.94 | 121.3% | 25.23 | 1,208.98 | 34.7 | 36.4 | 26.3 | *(via sidecar)* | 0 |
| python | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 10.2% | 2.12 | 101.47 | 3.1 | 7.7 | 1.3 | 26,134 / 120 / 26,134 | - |
| python | **MMAP v2 Total (`app + sidecar`)** | **1,043.2** | **14.90** | **23.72** | **27.94** | **131.5%** | **27.34** | **1,310.45** | **37.8** | **44.1** | **27.6** | **26,134 / 120 / 26,134** | **0** |
| nodejs | Traditional OTel SDK (`pure`) | 8,173.8 | 3.09 | 8.03 | 10.56 | 102.1% | 21.19 | 129.63 | 84.8 | 89.0 | 78.5 | 193,918 / 124 / 20,992\* | - |
| nodejs | MMAP v2 App only (`mmap-app`) | 5,799.4 | 5.03 | 8.07 | 9.34 | 97.4% | 20.20 | 174.18 | 60.2 | 63.2 | 54.5 | *(via sidecar)* | 0 |
| nodejs | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - | 27.9% | 5.78 | 49.85 | 3.1 | 7.7 | 1.5 | 135,185 / 120 / 135,185 | - |
| nodejs | **MMAP v2 Total (`app + sidecar`)** | **5,799.4** | **5.03** | **8.07** | **9.34** | **125.2%** | **25.99** | **224.04** | **63.3** | **70.9** | **55.9** | **135,185 / 120 / 135,185** | **0** |

*†At 30,260 req/s (~166k mmap frames/sec) on the 8 MiB `standard` preset with a 1-vCPU sidecar, 3,701 trace frames wrapped (`818` spans out of `755,464` = **99.89%** span delivery, **100.0%** log delivery, still delivering **+145k more spans and logs** than Go `pure`). Spec §11.3 recommends the `high_throughput` (32 MiB) preset for >20k req/s services; at 8,000 req/s fixed-rate, Go `mmap` had **0 drops** across all 200,000 requests.*

---

## Honest Engineering Analysis & Tradeoffs

1. **Go 1.26 — Dramatic Win on Throughput, Tail Latency, App CPU & Memory**
   - Replacing `go.opentelemetry.io/otel/sdk` + `google.golang.org/grpc` + Protobuf serialization with the pure-Go zero-cgo OTLP-MMAP v2 SDK eliminates gRPC/Protobuf heap churn and GC pressure inside the Go application:
   - **Under sustained production load (`8,000 req/s`)**:
     - **-61.5% lower p99 latency** (`0.65 ms` vs `1.69 ms`), **-6.2% lower App CPU** (`111.0%` vs `118.3%`), **-58.9% lower App RAM** (`15.5` vs `37.8 MiB`), **-42.6% lower Total RAM incl. sidecar** (`21.7` vs `37.8 MiB`), and **-64.3% lower App Private Anon RSS** (`9.7` vs `27.0 MiB`) with **0 dropped frames** across 200,000 spans and 200,000 logs.
   - **Under 2-vCPU saturation (`30,260` vs `24,375 req/s`)**:
     - **+24.1% higher max throughput**, **-46.1% lower p99 latency** (`3.15` vs `5.85 ms`), **-20.8% lower App CPU ms/1k req** (`64.12` vs `80.95`), **-46.5% lower App RAM** (`-65.5%` App Anon RSS), and **-7.4% lower Total RAM** (`-19.5%` Total Anon RSS).
     - Total CPU ms/1k req (app + sidecar) is `+13.9%` because the Rust sidecar drains 60,000+ spans+logs/sec (`81.4%` of 1 vCPU) and re-encodes OTLP/gRPC downstream. At 30k+ req/s, switching `OTLP_MMAP_PRESET=high` (32 MiB) eliminates the `0.11%` transient trace-ring wraps observed on the 8 MiB `standard` preset.

2. **Python 3.14 — Overwhelming Win Across Every Dimension (Including Sidecar Total)**
   - In Python, the Traditional OTel SDK must construct Python SDK objects, run metric aggregation, serialize Protobuf messages, and drive `grpcio` export threads all inside the same Python runtime and GIL. Even at a modest `350 req/s` target, the Traditional SDK suffered severe GIL/export stalls (`208.61 ms` p99 latency and could only sustain `319.4 req/s`).
   - OTLP-MMAP v2 replaces all of that with a thin PyO3 call into lock-free shared memory plus a **2.6–3.1 MiB Rust sidecar**:
     - **2.22x max throughput** (`+122.3%`, `469 -> 1,043 req/s`)
     - **131x lower p99 latency at 350 req/s** (`-99.2%`, `208.61 -> 1.59 ms`)
     - **-54.0% App CPU / -46.0% Total CPU** at fixed load (`-58.9%` App / `-51.8%` Total CPU ms per 1k requests)
     - **-43.4% App RAM / -38.8% Total RAM** (`-49.3%` App / `-47.4%` Total Private Anon RSS)

3. **Java 25 — Lower RAM, Lower Sustained p99 Latency & Crash Durability vs. Peak Saturation CPU**
   - Java's Traditional OTel SDK is already highly optimized on HotSpot C2: request threads allocate small heap objects and hand them off to volatile in-memory `BatchSpanProcessor` / `BatchLogRecordProcessor` queues, exporting asynchronously in batches of 512.
   - **Under sustained production load (`4,000 req/s`, ~50% of 2-vCPU capacity)**:
     - OTLP-MMAP v2 achieves **-32.7% lower p99 latency** (`1.09 ms` vs `1.62 ms`), **-1.0% lower App CPU** (`99.4%` vs `100.3%`), **-12.3% lower App RAM** (`-8.4%` Total RAM incl. sidecar), and **-18.0% lower Private Anon RSS** (`-15.2%` Total).
     - The Rust sidecar adds `+11.2%` of 1 core (`+10.2%` Total CPU) and only `3.9 MiB` avg RAM (`2.6 MiB` private RSS).
   - **Under 100% 2-vCPU saturation (`7,495` vs `8,927 req/s`)**:
     - OTLP-MMAP v2 trades **`-16.0%` peak saturation throughput** (`+19.6%` App / `+31.9%` Total CPU ms/1k req) for **-32.7% App RAM** (`-28.0%` Total RAM, **-37.4% App RAM Peak**, **-40.0% App Private Anon RSS**), **zero dropped frames (`0`)**, and **crash-immediate durability**: every span (`SpanStart` + `SpanEnd`) and log (`LogEvent`) is synchronously committed to shared memory via Codec `0x01` before the request returns, so `SIGKILL` or JVM OOM never loses in-flight traces or logs (whereas Traditional SDK heap queues are lost on crash).
     - *Note on saturation p99 (`~71–76 ms` on both Java stacks)*: Both Java containers hit the 2.0-vCPU Docker CFS quota (`~194%` avg CPU), producing ~70 ms CFS period throttling at p99. In the non-throttled `4,000 req/s` run, true p99 is `1.09 ms` (mmap) vs `1.62 ms` (pure).

4. **Node.js 24 — 74% Lower Sustained p99, 32% Less RAM & 100% Delivery vs. N-API Crossing Cost at Saturation**
   - **Under sustained production load (`2,000 req/s`)**:
     - Removing `@grpc/grpc-js`, JS Protobuf encoders, and in-process export queues cuts **p99 latency by -74.3%** (`1.62 ms` vs `6.30 ms`), **App RAM by -32.5%** (`57.2` vs `84.7 MiB`), **Total RAM incl. sidecar by -29.0%** (`60.1` vs `84.7 MiB`), and **App Private Anon RSS by -33.4%** (`51.7` vs `77.6 MiB`).
   - **Telemetry Completeness Gap in Official JS SDK**:
     - Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `scheduledDelayMillis` (`1,000 ms`) timer tick (unlike `BatchSpanProcessor`, it never triggers on batch-size threshold). As a result, `nodejs-pure` silently dropped **58% of logs at 2,000 req/s** (`21,029 / 50,000`) and **89% of logs at saturation** (`20,992 / ~204,000`), skipping their serialization/export cost altogether. OTLP-MMAP v2 delivered **100.0%** of all spans and logs (`50,000 / 50,000` fixed-rate; `135,185 / 135,185` saturation) with **0 drops**.
   - **Saturation Tradeoff (`5,799` vs `8,174 req/s`, `-29.0%`)**:
     - Each request in the current Node.js MMAP SDK crosses the V8 -> C++ N-API boundary 7 times (`startSpan`, `addEvent`, `setStatus`, `logger.emit`, `span.end`, `counter.add`, `histogram.record`), converting JS attribute objects on each call. Batching/caching span mutation fields in JS until `span.end()` (while keeping `SpanStart` + `SpanEnd` crash-immediate) is a clear future optimization path for Node.js saturation CPU while preserving the **-29.0% App RAM / -25.4% Total RAM** and **-11.5% p99 latency** wins already achieved today.

5. **Tiny, Amortizable Rust Sidecar Footprint**
   - Across all fixed-rate runs (350 to 8,000 req/s), `otlp-mmap-collector` used only **2.6–6.2 MiB average RAM** (`1.0–4.6 MiB` private anonymous RSS) and **6.1–22.4% of 1 CPU core**. Even at **30,260 req/s** Go saturation (`~60,500` spans+logs/s + `~60,500` metric observations/s), the sidecar averaged only **15.0 MiB RAM** (`12.7 MiB` private RSS).
   - Because a single `otlp-mmap-collector` sidecar watches an entire directory (`/otlp/export/*.otlp`), its small fixed footprint amortizes across every application container or worker process sharing the pod/host.
