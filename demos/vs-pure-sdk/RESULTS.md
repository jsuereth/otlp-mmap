# Benchmark Results: Traditional OTel SDK vs. OTLP-MMAP

Controlled, CPU-isolated Docker benchmark measurements across Java, Go, Python, and Node.js comparing:

- **Traditional OpenTelemetry SDK (`pure`)**: Official `opentelemetry-sdk` + OTLP/gRPC exporter (`BatchSpanProcessor`, `PeriodicMetricReader`/`PeriodicExportingMetricReader`, and `BatchLogRecordProcessor`).
- **OTLP-MMAP (`mmap`)**: OTLP-MMAP SDKs writing to a shared `tmpfs` memory-mapped file drained asynchronously by the `otlp-mmap-collector` Rust sidecar into the same downstream OpenTelemetry Collector.

All numbers below were produced by [`./run_comparison.sh --sweep`](./run_comparison.sh) (dataset: [`./results.json`](./results.json); charts: [`./generate_charts.py`](./generate_charts.py)). Across 48 sequential trials (16 fixed-rate/saturation + 32 concurrency-sweep, 5.18M+ measured requests, 6.40M+ including warmup, 0 HTTP errors), OTLP-MMAP had 0.00% log drops across all 24 MMAP trials, 0 dropped mmap frames on 22 of 24 trials (99.89%–99.97% span delivery at 27.8k–28.8k req/s Go saturation on the 8 MiB `standard` preset), and verified downstream OTel Collector ingestion on every trial.

---

## Visual Summary

![Throughput & Concurrency Scaling Comparison](charts/throughput-comparison.svg)

![CPU Utilization & Scaling Efficiency Comparison](charts/cpu-comparison.svg)

![Memory Footprint & Concurrency Scaling Comparison](charts/memory-comparison.svg)

---

## Summary

### Sustained Load (Fixed-Rate: Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

| Metric (`(mmap - pure) / pure`) | Java | Go | Python | Node.js | 4-Lang Avg |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | `0.0%` *(4,000/s)* | `0.0%` *(8,000/s)* | **`+6.4%`** *(pure fell to 328.8/s)* | `0.0%` *(2,000/s)* | **`+1.6%`** |
| **Latency p50 (ms)** | `0.0%` *(0.28 -> 0.28)* | **`-3.8%`** *(0.21 -> 0.20)* | **`-86.0%`** *(7.34 -> 1.03)* | **`-7.1%`** *(0.37 -> 0.34)* | **`-24.2%`** |
| **Latency p99 (ms)** | **`-25.8%`** *(1.48 -> 1.10)* | **`-67.4%`** *(1.70 -> 0.56)* | **`-99.2%`** *(208.10 -> 1.56)* | **`-87.1%`** *(5.83 -> 0.75)* | **`-69.9%`** |
| **App CPU (%)** | **`-11.2%`** | **`-7.2%`** | **`-54.3%`** | **`-19.9%`**\* | **`-23.1%`** |
| **Total CPU (App + Sidecar %)** | `+0.2%` | `+10.8%` | **`-46.4%`** | `+17.6%`\* | **`-4.5%`** |
| **App CPU ms / 1k requests** | **`-10.6%`** | **`-7.2%`** | **`-56.9%`** | **`-19.7%`**\* | **`-23.6%`** |
| **Total CPU ms / 1k requests** | `+0.9%` | `+10.8%` | **`-49.5%`** | `+17.8%`\* | **`-5.0%`** |
| **App RAM Avg (MiB)** | **`-14.1%`** | **`-54.4%`** | **`-44.5%`** | **`-45.1%`** | **`-39.5%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-8.1%`** | **`-34.8%`** | **`-39.8%`** | **`-37.9%`** | **`-30.1%`** |
| **App RAM Peak (MiB)** | **`-21.6%`** | **`-55.2%`** | **`-42.5%`** | **`-42.8%`** | **`-40.5%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-8.2%`** | **`-13.2%`** | **`-29.1%`** | **`-27.3%`** | **`-19.4%`** |
| **App Private Anon RSS (MiB)** | **`-18.8%`** | **`-62.4%`** | **`-49.9%`** | **`-47.1%`** | **`-44.5%`** |
| **Total Private Anon RSS (MiB)** | **`-14.0%`** | **`-42.0%`** | **`-47.8%`** | **`-41.6%`** | **`-36.4%`** |
| **Telemetry Delivery (Spans / Logs)** | Pure `100%/100%` · MMAP **`100%/100%`** | Pure `100%/100%` · MMAP **`100%/100%`** | Pure `100%/100%` · MMAP **`100%/100%`** | Pure `100% / 42.1%` (**57.9% drop**) · MMAP **`100%/100%`** | **0.00% MMAP drops** |

### Peak Saturation Load (Max-RPS: Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc)

| Metric (`(mmap - pure) / pure`) | Java | Go | Python | Node.js | 4-Lang Avg |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | **`+32.1%`** *(8,416 -> 11,119)* | **`+12.4%`** *(24,742 -> 27,822)* | **`+128.9%`** *(465 -> 1,064)* | **`+47.9%`**\* *(7,473 -> 11,052)* | **`+55.3%`** |
| **Latency p50 (ms)** | **`-7.2%`** *(1.15 -> 1.06)* | `+0.1%` *(0.95 -> 0.96)* | **`-15.0%`** *(17.15 -> 14.57)* | **`-21.5%`**\* *(3.23 -> 2.54)* | **`-10.9%`** |
| **Latency p99 (ms)** | **`-8.5%`** *(72.10 -> 65.97)* | **`-31.9%`** *(5.89 -> 4.01)* | **`-87.3%`** *(215.79 -> 27.32)* | **`-58.6%`**\* *(13.15 -> 5.44)* | **`-46.6%`** |
| **App CPU (%)** | **`-0.9%`** | **`-1.8%`** | `+16.4%` | **`-6.2%`** | `+1.9%` |
| **Total CPU (App + Sidecar %)** | `+14.7%` | `+40.8%` | `+26.0%` | `+72.8%`\* | `+38.6%` |
| **App CPU ms / 1k requests** | **`-25.0%`** | **`-12.1%`** | **`-49.2%`** | **`-36.6%`**\* | **`-30.7%`** |
| **Total CPU ms / 1k requests** | **`-13.1%`** | `+26.1%` | **`-45.0%`** | `+16.9%`\* | **`-3.8%`** |
| **App RAM Avg (MiB)** | **`-31.4%`** | **`-48.1%`** | **`-40.2%`** | **`-47.2%`** | **`-41.7%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-25.0%`** | **`-1.4%`** | **`-30.5%`** | **`-38.5%`** | **`-23.8%`** |
| **App RAM Peak (MiB)** | **`-40.9%`** | **`-49.3%`** | **`-38.4%`** | **`-47.4%`** | **`-44.0%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-27.2%`** | `+39.9%` | **`-16.5%`** | **`-32.8%`** | **`-9.2%`** |
| **App Private Anon RSS (MiB)** | **`-36.5%`** | **`-66.3%`** | **`-51.4%`** | **`-49.6%`** | **`-51.0%`** |
| **Total Private Anon RSS (MiB)** | **`-31.3%`** | **`-9.1%`** | **`-44.7%`** | **`-42.6%`** | **`-31.9%`** |
| **Telemetry Delivery (Spans / Logs)** | Pure `100%/100%` · MMAP **`100%/100%`** | Pure `100%/100%` · MMAP **`99.97%/100%`**† | Pure `100%/100%` · MMAP **`100%/100%`** | Pure `100% / 11.6%` (**88.4% drop**) · MMAP **`100%/100%`** | **99.99%+ MMAP delivery** |

*\*Note on Node.js `pure` log delivery: Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `scheduledDelayMillis` (`1,000 ms`) timer tick rather than triggering on batch size, dropping 57.9% of logs at 2,000 req/s (`20,992 / 49,892`), 88.4% at saturation (`20,992 / 181,122`), and 66.1%–84.8% across the concurrency sweep — skipping their export CPU. OTLP-MMAP delivered 100.0% of all spans and logs (`50,000 / 49,995` fixed-rate; `268,144 / 268,144` saturation; 100% across all sweep points) with 0 dropped frames.*

---

## Impact of SDK Optimizations & Security Hardening

Following the initial 4-language benchmark baseline, hot-path optimizations for Java (per-thread SPSC metric batching, zero-alloc span/log fast paths, `S=16` standard preset) and Node.js (zero-alloc N-API fast paths, JS TLV scratch/WeakMap attribute caching, slab ID pool) alongside security hardening (atomic snapshot shared-memory reads, lifecycle guards, bounded collector/SDK limits, zero-syscall `at_fork` guard) produced:

| Language & Workload | Metric | Initial Baseline | Current | Improvement |
|---|---|---:|---:|---:|
| **Java — Saturation (`c=32`)** | Max Throughput (req/s) | 7,495 (`-16.0%` vs pure) | **11,119** (**`+32.1%`** vs pure) | **`+48.4%` faster** |
| **Java — Saturation (`c=32`)** | Total CPU ms / 1k req (App+Sidecar) | 297.4 (`+31.9%` vs pure) | **208.4** (**`-13.1%`** vs pure) | **`-29.9%` less total CPU/req** |
| **Java — Fixed-Rate (`4k/s`)** | App CPU% / Total CPU% | 99.4% / 110.6% (`+10.2%` tot) | **89.1% / 100.6%** (`+0.2%` tot) | **`-10.4%` app CPU, 0% drops** |
| **Node.js — Saturation (`c=32`)** | Max Throughput (req/s) | 5,799 (`-29.0%` vs pure) | **11,052** (**`+47.9%`** vs pure) | **`+90.6%` (`1.91×`) faster** |
| **Node.js — Saturation (`c=32`)** | App CPU ms / 1k req | 174.2 (`+34.4%` vs pure) | **91.3** (**`-36.6%`** vs pure) | **`-47.6%` less app CPU/req** |
| **Node.js — Fixed-Rate (`2k/s`)** | App CPU% / p99 / App RAM | 48.4% / 1.62 ms / 57.2 MiB | **33.1% / 0.75 ms / 42.2 MiB** | **`-31.6%` app CPU, `-53.7%` p99, `-26.2%` RAM** |
| **4-Lang Avg — Saturation** | Throughput / Total CPU ms/1k | `+25.4%` / `+18.8%` | **`+55.3%` / `-3.8%`** | **All 4 languages win on RPS, p99 & RAM** |
| **4-Lang Avg — Fixed-Rate** | App CPU% / Total CPU% | `-13.4%` / `+3.5%` | **`-23.1%` / `-4.5%`** | **Net negative Total CPU incl. sidecar** |

---

## Test Environment & Methodology

- **Host**: Linux `7.1.6 x86_64` (cgroup v2), 16 vCPU (`Intel(R) Xeon(R) CPU @ 2.20GHz`), 63 GiB RAM, Docker `29.8.0` / Docker Compose `v5.5.1`
- **Container Isolation & Limits**:
  - **Sequential execution**: Every trial (16 fixed-rate/saturation + 32 concurrency-sweep = 48 isolated trials) ran one at a time on a fresh Docker network, fresh `tmpfs` volume (`256m`, `uid=10001,gid=10001,mode=0770`), and fresh downstream `otel/opentelemetry-collector-contrib:0.161.0` container so stacks never contended for CPU.
  - **App container (`pure` or `mmap-app`)**: `--cpus=2 --memory=1g`, non-root `10001:10001`
  - **Sidecar (`otlp-mmap-collector:v2`)**: `--cpus=1 --memory=256m`, non-root `10001:10001`
  - **Downstream OTel Collector**: `--cpus=2 --memory=1g` (`otlp` gRPC receiver -> `batch` -> `nop` exporter, with Prometheus self-telemetry on `:8888/metrics` so the downstream receiver never bottlenecks)
  - **Load generator (`otlp-mmap-bench-loadgen:v2`)**: Compiled Go HTTP/1.1 keep-alive loadgen (`--cpus=2 --memory=512m`, non-root `10001:10001`)
- **Identical Workload & Telemetry**:
  - 50/50 mix of `GET /hello` and `GET /fib?n=15` (`fib(15)=610`)
  - Every request emits 1 Server Span (attributes + event + `OK` status), 1 Counter (`http.server.requests`), 1 Histogram (`http.server.duration_ms`), and 1 trace-correlated `INFO` Log record
  - **Java 25**: `com.sun.net.httpserver.HttpServer` (`-Dsun.net.httpserver.nodelay=true`, 16 worker threads); Traditional SDK `opentelemetry-sdk:1.49.0` + `opentelemetry-exporter-otlp:1.49.0` vs OTLP-MMAP Java FFM SDK (`standard` 8 MiB preset, `S=16` SPSC shards). Unused SDK classes are isolated behind separate factory classes and never loaded.
  - **Go 1.26**: Go `net/http` (`go1.26`, `CGO_ENABLED=0`); Traditional SDK `go.opentelemetry.io/otel v1.48.0` + `otlptracegrpc`/`otlpmetricgrpc`/`otlploggrpc` vs OTLP-MMAP Go SDK (`standard` 8 MiB preset).
  - **Python 3.14**: Flask 3.1 + Waitress 3.0 (8 worker threads); Traditional SDK `opentelemetry-sdk==1.46.1` + `opentelemetry-exporter-otlp-proto-grpc==1.46.1` vs OTLP-MMAP Python SDK (`standard` 8 MiB preset). Unused SDK modules are lazy-imported only for the active mode.
  - **Node.js 24**: Native `node:http` (`node:24-alpine`); Traditional SDK `@opentelemetry/sdk-trace-node@2.0.1` + `@opentelemetry/sdk-metrics@2.0.1` + `@opentelemetry/sdk-logs@0.202.0` + OTLP/gRPC exporters vs OTLP-MMAP Node.js SDK (`standard` 8 MiB preset). Unused SDK modules are lazy-imported via dynamic `import()` only for the active mode.
  - **Matched Export Cadence**: `1000 ms` metric interval and `1000 ms` batch/flush delay on both stacks (`maxQueueSize=8192`, `maxExportBatchSize=512` for Traditional SDK).
- **Resource & Drop Accounting**:
  - **Warmup**: 5s unmeasured warmup before every fixed-rate/saturation trial (3s for concurrency sweep), followed by a 20s measured window (10s for concurrency sweep). Both warmup and measured request counts are captured so `expected_spans` / `expected_logs` are exact.
  - **CPU**: `usage_usec` delta from host Linux cgroup v2 `/sys/fs/cgroup/system.slice/docker-<id>.scope/cpu.stat` (no processes spawned inside measured containers).
  - **RAM**: Sampled every 500ms from host cgroup v2 `memory.current` (working set including file page cache and `tmpfs` mmap pages charged to the creating app cgroup, never double-counted in the collector cgroup), `memory.peak`, and `memory.stat` `anon` (private anonymous RSS excluding file/tmpfs page cache — reported alongside working set so page-cache variance is transparent).
  - **Telemetry Delivery Verification**: After every run, `GET /flush` is called, 2.5s drain completes, downstream OTel Collector `:8888/metrics` (`otelcol_receiver_accepted_{spans,metric_points,log_records}`) is verified non-zero and compared against `expected_spans`/`expected_logs` to compute `span_drop_pct` & `log_drop_pct`, and `mmap_dropped_frames` is read directly from the `.otlp` file header.

---

## Detailed Raw Results

### Case 1: Fixed-Rate Sustained Load (Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s — 20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Avg CPU% | CPU Core-s | CPU ms/1k req | RAM Avg (MiB) | RAM Peak (MiB) | Anon RSS (MiB) | Accepted Spans / Metrics / Logs | Span / Log Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | Traditional OTel SDK (`pure`) | 3,999.9 | 0.28 | 0.42 | 1.48 | 100.4% | 20.93 | 261.62 | 94.8 | 105.9 | 90.6 | 95,153 / 124 / 95,153 | 0.00% / 0.00% | - |
| java | MMAP App only (`mmap-app`) | 3,999.4 | 0.28 | 0.52 | 1.10 | 89.1% | 18.71 | 233.85 | 81.4 | 83.0 | 73.5 | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 11.5% | 2.40 | 30.06 | 5.7 | 14.2 | 4.3 | 95,401 / 108 / 95,401 | 0.00% / 0.00% | - |
| java | **MMAP Total (`app + sidecar`)** | **3,999.4** | **0.28** | **0.52** | **1.10** | **100.6%** | **21.11** | **263.91** | **87.2** | **97.2** | **77.9** | **95,401 / 108 / 95,401** | **0.00% / 0.00%** | **0** |
| go | Traditional OTel SDK (`pure`) | 7,999.0 | 0.21 | 0.41 | 1.70 | 119.3% | 24.94 | 155.88 | 34.8 | 39.1 | 26.3 | 199,982 / 124 / 199,982 | 0.00% / 0.00% | - |
| go | MMAP App only (`mmap-app`) | 7,999.9 | 0.20 | 0.31 | 0.56 | 110.8% | 23.15 | 144.67 | 15.9 | 17.6 | 9.9 | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 21.4% | 4.48 | 27.97 | 6.8 | 16.4 | 5.4 | 200,000 / 112 / 200,000 | 0.00% / 0.00% | - |
| go | **MMAP Total (`app + sidecar`)** | **7,999.9** | **0.20** | **0.31** | **0.56** | **132.2%** | **27.62** | **172.64** | **22.7** | **34.0** | **15.3** | **200,000 / 112 / 200,000** | **0.00% / 0.00%** | **0** |
| python | Traditional OTel SDK (`pure`) | 328.8 | 7.34 | 110.05 | 208.10 | 74.8% | 15.58 | 2,369.90 | 57.2 | 59.6 | 52.4 | 8,228 / 124 / 8,228 | 0.00% / 0.00% | - |
| python | MMAP App only (`mmap-app`) | 349.9 | 1.03 | 1.33 | 1.56 | 34.2% | 7.15 | 1,021.28 | 31.8 | 34.3 | 26.3 | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 5.9% | 1.23 | 176.27 | 2.7 | 8.0 | 1.1 | 8,749 / 124 / 8,749 | 0.00% / 0.00% | - |
| python | **MMAP Total (`app + sidecar`)** | **349.9** | **1.03** | **1.33** | **1.56** | **40.0%** | **8.38** | **1,197.55** | **34.5** | **42.2** | **27.4** | **8,749 / 124 / 8,749** | **0.00% / 0.00%** | **0** |
| nodejs | Traditional OTel SDK (`pure`) | 1,999.8 | 0.37 | 1.18 | 5.83 | 41.4% | 8.63 | 215.67 | 77.0 | 82.0 | 70.7 | 49,897 / 128 / 20,992\* | **0.00% / 57.93%** | - |
| nodejs | MMAP App only (`mmap-app`) | 1,999.9 | 0.34 | 0.59 | 0.75 | 33.1% | 6.92 | 173.13 | 42.2 | 46.9 | 37.4 | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 15.5% | 3.24 | 80.99 | 5.6 | 12.8 | 3.9 | 50,000 / 124 / 50,000 | 0.00% / 0.00% | - |
| nodejs | **MMAP Total (`app + sidecar`)** | **1,999.9** | **0.34** | **0.59** | **0.75** | **48.7%** | **10.16** | **254.12** | **47.8** | **59.6** | **41.3** | **50,000 / 124 / 50,000** | **0.00% / 0.00%** | **0** |

*Note: Accepted span/log counts cover both the 5s warmup and 20s measurement window (~25s total). Metric points reflect aggregated periodic OTLP metric snapshots exported every 1s. `Anon RSS` isolates private heap/stack memory excluding file/tmpfs page cache and shows `-14.0%` to `-47.8%` lower Total Private Anon RSS across all 4 languages.*

### Case 2: Max-RPS Saturation (Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc — 20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Avg CPU% | CPU Core-s | CPU ms/1k req | RAM Avg (MiB) | RAM Peak (MiB) | Anon RSS (MiB) | Accepted Spans / Metrics / Logs | Span / Log Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | Traditional OTel SDK (`pure`) | 8,416.1 | 1.15 | 3.81 | 72.10 | 193.7% | 40.37 | 239.84 | 119.2 | 148.7 | 114.9 | 186,488 / 124 / 186,488 | 0.00% / 0.00% | - |
| java | MMAP App only (`mmap-app`) | 11,119.1 | 1.06 | 2.80 | 65.97 | 192.0% | 40.03 | 179.99 | 81.7 | 87.9 | 73.0 | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 30.3% | 6.31 | 28.37 | 7.7 | 20.4 | 6.0 | 243,122 / 102 / 243,122 | 0.00% / 0.00% | - |
| java | **MMAP Total (`app + sidecar`)** | **11,119.1** | **1.06** | **2.80** | **65.97** | **222.3%** | **46.33** | **208.36** | **89.4** | **108.3** | **78.9** | **243,122 / 102 / 243,122** | **0.00% / 0.00%** | **0** |
| go | Traditional OTel SDK (`pure`) | 24,741.8 | 0.95 | 3.56 | 5.89 | 189.3% | 39.39 | 79.61 | 38.9 | 42.6 | 28.2 | 618,724 / 124 / 618,724 | 0.00% / 0.00% | - |
| go | MMAP App only (`mmap-app`) | 27,821.6 | 0.96 | 2.66 | 4.01 | 185.8% | 38.95 | 70.00 | 20.2 | 21.6 | 9.5 | *(via sidecar)* | *(via sidecar)* | 1,309† |
| go | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 80.8% | 16.93 | 30.43 | 18.1 | 38.0 | 16.1 | 701,341 / 116 / 701,634 | 0.03% / 0.00% | - |
| go | **MMAP Total (`app + sidecar`)** | **27,821.6** | **0.96** | **2.66** | **4.01** | **266.5%** | **55.88** | **100.42** | **38.3** | **59.6** | **25.6** | **701,341 / 116 / 701,634** | **0.03% / 0.00%** | **1,309†** |
| python | Traditional OTel SDK (`pure`) | 464.9 | 17.15 | 131.80 | 215.79 | 104.2% | 21.69 | 2,333.23 | 59.2 | 60.4 | 54.4 | 11,913 / 124 / 11,913 | 0.00% / 0.00% | - |
| python | MMAP App only (`mmap-app`) | 1,064.2 | 14.57 | 23.37 | 27.32 | 121.3% | 25.21 | 1,184.47 | 35.4 | 37.2 | 26.4 | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 10.0% | 2.09 | 98.05 | 5.7 | 13.2 | 3.7 | 26,709 / 120 / 26,709 | 0.00% / 0.00% | - |
| python | **MMAP Total (`app + sidecar`)** | **1,064.2** | **14.57** | **23.37** | **27.32** | **131.4%** | **27.30** | **1,282.51** | **41.1** | **50.4** | **30.1** | **26,709 / 120 / 26,709** | **0.00% / 0.00%** | **0** |
| nodejs | Traditional OTel SDK (`pure`) | 7,472.5 | 3.23 | 9.12 | 13.15 | 103.6% | 21.51 | 143.90 | 85.2 | 91.0 | 79.6 | 181,186 / 128 / 20,992\* | **0.00% / 88.41%** | - |
| nodejs | MMAP App only (`mmap-app`) | 11,051.6 | 2.54 | 4.74 | 5.44 | 97.1% | 20.18 | 91.28 | 45.0 | 47.9 | 40.1 | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP Sidecar (`otlp-mmap-collector`) | - | - | - | - | 81.8% | 17.00 | 76.89 | 7.4 | 13.3 | 5.6 | 268,144 / 120 / 268,144 | 0.00% / 0.00% | - |
| nodejs | **MMAP Total (`app + sidecar`)** | **11,051.6** | **2.54** | **4.74** | **5.44** | **179.0%** | **37.17** | **168.17** | **52.4** | **61.2** | **45.7** | **268,144 / 120 / 268,144** | **0.00% / 0.00%** | **0** |

*†At ~28k req/s (~155k mmap frames/sec) on the 8 MiB `standard` preset with a 1-vCPU sidecar, 1,309 trace frames wrapped (`293` spans out of `701,634` = **99.97%** span delivery, **100.00%** log delivery, still delivering **+82k more spans and logs** than Go `pure`). Spec §11.3 recommends the `high_throughput` (32 MiB) preset for >20k req/s services; at 8,000 req/s fixed-rate and at `c=1, 4, 32` in the Go sweep (including 28,065 req/s at `c=32`), Go `mmap` had **0 dropped frames**.*

---

### Case 3: 4-Language Concurrency Scaling Sweep (`c = 1, 4, 16, 32` — 3s Warmup + 10s Measured)

Sequential closed-loop scaling sweep across **all 4 languages** (`pure` vs `mmap` + sidecar, 32 isolated trials) under the exact same `--cpus=2 --memory=1g` app / `--cpus=1 --memory=256m` sidecar limits (reproducible via `./demos/vs-pure-sdk/run_comparison.sh --sweep` and stored under `concurrency_sweep` in [`./results.json`](./results.json)):

#### Java Concurrency Scaling

| Concurrency | Throughput (req/s: Pure -> **MMAP**) | p99 Latency (ms: Pure -> **MMAP**) | Avg CPU% (Pure -> App + Sidecar = Total) | CPU ms / 1k req (Pure -> App + Sidecar = **Total**) | Avg RAM MiB (Pure -> App + Sidecar = **Total**) | Total Anon RSS MiB (Pure -> **Total**) | Log Drop % (Pure / MMAP) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `c = 1` | 3,461.2 -> **3,343.6** (`-3.4%`) | 0.47 -> **0.47** (`+1.3%`) | 110.6% -> 94.6% + 8.6% = 103.2% | 343.1 -> 304.8 + 27.7 = **332.5** (`-3.1%`) | 86.3 -> 79.6 + 5.5 = **85.1** (`-1.4%`) | 82.5 -> **76.5** (`-7.3%`) | 0.0% / 0.0% |
| `c = 4` | 6,605.6 -> **9,701.2** (`+46.9%`) | 2.07 -> **0.88** (`-57.7%`) | 187.4% -> 186.1% + 24.3% = 210.3% | 305.3 -> 206.7 + 27.0 = **233.6** (`-23.5%`) | 83.6 -> 73.0 + 6.8 = **79.8** (`-4.5%`) | 79.6 -> **70.1** (`-12.0%`) | 0.0% / 0.0% |
| `c = 16` | 6,374.8 -> **7,053.6** (`+10.6%`) | 71.67 -> **72.74** (`+1.5%`) | 192.6% -> 189.6% + 17.8% = 207.4% | 325.1 -> 290.2 + 27.3 = **317.5** (`-2.4%`) | 88.9 -> 75.1 + 6.6 = **81.7** (`-8.2%`) | 84.9 -> **72.7** (`-14.4%`) | 0.0% / 0.0% |
| `c = 32` | 6,312.1 -> **7,177.6** (`+13.7%`) | 76.97 -> **76.06** (`-1.2%`) | 191.3% -> 189.6% + 18.5% = 208.1% | 328.0 -> 286.1 + 28.0 = **314.1** (`-4.2%`) | 93.8 -> 72.9 + 7.0 = **79.9** (`-14.8%`) | 89.6 -> **70.5** (`-21.4%`) | 0.0% / 0.0% |

#### Go Concurrency Scaling

| Concurrency | Throughput (req/s: Pure -> **MMAP**) | p99 Latency (ms: Pure -> **MMAP**) | Avg CPU% (Pure -> App + Sidecar = Total) | CPU ms / 1k req (Pure -> App + Sidecar = **Total**) | Avg RAM MiB (Pure -> App + Sidecar = **Total**) | Total Anon RSS MiB (Pure -> **Total**) | Log Drop % (Pure / MMAP) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `c = 1` | 4,379.0 -> **4,726.4** (`+7.9%`) | 0.39 -> **0.36** (`-8.1%`) | 80.6% -> 77.4% + 12.1% = 89.5% | 198.8 -> 177.9 + 27.8 = **205.7** (`+3.5%`) | 27.0 -> 14.3 + 5.6 = **19.9** (`-26.3%`) | 22.9 -> **13.9** (`-39.3%`) | 0.0% / 0.0% |
| `c = 4` | 18,336.2 -> **21,242.0** (`+15.8%`) | 0.92 -> **0.58** (`-37.3%`) | 170.3% -> 162.5% + 59.8% = 222.3% | 100.1 -> 82.8 + 30.5 = **113.3** (`+13.2%`) | 34.6 -> 19.0 + 11.2 = **30.2** (`-12.9%`) | 25.9 -> **18.8** (`-27.5%`) | 0.0% / 0.0% |
| `c = 16` | 24,324.8 -> **28,799.9** (`+18.4%`) | 3.57 -> **1.77** (`-50.4%`) | 180.7% -> 177.2% + 78.5% = 255.7% | 80.1 -> 66.6 + 29.5 = **96.0** (`+19.9%`) | 35.7 -> 19.5 + 16.2 = **35.7** (`+0.0%`) | 26.0 -> **24.4** (`-6.1%`) | 0.0% / 0.0% |
| `c = 32` | 24,535.0 -> **28,064.5** (`+14.4%`) | 5.84 -> **3.60** (`-38.4%`) | 182.2% -> 177.3% + 76.9% = 254.3% | 80.2 -> 68.1 + 29.5 = **97.7** (`+21.7%`) | 38.4 -> 19.7 + 15.7 = **35.4** (`-7.8%`) | 28.2 -> **23.5** (`-16.7%`) | 0.0% / 0.0% |

#### Python Concurrency Scaling

| Concurrency | Throughput (req/s: Pure -> **MMAP**) | p99 Latency (ms: Pure -> **MMAP**) | Avg CPU% (Pure -> App + Sidecar = Total) | CPU ms / 1k req (Pure -> App + Sidecar = **Total**) | Avg RAM MiB (Pure -> App + Sidecar = **Total**) | Total Anon RSS MiB (Pure -> **Total**) | Log Drop % (Pure / MMAP) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `c = 1` | 448.6 -> **1,109.3** (`+147.3%`) | 37.55 -> **1.32** (`-96.5%`) | 93.1% -> 89.8% + 9.8% = 99.6% | 2,236.4 -> 875.5 + 95.6 = **971.1** (`-56.6%`) | 56.5 -> 33.2 + 5.5 = **38.7** (`-31.5%`) | 52.5 -> **30.1** (`-42.5%`) | 0.0% / 0.0% |
| `c = 4` | 472.1 -> **1,040.5** (`+120.4%`) | 56.89 -> **7.07** (`-87.6%`) | 103.1% -> 116.2% + 9.9% = 126.1% | 2,357.1 -> 1,206.6 + 102.6 = **1,309.2** (`-44.5%`) | 58.8 -> 33.3 + 5.3 = **38.6** (`-34.4%`) | 54.1 -> **29.8** (`-44.9%`) | 0.0% / 0.0% |
| `c = 16` | 466.2 -> **1,052.9** (`+125.8%`) | 272.91 -> **27.84** (`-89.8%`) | 100.8% -> 117.1% + 9.9% = 127.0% | 2,354.9 -> 1,198.4 + 101.4 = **1,299.9** (`-44.8%`) | 59.8 -> 33.5 + 5.4 = **38.9** (`-34.9%`) | 55.1 -> **29.8** (`-45.9%`) | 0.0% / 0.0% |
| `c = 32` | 465.4 -> **1,054.6** (`+126.6%`) | 493.90 -> **55.79** (`-88.7%`) | 101.3% -> 117.7% + 9.6% = 127.3% | 2,349.4 -> 1,204.3 + 98.4 = **1,302.7** (`-44.6%`) | 59.0 -> 33.6 + 5.2 = **38.8** (`-34.2%`) | 54.4 -> **29.7** (`-45.4%`) | 0.0% / 0.0% |

#### Node.js Concurrency Scaling

| Concurrency | Throughput (req/s: Pure -> **MMAP**) | p99 Latency (ms: Pure -> **MMAP**) | Avg CPU% (Pure -> App + Sidecar = Total) | CPU ms / 1k req (Pure -> App + Sidecar = **Total**) | Avg RAM MiB (Pure -> App + Sidecar = **Total**) | Total Anon RSS MiB (Pure -> **Total**) | Log Drop % (Pure / MMAP) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `c = 1` | 3,635.1 -> **4,372.2** (`+20.3%`) | 0.54 -> **0.60** (`+11.0%`) | 76.0% -> 66.0% + 20.4% = 86.4% | 224.8 -> 162.3 + 50.0 = **212.4** (`-5.5%`) | 79.0 -> 40.1 + 5.9 = **46.0** (`-41.8%`) | 73.2 -> **39.6** (`-45.9%`) | **66.1%** / **0.0%** |
| `c = 4` | 8,373.2 -> **11,144.8** (`+33.1%`) | 2.22 -> **0.97** (`-56.3%`) | 102.9% -> 94.2% + 83.9% = 178.1% | 132.3 -> 91.2 + 81.2 = **172.4** (`+30.4%`) | 76.5 -> 43.2 + 7.4 = **50.6** (`-33.9%`) | 71.0 -> **44.6** (`-37.2%`) | **84.8%** / **0.0%** |
| `c = 16` | 8,141.0 -> **11,131.5** (`+36.7%`) | 7.83 -> **3.21** (`-59.1%`) | 100.1% -> 94.2% + 80.0% = 174.3% | 132.3 -> 91.3 + 77.5 = **168.7** (`+27.6%`) | 83.5 -> 43.5 + 7.4 = **50.9** (`-39.0%`) | 76.9 -> **44.3** (`-42.4%`) | **84.4%** / **0.0%** |
| `c = 32` | 7,750.3 -> **11,190.2** (`+44.4%`) | 12.00 -> **5.52** (`-54.0%`) | 101.7% -> 94.3% + 77.6% = 171.9% | 141.5 -> 90.9 + 74.8 = **165.7** (`+17.1%`) | 80.4 -> 43.8 + 7.7 = **51.5** (`-36.0%`) | 74.3 -> **44.6** (`-39.9%`) | **83.8%** / **0.0%** |

*Note: All 32 concurrency-sweep trials across all 4 languages had 0.0% MMAP log drops, and 31 of 32 had 0 dropped mmap frames (`go c=16` had `99.89%` span / `100.00%` log delivery at 28,800 req/s on the 8 MiB preset). OTLP-MMAP beats Traditional OTel SDK on App CPU ms/1k req and Total Private Anon RSS at every concurrency point (`c = 1, 4, 16, 32`) in all 4 languages.*

---

## Analysis & Tradeoffs

1. **Java**
   - **Sustained load (`4,000 req/s`)**: `-25.8%` lower p99 latency (`1.10` vs `1.48 ms`), `-11.2%` lower App CPU (`89.1%` vs `100.4%`), roughly tied Total CPU including sidecar (`+0.2%`, `100.6%` vs `100.4%`), `-8.1%` lower Total RAM (`-14.0%` Total Private Anon RSS), and 0 dropped frames.
   - **Saturation (`11,119` vs `8,416 req/s`)**: `+32.1%` higher max throughput, `-25.0%` lower App CPU ms/1k req, `-13.1%` lower Total CPU ms/1k req (including sidecar), `-25.0%` lower Total RAM (`-31.3%` Total Anon RSS), and 0 dropped frames.
   - **Concurrency scaling (`c = 1..32`)**: Beats `pure` on Total CPU ms/1k req (`-2.4%` to `-23.5%`) and Total Private Anon RSS (`-7.3%` to `-21.4%`) at every concurrency point, peaking at `+46.9%` RPS (`9,701` vs `6,606 req/s` at `c=4`).

2. **Node.js**
   - **Sustained load (`2,000 req/s`)**: `-87.1%` lower p99 latency (`0.75` vs `5.83 ms`), `-19.9%` lower App CPU (`33.1%` vs `41.4%`), `-37.9%` lower Total RAM (`47.8` vs `77.0 MiB`, `-41.6%` Total Anon RSS), and 100.0% log delivery while `nodejs-pure` dropped 57.9% of logs (`20,992 / 49,892`).
   - **Saturation (`11,052` vs `7,473 req/s`) & sweep (`c = 1..32`)**: `+47.9%` higher max throughput (`+20.3%` to `+44.4%` across `c = 1..32`), `-58.6%` lower p99 (`5.44` vs `13.15 ms`), `-36.6%` lower App CPU ms/1k req, `-38.5%` lower Total RAM, and 0.0% drops (`268,144 / 268,144`) while `nodejs-pure` dropped 88.4% of logs (`20,992 / 181,122`, and `66.1%–84.8%` in the sweep).
   - **Sidecar CPU tradeoff (`76.9` sidecar CPU ms/1k req)**: The sidecar used `81.8%` CPU at `11.1k req/s` for Node.js (versus `28.4–30.4` sidecar CPU ms/1k req for Java and Go) because the Node.js SDK flushes columnar metric micro-batches every `2 ms` (the protocol's upper bound), waking the sidecar frequently on small batches, and because the sidecar serializes 100% of logs that `nodejs-pure` dropped.

3. **Go**
   - **Sustained load (`8,000 req/s`)**: `-67.4%` lower p99 latency (`0.56` vs `1.70 ms`), `-7.2%` lower App CPU, `-34.8%` lower Total RAM (`-42.0%` Total Anon RSS, with Go App Anon RSS flat at `9.9 MiB`), and 0 dropped frames.
   - **Saturation (`27,822` vs `24,742 req/s`) & sweep (`c = 1..32`)**: `+12.4%` higher max throughput (`+7.9%` to `+18.4%` across `c = 1..32`), `-31.9%` lower p99 (`4.01` vs `5.89 ms`), `-12.1%` lower App CPU ms/1k req, and `-66.3%` lower App Anon RSS (`-9.1%` Total Anon RSS). Total CPU ms/1k req is `+26.1%` because the Rust sidecar drains 55,000+ spans and logs per second (`80.8%` of 1 vCPU) and encodes OTLP/gRPC downstream. Above 25k req/s, switching `OTLP_MMAP_PRESET=high` (32 MiB) avoids the `0.03%` transient trace-ring wraps observed on the 8 MiB preset.

4. **Python**
   - `2.29×` max throughput (`+128.9%`, `465 -> 1,064 req/s`; `2.20×–2.47×` across `c = 1..32`).
   - `133×` lower p99 latency at 350 req/s (`-99.2%`, `208.10 -> 1.56 ms`) and `-87.3%` lower saturation p99 (`215.79 -> 27.32 ms`).
   - `-54.3%` App CPU and `-46.4%` Total CPU at fixed load (`-49.2%` App / `-45.0%` Total CPU ms/1k req at saturation).
   - `-39.8%` Total RAM (`-47.8%` Total Anon RSS) at fixed load and `-30.5%` Total RAM (`-44.7%` Total Anon RSS) at saturation, with 0 drops across all runs.

5. **Sidecar Footprint**
   - Across all fixed-rate runs (350 to 8,000 req/s), `otlp-mmap-collector` used 2.7–6.8 MiB average RAM (`1.1–5.4 MiB` private anonymous RSS) and 5.9–21.4% of 1 CPU core. At 27,822 req/s Go saturation, the sidecar averaged 18.1 MiB RAM (`16.1 MiB` private RSS).
   - Because a single `otlp-mmap-collector` watches an entire directory (`/otlp/export/*.otlp`), this fixed footprint is shared across every application container or worker process in the pod or host.
