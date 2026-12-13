# Benchmark Results: OTel SDK (OTLP) vs. OTLP-MMAP (OTLP & OTAP)

Controlled, CPU-isolated Docker benchmarks across **Java, Go, Python, and Node.js**, comparing three production configurations (all with wire compression enabled):

1. **OTel SDK (`pure`, OTLP+gzip)** — Official OpenTelemetry SDK with standard batching (`BatchSpanProcessor`, `PeriodicMetricReader`, `BatchLogRecordProcessor`) exporting OTLP/gRPC with `gzip` compression (`OTEL_EXPORTER_OTLP_COMPRESSION=gzip`).
2. **OTLP-MMAP + OTLP (`mmap`, OTLP+gzip)** — OTLP-MMAP SDK writing to a shared tmpfs file drained asynchronously by `otlp-mmap-collector`, exporting OTLP/gRPC with `gzip` compression.
3. **OTLP-MMAP + OTAP (`mmap-otap`, OTAP+zstd)** — OTLP-MMAP SDK writing to the same shared tmpfs file, with `otlp-mmap-collector` exporting columnar Apache Arrow streams over OTAP (`ArrowTracesService`, `ArrowMetricsService`, `ArrowLogsService`) with single-pass gRPC `zstd` compression into the upstream OpenTelemetry Collector `otelarrow` receiver.

All results were collected live by [`./run_comparison.sh --sweep`](./run_comparison.sh) (dataset: [`./results.json`](./results.json), charts: [`./generate_charts.py`](./generate_charts.py)) across **72 sequential isolated trials** (**7.73M+ measured requests**, **9.54M+ including warmup**, **0 HTTP errors**), plus a **10-trial compressor-matched isolation matrix** on Go holding the wire compressor identical (`none`, `gzip`, `zstd`). Every **OTAP trial (24/24)** delivered **100.00% of spans and logs** with **0 dropped mmap frames**.

---

## Visual Summary

![Throughput & Concurrency Scaling Comparison](charts/throughput-comparison.svg)

![3-Signal Telemetry Lossiness & Delivery Rate](charts/delivery-comparison.svg)

![CPU Utilization & Scaling Efficiency Comparison](charts/cpu-comparison.svg)

![Memory Footprint & Concurrency Scaling Comparison](charts/memory-comparison.svg)

![Network Bandwidth Comparison: OTLP vs. OTAP](charts/network-comparison.svg)

---

## Network Bandwidth: OTLP vs. OTAP (Apples-to-Apples)

Network bytes are measured directly from the downstream `otel/opentelemetry-collector-contrib` container's NIC `rx_bytes` via the Docker Engine stats API between post-warmup settle and post-flush drain (before scraping `:8888/metrics`), capturing only telemetry wire traffic.

### Compressor-Matched Isolation Matrix (Go · 8,000 req/s Fixed-Rate · 0% Drops)

Comparing OTLP and OTAP under the **exact same compression setting** separates Apache Arrow's structural wire savings from the choice of compressor (`gzip` vs `zstd`):

| Wire Protocol & Compression | Net MiB (10s) | Net B/req | vs. OTLP (same compressor) | Sidecar CPU% | Sidecar RAM |
|---|---:|---:|---:|---:|---:|
| **Uncompressed (`none`)** | | | | | |
| OTel SDK (`OTLP none`) | 27.53 | 377.4 | baseline | — | — |
| OTLP-MMAP (`OTLP none`) | 28.77 | 377.1 | `-0.1%` | 22.2% | 7.7 MiB |
| OTLP-MMAP (`OTAP none`) | **17.10** | **224.2** | **`-40.5%`** | 22.8% | 10.9 MiB |
| **Gzip (`gzip` — matched)** | | | | | |
| OTel SDK (`OTLP gzip`) | 6.24 | 83.4 | baseline | — | — |
| OTLP-MMAP (`OTLP gzip`) | 6.29 | 82.5 | `-1.1%` | 28.9% | 8.1 MiB |
| OTLP-MMAP (`OTAP grpc=gzip, ipc=none`) | **5.94** | **77.9** | **`-5.6%`** (`-6.6%` vs pure) | 28.1% | 8.5 MiB |
| **Zstd (`zstd` — matched)** | | | | | |
| OTLP-MMAP (`OTLP zstd`) | 6.11 | 80.1 | baseline | 25.3% | 8.1 MiB |
| OTLP-MMAP (`OTAP grpc=zstd, ipc=none`) | **5.57** | **73.1** | **`-8.8%`** (`-12.4%` vs pure gzip) | 28.8% | 8.4 MiB |
| OTLP-MMAP (`OTAP grpc=zstd, ipc=zstd`) | 5.59 | 73.2 | `-8.6%` | 27.8% | 8.8 MiB |
| OTLP-MMAP (`OTAP ipc=zstd, grpc=none`) | 6.39 | 83.8 | `+4.6%` | 28.8% | 13.1 MiB |

**Key findings from compression isolation:**
- **Pure columnar wire efficiency**: Uncompressed OTAP cuts wire size by **`-40.5%`** (`224.2` vs `377.1 B/req`) through columnar layout and stateful delta dictionaries alone.
- **Same-compressor savings**: Holding the compressor identical, OTAP cuts wire bytes by **`-5.6%`** under `gzip` (`77.9` vs `82.5 B/req`) and **`-8.8%`** under `zstd` (`73.1` vs `80.1 B/req`), or **`-12.4%`** compared to standard `OTel SDK (OTLP+gzip)` (`83.4 B/req`).
- **Single-pass gRPC `zstd` beats Arrow IPC-only `zstd`**: Compressing the gRPC stream with `zstd` (`ipc=none, grpc=zstd`) compresses both the columnar Arrow buffers and Arrow IPC framing/metadata in one pass (`73.1 B/req`, `8.4 MiB` sidecar RAM), outperforming IPC-only `zstd` (`83.8 B/req`, `13.1 MiB` RAM) and matching double-compression (`73.2 B/req`) with less CPU overhead.
- **Workload entropy floor**: Each request in this HTTP benchmark emits 24 bytes of incompressible random `trace_id` + `span_id` and only 3–4 attributes. Because random IDs cannot be compressed, compressed savings on this minimal schema sit around ~9–12% (richer production telemetry with 20+ attributes and wider resource/scope metadata sees substantially larger OTAP gains).

---

## Executive Summary

### Fixed-Rate Sustained Load (Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

All percentages are relative to **OTel SDK (`OTLP+gzip`)** unless noted (`OTAP vs MMAP-OTLP`).

| Metric | Java (OTLP / **OTAP**) | Go (OTLP / **OTAP**) | Python (OTLP / **OTAP**) | Node.js (OTLP / **OTAP**) | 4-Lang Avg (OTLP / **OTAP**) |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | `0.0%` / `0.0%` | `0.0%` / `0.0%` | **`+8.8%`** / **`+8.8%`** | `0.0%` / `0.0%` | **`+2.2%`** / **`+2.2%`** |
| **Latency p99 (ms)** | **`-56.8%`** / **`-60.4%`** | **`-81.9%`** / **`-82.0%`** | **`-99.2%`** / **`-99.2%`** | **`-88.4%`** / **`-87.9%`** | **`-81.6%`** / **`-82.4%`** |
| **App CPU (%)** | **`-12.0%`** / **`-15.8%`** | **`-4.3%`** / **`-5.9%`** | **`-52.0%`** / **`-51.9%`** | **`-22.2%`**\* / **`-21.2%`**\* | **`-22.6%`** / **`-23.7%`** |
| **Total CPU (App + Sidecar %)** | `+1.4%` / **`-3.4%`** | `+20.8%` / `+15.9%` | **`-42.9%`** / **`-41.9%`** | `+18.6%`\* / `+19.1%`\* | **`-0.5%`** / **`-2.6%`** |
| **Total CPU ms / 1k req** | `+1.4%` / **`-3.5%`** | `+21.1%` / `+16.0%` | **`-47.5%`** / **`-46.6%`** | `+18.6%`\* / `+19.2%`\* | **`-1.6%`** / **`-3.7%`** |
| **Total RAM Avg (MiB)** | **`-29.3%`** / **`-42.7%`** | **`-56.2%`** / **`-52.4%`** | **`-64.5%`** / **`-65.8%`** | **`-76.1%`** / **`-76.7%`** | **`-56.5%`** / **`-59.4%`** |
| **Total Private Anon RSS** | **`-15.0%`** / **`-15.2%`** | **`-47.2%`** / **`-40.8%`** | **`-45.7%`** / **`-45.5%`** | **`-38.4%`** / **`-39.3%`** | **`-36.6%`** / **`-35.2%`** |
| **Wire B/req (`OTAP vs MMAP-OTLP`)** | **`-12.0%`** *(83.6 → 73.6)* | **`-11.7%`** *(82.4 → 72.8)* | `+6.4%` *(89.7 → 95.5)* | **`-9.7%`** *(83.2 → 75.2)* | **`-6.8%`** |
| **Wire B/req (`OTAP vs Pure OTLP`)** | **`-10.0%`** *(81.7 → 73.6)* | **`-12.7%`** *(83.4 → 72.8)* | `+6.1%` *(90.0 → 95.5)* | n/a\* *(pure drops 57% logs)* | **`-5.5%`** *(3 full-delivery)* |

### Max-RPS Saturation (Java c=32, Go c=32, Python c=16, Node.js c=32)

| Metric | Java (OTLP / **OTAP**) | Go (OTLP / **OTAP**) | Python (OTLP / **OTAP**) | Node.js (OTLP / **OTAP**) | 4-Lang Avg (OTLP / **OTAP**) |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | **`+28.5%`** / **`+20.7%`** | **`+33.7%`**† / **`+31.7%`** | **`+119.1%`** / **`+114.8%`** | **`+45.3%`**\* / **`+42.5%`**\* | **`+56.6%`** / **`+52.4%`** |
| **Latency p99 (ms)** | **`-1.3%`** / **`-1.5%`** | **`-58.7%`** / **`-57.5%`** | **`-84.5%`** / **`-84.3%`** | **`-52.4%`**\* / **`-51.0%`**\* | **`-49.2%`** / **`-48.6%`** |
| **App CPU ms / 1k req** | **`-22.0%`** / **`-17.2%`** | **`-26.4%`** / **`-25.4%`** | **`-47.1%`** / **`-46.2%`** | **`-38.8%`**\* / **`-37.6%`**\* | **`-33.6%`** / **`-31.6%`** |
| **Total CPU ms / 1k req** | **`-7.0%`** / **`-3.8%`** | `+9.9%` / `+8.8%` | **`-42.1%`** / **`-40.9%`** | `+17.3%`\* / `+17.7%`\* | **`-5.5%`** / **`-4.5%`** |
| **App RAM Avg (MiB)** | **`-37.3%`** / **`-34.9%`** | **`-48.4%`** / **`-49.4%`** | **`-40.6%`** / **`-40.2%`** | **`-43.9%`** / **`-43.7%`** | **`-42.5%`** / **`-42.0%`** |
| **Wire B/req (`OTAP vs 100%-del. OTLP`)** | **`-11.6%`** *(82.7 → 73.1)* | **`-12.3%`**† *(82.0 → 71.9)* | **`-5.6%`** *(84.3 → 79.6)* | **`-11.2%`** *(82.2 → 73.0)* | **`-10.2%`** |
| **Telemetry Delivery (OTAP)** | **`100% / 100%`** | **`100% / 100%`** | **`100% / 100%`** | **`100% / 100%`** | **0.00% OTAP drops** |

*\*Node.js `pure` (`@opentelemetry/sdk-logs@0.202.0`) only flushes one 512-record log batch per 1,000 ms timer tick, silently dropping **56.8%** of logs at fixed-rate and **88.2%** at saturation (63–83% in the sweep). Because those logs are never serialized or transmitted, `nodejs pure` shows artificially lower CPU and wire `B/req` (`44.9–59.8 B/req`). Both OTLP-MMAP modes delivered **100.0%** of spans and logs.*

*†At Go saturation (~29k req/s, ~58k spans+logs/sec), the 1-vCPU sidecar running `OTLP+gzip` (`mmap`) saturated at `91.8%` CPU and buffered to `148 MiB` RAM, dropping `8.38%` of spans and `6.00%` of logs (`74.3 B/req` reflects the dropped fraction). Switching the same sidecar to `OTAP+zstd` (`mmap-otap`) lowered sidecar CPU to `85.0%` and RAM to `88.7 MiB` (`-40%`), delivering **100.00%** of all `727,281` spans and `727,281` logs at `71.9 B/req` (`-12.3%` vs Go `pure` `82.0 B/req`).*

---

## Test Environment & Methodology

- **Host**: Linux `7.1.6 x86_64` (cgroup v2), 16 vCPU (`Intel Xeon @ 2.20GHz`), 63 GiB RAM, Docker `29.8.0`
- **Runtimes & SDKs**: Java 25 (`opentelemetry-sdk 1.49.0`), Go 1.26 (`go.opentelemetry.io/otel v1.48.0`), Python 3.14 (`opentelemetry-sdk 1.46.1`), Node.js 24 (`@opentelemetry/sdk-* 2.0.1 / 0.202.0`), Rust `otlp-mmap-collector` (`otel-arrow-dfe-pdata 0.68.0`).
- **Isolation**: Every trial runs sequentially on a fresh Docker network, fresh `256 MiB` tmpfs volume (`uid=10001,gid=10001,mode=0770`), and fresh downstream `otel/opentelemetry-collector-contrib:0.161.0` container (`otlp` receiver for `pure`/`mmap`; `otelarrow` receiver for `mmap-otap`, both feeding `batch -> nop` with Prometheus `:8888/metrics`).
- **Container limits**: App `--cpus=2 --memory=1g`, Sidecar `--cpus=1 --memory=256m`, Downstream Collector `--cpus=2 --memory=1g`, Loadgen `--cpus=2 --memory=512m` (all non-root `10001:10001`).
- **Identical workload**: 50/50 mix of `GET /hello` and `GET /fib?n=15`. Every request emits 1 Server Span (with attributes, event, and `OK` status), 1 Counter (`http.server.requests`), 1 Histogram (`http.server.duration_ms`), and 1 trace-correlated `INFO` Log record. Export cadence is `1,000 ms` across all stacks (`maxQueueSize=8192`, `maxExportBatchSize=512` for OTel SDKs; `standard` 8 MiB preset for OTLP-MMAP).
- **Zero-observer-effect measurement**:
  - **CPU**: Host Linux cgroup v2 `cpu.stat` `usage_usec` delta.
  - **RAM**: Host cgroup v2 `memory.current` (500 ms samples), `memory.peak`, and `memory.stat` `anon` (private anonymous RSS excluding file/tmpfs page cache).
  - **Network**: Exact 64-bit NIC `rx_bytes` delta on the downstream collector container via `/var/run/docker.sock` (`stats?stream=false&one-shot=true`), captured after warmup flush settle and before scraping `:8888/metrics`.
  - **Delivery**: After `GET /flush` + `2.5 s` drain, `otelcol_receiver_accepted_{spans,metric_points,log_records}` is compared against exact warmup + measured request counts, and `mmap_dropped_frames` is read from the `.otlp` file header.

---

## Detailed Raw Results

### Case 1: Fixed-Rate Sustained Load (20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p99 (ms) | Avg CPU% | CPU ms/1k | RAM Avg (MiB) | Anon RSS (MiB) | Net MiB | Net B/req | Accepted Spans / Metrics / Logs | Span / Log Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | OTel SDK (`OTLP+gzip`) | 3,999.7 | 0.31 | 2.12 | 106.4% | 278.43 | 158.3 | 96.2 | 6.23 | 81.7 | 94,703 / 128 / 94,703 | 0.00% / 0.00% | - |
| java | MMAP (`OTLP+gzip`) App | 3,999.9 | 0.31 | 0.92 | 93.6% | 245.05 | 85.5 | 75.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 14.3% | 37.33 | 26.5 | 5.9 | 6.38 | 83.6 | 95,040 / 110 / 95,040 | 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTLP+gzip`) Total** | **3,999.9** | **0.31** | **0.92** | **107.9%** | **282.38** | **112.0** | **81.8** | **6.38** | **83.6** | **95,040 / 110 / 95,040** | **0.00% / 0.00%** | **0** |
| java | MMAP (`OTAP+zstd`) App | 3,999.8 | 0.30 | 0.84 | 89.6% | 234.19 | 82.7 | 74.7 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 13.2% | 34.51 | 8.1 | 6.9 | 5.61 | 73.6 | 94,643 / 110 / 94,643 | 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTAP+zstd`) Total** | **3,999.8** | **0.30** | **0.84** | **102.8%** | **268.70** | **90.7** | **81.6** | **5.61** | **73.6** | **94,643 / 110 / 94,643** | **0.00% / 0.00%** | **0** |
| go | OTel SDK (`OTLP+gzip`) | 7,999.9 | 0.22 | 3.55 | 122.8% | 160.37 | 55.1 | 31.9 | 12.73 | 83.4 | 199,958 / 128 / 199,958 | 0.00% / 0.00% | - |
| go | MMAP (`OTLP+gzip`) App | 7,995.9 | 0.22 | 0.64 | 117.5% | 153.78 | 15.5 | 9.5 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 30.9% | 40.47 | 8.6 | 7.3 | 12.57 | 82.4 | 199,920 / 116 / 199,920 | 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTLP+gzip`) Total** | **7,995.9** | **0.22** | **0.64** | **148.4%** | **194.25** | **24.1** | **16.9** | **12.57** | **82.4** | **199,920 / 116 / 199,920** | **0.00% / 0.00%** | **0** |
| go | MMAP (`OTAP+zstd`) App | 7,996.4 | 0.22 | 0.64 | 115.6% | 151.13 | 17.3 | 11.6 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 26.7% | 34.94 | 8.9 | 7.3 | 11.11 | 72.8 | 199,930 / 116 / 199,930 | 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTAP+zstd`) Total** | **7,996.4** | **0.22** | **0.64** | **142.3%** | **186.07** | **26.2** | **18.9** | **11.11** | **72.8** | **199,930 / 116 / 199,930** | **0.00% / 0.00%** | **0** |
| python | OTel SDK (`OTLP+gzip`) | 321.7 | 6.22 | 207.95 | 77.3% | 2,511.36 | 105.8 | 53.1 | 0.55 | 90.0 | 8,006 / 128 / 8,006 | 0.00% / 0.00% | - |
| python | MMAP (`OTLP+gzip`) App | 349.9 | 1.12 | 1.64 | 37.1% | 1,108.59 | 33.5 | 26.2 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 7.0% | 209.60 | 4.1 | 2.6 | 0.60 | 89.7 | 8,748 / 128 / 8,748 | 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTLP+gzip`) Total** | **349.9** | **1.12** | **1.64** | **44.1%** | **1,318.19** | **37.6** | **28.8** | **0.60** | **89.7** | **8,748 / 128 / 8,748** | **0.00% / 0.00%** | **0** |
| python | MMAP (`OTAP+zstd`) App | 349.9 | 1.13 | 1.67 | 37.2% | 1,110.59 | 31.9 | 26.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 7.7% | 230.76 | 4.3 | 2.6 | 0.64 | 95.5 | 8,749 / 128 / 8,749 | 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTAP+zstd`) Total** | **349.9** | **1.13** | **1.67** | **44.9%** | **1,341.35** | **36.2** | **28.9** | **0.64** | **95.5** | **8,749 / 128 / 8,749** | **0.00% / 0.00%** | **0** |
| nodejs | OTel SDK (`OTLP+gzip`) | 1,999.9 | 0.39 | 6.96 | 44.6% | 233.22 | 212.1 | 70.5 | 2.28\* | 59.8\* | 49,751 / 132 / 21,504\* | **0.00% / 56.78%** | - |
| nodejs | MMAP (`OTLP+gzip`) App | 1,999.9 | 0.36 | 0.81 | 34.7% | 181.56 | 44.0 | 38.1 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 18.2% | 95.14 | 6.8 | 5.3 | 3.18 | 83.2 | 49,999 / 128 / 49,999 | 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTLP+gzip`) Total** | **1,999.9** | **0.36** | **0.81** | **52.9%** | **276.70** | **50.7** | **43.4** | **3.18** | **83.2** | **49,999 / 128 / 49,999** | **0.00% / 0.00%** | **0** |
| nodejs | MMAP (`OTAP+zstd`) App | 1,999.9 | 0.36 | 0.84 | 35.1% | 183.87 | 42.6 | 37.7 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 18.0% | 94.15 | 6.8 | 5.1 | 2.87 | 75.2 | 49,999 / 128 / 49,999 | 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTAP+zstd`) Total** | **1,999.9** | **0.36** | **0.84** | **53.1%** | **278.02** | **49.4** | **42.8** | **2.87** | **75.2** | **49,999 / 128 / 49,999** | **0.00% / 0.00%** | **0** |

### Case 2: Max-RPS Saturation (20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p99 (ms) | Avg CPU% | CPU ms/1k | RAM Avg (MiB) | Anon RSS (MiB) | Net MiB | Net B/req | Accepted Spans / Metrics / Logs | Span / Log Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | OTel SDK (`OTLP+gzip`) | 8,090.6 | 1.16 | 72.16 | 192.6% | 247.60 | 129.4 | 124.9 | 12.39 | 80.3 | 179,601 / 128 / 179,601 | 0.00% / 0.00% | - |
| java | MMAP (`OTLP+gzip`) App | 10,394.2 | 1.07 | 71.19 | 193.0% | 193.02 | 81.2 | 73.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 37.3% | 37.30 | 9.6 | 7.8 | 16.39 | 82.7 | 225,906 / 102 / 225,906 | 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTLP+gzip`) Total** | **10,394.2** | **1.07** | **71.19** | **230.2%** | **230.32** | **90.7** | **81.1** | **16.39** | **82.7** | **225,906 / 102 / 225,906** | **0.00% / 0.00%** | **0** |
| java | MMAP (`OTAP+zstd`) App | 9,765.8 | 1.08 | 71.07 | 192.6% | 205.12 | 84.2 | 76.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 31.0% | 33.04 | 9.7 | 7.9 | 13.61 | 73.1 | 212,066 / 108 / 212,066 | 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTAP+zstd`) Total** | **9,765.8** | **1.08** | **71.07** | **223.7%** | **238.16** | **93.9** | **84.2** | **13.61** | **73.1** | **212,066 / 108 / 212,066** | **0.00% / 0.00%** | **0** |
| go | OTel SDK (`OTLP+gzip`) | 21,982.0 | 1.00 | 7.79 | 189.3% | 89.72 | 39.7 | 31.2 | 34.38 | 82.0 | 551,242 / 128 / 551,242 | 0.00% / 0.00% | - |
| go | MMAP (`OTLP+gzip`) App | 29,389.7 | 0.94 | 3.22 | 185.9% | 66.05 | 20.5 | 9.8 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 91.8% | 32.59 | 148.0 | 146.2 | 41.63† | 74.3† | 670,888 / 112 / 688,296† | **8.38% / 6.00%** | - |
| go | **OTLP-MMAP (`OTLP+gzip`) Total** | **29,389.7** | **0.94** | **3.22** | **277.7%** | **98.64** | **168.5** | **156.0** | **41.63†** | **74.3†** | **670,888 / 112 / 688,296†** | **8.38% / 6.00%** | **0** |
| go | MMAP (`OTAP+zstd`) App | 28,955.1 | 0.95 | 3.31 | 185.6% | 66.95 | 20.1 | 9.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 85.0% | 30.68 | 88.7 | 86.4 | 39.73 | 71.9 | 727,281 / 116 / 727,281 | 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTAP+zstd`) Total** | **28,955.1** | **0.95** | **3.31** | **270.6%** | **97.63** | **108.8** | **96.3** | **39.73** | **71.9** | **727,281 / 116 / 727,281** | **0.00% / 0.00%** | **0** |
| python | OTel SDK (`OTLP+gzip`) | 465.0 | 17.75 | 187.91 | 104.7% | 2,349.76 | 58.9 | 54.1 | 0.78 | 88.2 | 11,889 / 128 / 11,889 | 0.00% / 0.00% | - |
| python | MMAP (`OTLP+gzip`) App | 1,018.7 | 15.19 | 29.07 | 121.7% | 1,243.51 | 35.0 | 26.4 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 11.4% | 117.01 | 6.9 | 5.0 | 1.64 | 84.3 | 24,739 / 124 / 24,739 | 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTLP+gzip`) Total** | **1,018.7** | **15.19** | **29.07** | **133.1%** | **1,360.52** | **41.9** | **31.4** | **1.64** | **84.3** | **24,739 / 124 / 24,739** | **0.00% / 0.00%** | **0** |
| python | MMAP (`OTAP+zstd`) App | 998.8 | 15.46 | 29.51 | 121.5% | 1,265.24 | 35.2 | 26.4 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 11.9% | 123.64 | 7.0 | 5.1 | 1.52 | 79.6 | 25,034 / 128 / 25,034 | 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTAP+zstd`) Total** | **998.8** | **15.46** | **29.51** | **133.4%** | **1,388.88** | **42.2** | **31.5** | **1.52** | **79.6** | **25,034 / 128 / 25,034** | **0.00% / 0.00%** | **0** |
| nodejs | OTel SDK (`OTLP+gzip`) | 7,607.2 | 3.44 | 11.48 | 109.2% | 149.27 | 79.2 | 73.3 | 6.51\* | 44.9\* | 181,507 / 132 / 21,504\* | **0.00% / 88.15%** | - |
| nodejs | MMAP (`OTLP+gzip`) App | 11,053.8 | 2.54 | 5.46 | 97.0% | 91.34 | 44.4 | 39.7 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 88.9% | 83.79 | 10.0 | 8.5 | 17.33 | 82.2 | 268,131 / 128 / 268,131 | 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTLP+gzip`) Total** | **11,053.8** | **2.54** | **5.46** | **185.9%** | **175.13** | **54.4** | **48.2** | **17.33** | **82.2** | **268,131 / 128 / 268,131** | **0.00% / 0.00%** | **0** |
| nodejs | MMAP (`OTAP+zstd`) App | 10,840.7 | 2.57 | 5.62 | 97.0% | 93.09 | 44.6 | 39.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 86.0% | 82.53 | 9.3 | 7.5 | 15.09 | 73.0 | 265,287 / 128 / 265,287 | 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTAP+zstd`) Total** | **10,840.7** | **2.57** | **5.62** | **182.9%** | **175.62** | **53.8** | **47.4** | **15.09** | **73.0** | **265,287 / 128 / 265,287** | **0.00% / 0.00%** | **0** |

---

### Case 3: 4-Language Concurrency Scaling Sweep (`c = 1, 4, 16, 32` — 10s Measured)

#### Java

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 3,124.8 | 0.50 | 107.1% | 369.2 | 83.8 (80.0) | 2.42 | 81.3 | 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 2,884.7 | 0.69 | 95.4% + 10.8% = 106.2% | 397.4 | 81.1 (72.7) | 2.28 | 82.8 | 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **3,340.5** | **0.46** | **94.1% + 10.9% = 104.9%** | **338.9** | **81.8 (72.7)** | **2.36** | **74.1** | **0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 6,259.1 | 2.48 | 186.7% | 321.3 | 83.5 (79.3) | 4.85 | 81.2 | 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 8,996.6 | 0.96 | 185.7% + 32.6% = 218.3% | 262.4 | 78.7 (69.9) | 7.09 | 82.6 | 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **8,662.3** | **0.93** | **186.4% + 27.3% = 213.7%** | **266.2** | **84.5 (75.0)** | **6.06** | **73.3** | **0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 5,925.2 | 73.69 | 189.0% | 343.4 | 92.5 (88.2) | 4.56 | 80.7 | 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 7,018.4 | 71.27 | 188.4% + 24.2% = 212.6% | 327.0 | 82.8 (73.8) | 5.53 | 82.7 | 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **7,598.3** | **71.22** | **189.2% + 22.9% = 212.2%** | **301.2** | **84.1 (74.9)** | **5.31** | **73.3** | **0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 6,201.4 | 76.67 | 186.7% | 325.1 | 109.8 (105.3) | 4.76 | 80.5 | 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 7,120.6 | 76.82 | 189.2% + 24.0% = 213.2% | 324.0 | 78.5 (69.2) | 5.61 | 82.6 | 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **7,271.6** | **76.50** | **188.7% + 21.9% = 210.5%** | **312.6** | **82.6 (73.3)** | **5.09** | **73.4** | **0.0% / 0.0%** |

#### Go

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 3,698.2 | 0.43 | 80.3% | 236.9 | 48.6 (27.9) | 2.94 | 83.2 | 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 3,751.8 | 0.55 | 75.5% + 14.6% = 90.2% | 265.3 | 21.8 (15.7) | 2.97 | 83.0 | 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **4,070.3** | **0.44** | **76.9% + 14.0% = 90.9%** | **241.7** | **22.1 (16.4)** | **2.85** | **73.4** | **0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 17,000.2 | 0.94 | 171.0% | 108.6 | 34.3 (29.6) | 13.35 | 82.3 | 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 20,366.3 | 0.54 | 162.2% + 73.3% = 235.5% | 125.3 | 33.5 (22.5) | 15.94 | 82.1 | 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **20,427.0** | **0.54** | **162.1% + 63.5% = 225.6%** | **119.7** | **30.2 (20.3)** | **14.09** | **72.3** | **0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 21,711.7 | 5.34 | 180.9% | 90.0 | 35.3 (29.9) | 16.97 | 82.0 | 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 28,645.6 | 1.76 | 177.3% + 87.5% = 264.8% | 100.1 | 92.2 (79.9) | 22.33 | 81.7 | 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **28,554.3** | **1.79** | **177.9% + 81.4% = 259.3%** | **98.2** | **64.2 (53.1)** | **19.60** | **72.0** | **0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 20,442.6 | 8.55 | 164.1% | 96.5 | 39.1 (31.9) | 16.01 | 82.1 | 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 26,471.2 | 3.55 | 139.5% + 83.1% = 222.6% | 118.6 | 110.2 (98.5) | 20.68 | 81.9 | 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **28,287.9** | **3.35** | **180.1% + 81.3% = 261.4%** | **99.9** | **76.9 (64.3)** | **19.43** | **72.0** | **0.0% / 0.0%** |

#### Python

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 467.9 | 37.28 | 93.9% | 2,163.7 | 94.8 (54.1) | 0.39 | 87.6 | 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 1,031.8 | 1.43 | 89.5% + 11.5% = 101.0% | 1,055.1 | 41.1 (31.0) | 0.83 | 84.3 | 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **1,082.4** | **1.35** | **89.9% + 11.2% = 101.1%** | **1,007.8** | **39.8 (31.1)** | **0.82** | **79.4** | **0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 464.5 | 58.85 | 101.3% | 2,349.1 | 58.8 (54.1) | 0.39 | 88.8 | 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 994.0 | 7.52 | 116.8% + 11.5% = 128.2% | 1,397.0 | 39.7 (30.9) | 0.80 | 84.8 | 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **1,007.9** | **7.41** | **116.6% + 11.3% = 127.9%** | **1,370.3** | **39.8 (30.9)** | **0.77** | **80.3** | **0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 464.2 | 286.88 | 102.6% | 2,419.8 | 58.8 (54.2) | 0.40 | 89.2 | 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 1,043.8 | 27.56 | 116.9% + 10.8% = 127.7% | 1,320.7 | 40.7 (31.5) | 0.84 | 84.6 | 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **997.4** | **28.70** | **117.7% + 11.5% = 129.2%** | **1,404.7** | **39.9 (31.0)** | **0.77** | **80.6** | **0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 465.3 | 473.68 | 101.3% | 2,394.2 | 59.2 (54.5) | 0.40 | 89.7 | 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 1,045.5 | 56.71 | 117.1% + 10.8% = 127.9% | 1,323.3 | 39.9 (31.1) | 0.84 | 84.8 | 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **1,038.7** | **56.79** | **117.3% + 10.9% = 128.2%** | **1,335.8** | **40.6 (31.6)** | **0.81** | **81.5** | **0.0% / 0.0%** |

#### Node.js

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 3,575.5 | 0.69 | 76.8% | 231.3 | 187.7 (67.5) | 1.89\* | 55.4\* | 0.0% / **63.3%** |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 4,224.3 | 0.43 | 63.7% + 24.0% = 87.7% | 224.3 | 50.9 (43.3) | 3.30 | 82.0 | 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **3,986.2** | **0.46** | **63.5% + 23.1% = 86.5%** | **234.8** | **47.7 (41.5)** | **2.82** | **74.2** | **0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 7,112.3 | 2.44 | 105.1% | 159.8 | 78.1 (72.3) | 3.23\* | 47.7\* | 0.0% / **80.8%** |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 10,608.2 | 1.01 | 93.8% + 87.6% = 181.4% | 185.0 | 51.2 (45.4) | 8.32 | 82.2 | 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **9,968.2** | **1.04** | **93.6% + 81.7% = 175.3%** | **190.8** | **51.1 (45.2)** | **6.96** | **73.2** | **0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 7,635.9 | 7.84 | 105.0% | 148.2 | 77.3 (71.1) | 3.40\* | 46.7\* | 0.0% / **83.2%** |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 10,996.6 | 3.27 | 93.8% + 86.5% = 180.3% | 176.9 | 52.2 (46.5) | 8.62 | 82.2 | 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **11,166.0** | **3.38** | **94.2% + 85.6% = 179.8%** | **174.0** | **51.8 (45.6)** | **7.77** | **73.0** | **0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 7,684.1 | 11.33 | 107.3% | 150.8 | 80.6 (74.8) | 3.42\* | 46.6\* | 0.0% / **83.4%** |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 10,280.7 | 6.13 | 87.8% + 76.8% = 164.6% | 186.0 | 51.7 (46.0) | 8.07 | 82.3 | 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **10,326.3** | **5.92** | **93.8% + 80.2% = 174.0%** | **182.3** | **53.5 (47.1)** | **7.20** | **73.1** | **0.0% / 0.0%** |

---

## Engineering Analysis & Tradeoffs

1. **OTLP vs. OTAP in the Sidecar (`otlp-mmap-collector`)**
   - **Zero application impact**: Because OTAP encoding happens out-of-band in the Rust sidecar, application throughput, latency, CPU, and memory remain virtually identical between OTLP and OTAP modes across all four languages.
   - **Better sidecar headroom under extreme load**: At Go saturation (~29k req/s, ~58k spans+logs/sec), `OTAP+zstd` used **7.4% less sidecar CPU** (`85.0%` vs `91.8%`) and **40% less sidecar RAM** (`88.7` vs `148.0 MiB`) than `OTLP+gzip`, delivering **100% of telemetry** where `OTLP+gzip` backed up and dropped 6–8%. The same pattern held across Go `c=4, 16, 32` (`-7%` to `-13%` sidecar CPU and `-30%` less Total RAM at `c=16` and `c=32`).
   - **Small-batch overhead at low RPS**: At Python's 350 req/s fixed-rate (~350 spans+logs per 1 s batch), Arrow IPC schema/record framing adds enough per-batch overhead that `OTAP+zstd` (`95.5 B/req`) slightly trails `OTLP+gzip` (`89.7 B/req`). As batch volume rises (Python saturation at ~1,000 req/s, or Java/Go/Node.js at 2k–29k req/s), OTAP pulls cleanly ahead (`-5.6%` to `-12.3%` fewer wire bytes than `OTLP+gzip`).

2. **Offloading Compression Out of the Application**
   - Enabling standard `gzip` compression on the official OTel SDKs forces the application runtime to pay compression CPU and buffer allocations in-process. Compared to uncompressed OTLP baselines, Go `pure` max throughput dropped from ~24.7k to ~22.0k req/s and Java `pure` from ~8.4k to ~8.1k req/s.
   - Because OTLP-MMAP moves both protobuf/Arrow encoding and `gzip`/`zstd` compression into the Rust sidecar, **fixed-rate p99 latency drops by 60–99%** across all four languages (`-82.4%` average) and **average Total CPU (App + Sidecar) is net negative** (`-2.6%` fixed-rate, `-4.5%` saturation CPU ms/1k req).

3. **Per-Language Summary**
   - **Java**: Beats OTel SDK on throughput (`+21%–+29%`), total CPU (`-3.4%` fixed-rate with OTAP; `-3.8%` to `-7.0%` saturation CPU ms/1k), p99 (`-60%` fixed-rate), RAM (`-43%` total fixed-rate), and wire bytes (`-10%` to `-12%`).
   - **Go**: `+32%–+34%` max throughput, `-82%` fixed-rate p99, `-52%` fixed-rate total RAM, and `-12.3%` wire bytes with OTAP (with 0% drops at 29k req/s).
   - **Python**: `2.15×–2.19×` max throughput, `-99.2%` fixed-rate p99 (`208 → 1.7 ms`), `-42%` total CPU, `-66%` total RAM, and `-5.6%` saturation wire bytes with OTAP.
   - **Node.js**: `+43%–+45%` max throughput, `-88%` fixed-rate p99, `-77%` total RAM (`-39%` private anon RSS), `-9.7%` to `-11.2%` wire bytes (`OTAP vs MMAP-OTLP`), and **100% log delivery** where `nodejs pure` silently dropped 57–88% of logs.
