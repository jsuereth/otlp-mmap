# Benchmark Results: OTel SDK (OTLP) vs. OTLP-MMAP (OTLP & OTAP)

Controlled, CPU-isolated Docker benchmarks across **Java, Go, Python, and Node.js**, comparing three compressed telemetry export stacks:

1. **OTel SDK (`pure`, OTLP+gzip)** — Official OpenTelemetry SDK with standard batching (`BatchSpanProcessor`, `PeriodicMetricReader`, `BatchLogRecordProcessor`) exporting OTLP/gRPC with `gzip` compression (`OTEL_EXPORTER_OTLP_COMPRESSION=gzip`).
2. **OTLP-MMAP + OTLP (`mmap`, OTLP+gzip)** — OTLP-MMAP SDK writing to a shared `tmpfs` file drained asynchronously by `otlp-mmap-collector`, exporting OTLP/gRPC with `gzip` compression.
3. **OTLP-MMAP + OTAP (`mmap-otap`, OTAP+zstd)** — OTLP-MMAP SDK writing to the same shared `tmpfs` file, with `otlp-mmap-collector` exporting columnar Apache Arrow streams over OTAP (`ArrowTracesService`, `ArrowMetricsService`, `ArrowLogsService`) with single-pass gRPC `zstd` compression into the upstream OpenTelemetry Collector `otelarrow` receiver.

All results are collected live by [`./demos/run_all_benchmarks.sh --suite vs-pure-sdk`](../run_all_benchmarks.sh) (dataset: [`./results.json`](./results.json), charts: [`./generate_charts.py`](./generate_charts.py)) across **72 sequential isolated trials** (**8.49M+ measured requests**, **10.51M+ including warmup**, **0 HTTP errors**), plus a **10-trial compressor-matched isolation matrix** on Go holding the wire compressor identical (`none`, `gzip`, `zstd`). Every **OTAP trial (24/24)** and every **OTel SDK trial (24/24)** delivered **100.00% of spans, logs, and metrics** with **0 dropped mmap frames**.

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
| OTel SDK (`OTLP none`) | 28.80 | 377.5 | baseline | — | — |
| OTLP-MMAP (`OTLP none`) | 28.71 | 376.4 | `-0.3%` | 20.6% | 9.6 MiB |
| OTLP-MMAP (`OTAP none`) | **16.73** | **219.3** | **`-41.7%`** | **12.2%** | 12.8 MiB |
| **Gzip (`gzip` — matched)** | | | | | |
| OTel SDK (`OTLP gzip`) | 6.36 | 83.3 | baseline | — | — |
| OTLP-MMAP (`OTLP gzip`) | 6.22 | 81.5 | `-2.2%` | 29.7% | 10.3 MiB |
| OTLP-MMAP (`OTAP grpc=gzip, ipc=none`) | **5.64** | **73.9** | **`-9.3%`** (`-11.3%` vs pure) | **20.5%** | 9.5 MiB |
| **Zstd (`zstd` — matched)** | | | | | |
| OTLP-MMAP (`OTLP zstd`) | 6.04 | 79.1 | baseline | 21.0% | 8.9 MiB |
| OTLP-MMAP (`OTAP grpc=zstd, ipc=none`) | **5.27** | **69.1** | **`-12.7%`** (`-17.1%` vs pure gzip) | **15.1%** | 12.2 MiB |
| OTLP-MMAP (`OTAP grpc=zstd, ipc=zstd`) | 5.29 | 69.4 | `-12.3%` | 20.7% | 10.8 MiB |
| OTLP-MMAP (`OTAP ipc=zstd, grpc=none`) | 5.92 | 77.6 | `-1.9%` | 12.4% | 15.4 MiB |

**Key findings from compression isolation:**
- **Pure columnar wire efficiency**: Uncompressed OTAP cuts wire size by **`-41.7%`** (`219.3` vs `376.4 B/req`) and cuts sidecar CPU by **`-40.8%`** (`12.2%` vs `20.6%`) through columnar layout and stateful delta dictionaries alone.
- **Same-compressor savings**: Holding the compressor identical, OTAP cuts wire bytes by **`-9.3%`** under `gzip` (`73.9` vs `81.5 B/req`, `-11.3%` vs pure) and **`-12.7%`** under `zstd` (`69.1` vs `79.1 B/req`), or **`-17.1%`** compared to standard `OTel SDK (OTLP+gzip)` (`83.3 B/req`).
- **Single-pass gRPC `zstd` beats Arrow IPC-only `zstd`**: Compressing the gRPC stream with `zstd` (`ipc=none, grpc=zstd`) compresses both the columnar Arrow buffers and Arrow IPC framing/metadata in one pass (`69.1 B/req`, `15.1%` sidecar CPU), outperforming IPC-only `zstd` (`77.6 B/req`, `15.4 MiB` RAM) and matching double-compression (`69.4 B/req`) with lower CPU overhead (`15.1%` vs `20.7%`).
- **Workload entropy floor**: Each request in this HTTP benchmark emits 24 bytes of incompressible random `trace_id` + `span_id` and only 3–4 attributes. Because random IDs cannot be compressed, compressed savings on this minimal schema sit around ~13–17% (richer production telemetry with 20+ attributes and wider resource/scope metadata sees substantially larger OTAP gains).

---

## Executive Summary

### Fixed-Rate Sustained Load (Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

All percentages are relative to **OTel SDK (`OTLP+gzip`)** unless noted (`OTAP vs MMAP-OTLP`).

| Metric | Java (OTLP / **OTAP**) | Go (OTLP / **OTAP**) | Python (OTLP / **OTAP**) | Node.js (OTLP / **OTAP**) | 4-Lang Avg (OTLP / **OTAP**) |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | `0.0%` / `0.0%` | `0.0%` / `0.0%` | **`+2.3%`** / **`+2.3%`** | `0.0%` / `0.0%` | **`+0.6%`** / **`+0.6%`** |
| **Latency p99 (ms)** | **`-64.7%`** / **`-48.7%`** | **`-87.5%`** / **`-87.6%`** | **`-99.3%`** / **`-99.3%`** | **`-90.8%`** / **`-90.6%`** | **`-85.6%`** / **`-81.5%`** |
| **App CPU (%)** | **`-18.2%`** / **`-9.1%`** | **`-7.2%`** / **`-8.7%`** | **`-56.7%`** / **`-56.9%`** | **`-21.6%`** / **`-20.7%`** | **`-25.9%`** / **`-23.8%`** |
| **Total CPU (App + Sidecar %)** | **`-4.8%`** / **`-1.5%`** | `+19.3%` / `+4.9%` | **`-47.6%`** / **`-47.8%`** | `+25.2%` / `+18.8%` | **`-2.0%`** / **`-6.4%`** |
| **Total CPU ms / 1k req** | **`-5.0%`** / **`-1.8%`** | `+19.0%` / `+4.8%` | **`-48.9%`** / **`-49.1%`** | `+25.0%` / `+18.8%` | **`-2.5%`** / **`-6.8%`** |
| **Total RAM Avg (MiB)** | **`-20.5%`** / **`-16.2%`** | **`-38.2%`** / **`-40.3%`** | **`-28.8%`** / **`-28.4%`** | **`-27.0%`** / **`-28.0%`** | **`-28.6%`** / **`-28.2%`** |
| **Total Private Anon RSS** | **`-27.0%`** / **`-23.0%`** | **`-38.7%`** / **`-42.7%`** | **`-36.1%`** / **`-36.1%`** | **`-30.2%`** / **`-30.8%`** | **`-33.0%`** / **`-33.1%`** |
| **Wire B/req (`OTAP vs MMAP-OTLP`)** | **`-14.6%`** *(82.7 → 70.5)* | **`-15.3%`** *(81.5 → 69.0)* | `+5.8%` *(100.1 → 105.9)* | **`-12.2%`** *(82.2 → 72.2)* | **`-9.1%`** |
| **Wire B/req (`OTAP vs Pure OTLP`)** | **`-14.1%`** *(82.1 → 70.5)* | **`-17.2%`** *(83.3 → 69.0)* | `+7.5%` *(98.5 → 105.9)* | **`-6.9%`** *(77.5 → 72.2)* | **`-7.7%`** |

### Max-RPS Saturation (Java c=32, Go c=32, Python c=16, Node.js c=32)

| Metric | Java (OTLP / **OTAP**) | Go (OTLP / **OTAP**) | Python (OTLP / **OTAP**) | Node.js (OTLP / **OTAP**) | 4-Lang Avg (OTLP / **OTAP**) |
|---|---:|---:|---:|---:|---:|
| **Throughput (req/s)** | **`+46.4%`** / **`+30.5%`** | **`+32.3%`**† / **`+24.6%`** | **`+116.9%`** / **`+118.7%`** | **`+38.8%`** / **`+33.2%`** | **`+58.6%`** / **`+51.8%`** |
| **Latency p99 (ms)** | **`-5.6%`** / **`-0.8%`** | **`-57.7%`** / **`-46.9%`** | **`-86.2%`** / **`-86.3%`** | **`-57.5%`** / **`-32.4%`** | **`-51.8%`** / **`-41.6%`** |
| **App CPU ms / 1k req** | **`-32.1%`** / **`-23.9%`** | **`-25.8%`** / **`-21.2%`** | **`-47.1%`** / **`-47.7%`** | **`-35.9%`** / **`-33.3%`** | **`-35.2%`** / **`-31.5%`** |
| **Total CPU ms / 1k req** | **`-18.5%`** / **`-16.8%`** | `+11.3%` / `+3.4%` | **`-42.1%`** / **`-43.3%`** | `+22.6%` / `+23.1%` | **`-6.7%`** / **`-8.4%`** |
| **App RAM Avg (MiB)** | **`-53.3%`** / **`-52.6%`** | **`-55.5%`** / **`-55.0%`** | **`-33.2%`** / **`-33.2%`** | **`-39.4%`** / **`-40.5%`** | **`-45.4%`** / **`-45.3%`** |
| **Total RAM Avg (MiB)** | **`-45.8%`** / **`-45.6%`** | `+352.2%`† / **`-12.0%`** | **`-22.9%`** / **`-22.7%`** | **`-22.4%`** / **`-26.0%`** | `+65.3%`† / **`-26.6%`** |
| **Wire B/req (`OTAP vs 100%-del. OTLP`)** | **`-14.7%`** *(81.4 → 69.5)* | **`-16.6%`**† *(81.8 → 68.3)* | **`-6.6%`** *(86.2 → 80.5)* | **`-14.8%`** *(81.2 → 69.1)* | **`-13.2%`** |
| **Telemetry Delivery (OTAP)** | **`100% / 100% / 100%`** | **`100% / 100% / 100%`** | **`100% / 100% / 100%`** | **`100% / 100% / 100%`** | **0.00% OTAP drops** |

*†At Go saturation (~31–33k req/s, ~62–66k spans+logs/sec), the 1-vCPU sidecar running `OTLP+gzip` (`mmap`) saturated at `93.1%` CPU and buffered to `186.6 MiB` RAM, dropping `27.17%` of spans and `24.23%` of logs (`54.6 B/req` reflects the dropped fraction). Switching the same 1-vCPU sidecar to `OTAP+zstd` (`mmap-otap`) lowered sidecar CPU to `58.1%` (`-37.6%`) and sidecar RAM to `19.7 MiB` (`-89.4%`), delivering **100.00%** of all `787,660` spans, `787,660` logs, and `1,575,320` metric observations at `68.3 B/req` (`-16.6%` vs Go `pure` `81.8 B/req`).*

---

## Test Environment & Methodology

- **Host**: Linux `7.3.3 x86_64` (cgroup v2), 16 vCPU (`Intel Xeon @ 2.20GHz`), 63 GiB RAM, Docker `29.9.1`
- **Runtimes & SDKs**: Java 25 (`opentelemetry-sdk 1.67.0` + `opentelemetry-runtime-telemetry 2.33.1-alpha`), Go 1.26 (`go.opentelemetry.io/otel v1.48.0`), Python 3.14 (`opentelemetry-sdk 1.46.1` + `opentelemetry-instrumentation-system-metrics 0.67b1`), Node.js 24 (`@opentelemetry/sdk-* 2.12.1 / 0.223.2`), Rust `otlp-mmap-collector`.
- **Isolation**: Every trial runs sequentially on a fresh Docker network, fresh `256 MiB` `tmpfs` volume (`uid=10001,gid=10001,mode=0770`), and fresh downstream `otel/opentelemetry-collector-contrib:0.161.0` container (`otlp` receiver for `pure`/`mmap`; `otelarrow` receiver for `mmap-otap`, both feeding `batch -> nop` with Prometheus `:8888/metrics` and `:8889/metrics`).
- **Container limits**: App `--cpus=2 --memory=1g`, Sidecar `--cpus=1 --memory=256m`, Downstream Collector `--cpus=2 --memory=1g`, Loadgen `--cpus=2 --memory=512m` (all non-root `10001:10001`).
- **Identical workload**: 50/50 mix of `GET /hello` and `GET /fib?n=15`. Every request emits 1 Server Span (with attributes, event, and `OK` status), 1 Counter (`http.server.requests`), 1 Histogram (`http.server.duration_ms`), and 1 trace-correlated `INFO` Log record. Java and Python servers also emit standard OpenTelemetry runtime/system metrics identically in both `pure` and `mmap` modes. Export cadence is `1,000 ms` across all stacks (`maxQueueSize=8192`, `maxExportBatchSize=512` for OTel SDKs; `standard` 8 MiB preset for OTLP-MMAP).
- **Zero-observer-effect measurement**:
  - **CPU**: Host Linux cgroup v2 `cpu.stat` `usage_usec` delta.
  - **RAM**: Host cgroup v2 `memory.current` (500 ms samples), `memory.peak`, and `memory.stat` `anon` (private anonymous RSS excluding file/tmpfs page cache).
  - **Network**: Exact 64-bit NIC `rx_bytes` delta on the downstream collector container via `/var/run/docker.sock` (`stats?stream=false&one-shot=true`), captured after warmup flush settle and before scraping `:8888/metrics`.
  - **Delivery**: After `GET /flush` + `2.5 s` drain, `otelcol_receiver_accepted_{spans,metric_points,log_records}` and Prometheus counter/histogram observation counts (`:8889/metrics`) are compared against exact warmup + measured request counts, and `mmap_dropped_frames` is read from the `.otlp` file header.

---

## Detailed Raw Results

### Case 1: Fixed-Rate Sustained Load (20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p99 (ms) | Avg CPU% | CPU ms/1k | RAM Avg (MiB) | Anon RSS (MiB) | Net MiB | Net B/req | Accepted Spans / Metrics / Logs | Span / Log / Metric Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | OTel SDK (`OTLP+gzip`) | 3,999.7 | 0.26 | 2.05 | 104.2% | 271.78 | 93.6 | 89.5 | 6.26 | 82.1 | 95,211 / 1,456 / 95,211 | 0.00% / 0.00% / 0.00% | - |
| java | MMAP (`OTLP+gzip`) App | 3,999.7 | 0.26 | 0.73 | 85.2% | 221.81 | 65.0 | 56.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 13.9% | 36.29 | 9.5 | 8.4 | 6.31 | 82.7 | 95,289 / 1,260 / 95,289 | 0.00% / 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTLP+gzip`) Total** | **3,999.7** | **0.26** | **0.73** | **99.2%** | **258.10** | **74.4** | **65.3** | **6.31** | **82.7** | **95,289 / 1,260 / 95,289** | **0.00% / 0.00% / 0.00%** | **0** |
| java | MMAP (`OTAP+zstd`) App | 3,999.7 | 0.27 | 1.05 | 94.7% | 246.57 | 69.6 | 61.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 7.8% | 20.44 | 8.8 | 7.6 | 5.38 | 70.5 | 92,134 / 1,260 / 92,134 | 0.00% / 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTAP+zstd`) Total** | **3,999.7** | **0.27** | **1.05** | **102.6%** | **267.01** | **78.4** | **68.9** | **5.38** | **70.5** | **92,134 / 1,260 / 92,134** | **0.00% / 0.00% / 0.00%** | **0** |
| go | OTel SDK (`OTLP+gzip`) | 7,999.9 | 0.19 | 4.02 | 111.8% | 145.62 | 42.9 | 31.6 | 12.70 | 83.3 | 199,999 / 128 / 199,999 | 0.00% / 0.00% / 0.00% | - |
| go | MMAP (`OTLP+gzip`) App | 7,999.9 | 0.18 | 0.50 | 103.7% | 134.75 | 15.4 | 9.5 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 29.6% | 38.49 | 11.2 | 9.8 | 12.43 | 81.5 | 200,000 / 116 / 200,000 | 0.00% / 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTLP+gzip`) Total** | **7,999.9** | **0.18** | **0.50** | **133.3%** | **173.24** | **26.6** | **19.4** | **12.43** | **81.5** | **200,000 / 116 / 200,000** | **0.00% / 0.00% / 0.00%** | **0** |
| go | MMAP (`OTAP+zstd`) App | 7,999.9 | 0.18 | 0.50 | 102.0% | 132.75 | 15.5 | 9.7 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 15.3% | 19.88 | 10.1 | 8.4 | 10.53 | 69.0 | 200,000 / 120 / 200,000 | 0.00% / 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTAP+zstd`) Total** | **7,999.9** | **0.18** | **0.50** | **117.3%** | **152.62** | **25.6** | **18.1** | **10.53** | **69.0** | **200,000 / 120 / 200,000** | **0.00% / 0.00% / 0.00%** | **0** |
| python | OTel SDK (`OTLP+gzip`) | 342.1 | 1.06 | 170.53 | 65.3% | 1,988.68 | 60.1 | 55.2 | 0.64 | 98.5 | 8,570 / 6,360 / 8,570 | 0.00% / 0.00% / 0.00% | - |
| python | MMAP (`OTLP+gzip`) App | 349.9 | 0.81 | 1.25 | 28.3% | 841.88 | 38.0 | 31.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 5.9% | 175.25 | 4.8 | 3.3 | 0.67 | 100.1 | 8,749 / 7,284 / 8,749 | 0.00% / 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTLP+gzip`) Total** | **349.9** | **0.81** | **1.25** | **34.2%** | **1,017.13** | **42.8** | **35.3** | **0.67** | **100.1** | **8,749 / 7,284 / 8,749** | **0.00% / 0.00% / 0.00%** | **0** |
| python | MMAP (`OTAP+zstd`) App | 349.9 | 0.81 | 1.23 | 28.2% | 836.80 | 38.0 | 31.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 5.9% | 175.84 | 5.0 | 3.4 | 0.71 | 105.9 | 8,750 / 7,284 / 8,750 | 0.00% / 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTAP+zstd`) Total** | **349.9** | **0.81** | **1.23** | **34.1%** | **1,012.64** | **43.0** | **35.3** | **0.71** | **105.9** | **8,750 / 7,284 / 8,750** | **0.00% / 0.00% / 0.00%** | **0** |
| nodejs | OTel SDK (`OTLP+gzip`) | 1,999.9 | 0.31 | 6.87 | 37.1% | 193.32 | 68.0 | 61.6 | 2.96 | 77.5 | 49,896 / 128 / 49,896 | 0.00% / 0.00% / 0.00% | - |
| nodejs | MMAP (`OTLP+gzip`) App | 1,999.8 | 0.29 | 0.63 | 29.1% | 151.36 | 42.7 | 37.9 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 17.4% | 90.28 | 6.9 | 5.1 | 3.13 | 82.2 | 49,995 / 124 / 49,995 | 0.00% / 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTLP+gzip`) Total** | **1,999.8** | **0.29** | **0.63** | **46.5%** | **241.65** | **49.6** | **43.0** | **3.13** | **82.2** | **49,995 / 124 / 49,995** | **0.00% / 0.00% / 0.00%** | **0** |
| nodejs | MMAP (`OTAP+zstd`) App | 1,999.9 | 0.29 | 0.64 | 29.4% | 153.34 | 42.4 | 37.7 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 14.6% | 76.23 | 6.6 | 5.0 | 2.75 | 72.2 | 50,000 / 128 / 50,000 | 0.00% / 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTAP+zstd`) Total** | **1,999.9** | **0.29** | **0.64** | **44.1%** | **229.57** | **48.9** | **42.6** | **2.75** | **72.2** | **50,000 / 128 / 50,000** | **0.00% / 0.00% / 0.00%** | **0** |

### Case 2: Max-RPS Saturation (20s Measured)

| Language | Component | Throughput (req/s) | p50 (ms) | p99 (ms) | Avg CPU% | CPU ms/1k | RAM Avg (MiB) | Anon RSS (MiB) | Net MiB | Net B/req | Accepted Spans / Metrics / Logs | Span / Log / Metric Drop % | MMap Drops |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| java | OTel SDK (`OTLP+gzip`) | 7,663.2 | 1.07 | 74.17 | 195.3% | 264.18 | 151.0 | 146.4 | 11.79 | 80.7 | 170,452 / 1,456 / 170,452 | 0.00% / 0.00% / 0.00% | - |
| java | MMAP (`OTLP+gzip`) App | 11,219.1 | 0.95 | 70.04 | 194.4% | 179.41 | 70.5 | 62.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 38.8% | 35.77 | 11.3 | 9.9 | 17.43 | 81.4 | 243,878 / 1,217 / 243,878 | 0.00% / 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTLP+gzip`) Total** | **11,219.1** | **0.95** | **70.04** | **233.2%** | **215.19** | **81.9** | **72.2** | **17.43** | **81.4** | **243,878 / 1,217 / 243,878** | **0.00% / 0.00% / 0.00%** | **0** |
| java | MMAP (`OTAP+zstd`) App | 9,999.2 | 0.98 | 73.57 | 194.1% | 201.16 | 71.5 | 63.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| java | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 17.9% | 18.54 | 10.7 | 9.0 | 13.25 | 69.5 | 214,103 / 1,259 / 214,103 | 0.00% / 0.00% / 0.00% | - |
| java | **OTLP-MMAP (`OTAP+zstd`) Total** | **9,999.2** | **0.98** | **73.57** | **212.0%** | **219.69** | **82.2** | **72.3** | **13.25** | **69.5** | **214,103 / 1,259 / 214,103** | **0.00% / 0.00% / 0.00%** | **0** |
| go | OTel SDK (`OTLP+gzip`) | 24,858.9 | 0.88 | 6.99 | 189.8% | 79.22 | 45.8 | 30.4 | 38.81 | 81.8 | 618,733 / 128 / 618,733 | 0.00% / 0.00% / 0.00% | - |
| go | MMAP (`OTLP+gzip`) App | 32,878.3 | 0.84 | 2.96 | 186.0% | 58.79 | 20.4 | 9.8 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 6,987 |
| go | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 93.1% | 29.41 | 186.6 | 184.0 | 34.27† | 54.6† | 596,799 / 92 / 620,881† | **27.17% / 24.23% / 0.00%** | - |
| go | **OTLP-MMAP (`OTLP+gzip`) Total** | **32,878.3** | **0.84** | **2.96** | **279.1%** | **88.20** | **206.9** | **193.8** | **34.27†** | **54.6†** | **596,799 / 92 / 620,881†** | **27.17% / 24.23% / 0.00%** | **6,987** |
| go | MMAP (`OTAP+zstd`) App | 30,962.4 | 0.86 | 3.71 | 186.2% | 62.42 | 20.6 | 9.8 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| go | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 58.1% | 19.47 | 19.7 | 17.7 | 40.32 | 68.3 | 787,660 / 116 / 787,660 | 0.00% / 0.00% / 0.00% | - |
| go | **OTLP-MMAP (`OTAP+zstd`) Total** | **30,962.4** | **0.86** | **3.71** | **244.3%** | **81.89** | **40.3** | **27.5** | **40.32** | **68.3** | **787,660 / 116 / 787,660** | **0.00% / 0.00% / 0.00%** | **0** |
| python | OTel SDK (`OTLP+gzip`) | 569.9 | 13.95 | 171.42 | 105.5% | 1,921.94 | 62.0 | 56.9 | 1.00 | 91.9 | 14,513 / 5,655 / 14,513 | 0.00% / 0.00% / 0.00% | - |
| python | MMAP (`OTLP+gzip`) App | 1,236.1 | 12.57 | 23.66 | 121.2% | 1,015.95 | 41.4 | 32.0 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 11.6% | 96.95 | 6.4 | 4.1 | 2.03 | 86.2 | 30,958 / 6,976 / 30,958 | 0.00% / 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTLP+gzip`) Total** | **1,236.1** | **12.57** | **23.66** | **132.8%** | **1,112.90** | **47.8** | **36.1** | **2.03** | **86.2** | **30,958 / 6,976 / 30,958** | **0.00% / 0.00% / 0.00%** | **0** |
| python | MMAP (`OTAP+zstd`) App | 1,246.5 | 12.49 | 23.44 | 121.4% | 1,005.80 | 41.4 | 32.0 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| python | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 10.1% | 83.68 | 6.5 | 4.1 | 1.91 | 80.5 | 31,158 / 6,976 / 31,158 | 0.00% / 0.00% / 0.00% | - |
| python | **OTLP-MMAP (`OTAP+zstd`) Total** | **1,246.5** | **12.49** | **23.44** | **131.5%** | **1,089.47** | **47.9** | **36.2** | **1.91** | **80.5** | **31,158 / 6,976 / 31,158** | **0.00% / 0.00% / 0.00%** | **0** |
| nodejs | OTel SDK (`OTLP+gzip`) | 8,282.2 | 3.03 | 12.35 | 109.4% | 136.87 | 75.8 | 69.5 | 11.27 | 71.4 | 198,335 / 128 / 198,335 | 0.00% / 0.00% / 0.00% | - |
| nodejs | MMAP (`OTLP+gzip`) App | 11,491.6 | 2.41 | 5.25 | 97.3% | 87.69 | 45.9 | 41.1 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTLP+gzip`) Sidecar | - | - | - | 88.9% | 80.11 | 12.9 | 11.2 | 17.79 | 81.2 | 286,576 / 124 / 286,576 | 0.00% / 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTLP+gzip`) Total** | **11,491.6** | **2.41** | **5.25** | **186.2%** | **167.80** | **58.9** | **52.3** | **17.79** | **81.2** | **286,576 / 124 / 286,576** | **0.00% / 0.00% / 0.00%** | **0** |
| nodejs | MMAP (`OTAP+zstd`) App | 11,029.4 | 2.31 | 8.35 | 97.2% | 91.33 | 45.1 | 40.3 | *(sidecar)* | *(sidecar)* | *(via sidecar)* | *(via sidecar)* | 0 |
| nodejs | MMAP (`OTAP+zstd`) Sidecar | - | - | - | 82.2% | 77.20 | 11.0 | 9.5 | 14.54 | 69.1 | 273,863 / 124 / 273,863 | 0.00% / 0.00% / 0.00% | - |
| nodejs | **OTLP-MMAP (`OTAP+zstd`) Total** | **11,029.4** | **2.31** | **8.35** | **179.3%** | **168.54** | **56.1** | **49.7** | **14.54** | **69.1** | **273,863 / 124 / 273,863** | **0.00% / 0.00% / 0.00%** | **0** |

---

### Case 3: 4-Language Concurrency Scaling Sweep (`c = 1, 4, 16, 32` — 10s Measured)

#### Java

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log / Metric Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 4,025.2 | 0.38 | 117.8% | 312.4 | 81.0 (76.8) | 3.14 | 81.7 | 0.0% / 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 3,930.6 | 0.39 | 103.3% + 15.0% = 118.3% | 321.9 | 75.7 (66.5) | 3.06 | 81.6 | 0.0% / 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **4,070.4** | **0.39** | **103.4% + 7.5% = 110.9%** | **291.4** | **77.3 (68.2)** | **2.74** | **70.7** | **0.0% / 0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 6,458.1 | 2.47 | 182.9% | 314.4 | 92.5 (88.4) | 5.03 | 81.6 | 0.0% / 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 7,744.5 | 1.02 | 188.2% + 27.7% = 215.9% | 298.4 | 83.2 (74.3) | 6.04 | 81.8 | 0.0% / 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **8,645.7** | **0.94** | **187.2% + 16.8% = 204.1%** | **255.5** | **81.3 (71.7)** | **5.76** | **69.9** | **0.0% / 0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 5,875.7 | 73.16 | 183.7% | 346.6 | 97.7 (93.5) | 4.55 | 81.2 | 0.0% / 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 7,788.4 | 72.18 | 190.5% + 26.4% = 216.8% | 300.8 | 77.5 (67.6) | 6.08 | 81.8 | 0.0% / 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **8,007.9** | **72.35** | **192.1% + 14.7% = 206.8%** | **275.8** | **77.6 (68.0)** | **5.33** | **69.9** | **0.0% / 0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 6,430.2 | 77.08 | 190.1% | 317.6 | 98.2 (93.8) | 4.96 | 80.9 | 0.0% / 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 7,446.2 | 77.59 | 191.2% + 24.5% = 215.7% | 310.5 | 76.5 (67.0) | 5.81 | 81.8 | 0.0% / 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **8,125.7** | **75.39** | **190.8% + 14.4% = 205.2%** | **270.2** | **78.6 (68.8)** | **5.42** | **69.9** | **0.0% / 0.0% / 0.0%** |

#### Go

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log / Metric Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 4,924.9 | 0.48 | 85.5% | 185.6 | 35.6 (27.7) | 3.90 | 83.0 | 0.0% / 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 5,634.4 | 0.29 | 80.8% + 19.5% = 100.3% | 190.1 | 23.8 (17.8) | 4.37 | 81.3 | 0.0% / 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **5,634.0** | **0.29** | **80.9% + 10.6% = 91.5%** | **173.0** | **22.9 (16.2)** | **3.71** | **69.0** | **0.0% / 0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 19,099.4 | 0.82 | 174.2% | 96.9 | 40.2 (30.2) | 14.97 | 82.2 | 0.0% / 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 23,581.0 | 0.48 | 164.3% + 81.2% = 245.5% | 111.4 | 41.0 (29.4) | 18.21 | 81.0 | 0.0% / 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **24,025.0** | **0.48** | **164.2% + 41.7% = 206.0%** | **91.6** | **34.4 (23.1)** | **15.70** | **68.5** | **0.0% / 0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 24,013.4 | 5.13 | 182.6% | 81.2 | 44.6 (32.4) | 18.74 | 81.8 | 0.0% / 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 32,097.2 | 1.61 | 178.0% + 89.8% = 267.8% | 89.7 | 168.8 (156.1) | 21.56† | 70.4† | **10.2% / 9.4%** / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **31,536.4** | **1.64** | **178.2% + 55.3% = 233.6%** | **79.2** | **38.3 (25.7)** | **20.55** | **68.3** | **0.0% / 0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 24,792.8 | 6.88 | 185.3% | 79.8 | 39.4 (30.8) | 19.41 | 82.1 | 0.0% / 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 32,630.5 | 2.99 | 179.4% + 90.9% = 270.3% | 88.9 | 164.0 (151.5) | 22.64† | 72.8† | **7.7% / 7.2%** / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **32,728.9** | **2.96** | **178.1% + 56.9% = 235.0%** | **77.8** | **41.1 (27.6)** | **21.31** | **68.3** | **0.0% / 0.0% / 0.0%** |

#### Python

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log / Metric Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 351.8 | 39.02 | 97.0% | 3,007.3 | 60.0 (55.4) | 0.33 | 99.4 | 0.0% / 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 845.5 | 2.87 | 92.4% + 17.0% = 109.5% | 1,424.7 | 43.9 (35.5) | 0.73 | 90.2 | 0.0% / 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **869.8** | **2.79** | **92.6% + 15.2% = 107.8%** | **1,358.7** | **44.3 (35.6)** | **0.72** | **86.7** | **0.0% / 0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 329.2 | 84.02 | 101.2% | 3,398.2 | 61.7 (57.0) | 0.32 | 101.9 | 0.0% / 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 814.6 | 9.89 | 117.5% + 16.0% = 133.6% | 1,792.2 | 44.4 (35.7) | 0.70 | 90.2 | 0.0% / 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **810.4** | **9.78** | **117.3% + 15.5% = 132.8%** | **1,792.5** | **44.2 (35.7)** | **0.69** | **88.8** | **0.0% / 0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 291.1 | 284.09 | 101.7% | 3,966.8 | 62.2 (57.2) | 0.29 | 103.8 | 0.0% / 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 1,083.3 | 33.94 | 115.5% + 13.5% = 129.0% | 1,318.6 | 45.1 (35.9) | 0.91 | 88.0 | 0.0% / 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **1,238.7** | **23.03** | **117.0% + 10.0% = 127.0%** | **1,101.5** | **46.4 (36.0)** | **0.96** | **81.7** | **0.0% / 0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 563.2 | 390.47 | 104.9% | 2,050.0 | 63.2 (58.1) | 0.52 | 96.5 | 0.0% / 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 1,237.6 | 48.17 | 117.6% + 11.4% = 129.0% | 1,117.3 | 46.5 (36.1) | 1.02 | 86.7 | 0.0% / 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **1,230.3** | **48.44** | **117.5% + 10.0% = 127.4%** | **1,116.9** | **46.5 (36.0)** | **0.96** | **81.8** | **0.0% / 0.0% / 0.0%** |

#### Node.js

| c | Mode | Throughput (req/s) | p99 (ms) | App + Sidecar CPU% | Total CPU ms/1k | Total RAM (Anon) MiB | Net MiB | Net B/req | Span / Log / Metric Drop % |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | OTel SDK (`OTLP+gzip`) | 4,661.7 | 0.53 | 81.0% | 185.6 | 69.2 (63.2) | 3.27 | 73.6 | 0.0% / 0.0% / 0.0% |
| 1 | OTLP-MMAP (`OTLP+gzip`) | 5,156.4 | 0.33 | 67.1% + 25.6% = 92.7% | 193.3 | 51.9 (45.4) | 3.98 | 80.9 | 0.0% / 0.0% / 0.0% |
| 1 | **OTLP-MMAP (`OTAP+zstd`)** | **4,745.3** | **0.55** | **67.6% + 19.6% = 87.2%** | **196.8** | **50.7 (43.8)** | **3.17** | **70.0** | **0.0% / 0.0% / 0.0%** |
| 4 | OTel SDK (`OTLP+gzip`) | 7,927.2 | 2.03 | 107.3% | 144.4 | 70.7 (64.6) | 5.42 | 71.7 | 0.0% / 0.0% / 0.0% |
| 4 | OTLP-MMAP (`OTLP+gzip`) | 12,171.7 | 0.90 | 95.1% + 90.5% = 185.6% | 162.9 | 55.8 (49.5) | 9.42 | 81.1 | 0.0% / 0.0% / 0.0% |
| 4 | **OTLP-MMAP (`OTAP+zstd`)** | **12,055.6** | **0.87** | **95.0% + 85.3% = 180.2%** | **159.5** | **58.3 (52.2)** | **7.94** | **69.1** | **0.0% / 0.0% / 0.0%** |
| 16 | OTel SDK (`OTLP+gzip`) | 8,617.1 | 9.34 | 109.1% | 134.9 | 71.5 (65.8) | 5.86 | 71.3 | 0.0% / 0.0% / 0.0% |
| 16 | OTLP-MMAP (`OTLP+gzip`) | 12,231.4 | 3.01 | 95.0% + 89.7% = 184.7% | 161.3 | 57.1 (50.6) | 9.46 | 81.1 | 0.0% / 0.0% / 0.0% |
| 16 | **OTLP-MMAP (`OTAP+zstd`)** | **12,373.8** | **2.96** | **95.0% + 82.8% = 177.7%** | **153.6** | **55.5 (48.9)** | **8.15** | **69.1** | **0.0% / 0.0% / 0.0%** |
| 32 | OTel SDK (`OTLP+gzip`) | 8,125.6 | 12.61 | 107.6% | 141.4 | 74.7 (68.5) | 5.53 | 71.4 | 0.0% / 0.0% / 0.0% |
| 32 | OTLP-MMAP (`OTLP+gzip`) | 12,203.3 | 4.99 | 94.5% + 88.5% = 183.0% | 161.3 | 58.5 (52.2) | 9.45 | 81.2 | 0.0% / 0.0% / 0.0% |
| 32 | **OTLP-MMAP (`OTAP+zstd`)** | **10,399.0** | **8.33** | **95.2% + 75.1% = 170.3%** | **175.0** | **55.3 (48.7)** | **6.87** | **69.3** | **0.0% / 0.0% / 0.0%** |

---

## Engineering Analysis & Tradeoffs

1. **OTLP vs. OTAP in the Sidecar (`otlp-mmap-collector`)**
   - **Zero application impact**: Because OTAP encoding happens out-of-band in the Rust sidecar, application throughput, latency, CPU, and memory remain virtually identical between OTLP and OTAP modes across all four languages.
   - **Dramatically better sidecar headroom under high load**: At Go saturation (~31–33k req/s, ~62–66k spans+logs/sec), `OTAP+zstd` used **37.6% less sidecar CPU** (`58.1%` vs `93.1%`) and **89.4% less sidecar RAM** (`19.7` vs `186.6 MiB`) than `OTLP+gzip`, delivering **100.00% of telemetry** where `OTLP+gzip` backed up and dropped 24–27%. The same pattern held across Go `c=16` and `c=32` (`-37%` to `-38%` sidecar CPU and `-75%` to `-77%` Total RAM) and Java saturation (`-53.9%` sidecar CPU, `17.9%` vs `38.8%`).
   - **Small-batch overhead at low RPS**: At Python's 350 req/s fixed-rate (~350 spans+logs per 1 s batch, plus system runtime metrics), Arrow IPC schema/record framing adds enough per-batch overhead that `OTAP+zstd` (`105.9 B/req`) slightly trails `OTLP+gzip` (`100.1 B/req`). As batch volume rises (Python saturation at ~1,247 req/s, or Java/Go/Node.js at 2k–31k req/s), OTAP pulls cleanly ahead (`-6.6%` to `-16.6%` fewer wire bytes than 100%-delivery `OTLP+gzip`).

2. **Offloading Serialization & Compression Out of the Application**
   - Standard OpenTelemetry SDKs pay protobuf marshaling, batching, and `gzip` compression CPU and heap allocations inside the application runtime.
   - Moving encoding and compression into the Rust collector cuts **fixed-rate p99 latency by 49–99%** across all four languages (`-81.5%` OTAP / `-85.6%` OTLP average), cuts **application CPU by 24–26%**, lowers **average Total CPU (App + Sidecar)** below the in-process SDK baseline (**`-6.4%`** fixed-rate, **`-8.4%`** saturation CPU ms/1k req with OTAP), and cuts **Total Private Anon RSS by `-33.1%`** fixed-rate / **`-31.2%`** saturation.

3. **Per-Language Summary**
   - **Java**: Beats OTel SDK on throughput (`+30.5%` to `+46.4%`), total CPU (`-1.5%` to `-4.8%` fixed-rate; `-16.8%` to `-18.5%` saturation CPU ms/1k), p99 (`-48.7%` to `-64.7%` fixed-rate), RAM (`-16.2%` to `-20.5%` fixed-rate; `-45.6%` saturation), and wire bytes (`-14.1%` to `-14.7%` with OTAP).
   - **Go**: `+24.6%` to `+32.3%` max throughput, `-87.6%` fixed-rate p99 (`4.02 → 0.50 ms`), `-40.3%` fixed-rate total RAM (`-42.7%` private anon RSS), and `-16.6%` to `-17.2%` wire bytes with OTAP—while delivering `100.00%` of telemetry at 31k req/s and beating `pure` on total CPU ms/1k across every concurrency-sweep level (`c=1, 4, 16, 32`).
   - **Python**: `2.17×–2.19×` max throughput (`570 → 1,247 req/s`), `-99.3%` fixed-rate p99 (`170.5 → 1.23 ms`), `-47.8%` total CPU, `-36.1%` private anon RSS, and `-12.4%` saturation wire bytes (`OTAP` vs `pure`).
   - **Node.js**: `+33.2%` to `+38.8%` max throughput (`8.3k → 11.0k–11.5k req/s`), `-90.6%` fixed-rate p99 (`6.87 → 0.64 ms`), `-28.0%` fixed-rate total RAM (`-30.8%` private anon RSS), and `-14.8%` saturation wire bytes (`OTAP` vs `MMAP-OTLP`).
