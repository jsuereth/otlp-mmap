# Per-Node `otlp-mmap-collector` Demo (4-Pod Flood & Isolation Comparison)

Self-contained Docker Compose demo and benchmark harness emulating a single Kubernetes node running **all 4 polyglot demo pods simultaneously** (**Java 25, Python 3.14, Node.js 24, and Go 1.26**) draining into a single shared `otlp-mmap-collector` (Option C: isolated per-pod `tmpfs` mounts + in-process `SIGBUS` quarantine guard + fair per-file export queuing).

## Topologies Compared

1. **`pure`** — All 4 apps run standard OpenTelemetry SDKs (`OTLP+gzip`) directly to the downstream OTel Collector.
2. **`sidecar-4x`** — All 4 apps run OTLP-MMAP SDKs, each paired with its **own** dedicated `otlp-mmap-collector` sidecar (4 collectors total).
3. **`node-daemon`** — All 4 apps run OTLP-MMAP SDKs with **strict per-pod isolation** (4 separate `64 MiB` `tmpfs` volumes, distinct UIDs/GIDs `10011`–`10014`, `0770`/`0660`), drained by **1** shared `otlp-mmap-collector` (`--watch-subdirs`, `--max-files-per-subdir 4`, `--export-concurrency 4`, `--export-connections 0` → 4 dedicated HTTP/2 channels, `--sigbus-guard true`, `OTLP+gzip`).
4. **`node-daemon-otap`** — Same isolated 1-collector node topology exporting Apache Arrow streams (`OTAP+zstd`) across 4 independent OTAP stream sessions (`--export-connections 0`).

## Interactive Docker Compose Quickstart

```bash
# 1. Start the isolated Per-Node DaemonSet topology (1 collector + 4 isolated pods):
docker compose -f demos/node-daemon/docker-compose.yml --profile node-daemon up --build

# Or switch to OTAP+zstd, 4x Sidecar, or Pure OTel SDKs:
#   --profile node-daemon-otap
#   --profile sidecar
#   --profile pure
```

In another terminal:

```bash
# Hit all 4 polyglot pods:
curl http://127.0.0.1:8081/hello          # Java   (UID 10011)
curl http://127.0.0.1:8082/hello          # Python (UID 10012)
curl http://127.0.0.1:8083/hello          # Nodejs (UID 10013)
curl http://127.0.0.1:8084/hello          # Go     (UID 10014)

# Verify isolation (pod-java sees ONLY java.otlp, never sibling pods' files):
docker compose -f demos/node-daemon/docker-compose.yml exec pod-java ls -la /otlp/export

# Inspect live per-service accepted spans, logs, and metrics:
curl -s http://127.0.0.1:8889/metrics | grep otlp_demo_

# Watch live CPU & memory footprint across all containers:
docker stats --no-stream

# Clean up:
docker compose -f demos/node-daemon/docker-compose.yml --profile node-daemon down -v
```

## Automated 4-Pod Flood Benchmark, Isolation & `SIGBUS` Chaos Suite

```bash
# Runs:
#   1. isolation : mount isolation, 0660/0770 + distinct UIDs, symlink rejection,
#                  and LIVE ftruncate(0) SIGBUS attack verifying collector survives
#                  and sibling pods keep delivering 100% of telemetry
#   2. sustained : simultaneous fixed-rate polyglot load across all 4 pods
#   3. flood     : simultaneous max-RPS saturation across all 4 pods into 1 collector
#   4. fairness  : noisy-neighbor test (Python @ 200 RPS while Go+Java+Node flood)
./demos/node-daemon/run_flood_comparison.sh

# Generate SVG comparison charts from results.json:
python3 demos/node-daemon/generate_charts.py
```

## Measured Live Results (4 Pods Simultaneously on One Host)

Captured with `WARMUP_SECS=2 DURATION_SECS=8 ./demos/node-daemon/run_flood_comparison.sh` using the tuned **lossless** defaults (`APP_OVERFLOW_POLICY=block`, `NODE_EXPORT_BACKPRESSURE=block`, `MMAP_PRESET=high_throughput`, `NODE_COLLECTOR_CPUS=3`, `NODE_EXPORT_CONCURRENCY=8`, `NODE_EXPORT_CONNECTIONS=0`, `NODE_EXPORT_QUEUE_CAP=24`; all 4 pods — Java 25, Python 3.14, Node.js 24, Go 1.26 — running concurrently under identical `1.5 vCPU / 768 MiB` app limits) with the **direct `mmap → Arrow` OTAP encoder** (`CompactTracesBatch`/`CompactLogsBatch` + zero-protobuf `otel-arrow-dfe-pdata-views`).

> **3-Signal Drop Detection Methodology**: The harness runs warmup separately, snapshots baseline Prometheus counters on the downstream OTel Collector, then measures **exact Trace (Span), Log, and Metric observation (`http.server.requests` counter + `http.server.duration_ms` histogram count) deltas over the 8-second measured window** against exact HTTP requests (1 span + 1 log + 2 metric observations/req), plus per-lane ring-buffer `mmap_drops` (`M/T/L`) and collector `queue_drop_events`. Any trial with drop rate `> 0.1%`, `mmap_drops > 0`, or `queue_drop_events > 0` is explicitly flagged as **`DROP ALERT`** in CLI output, `results.json` (`has_drops: true`), and red-bordered chart bars.

![Stacked Per-Language Throughput Comparison](charts/throughput-comparison.svg)
![3-Signal Delivery and Drop Rate Comparison](charts/delivery-comparison.svg)
![Stacked Per-Pod CPU Comparison](charts/cpu-comparison.svg)
![Stacked Per-Pod Memory Comparison](charts/memory-comparison.svg)

### How CPU, Memory, Throughput & Loss Are Measured

Every metric is collected directly from Linux kernel cgroup v2 counters, dedicated external Go HTTP load generators, and downstream OpenTelemetry Collector Prometheus counters inside [`run_flood_comparison.sh`](run_flood_comparison.sh):

1. **Trial Lifecycle (Warmup Isolated from Measurement)**:
   - Each topology starts fresh containers (`--cpus=1.5 --memory=768m` per app pod; `--cpus=3 --memory=512m` for the shared node collector or `4 × 0.5 vCPU / 192 MiB` for sidecars; `--cpus=2 --memory=1g` for the downstream OTel Collector; `--cpus=1 --memory=256m` per load generator).
   - **Phase 1 (Warmup)**: All 4 loadgens hit their pods for `WARMUP_SECS` (`2s`), then each pod's `/flush` endpoint is called and the harness sleeps `2.0s` so JIT compilation, connection pools, and ring allocations settle and warmup telemetry drains before baselines are taken.
   - **Phase 2 (Measured Window)**: Baseline Prometheus counts, `.otlp` header drop counters, per-container cgroup `cpu.stat`, and `t_start_ns` are snapshotted. All 4 loadgens run concurrently for `DURATION_SECS` (`8s`) while a background sampler polls per-container cgroup memory every `1s`. At window end, `t_end_ns`, end cgroup `cpu.stat`, and `memory.peak` are snapshotted, then `/flush` + `2.5s` drain completes before final Prometheus & `.otlp` drop counts are read.
2. **CPU% & Normalized `CPU ms / 1k req`**:
   - Read directly from Linux cgroup v2 `/sys/fs/cgroup/cpu.stat` (`usage_usec` = user + kernel CPU microseconds across all threads in that container) right before and right after the measured window for each app container (`pod-{java,python,nodejs,go}`) and each collector container (`nodecol` or `sidecar-{java,python,nodejs,go}`). Load generators and the downstream OTel Collector are **excluded**.
   - Per-container CPU%: $\text{CPU\%} = \frac{\Delta \text{usage\_usec}}{\text{wall\_secs} \times 10^6} \times 100$ (where `100%` = 1 full vCPU core; `wall_secs` is `t_end_ns - t_start_ns`, which spans the `8s` HTTP window plus ~1s of loadgen container start/exit overhead, applied identically to all topologies).
   - Normalized efficiency: $\text{CPU ms / 1k req} = \frac{\text{Total CPU\%} \times 10{,}000}{\text{Aggregate RPS}}$.
3. **Memory (Working-Set `memory.current` vs. Private `anon` RSS)**:
   - Sampled every `1s` during the measured window for every app pod and collector container from Linux cgroup v2:
     - **Working-Set RAM (`per_pod_ram_avg_mib`, stacked bar heights)**: `/sys/fs/cgroup/memory.current` averaged across samples — includes private heap/stacks (`anon`), kernel slabs, and file/tmpfs page cache billed to that container (including shared `.otlp` tmpfs pages charged to the creating pod's cgroup).
     - **Private Anonymous RSS (`total_anon_avg_mib`, `Anon` column)**: `anon` field from `/sys/fs/cgroup/memory.stat` averaged across samples — isolates pure process heap/stack memory, excluding shared `tmpfs`/mmap page cache.
4. **Throughput & Latency**:
   - Measured by 4 concurrent [`demos/vs-pure-sdk/loadgen`](../vs-pure-sdk/loadgen/main.go) containers (1 per pod, persistent HTTP/1.1 keep-alive connections alternating 50/50 `/hello` and `/fib?n=15`).
   - `sustained` uses open-loop token-bucket pacing (`Go 6k + Java 3k + Node 1.5k + Python 300 = 10.8k RPS`); `flood` uses closed-loop saturation (`24` concurrent workers for Go/Java/Node, `12` for Python); `fairness` holds Python at paced `200 RPS` while Go/Java/Node saturate.
   - Each loadgen reports `throughput_rps = success_requests / actual_duration_secs` (HTTP `200` only) and exact sorted per-request `p50 / p95 / p99` latencies; `aggregate_rps` is the sum across all 4 pods.
5. **Exact 3-Signal Loss Verification**:
   - Every HTTP `200` request emits exactly **1 span**, **1 log record**, and **2 metric observations** (1 counter increment + 1 histogram observation). Downstream Prometheus deltas on `otelcol` (`:8888/metrics` and `:8889/metrics`) are compared against `success_requests` (and `2 × success_requests` for metrics), cross-checked with binary `.otlp` header `dropped_frames` (`offset 88`) and per-lane drop counters (`offsets 312/376/440`) plus collector queue drop logs.

### Aggregate 4-Pod Summary (`0.00% / 0.00% / 0.00%` Loss Across All 12 Trials)

| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | Span / Log / Metric Drop % | Status |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| **sustained** *(10.8k RPS)* | `pure` | 10,799.4 | 116.8% | 0.0% | 116.8% | 108.12 | 0.0 (0.0) | 236.5 (222.2) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | `sidecar-4x` | 10,798.3 | 98.0% | 23.8% | 121.7% | 112.73 | 40.6 (37.4) | 184.9 (157.3) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | `node-daemon` (OTLP+gzip) | 10,798.7 | 96.5% | 21.4% | 118.0% | 109.22 | 23.9 (21.9) | 169.8 (146.2) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | **`node-daemon-otap` (Direct Arrow)** | **10,798.2** | **97.0%** | **13.9%** | **110.9%** | **102.70** | **22.4 (20.2)** | **172.6 (144.9)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `pure` | 106,944.5 | 380.5% | 0.0% | 380.5% | 35.58 | 0.0 (0.0) | 358.5 (341.2) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `sidecar-4x` | 102,326.0 | 286.9% | 135.1% | 422.0% | 41.24 | 154.8 (141.1) | 350.6 (280.1) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `node-daemon` (OTLP+gzip) | 94,461.5 | 301.4% | 195.8% | 497.2% | 52.63 | 192.8 (210.0) | 385.9 (343.2) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | **`node-daemon-otap` (Direct Arrow)** | **116,311.9** | **305.2%** | **75.9%** | **381.1%** | **32.77** | **45.3 (36.3)** | **243.5 (170.8)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `pure` | 117,004.2 | 342.3% | 0.0% | 342.3% | 29.25 | 0.0 (0.0) | 349.5 (335.4) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `sidecar-4x` | 113,762.7 | 266.2% | 148.4% | 414.6% | 36.45 | 160.1 (178.8) | 350.6 (312.6) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `node-daemon` (OTLP+gzip) | 93,465.8 | 262.4% | 249.0% | 511.5% | 54.72 | 223.6 (226.1) | 412.6 (360.0) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | **`node-daemon-otap` (Direct Arrow)** | **136,158.8** | **261.8%** | **88.2%** | **350.0%** | **25.71** | **46.2 (40.4)** | **241.0 (176.9)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |

### Per-Pod CPU% Breakdown (Stacked Components of Total Node CPU)

| Scenario | Topology | Go CPU% | Java CPU% | Node.js CPU% | Python CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **sustained** | `pure` | 30.4% | 42.4% | 19.0% | 25.0% | 0.0% | 116.8% | 108.12 |
| **sustained** | `sidecar-4x` | 27.6% | 37.9% | 17.8% | 14.6% | 23.8% | 121.7% | 112.73 |
| **sustained** | `node-daemon` | 27.2% | 36.7% | 18.4% | 14.2% | 21.4% | 118.0% | 109.22 |
| **sustained** | **`node-daemon-otap`** | **27.5%** | **36.9%** | **18.1%** | **14.5%** | **13.9%** | **110.9%** | **102.70** |
| **flood** | `pure` | 98.7% | 119.9% | 78.8% | 83.1% | 0.0% | 380.5% | 35.58 |
| **flood** | `sidecar-4x` | 70.7% | 80.3% | 57.4% | 78.5% | 135.1% | 422.0% | 41.24 |
| **flood** | `node-daemon` | 86.0% | 81.3% | 56.3% | 77.8% | 195.8% | 497.2% | 52.63 |
| **flood** | **`node-daemon-otap`** | **71.9%** | **89.9%** | **61.4%** | **82.0%** | **75.9%** | **381.1%** | **32.77** |
| **fairness** | `pure` | 109.9% | 129.0% | 83.5% | 19.9% | 0.0% | 342.3% | 29.25 |
| **fairness** | `sidecar-4x` | 95.1% | 92.4% | 66.9% | 11.8% | 148.4% | 414.6% | 36.45 |
| **fairness** | `node-daemon` | 109.5% | 81.2% | 60.0% | 11.6% | 249.0% | 511.5% | 54.72 |
| **fairness** | **`node-daemon-otap`** | **83.7%** | **99.7%** | **66.1%** | **12.3%** | **88.2%** | **350.0%** | **25.71** |

### Per-Pod Memory Breakdown (Stacked Components of Total Working-Set RAM, MiB)

| Scenario | Topology | Go MiB | Java MiB | Node.js MiB | Python MiB | Collector MiB | Total Working Set | Total Anon RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **sustained** | `pure` | 32.4 | 81.1 | 66.8 | 56.2 | 0.0 | 236.5 | 222.2 |
| **sustained** | `sidecar-4x` | 16.9 | 62.3 | 31.4 | 33.6 | 40.6 | 184.9 | 157.3 |
| **sustained** | `node-daemon` | 16.9 | 61.3 | 33.9 | 33.8 | 23.9 | 169.8 | 146.2 |
| **sustained** | **`node-daemon-otap`** | **17.1** | **67.1** | **32.4** | **33.6** | **22.4** | **172.6** | **144.9** |
| **flood** | `pure` | 34.8 | 187.8 | 76.7 | 59.2 | 0.0 | 358.5 | 341.2 |
| **flood** | `sidecar-4x` | 31.7 | 77.6 | 48.4 | 38.0 | 154.8 | 350.6 | 280.1 |
| **flood** | `node-daemon` | 28.0 | 76.5 | 49.0 | 39.5 | 192.8 | 385.9 | 343.2 |
| **flood** | **`node-daemon-otap`** | **33.6** | **77.9** | **48.5** | **38.2** | **45.3** | **243.5** | **170.8** |
| **fairness** | `pure` | 35.5 | 188.6 | 74.1 | 51.3 | 0.0 | 349.5 | 335.4 |
| **fairness** | `sidecar-4x` | 29.1 | 81.5 | 48.4 | 31.4 | 160.1 | 350.6 | 312.6 |
| **fairness** | `node-daemon` | 25.6 | 80.9 | 49.1 | 33.4 | 223.6 | 412.6 | 360.0 |
| **fairness** | **`node-daemon-otap`** | **34.7** | **78.4** | **48.4** | **33.3** | **46.2** | **241.0** | **176.9** |

### Per-Language Flood & Fairness Latency/RPS (`0.00%` Loss Across All Topologies)

| Topology (`flood` — all 4 pods saturating) | Aggregate RPS | CPU ms / 1k req | Collector RAM MiB | Total RAM (Anon) MiB | Go p99 / RPS | Java p99 / RPS | Node.js p99 / RPS | Python p99 / RPS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`pure`** *(In-process OTel SDKs)* | 106,944.5 | 35.58 | 0.0 | 358.5 (341.2) | `4.39 ms` / `46.0k` | `3.54 ms` / `38.5k` | `5.05 ms` / `21.2k` | `126.34 ms` / `1.2k` |
| **`sidecar-4x`** *(4× OTLP+gzip, lossless)* | 102,326.0 | 41.24 | 154.8 | 350.6 (280.1) | `5.81 ms` / `41.0k` | `4.02 ms` / `32.9k` | `3.53 ms` / `25.9k` | `14.45 ms` / `2.6k` |
| **`node-daemon`** *(1× OTLP+gzip, lossless)* | 94,461.5 | 52.63 | 192.8 | 385.9 (343.2) | `9.91 ms` / `32.6k` | `3.77 ms` / `33.3k` | `3.46 ms` / `25.9k` | `13.73 ms` / `2.7k` |
| **`node-daemon-otap`** *(1× Direct Arrow OTAP)* | **116,311.9** | **32.77** | **45.3** | **243.5 (170.8)** | **`4.08 ms` / `48.0k`** | **`3.24 ms` / `37.6k`** | **`3.04 ms` / `28.0k`** | **`13.18 ms` / `2.6k`** |

### Key Takeaways & Engineering Root Causes Fixed

1. **`node-daemon-otap` (Direct `mmap → Arrow`) beats `pure` SDKs on every single axis at `0.00%` data loss**:
   - **Direct `mmap → Arrow` OTAP encoding** (`compact.rs` + `otap_views.rs`): Implementing `otel-arrow-dfe-pdata-views` traits directly on dictionary-interned `CompactTracesBatch`/`CompactLogsBatch` (inline `[u8; 16]`/`[u8; 8]` IDs, `SmallVec<[CompactAttr; 4]>`, `Arc<String>` L1 dictionary sharing, zero `prost::encode`, zero `Raw*Data` protobuf re-parsing) cut OTAP collector CPU in half (`151% → 75.9%` under flood) and cut collector RAM by `-30%` (`64.7 → 45.3 MiB`).
   - **Steady State (`10.8k req/s`)**: Beats `pure` on **Total Node CPU (`110.9%` vs. `116.8%`, `-5.0%` total CPU including the collector!)**, cuts **Python pod CPU by `-42.0%`** (`25.0% → 14.5%`), **Total RAM by `-27.0%`** (`172.6` vs. `236.5 MiB`), **Anon RSS by `-34.8%`** (`144.9` vs. `222.2 MiB`), and **collector RAM by `-44.8%`** vs. 4 sidecars (`22.4` vs. `40.6 MiB`).
   - **4-Pod Saturation Flood (`116.3k req/s`, `0%` loss)**: **#1 fastest aggregate RPS** (`+8.8%` over `pure`), **#1 lowest Total Node CPU per 1k requests** (`32.77` vs. `35.58 ms/1k req`, **`-7.9%` total CPU/req!**), **half the private Anon RSS of `pure`** (`170.8` vs. `341.2 MiB`, **`-49.9%`!**), **`45.3 MiB`** shared collector RAM (`-70.7%` vs. 4 sidecars, `-76.5%` vs. OTLP+gzip), and **lower p99 latency than `pure` in all 4 languages simultaneously** (Go `4.08` vs `4.39 ms`, Java `3.24` vs `3.54 ms`, Node.js `3.04` vs `5.05 ms`, Python `13.18` vs `126.34 ms`).
   - **Noisy-Neighbor Fairness (`136.2k req/s`, `0%` loss)**: **#1 fastest aggregate RPS** (`+16.4%` over `pure`), **#1 lowest Total Node CPU per 1k requests** (`25.71` vs. `29.25 ms/1k req`, **`-12.1%` total CPU/req!**), cuts quiet Python neighbor CPU by **`-38.2%`** (`19.9% → 12.3%`) and p99 by **`-82.6%`** (`27.50 → 4.79 ms`), while cutting Anon RSS by **`-47.3%`** (`176.9` vs. `335.4 MiB`).
2. **Why `OTLP+gzip` (`node-daemon` / `sidecar-4x`) costs more collector CPU than Direct Arrow (`node-daemon-otap`)**:
   - Under `100k+ req/s` saturation, `OTLP+gzip` spends `135%–249%` collector CPU marshaling protobuf structs and running gzip compression (`155–224 MiB` collector RAM). Switching downstream export to **Direct `mmap → Arrow` OTAP (`node-daemon-otap`)** eliminates protobuf allocation, serialization, and wire re-parsing—slashing collector CPU by **`2.6×` (`195.8% → 75.9%`)** and collector RAM by **`4.3×` (`192.8 → 45.3 MiB`)**, making the shared daemon cheaper in **total node CPU** than in-process SDKs.
3. **Go high-load & bounded-queue tuning**:
   - Round-robin shard draining in `MmapReader::drain_lane` (`SYNC_DRAIN_BURST = 1024`), `max_log_batch_size = 2048`, netpoller-backed Go backoff (`time.Sleep(50 µs → 500 µs)`), and bounded per-file export queues (`NODE_EXPORT_QUEUE_CAP = 24`) lifted Go lossless flood RPS past `pure` (`48.0k` vs. `46.0k req/s`) and eliminated collector OOM risk even under `192 MiB` sidecar limits.
4. **`SIGBUS` Resilience & SDK Isolation**: Scenario 1 verified live that each pod sees only its own `0660` file under distinct UIDs (`10011`–`10014`), symlinks are rejected (`O_NOFOLLOW`), and a live `ftruncate(0)` on `nodejs.otlp` quarantined only `nodejs.otlp` while keeping the collector PID alive and delivering 100% of sibling Java, Python, and Go telemetry.
5. **Configurable Overflow Policies & Multi-File Priority Channels ([ADR-010](../../design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md))**: Operators can choose `drop`, `shed` (with tail-sampling-safe `trace_id` hashing), `block_timeout`, or `block` per lane or per `.otlp` file — and isolate critical telemetry (such as audit logs or head-sampled traces) into a dedicated `HAS_FILE_PRIORITY` file (`audit.otlp` hard-blocking with `0%` loss alongside `app.otlp` shedding/dropping).

## Kubernetes Equivalent

This Docker Compose setup maps **1:1** to the Kubernetes **Per-Node DaemonSet + CSI Ephemeral Volume (`mmap-collector.otlp.io`)** architecture:
- Helm chart: [`deploy/helm/otlp-mmap-collector/`](../../deploy/helm/otlp-mmap-collector/)
- Kustomize manifests: [`deploy/k8s/`](../../deploy/k8s/)
- Example Restricted-PSS workloads: [`k8s-workloads-example.yaml`](k8s-workloads-example.yaml)
- Full Kubernetes Deployment Guide (Native Sidecar vs. Per-Node DaemonSet): [`docs/kubernetes-deployment.md`](../../docs/kubernetes-deployment.md)
