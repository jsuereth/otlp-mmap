# Per-Node `otlp-mmap-collector` Demo (4-Pod Flood & Isolation Comparison)

Self-contained Docker Compose demo and benchmark harness emulating a single Kubernetes node running **all 4 polyglot demo pods simultaneously** (**Java 25, Python 3.14, Node.js 24, and Go 1.26**) draining into a single shared `otlp-mmap-collector` with isolated per-pod `tmpfs` mounts, an in-process `SIGBUS` quarantine guard, and fair per-file export queuing.

## Topologies Compared

1. **`pure`** — All 4 apps run standard OpenTelemetry SDKs (`OTLP+gzip`) directly to the downstream OTel Collector.
2. **`sidecar-4x`** — All 4 apps run OTLP-MMAP SDKs, each paired with its **own** dedicated `otlp-mmap-collector` sidecar (4 collectors total).
3. **`node-daemon`** — All 4 apps run OTLP-MMAP SDKs with **strict per-pod isolation** (4 separate `64 MiB` `tmpfs` volumes, distinct UIDs/GIDs `10011`–`10014`, `0770`/`0660`), drained by **1** shared `otlp-mmap-collector` configured via declarative config environment variables (`OTLP_MMAP_WATCH_SUBDIRS=true`, `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4`, `OTLP_MMAP_EXPORT_CONCURRENCY=8`, `OTLP_MMAP_EXPORT_CONNECTIONS=0` → dedicated HTTP/2 channels per file, `OTLP_MMAP_SIGBUS_GUARD=true`, `OTLP_MMAP_EXPORT_PROTOCOL=otlp` with `gzip`).
4. **`node-daemon-otap`** — Same isolated 1-collector node topology exporting Apache Arrow streams (`OTLP_MMAP_EXPORT_PROTOCOL=otap`, `OTLP_MMAP_OTAP_IPC_COMPRESSION=none`, `OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd`) across dedicated per-file OTAP stream sessions (`OTLP_MMAP_EXPORT_CONNECTIONS=0`).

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
# One-command run + SVG chart refresh:
#   1. isolation : mount isolation, 0660/0770 + distinct UIDs, symlink rejection,
#                  and LIVE ftruncate(0) SIGBUS attack verifying collector survives
#                  and sibling pods keep delivering 100% of telemetry
#   2. sustained : simultaneous fixed-rate polyglot load across all 4 pods
#   3. flood     : simultaneous max-RPS saturation across all 4 pods into 1 collector
#   4. fairness  : noisy-neighbor test (Python @ 200 RPS while Go+Java+Node flood)
./demos/run_all_benchmarks.sh --suite node-daemon

# Or run the suite script directly:
./demos/node-daemon/run_flood_comparison.sh

# Regenerate SVG comparison charts from existing results.json without re-running Docker:
./demos/run_all_benchmarks.sh --suite node-daemon --charts-only
```

## Measured Live Results (4 Pods Simultaneously on One Host)

Captured with `./demos/run_all_benchmarks.sh --suite node-daemon` on a 16-vCPU Linux `x86_64` host (`Intel Xeon @ 2.20GHz`, `63 GiB RAM`, `WARMUP_SECS=4 DURATION_SECS=15`) using the lossless defaults (`APP_OVERFLOW_POLICY=block`, `NODE_EXPORT_BACKPRESSURE=block`, `MMAP_PRESET=high_throughput`, `NODE_COLLECTOR_CPUS=3`, `NODE_EXPORT_CONCURRENCY=8`, `NODE_EXPORT_CONNECTIONS=0`, `NODE_EXPORT_QUEUE_CAP=24`; all 4 pods — Java 25, Python 3.14, Node.js 24, Go 1.26 — running concurrently under identical `1.5 vCPU / 768 MiB` app limits, with standard OpenTelemetry runtime/system metrics enabled on Java and Python in both `pure` and `mmap` modes).

> **3-Signal Drop Detection Methodology**: The harness runs warmup separately, snapshots baseline Prometheus counters on the downstream OTel Collector, then measures **exact Trace (Span), Log, and Metric observation (`http.server.requests` counter + `http.server.duration_ms` histogram count) deltas over the 15-second measured window** against exact HTTP requests (1 span + 1 log + 2 metric observations/req), plus per-lane ring-buffer `mmap_drops` (`M/T/L`) and collector `queue_drop_events`. Any trial with drop rate `> 0.1%`, `mmap_drops > 0`, or `queue_drop_events > 0` is explicitly flagged as **`DROP ALERT`** in CLI output, `results.json` (`has_drops: true`), and red-bordered chart bars.

![Stacked Per-Language Throughput Comparison](charts/throughput-comparison.svg)
![3-Signal Delivery and Drop Rate Comparison](charts/delivery-comparison.svg)
![Stacked Per-Pod CPU Comparison](charts/cpu-comparison.svg)
![Stacked Per-Pod Memory Comparison](charts/memory-comparison.svg)

### How CPU, Memory, Throughput & Loss Are Measured

Every metric is collected directly from Linux kernel cgroup v2 counters, dedicated external Go HTTP load generators, and downstream OpenTelemetry Collector Prometheus counters inside [`run_flood_comparison.sh`](run_flood_comparison.sh):

1. **Trial Lifecycle (Warmup Isolated from Measurement)**:
   - Each topology starts fresh containers (`--cpus=1.5 --memory=768m` per app pod; `--cpus=3 --memory=512m` for the shared node collector or `4 × 0.5 vCPU / 192 MiB` for sidecars; `--cpus=2 --memory=1g` for the downstream OTel Collector; `--cpus=1 --memory=256m` per load generator).
   - **Phase 1 (Warmup)**: All 4 loadgens hit their pods for `WARMUP_SECS` (`4s`), then each pod's `/flush` endpoint is called and the harness sleeps `2.0s` so JIT compilation, connection pools, and ring allocations settle and warmup telemetry drains before baselines are taken.
   - **Phase 2 (Measured Window)**: Baseline Prometheus counts, `.otlp` header drop counters, per-container cgroup `cpu.stat`, and `t_start_ns` are snapshotted. All 4 loadgens run concurrently for `DURATION_SECS` (`15s`) while a background sampler polls per-container cgroup memory every `1s`. At window end, `t_end_ns`, end cgroup `cpu.stat`, and `memory.peak` are snapshotted, then `/flush` + `2.5s` drain completes before final Prometheus & `.otlp` drop counts are read.
2. **CPU% & Normalized `CPU ms / 1k req`**:
   - Read directly from Linux cgroup v2 `/sys/fs/cgroup/cpu.stat` (`usage_usec` = user + kernel CPU microseconds across all threads in that container) right before and right after the measured window for each app container (`pod-{java,python,nodejs,go}`) and each collector container (`nodecol` or `sidecar-{java,python,nodejs,go}`). Load generators and the downstream OTel Collector are **excluded**.
   - Per-container CPU%: $\text{CPU\%} = \frac{\Delta \text{usage\_usec}}{\text{wall\_secs} \times 10^6} \times 100$ (where `100%` = 1 full vCPU core; `wall_secs` is `t_end_ns - t_start_ns`, applied identically to all topologies).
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
| **sustained** *(target 10.8k RPS)* | `pure` | 9,450.6 | 424.9% | 0.0% | 424.9% | 449.60 | 0.0 (0.0) | 246.1 (221.6) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(target 10.8k RPS)* | `sidecar-4x` | 9,630.9 | 349.0% | 90.6% | 439.6% | 456.44 | 30.2 (26.4) | 181.8 (151.1) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(target 10.8k RPS)* | `node-daemon` (OTLP+gzip) | 9,109.7 | 357.5% | 124.2% | 481.7% | 528.78 | 24.7 (21.9) | 176.4 (146.8) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **sustained** *(target 10.8k RPS)* | **`node-daemon-otap` (Direct Arrow)** | **10,771.5** | **264.7%** | **46.6%** | **311.3%** | **289.04** | **20.1 (17.1)** | **176.4 (142.3)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `pure` | 23,103.2 | 472.6% | 0.0% | 472.6% | 204.58 | 0.0 (0.0) | 276.4 (257.6) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `sidecar-4x` | 26,830.3 | 441.5% | 135.4% | 576.9% | 215.03 | 86.5 (82.6) | 270.1 (222.0) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `node-daemon` (OTLP+gzip) | 21,877.9 | 455.9% | 286.1% | 742.1% | 339.18 | 140.2 (138.6) | 331.6 (280.6) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | **`node-daemon-otap` (Direct Arrow)** | **26,822.8** | **437.2%** | **126.0%** | **563.2%** | **209.99** | **27.5 (24.4)** | **195.8 (150.3)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `pure` | 23,082.6 | 432.6% | 0.0% | 432.6% | 187.43 | 0.0 (0.0) | 269.2 (244.6) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `sidecar-4x` | 26,722.8 | 353.1% | 124.7% | 477.7% | 178.77 | 92.2 (87.3) | 271.4 (226.2) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | `node-daemon` (OTLP+gzip) | 21,873.7 | 372.6% | 280.3% | 652.9% | 298.49 | 138.7 (135.2) | 324.0 (275.0) | `0.00%` / `0.00%` / `0.00%` | **OK (0 drops)** |
| **fairness** *(Py 200 + 3-pod flood)* | **`node-daemon-otap` (Direct Arrow)** | **26,191.5** | **350.0%** | **119.1%** | **469.1%** | **179.09** | **28.9 (24.7)** | **191.8 (151.9)** | **`0.00%` / `0.00%` / `0.00%`** | **OK (0 drops)** |

### Per-Pod CPU% Breakdown (Stacked Components of Total Node CPU)

| Scenario | Topology | Go CPU% | Java CPU% | Node.js CPU% | Python CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **sustained** | `pure` | 108.2% | 141.7% | 79.7% | 95.3% | 0.0% | 424.9% | 449.60 |
| **sustained** | `sidecar-4x` | 95.8% | 139.4% | 63.1% | 50.7% | 90.6% | 439.6% | 456.44 |
| **sustained** | `node-daemon` | 94.1% | 137.7% | 68.4% | 57.2% | 124.2% | 481.7% | 528.78 |
| **sustained** | **`node-daemon-otap`** | **93.2%** | **100.6%** | **39.0%** | **31.9%** | **46.6%** | **311.3%** | **289.04** |
| **flood** | `pure` | 119.8% | 144.2% | 107.8% | 100.9% | 0.0% | 472.6% | 204.58 |
| **flood** | `sidecar-4x` | 102.7% | 143.4% | 84.5% | 110.9% | 135.4% | 576.9% | 215.03 |
| **flood** | `node-daemon` | 123.7% | 139.2% | 85.1% | 107.9% | 286.1% | 742.1% | 339.18 |
| **flood** | **`node-daemon-otap`** | **99.3%** | **141.2%** | **84.4%** | **112.3%** | **126.0%** | **563.2%** | **209.99** |
| **fairness** | `pure` | 126.3% | 143.1% | 106.6% | 56.6% | 0.0% | 432.6% | 187.43 |
| **fairness** | `sidecar-4x` | 106.2% | 142.4% | 80.8% | 23.6% | 124.7% | 477.7% | 178.77 |
| **fairness** | `node-daemon` | 124.0% | 143.3% | 81.8% | 23.6% | 280.3% | 652.9% | 298.49 |
| **fairness** | **`node-daemon-otap`** | **97.8%** | **141.4%** | **86.8%** | **24.1%** | **119.1%** | **469.1%** | **179.09** |

### Per-Pod Memory Breakdown (Stacked Components of Total Working-Set RAM, MiB)

| Scenario | Topology | Go MiB | Java MiB | Node.js MiB | Python MiB | Collector MiB | Total Working Set | Total Anon RSS |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **sustained** | `pure` | 39.6 | 88.3 | 58.2 | 60.0 | 0.0 | 246.1 | 221.6 |
| **sustained** | `sidecar-4x` | 16.8 | 67.0 | 31.5 | 36.4 | 30.2 | 181.8 | 151.1 |
| **sustained** | `node-daemon` | 16.1 | 67.5 | 31.2 | 37.0 | 24.7 | 176.4 | 146.8 |
| **sustained** | **`node-daemon-otap`** | **15.7** | **71.8** | **32.1** | **36.6** | **20.1** | **176.4** | **142.3** |
| **flood** | `pure` | 38.8 | 111.0 | 66.2 | 60.3 | 0.0 | 276.4 | 257.6 |
| **flood** | `sidecar-4x` | 21.4 | 77.8 | 44.3 | 40.2 | 86.5 | 270.1 | 222.0 |
| **flood** | `node-daemon` | 25.4 | 79.6 | 46.4 | 39.9 | 140.2 | 331.6 | 280.6 |
| **flood** | **`node-daemon-otap`** | **18.6** | **80.2** | **29.0** | **40.6** | **27.5** | **195.8** | **150.3** |
| **fairness** | `pure` | 40.1 | 107.9 | 67.6 | 53.5 | 0.0 | 269.2 | 244.6 |
| **fairness** | `sidecar-4x` | 21.1 | 78.1 | 44.0 | 36.0 | 92.2 | 271.4 | 226.2 |
| **fairness** | `node-daemon` | 23.7 | 78.8 | 46.6 | 36.2 | 138.7 | 324.0 | 275.0 |
| **fairness** | **`node-daemon-otap`** | **18.3** | **78.0** | **30.5** | **36.0** | **28.9** | **191.8** | **151.9** |

### Per-Language Flood & Fairness Latency/RPS (`0.00%` Loss Across All Topologies)

| Topology (`flood` — all 4 pods saturating) | Aggregate RPS | CPU ms / 1k req | Collector RAM MiB | Total RAM (Anon) MiB | Go p99 / RPS | Java p99 / RPS | Node.js p99 / RPS | Python p99 / RPS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`pure`** *(In-process OTel SDKs)* | 23,103.2 | 204.58 | 0.0 | 276.4 (257.6) | `36.92 ms` / `12.7k` | `77.76 ms` / `5.0k` | `17.56 ms` / `5.1k` | `141.20 ms` / `399` |
| **`sidecar-4x`** *(4× OTLP+gzip, lossless)* | 26,830.3 | 215.03 | 86.5 | 270.1 (222.0) | `39.92 ms` / `12.9k` | `69.22 ms` / `6.0k` | `12.50 ms` / `6.9k` | `25.33 ms` / `923` |
| **`node-daemon`** *(1× OTLP+gzip, lossless)* | 21,877.9 | 339.18 | 140.2 | 331.6 (280.6) | `41.63 ms` / `7.8k` | `59.23 ms` / `6.1k` | `9.42 ms` / `7.0k` | `26.69 ms` / `903` |
| **`node-daemon-otap`** *(1× Direct Arrow OTAP)* | **26,822.8** | **209.99** | **27.5** | **195.8 (150.3)** | `40.87 ms` / **`13.4k`** | `68.31 ms` / **`5.9k`** | `22.39 ms` / **`6.6k`** | **`25.37 ms` / `934`** |

### Key Takeaways

1. **`node-daemon-otap` (Direct `mmap → Arrow`) delivers the highest sustained throughput, lowest memory, and best isolation at `0.00%` data loss**:
   - **Direct `mmap → Arrow` OTAP encoding**: Encoding dictionary-interned spans, metrics, and logs straight into Apache Arrow batches without intermediate protobuf serialization cuts collector CPU by **`2.3×–2.7×`** vs. `OTLP+gzip` (`124.2% → 46.6%` sustained; `286.1% → 126.0%` flood) and cuts collector RAM by **`5.1×`** under flood (`140.2 → 27.5 MiB`).
   - **Steady State (`target 10.8k req/s`)**: `node-daemon-otap` is the only topology to hold the full target rate (`10,771.5` vs. `9,450.6 RPS` for `pure`, **`+14.0%`**), using **`-26.7%` less Total Node CPU** (`311.3%` vs. `424.9%`, **`-35.7%` CPU ms/1k req**), cutting **Python pod CPU by `-66.6%`** (`95.3% → 31.9%`), **Node.js pod CPU by `-51.0%`** (`79.7% → 39.0%`), **Java pod CPU by `-29.0%`** (`141.7% → 100.6%`), **Total RAM by `-28.3%`** (`176.4` vs. `246.1 MiB`), **Anon RSS by `-35.8%`** (`142.3` vs. `221.6 MiB`), and **collector RAM by `-33.3%`** vs. 4 sidecars (`20.1` vs. `30.2 MiB`).
   - **4-Pod Saturation Flood (`26.8k req/s`, `0%` loss)**: **`+16.1%` higher aggregate throughput** than `pure` (`26,822.8` vs. `23,103.2 req/s`), **`-41.7%` lower private Anon RSS** (`150.3` vs. `257.6 MiB`), **`-29.1%` lower Total RAM** (`195.8` vs. `276.4 MiB`), and **`27.5 MiB`** shared collector RAM (`-68.2%` vs. 4 sidecars, `-80.4%` vs. `OTLP+gzip`), with Python flood throughput more than doubling (**`+134.1%`**, `399 → 934 req/s`) and Python p99 falling **`-82.0%`** (`141.2 → 25.4 ms`).
   - **Noisy-Neighbor Fairness (`26.2k req/s`, `0%` loss)**: **`+13.5%` higher aggregate throughput** than `pure`, **`-4.4%` lower Total Node CPU per 1k requests** (`179.09` vs. `187.43 ms/1k req`), cutting the quiet Python neighbor's CPU by **`-57.5%`** (`56.6% → 24.1%`) and p99 latency by **`-96.6%`** (`105.94 → 3.59 ms`), while cutting Total Anon RSS by **`-37.9%`** (`151.9` vs. `244.6 MiB`).
2. **Why `OTLP+gzip` (`node-daemon` / `sidecar-4x`) costs more collector CPU than Direct Arrow (`node-daemon-otap`)**:
   - Under simultaneous 4-pod saturation, `OTLP+gzip` spends `135%–286%` collector CPU marshaling protobuf structs and running gzip compression (`86–140 MiB` collector RAM). Switching downstream export to **Direct `mmap → Arrow` OTAP (`node-daemon-otap`)** eliminates protobuf allocation, serialization, and re-parsing—slashing collector CPU by **`2.3×` (`286.1% → 126.0%`)** and collector RAM by **`5.1×` (`140.2 → 27.5 MiB`)**.
3. **`SIGBUS` Resilience & SDK Isolation**: Scenario 1 verifies live that each pod sees only its own `0660` file under distinct UIDs (`10011`–`10014`), symlinks are rejected (`O_NOFOLLOW`), and a live `ftruncate(0)` on `nodejs.otlp` quarantines only `nodejs.otlp` while keeping the collector PID alive and delivering 100% of sibling Java, Python, and Go telemetry.
4. **Configurable Overflow Policies & Multi-File Priority Channels**: Operators can choose `drop`, `block_timeout`, or `block` per lane or per `.otlp` file — and isolate critical telemetry (such as audit logs or head-sampled traces) into a dedicated priority file paired with collector-side backpressure and per-lane shedding policies. See [`docs/tuning-and-load-shedding.md`](../../docs/tuning-and-load-shedding.md).

## Kubernetes Equivalent

This Docker Compose setup maps **1:1** to the Kubernetes **Per-Node DaemonSet + CSI Ephemeral Volume (`mmap-collector.otlp.io`)** architecture:
- Helm chart: [`deploy/helm/otlp-mmap-collector/`](../../deploy/helm/otlp-mmap-collector/)
- Kustomize manifests: [`deploy/k8s/`](../../deploy/k8s/)
- Example Restricted-PSS workloads: [`k8s-workloads-example.yaml`](k8s-workloads-example.yaml)
- Full Kubernetes Deployment Guide (Native Sidecar vs. Per-Node DaemonSet): [`docs/kubernetes-deployment.md`](../../docs/kubernetes-deployment.md)
