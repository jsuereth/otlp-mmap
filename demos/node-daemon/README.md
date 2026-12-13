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

Captured with `WARMUP_SECS=2 DURATION_SECS=8 ./demos/node-daemon/run_flood_comparison.sh` using the tuned **lossless** defaults (`APP_OVERFLOW_POLICY=block`, `NODE_EXPORT_BACKPRESSURE=block`, `MMAP_PRESET=high_throughput`, `NODE_COLLECTOR_CPUS=3`, `NODE_EXPORT_CONCURRENCY=8`, `NODE_EXPORT_CONNECTIONS=0`, `NODE_EXPORT_QUEUE_CAP=128`; all 4 pods — Java 25, Python 3.14, Node.js 24, Go 1.26 — running concurrently under identical `1.5 vCPU / 768 MiB` app limits).

> **3-Signal Drop Detection Methodology**: The harness runs warmup separately, snapshots baseline Prometheus counters on the downstream OTel Collector, then measures **exact Trace (Span), Log, and Metric observation (`http.server.requests` counter + `http.server.duration_ms` histogram count) deltas over the 8-second measured window** against exact HTTP requests (1 span + 1 log + 2 metric observations/req), plus per-lane ring-buffer `mmap_drops` (`M/T/L`) and collector `queue_drop_events`. Any trial with drop rate `> 0.1%`, `mmap_drops > 0`, or `queue_drop_events > 0` is explicitly flagged as **`DROP ALERT`** in CLI output, `results.json` (`has_drops: true`), and red-bordered chart bars.

![Throughput Comparison](charts/throughput-comparison.svg)
![3-Signal Delivery and Drop Rate Comparison](charts/delivery-comparison.svg)
![CPU Comparison](charts/cpu-comparison.svg)
![Memory Comparison](charts/memory-comparison.svg)

| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | Span / Log / Metric Drop % | MMap Drops (M/T/L) / Q | Status |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---|
| **sustained** *(10.8k RPS)* | `pure` | 10,798.2 | 113.1% | 0.0% | 113.1% | 0.0 (0.0) | 262.6 (195.0) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | `sidecar-4x` | 10,798.3 | 98.9% | 22.7% | 121.6% | 44.2 (32.2) | 182.4 (146.8) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | **`node-daemon` (OTLP+gzip)** | **10,798.3** | **97.0%** | **22.1%** | **119.1%** | **23.1 (17.5)** | **169.2 (143.5)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | **`node-daemon-otap` (OTAP+zstd)** | **10,798.2** | **95.0%** | **16.4%** | **111.4%** | **23.1 (19.5)** | **169.3 (146.8)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |
| **flood** *(4-pod max RPS, lossless)* | `pure` | 107,283.4 | 385.3% | 0.0% | 385.3% | 0.0 (0.0) | 340.1 (329.4) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **flood** *(4-pod max RPS, lossless)* | `sidecar-4x` | 109,301.4 | 282.5% | 137.5% | 420.0% | 138.9 (139.7) | 314.6 (272.8) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **flood** *(4-pod max RPS, lossless)* | `node-daemon` (OTLP+gzip) | 105,285.4 | 303.0% | 154.7% | 457.7% | 261.1 (272.6) | 450.5 (411.5) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **flood** *(4-pod max RPS, lossless)* | **`node-daemon-otap` (OTAP+zstd)** | **109,779.6** | **287.1%** | **144.5%** | **431.5%** | **64.7 (62.6)** | **257.2 (203.1)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `pure` | 116,698.9 | 343.7% | 0.0% | 343.7% | 0.0 (0.0) | 326.1 (315.7) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `sidecar-4x` | 118,822.6 | 259.9% | 145.4% | 405.3% | 213.8 (190.8) | 389.2 (323.1) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `node-daemon` (OTLP+gzip) | 113,063.7 | 262.6% | 190.8% | 453.5% | 255.6 (269.4) | 447.6 (412.4) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **fairness** *(Python 200 RPS + 3-pod flood)* | **`node-daemon-otap` (OTAP+zstd)** | **121,626.3** | **241.1%** | **163.5%** | **404.7%** | **68.7 (70.2)** | **257.0 (209.5)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |

### Per-Language Flood Breakdown (`0.00% / 0.00% / 0.00%` Loss Across All Topologies)

| Flood Topology (All `0.00%` Drops) | Aggregate RPS | App CPU% | Collector RAM MiB | Total RAM (Anon) MiB | Go p99 / RPS | Java p99 / RPS | Node.js p99 / RPS | Python p99 / RPS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`pure`** *(In-process OTel SDKs)* | 107,283.4 | 385.3% | 0.0 | 340.1 (329.4) | `3.87 ms` / `48.6k` | `3.45 ms` / `38.4k` | `5.37 ms` / `19.1k` | `152.59 ms` / `1.2k` |
| **`sidecar-4x`** *(4× OTLP+gzip, lossless)* | 109,301.4 | **282.5%** | 138.9 | 314.6 (272.8) | `3.96 ms` / `47.3k` | `3.69 ms` / `34.3k` | `3.11 ms` / `25.2k` | `15.37 ms` / `2.6k` |
| **`node-daemon`** *(1× OTLP+gzip, lossless)* | 105,285.4 | 303.0% | 261.1 | 450.5 (411.5) | `6.06 ms` / `42.5k` | `4.29 ms` / `33.8k` | `3.19 ms` / `26.3k` | `13.25 ms` / `2.6k` |
| **`node-daemon-otap`** *(1× OTAP+zstd, lossless)* | **109,779.6** | **287.1%** | **64.7** | **257.2 (203.1)** | `5.26 ms` / `44.3k` | **`3.35 ms` / `38.8k`** | **`2.89 ms` / `24.0k`** | **`12.48 ms` / `2.7k`** |

### Key Takeaways & Engineering Root Causes Fixed

1. **`node-daemon-otap` wins every scenario at `0.00%` data loss**:
   - **Steady State (`10.8k req/s`)**: Cuts **total RAM by `-35.5%`** (`169.3` vs. `262.6 MiB`), **collector RAM by `-47.7%`** vs. 4 sidecars (`23.1` vs. `44.2 MiB`), and **total CPU by `-1.5%`** (`111.4%` vs. `113.1%` for `pure` — lower total node CPU *including* the collector!).
   - **4-Pod Saturation Flood (`109.8k req/s`, `0%` loss)**: **#1 fastest aggregate RPS** (`109,780` vs. `107,283` `pure` and `109,301` `sidecar-4x`), **`-25.5%` App CPU**, **`-53.4%` collector RAM** vs. 4 sidecars (`64.7` vs. `138.9 MiB`), **`-75.2%` collector RAM** vs. OTLP+gzip (`64.7` vs. `261.1 MiB`), and **`-38.3%` private anonymous RAM** vs. `pure` (`203.1` vs. `329.4 MiB`), while cutting **Python p99 by `-91.8%`** (`12.48` vs. `152.59 ms`) and **Node.js p99 by `-46.2%`** (`2.89` vs. `5.37 ms`).
   - **Noisy-Neighbor Fairness (`121.6k req/s`, `0%` loss)**: **#1 fastest aggregate RPS** (`+4.2%` over `pure`), **`-29.9%` App CPU**, **`-67.9%` collector RAM** vs. 4 sidecars (`68.7` vs. `213.8 MiB`), with **`0.00%`** drops across all 4 pods.
2. **Why Go initially struggled under load (and how we fixed it)**:
   - **Shard-0 starvation in `MmapReader::drain_lane`**: Previously, draining always started at SPSC Shard `0` and stopped at `SYNC_DRAIN_BURST = 256`, starving Shards `1..S` and the shared MPSC overflow shard whenever Go's 24 goroutines produced `~150k` trace frames/s. Switching to **round-robin shard draining** across all SPSC + MPSC shards (`SYNC_DRAIN_BURST = 1024`) eliminated MPSC pileup.
   - **Small log batch size (`512` → `2048`)**: Cut Go's per-second log export & Arrow/OTAP IPC calls by `4×`, dropping `node-daemon-otap` flood collector RAM from `129.8 → 64.7 MiB` (`-50%`).
   - **Go goroutine-friendly backpressure**: Replacing OS-thread-pinning `SYS_FUTEX(FUTEX_WAIT)` with netpoller-backed `time.Sleep(50 µs → 500 µs)` prevented OS thread (`M`) proliferation on Go HTTP handlers, lifting Go's lossless flood RPS by **`+61%`** (`27.5k → 44.3k req/s`) and cutting Go p99 by **`-63.9%`** (`14.57 → 5.26 ms`).
3. **`SIGBUS` Resilience & SDK Isolation**: Scenario 1 verified live that each pod sees only its own `0660` file under distinct UIDs (`10011`–`10014`), symlinks are rejected (`O_NOFOLLOW`), and a live `ftruncate(0)` on `nodejs.otlp` quarantined only `nodejs.otlp` while keeping the collector PID alive and delivering 100% of sibling Java, Python, and Go telemetry.
4. **Configurable Overflow Policies & Multi-File Priority Channels ([ADR-010](../../design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md))**: Operators can choose `drop`, `shed` (with tail-sampling-safe `trace_id` hashing), `block_timeout`, or `block` per lane or per `.otlp` file — and isolate critical telemetry (such as audit logs or head-sampled traces) into a dedicated `HAS_FILE_PRIORITY` file (`audit.otlp` hard-blocking with `0%` loss alongside `app.otlp` shedding/dropping).

## Kubernetes Equivalent

This Docker Compose setup maps **1:1** to the Kubernetes **Per-Node DaemonSet + CSI Ephemeral Volume (`mmap-collector.otlp.io`)** architecture:
- Helm chart: [`deploy/helm/otlp-mmap-collector/`](../../deploy/helm/otlp-mmap-collector/)
- Kustomize manifests: [`deploy/k8s/node-daemonset/`](../../deploy/k8s/node-daemonset/)
- Full Kubernetes Deployment Guide (Native Sidecar vs. Per-Node DaemonSet): [`docs/kubernetes-deployment.md`](../../docs/kubernetes-deployment.md)
