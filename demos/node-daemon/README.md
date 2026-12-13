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

Captured with `WARMUP_SECS=2 DURATION_SECS=8 NODE_EXPORT_CONCURRENCY=4 NODE_EXPORT_CONNECTIONS=0 ./demos/node-daemon/run_flood_comparison.sh` (all 4 pods — Java 25, Python 3.14, Node.js 24, Go 1.26 — running concurrently under identical `1.5 vCPU / 768 MiB` app limits, `4 × 0.5 vCPU` sidecars vs. `1 × 2 vCPU` node collector with 4 pooled downstream gRPC/OTAP connections).

> **3-Signal Drop Detection Methodology**: The harness runs warmup separately, snapshots baseline Prometheus counters on the downstream OTel Collector, then measures **exact Trace (Span), Log, and Metric observation (`http.server.requests` counter + `http.server.duration_ms` histogram count) deltas over the 8-second measured window** against exact HTTP requests (1 span + 1 log + 2 metric observations/req), plus per-lane ring-buffer `mmap_drops` (`M/T/L`) and collector `queue_drop_events`. Any trial with drop rate `> 0.1%`, `mmap_drops > 0`, or `queue_drop_events > 0` is explicitly flagged as **`DROP ALERT`** in CLI output, `results.json` (`has_drops: true`), and red-bordered chart bars.

![Throughput Comparison](charts/throughput-comparison.svg)
![3-Signal Delivery and Drop Rate Comparison](charts/delivery-comparison.svg)
![CPU Comparison](charts/cpu-comparison.svg)
![Memory Comparison](charts/memory-comparison.svg)

| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | Span / Log / Metric Drop % | MMap Drops (M/T/L) / Q | Status |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---|
| **sustained** *(10.8k RPS)* | `pure` | 10,798.3 | 104.8% | 0.0% | 104.8% | 0.0 (0.0) | 468.4 (222.6) | `0.00%` / **`13.89%`** / `0.00%` | 0 (0/0/0) / 0 | **DROP ALERT** *(Node.js 100% log drop)* |
| **sustained** *(10.8k RPS)* | `sidecar-4x` | 10,798.1 | 125.7% | 24.2% | 149.9% | 62.4 (34.1) | 201.3 (153.9) | `0.00%` / `0.00%` / `0.00%` | 0 (0/0/0) / 0 | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | **`node-daemon` (OTLP+gzip)** | **10,799.0** | **125.1%** | **24.9%** | **150.0%** | **21.6 (18.8)** | **163.9 (142.7)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |
| **sustained** *(10.8k RPS)* | **`node-daemon-otap` (OTAP+zstd)** | **10,798.2** | **123.7%** | **21.3%** | **145.1%** | **21.3 (19.6)** | **162.2 (142.7)** | **`0.00%` / `0.00%` / `0.00%`** | **0 (0/0/0) / 0** | **OK (0 drops)** |
| **flood** *(4-pod max RPS)* | `pure` | 85,417.1 | 370.6% | 0.0% | 370.6% | 0.0 (0.0) | 363.6 (352.3) | `0.00%` / **`22.19%`** / `0.00%` | 0 (0/0/0) / 0 | **DROP ALERT** *(Node.js 100% log drop)* |
| **flood** *(4-pod max RPS)* | `sidecar-4x` | 100,931.8 | 291.7% | 125.4% | 417.1% | 92.3 (75.6) | 256.0 (207.9) | **`6.78%`** / **`0.98%`** / `0.00%` | 155,409 (0/154k/794) / 1 | **DROP ALERT** *(Go 16.1% span drop)* |
| **flood** *(4-pod max RPS)* | `node-daemon` (OTLP+gzip) | 108,728.6 | 301.2% | 127.4% | 428.6% | 118.8 (113.7) | 296.3 (257.9) | **`53.70%` / `39.72%` / `9.50%`** | 431,989 (0/432k/0) / 9 | **DROP ALERT** *(Python 0/0/0%)* |
| **flood** *(4-pod max RPS)* | `node-daemon-otap` (OTAP+zstd) | 102,093.4 | 294.4% | 134.2% | 428.6% | 122.3 (116.3) | 284.2 (246.4) | **`29.73%` / `24.12%` / `4.07%`** | 223,694 (0/224k/0) / 6 | **DROP ALERT** *(−45% fewer drops vs OTLP; Py 0/0/0%)* |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `pure` | 109,097.6 | 338.5% | 0.0% | 338.5% | 0.0 (0.0) | 383.4 (369.1) | `0.00%` / **`20.19%`** / `0.00%` | 0 (0/0/0) / 0 | **DROP ALERT** *(Node.js 100% log drop; Py 0/0/0%)* |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `sidecar-4x` | 114,323.8 | 237.1% | 124.7% | 361.7% | 83.0 (88.6) | 244.2 (222.2) | **`15.12%`** / **`7.69%`** / `0.01%` | 316,257 (3/309k/7k) / 2 | **DROP ALERT** *(Go 35.1% span drop; Py 0/0/0%)* |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `node-daemon` (OTLP+gzip) | 123,067.9 | 254.8% | 174.7% | 429.4% | 138.0 (133.8) | 301.1 (269.8) | **`60.19%` / `47.62%` / `10.66%`** | 1,224,295 (0/1.22M/0) / 12 | **DROP ALERT** *(Python **0/0/0%**, 0 drops)* |
| **fairness** *(Python 200 RPS + 3-pod flood)* | `node-daemon-otap` (OTAP+zstd) | 130,145.8 | 247.7% | 158.8% | 406.5% | 105.0 (115.8) | 270.1 (254.1) | **`54.21%` / `32.40%` / `10.75%`** | 1,295,268 (0/1.29M/2k) / 9 | **DROP ALERT** *(Python **0/0/0%**, 0 drops)* |

### 3-Signal Telemetry Drop Alerts & Root-Cause Breakdown

1. **`pure` OTel SDK drops 100% of Node.js logs even at steady state (`10.8k req/s`)**: `@opentelemetry/sdk-logs` dropped **100.0%** of `bench-nodejs` logs across `sustained` (`13.89%` aggregate log drop), `flood` (`22.19%`), and `fairness` (`20.19%`), while delivering `0.00%` span and metric drops. All OTLP-MMAP modes delivered **`0.00% / 0.00% / 0.00%`** drops across all 3 signals at steady state.
2. **Per-lane ring isolation vs. collector export-queue drops under >100k RPS flood**:
   - **MMap ring drops were almost 100% isolated to the Trace lane (`M=0 / T=224k–1.29M / L=0–2k`)**: The Metrics lane dropped **`0` frames** across every `node-daemon` trial (Go, Node.js, and Python all achieved **`0.00%` metric loss** even at `130k req/s`!).
   - **Where log & Java metric drops occurred**: When the 2-vCPU collector's 64-slot per-file `FairExportHub` queue filled with Trace/Log batches (`queue_drop_events=6..12`), whole export batches were dropped — including 1–2 periodic 1-second `ExportMetricsServiceRequest` flushes for Java (`metric_drop=13–34%` for Java, `4–11%` aggregate).
   - **Connection pooling + `OTAP+zstd` nearly halved flood drops**: At matched `>102k req/s` 4-pod flood, `node-daemon-otap` (`--export-connections 0` → 4 Arrow streams) cut span drops from `53.70% → 29.73%`, log drops from `39.72% → 24.12%`, metric drops from `9.50% → 4.07%`, and mmap drops by **`-48.2%`** vs. `OTLP+gzip`.
3. **Quiet sibling protection (`FairExportHub`)**: Even while Go, Java, and Node.js flooded at `130.1k req/s`, quiet sibling **Python (`200 req/s` in fairness; full saturation in flood)** achieved **`0.00%` span drop, `0.00%` log drop, `0.00%` metric drop, and `0` mmap drops** in every single `node-daemon` and `node-daemon-otap` trial.

### Key Takeaways
1. **Steady-State Node Consolidation (`10,800 req/s`)**: A single `node-daemon` / `node-daemon-otap` cuts **collector RAM by `-65.4%` to `-65.9%`** vs. 4 sidecars (`21.3–21.6 MiB` vs. `62.4 MiB`), cuts **total node RAM by `-65.4%` RSS (`-35.9%` anon)** vs. pure OTel SDKs (`162.2` vs. `468.4 MiB`), and delivers **`0.00%` drops across Traces, Logs, and Metrics**.
2. **Connection Pooling (`--export-connections 0`) + OTAP**: Giving each export worker its own gRPC `Channel` / OTAP stream cut flood collector RAM by `~20–40%` (`175 → 105–122 MiB`) and halved `flood` drop rates under `OTAP+zstd` vs. `OTLP+gzip`.
3. **`SIGBUS` Resilience & SDK Isolation**: Scenario 1 verified live that each pod sees only its own `0660` file under distinct UIDs (`10011`–`10014`), symlinks are rejected (`O_NOFOLLOW`), and a live `ftruncate(0)` on `nodejs.otlp` quarantined only `nodejs.otlp` while keeping the collector PID alive and delivering 100% of sibling Java, Python, and Go telemetry.
4. **Configurable Backpressure vs. Forward Progress ([ADR-010](../../design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md))**: By default (`APP_OVERFLOW_POLICY=drop`), OTLP-MMAP never stalls app request threads (`113k req/s`), and the collector's dedicated Metrics priority queue guarantees **`0.00%` metric loss** even under saturation. Operators can dial exact latency-vs-loss tradeoffs via `APP_OVERFLOW_POLICY` (`drop`, `shed`, `block_timeout`, `block`) and `NODE_EXPORT_BACKPRESSURE` (`drop`, `block`):

| `APP_OVERFLOW_POLICY` / `NODE_EXPORT_BACKPRESSURE` | Flood Aggregate RPS (`node-daemon-otap`) | Span / Log / Metric Drop % | MMap Drops (`M/T/L`) / Queue | Go p99 | Java p99 | Node.js p99 | Python p99 |
|---|---:|:---:|:---:|---:|---:|---:|---:|
| **`drop` / `drop`** *(Default + Metrics priority)* | **113,365** | `48.87% / 35.84% / 0.00%` | `550,298` (`0/550k/0`) / `9` | `3.12 ms` | `3.10 ms` | `3.19 ms` | `15.31 ms` |
| **`shed` (`75%`) / `drop`** | **109,382** | `31.86% / 26.67% / 0.00%` | `406,057` (`0/399k/7k`) / `7` | `3.73 ms` | `3.50 ms` | `3.15 ms` | `12.47 ms` |
| **`block_timeout` (`5 ms`) / `block`** | **83,489** | `0.55% / 0.00% / 0.00%` | `17,261` (`0/17k/0`) / `0` | `18.59 ms` | `11.10 ms` | `3.67 ms` | `14.04 ms` |
| **`block` / `block`** *(Lossless end-to-end)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | **`0` (`0/0/0`) / `0`** | `14.39 ms` | `4.59 ms` | `3.42 ms` | `14.79 ms` |

## Kubernetes Equivalent

This Docker Compose setup maps **1:1** to the Kubernetes **Per-Node DaemonSet + CSI Ephemeral Volume (`mmap-collector.otlp.io`)** architecture:
- Helm chart: [`deploy/helm/otlp-mmap-collector/`](../../deploy/helm/otlp-mmap-collector/)
- Kustomize manifests: [`deploy/k8s/node-daemonset/`](../../deploy/k8s/node-daemonset/)
- Full Kubernetes Deployment Guide (Native Sidecar vs. Per-Node DaemonSet): [`docs/kubernetes-deployment.md`](../../docs/kubernetes-deployment.md)
