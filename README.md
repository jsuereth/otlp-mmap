# OTLP-MMAP

An open-source OpenTelemetry shared-memory transport, Rust collector daemon (`otlp-mmap-collector`), Kubernetes CSI ephemeral shared-memory driver (`otlp-mmap-csi-driver`), and multi-language SDK shim suite for **Rust, Java, Go, Python, and Node.js**.

Instead of aggregating metrics, serializing protobuf, and managing gRPC connections inside your application process, OTLP-MMAP SDK shims write traces, metrics, and logs into a fixed-size OS-backed memory-mapped file (`mmap`). A co-located `otlp-mmap-collector` (running as a per-node Kubernetes DaemonSet or Pod sidecar) drains shared memory and exports downstream over **OTAP (OpenTelemetry with Apache Arrow)** or **OTLP/gRPC**.

## Table of Contents

- [What & Why](#what--why)
  - [Project Goals](#project-goals)
  - [Design Principles](#design-principles)
  - [When to Use OTLP-MMAP](#when-to-use-otlp-mmap)
- [Getting Started with Released Artifacts](#getting-started-with-released-artifacts)
  - [1. Deploy the Collector](#1-deploy-the-collector)
  - [2. Install a Language SDK Shim](#2-install-a-language-sdk-shim)
  - [3. Try the Local Demos & Verification Suites](#3-try-the-local-demos--verification-suites)
- [Performance Benchmarks & Tuning Guide](#performance-benchmarks--tuning-guide)
  - [Multi-Pod Node DaemonSet vs. Sidecars vs. OTel SDKs](#multi-pod-node-daemonset-vs-sidecars-vs-otel-sdks)
  - [Single-Service OTel SDK vs. OTLP-MMAP](#single-service-otel-sdk-vs-otlp-mmap)
  - [Tuning SDK Shims & Collector for Performance and Load-Shedding](#tuning-sdk-shims--collector-for-performance-and-load-shedding)
  - [Microbenchmarks & Resilience Verification](#microbenchmarks--resilience-verification)
- [Architecture](#architecture)
  - [Specifications, Design Docs & ADRs](#specifications-design-docs--adrs)
  - [Repository Map](#repository-map)
- [Contributors, Security & License](#contributors-security--license)

---

## What & Why

Standard OpenTelemetry SDKs run batch processors, metric aggregation tables, protobuf encoders, compression, retry queues, and HTTP/2 networking inside every application process. That adds GC/heap pressure, tail-latency jitter, and duplicate memory across every container on a host—and if the process crashes (`SIGKILL` / OOM-kill), buffered telemetry in its heap disappears.

OTLP-MMAP moves export work out of the application into a local Rust collector over shared RAM pages (`tmpfs` / `emptyDir: { medium: Memory }`).

### Project Goals

- **Fast, predictable application hot path**: Lock-free per-thread SPSC ring shards and OS futex wakeups keep telemetry writes off TCP, HTTP, and protobuf paths, cutting application CPU, private heap RSS, and p99 request latency.
- **Process-crash survivability**: Committed traces and logs live in kernel-backed shared memory. If an application exits abruptly (`SIGSEGV`, `SIGKILL`, or OOM-kill), `otlp-mmap-collector` drains and exports the final records out of band.
- **Collector-outage buffering**: Separate fixed-size lanes for metrics, traces, and logs absorb traffic during collector restarts or downstream stalls without growing the application's heap.
- **Tunable latency vs. lossless delivery**: Applications choose their exact point on the zero-stall (`drop`), adaptive priority load-shedding (`shed`), bounded-wait (`block_timeout`), or lossless (`block`) continuum—globally, per signal lane, or via isolated priority files.
- **Production-safe multi-pod sharing on Kubernetes**: Run either one native sidecar per Pod or a single per-node `otlp-mmap-collector` DaemonSet paired with our CSI Ephemeral `tmpfs` driver so workload Pods remain unprivileged and Restricted Pod Security Standards (PSS) compliant.

### Design Principles

- **Limited Persistence**: Survive application crashes on a machine without requiring durable disk persistence.
- **Failure-Domain Isolation**: High-volume data bursts cannot starve crash-critical signals ([ADR-001](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)) and noisy pods cannot starve quiet neighbors ([ADR-009](design/decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md)).
- **Lock-Free Concurrent Access**: Scale across different runtime threading models (virtual threads, goroutines, event loops, OS threads) with a single reader per file and lock-free producer rings ([ADR-002](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)).
- **Safe, Bounded Protocols**: Enforce fixed-size bounded buffers, atomic snapshot copies (no TOCTOU), `O_NOFOLLOW` symlink rejection, and in-process `SIGBUS` quarantine against corrupt or hostile writers ([ADR-001](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md), [ADR-007](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md), [ADR-009](design/decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md)).
- **The SDK Makes the Decisions**: The SDK creates the `.otlp` file and chooses its sizing preset, overflow policy, and priority; the collector discovers files dynamically and adapts automatically ([ADR-007](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md), [ADR-010](design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)).
- **Shared Schema (Not Self-Describing)**: Producer and consumer agree on a compact binary wire and dictionary contract ahead of time ([ADR-003](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md), [ADR-005](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)).
- **Measure-Driven Performance**: Optimize based on real benchmark data—including direct `mmap → Arrow` OTAP encoding with zero intermediate protobuf serialization ([ADR-004](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)).

### When to Use OTLP-MMAP

Use OTLP-MMAP when your services run on Linux (Kubernetes, Docker, or VMs) and can share a memory-backed mount (`tmpfs` or `emptyDir: { medium: Memory }`) with a local `otlp-mmap-collector`. Stick with a standard in-process OTLP/gRPC or OTLP/HTTP exporter where a local collector cannot be co-located (such as serverless functions without sidecar support, browsers, or mobile clients).

---

## Getting Started with Released Artifacts

All official releases are published via GitHub Releases, GitHub Container Registry (GHCR), GitHub Pages (static Maven and PEP 503 Python indexes), and git tags—no external registry accounts or tokens required. See [Releases](https://github.com/jsuereth/otlp-mmap/releases/tag/v0.2.0) for checksums (`SHA256SUMS.txt`) and the [User Guide](docs/README.md) for full walkthroughs.

Adopting OTLP-MMAP takes two steps: **(1) deploy `otlp-mmap-collector`** (plus the CSI driver if using the Kubernetes DaemonSet mode) and **(2) swap your service's OpenTelemetry SDK initialization** to the OTLP-MMAP shim for your language. Your existing `Tracer`, `Meter`, and `Logger` instrumentation stays unchanged.

### 1. Deploy the Collector

#### Option A: Kubernetes Per-Node DaemonSet + Shared-Memory CSI (Recommended for Dense Clusters)

Installs **only** the production shared-memory CSI Ephemeral driver (`mmap-collector.otlp.io`), the unprivileged `otlp-mmap-collector` DaemonSet, `ServiceAccount`, and least-privilege `NetworkPolicy` (no demo workloads):

**With Helm** ([`deploy/helm/otlp-mmap-collector/`](deploy/helm/otlp-mmap-collector/)):

```bash
helm install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --create-namespace \
  --set collector.endpoint=http://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.exportProtocol=otap
```

**With Kustomize** ([`deploy/k8s/`](deploy/k8s/)):

```bash
kubectl apply -k deploy/k8s/
```

Then mount an ephemeral shared-memory volume in any Restricted-PSS application Pod (zero sidecar container, zero `hostPath`, zero root privileges):

```yaml
spec:
  securityContext:
    runAsNonRoot: true
    runAsUser: 10011
    runAsGroup: 10001 # matches csiDriver.collectorGid
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: app
      env:
        - name: OTLP_MMAP_FILE
          value: /otlp/export/app.otlp
      volumeMounts:
        - name: otlp-shm
          mountPath: /otlp/export
  volumes:
    - name: otlp-shm
      csi:
        driver: mmap-collector.otlp.io
        volumeAttributes:
          sizeLimit: "64Mi"
          uid: "10011"
```

#### Option B: Kubernetes Native Sidecar (1 Collector per Pod, Zero Cluster-Scoped Resources)

Run `ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0` as a Kubernetes 1.29+ native sidecar (`initContainers` with `restartPolicy: Always`) sharing an `emptyDir: { medium: Memory, sizeLimit: 64Mi }` volume with your app container.

See the [Kubernetes Deployment Guide](docs/kubernetes-deployment.md) for a side-by-side comparison of Mode 1 (Native Sidecar) vs. Mode 2 (Per-Node DaemonSet + CSI) and complete production manifests.

#### Option C: Docker Compose or Linux Host

Pull and run the collector container against a shared `tmpfs` mount (or run the binary directly against `/dev/shm/otlp-export`):

```bash
docker pull ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0

docker run --rm \
  --user 10001:10001 \
  --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
  -v /dev/shm/otlp-export:/otlp/export \
  -e OTLP_MMAP_DIR=/otlp/export \
  -e OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
  -e OTLP_MMAP_EXPORT_PROTOCOL=otap \
  -e OTLP_MMAP_OTAP_IPC_COMPRESSION=none \
  -e OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd \
  ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
```

> **Downstream OTAP receiver**: To export using Apache Arrow streaming (`--export-protocol otap`), enable the `otelarrow` receiver in OpenTelemetry Collector Contrib. Otherwise set `--export-protocol otlp` (with `--otlp-compression gzip`) for any standard OTLP/gRPC backend. See [Deploying the Collector](docs/deploying-the-collector.md) for full Docker Compose, bare-metal, and `otelarrow` configuration.

### 2. Install a Language SDK Shim

| Language | Requirements | Install Released Artifact (`v0.2.0`) | Guide |
| :--- | :--- | :--- | :--- |
| **Rust** | Rust 1.100+ (2024 ed.) | `otlp-mmap-core = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }`<br>`otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }` | [docs/sdks/rust.md](docs/sdks/rust.md) |
| **Go** | Go 1.26+, pure Go (`CGO_ENABLED=0`) | `go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0` | [docs/sdks/go.md](docs/sdks/go.md) |
| **Java** | Java 25+ (`--enable-native-access=ALL-UNNAMED`) | Maven repo `https://jsuereth.github.io/otlp-mmap/maven`<br>`com.github.jsuereth:otlp-mmap-sdk:0.2.0` | [docs/sdks/java.md](docs/sdks/java.md) |
| **Python** | Python 3.13 / 3.14 (Linux `x86_64`, `aarch64`) | `pip install --extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/ otlp-mmap-sdk==0.2.0` | [docs/sdks/python.md](docs/sdks/python.md) |
| **Node.js** | Node.js 24 (Linux `x86_64` tarball; source build for ARM64/macOS) | `npm install https://github.com/jsuereth/otlp-mmap/releases/download/v0.2.0/jsuereth-otlp-mmap-0.2.0.tgz` | [docs/sdks/nodejs.md](docs/sdks/nodejs.md) |

Each SDK guide includes complete drop-in provider initialization code, attribute interning tips, and shutdown hooks. See [Getting Started](docs/getting-started.md) for an end-to-end adoption checklist.

### 3. Try the Local Demos & Verification Suites

All demos live under [`demos/`](demos/) and E2E suites under [`deploy/e2e/`](deploy/e2e/) (separate from the production Kubernetes manifests in `deploy/k8s/` and `deploy/helm/`):

```bash
# 5-language Docker Compose demo (Rust, Java, Go, Python, Node.js -> otlp-mmap-collector -> OTel Collector)
docker compose -f demos/docker-compose.yml up --build

# 4-pod simultaneous flood, isolation & live SIGBUS ftruncate(0) chaos benchmark
./demos/node-daemon/run_flood_comparison.sh

# Single-service 4-language comparison vs. official OpenTelemetry SDKs
./demos/vs-pure-sdk/run_comparison.sh --sweep

# Automated Docker chaos E2E (5-language interop, SIGKILL survival, collector restart, futex wakeup)
./deploy/e2e/test_docker_e2e.sh

# Automated Kubernetes native-sidecar E2E (kind or ephemeral k3s)
./deploy/e2e/test_k8s_e2e.sh
```

See [`demos/README.md`](demos/README.md), [`demos/node-daemon/README.md`](demos/node-daemon/README.md), and [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) for details.

---

## Performance Benchmarks & Tuning Guide

### Multi-Pod Node DaemonSet vs. Sidecars vs. OTel SDKs

Measured with [`demos/node-daemon/run_flood_comparison.sh`](demos/node-daemon/run_flood_comparison.sh) running **4 polyglot HTTP services simultaneously on one host** (Java 25, Python 3.14, Node.js 24, and Go 1.26, each emitting 1 span + 1 log + 2 metric observations per request) at **`0.00%` span / log / metric loss** across all 12 trials (`sustained`, `flood`, and `fairness`):

![Stacked Per-Language Throughput Comparison](demos/node-daemon/charts/throughput-comparison.svg)

![Stacked Per-Pod CPU Comparison](demos/node-daemon/charts/cpu-comparison.svg)

![Stacked Per-Pod Memory Comparison](demos/node-daemon/charts/memory-comparison.svg)

| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | 3-Signal Drop % |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **sustained** *(10.8k RPS)* | `pure` *(In-process OTel SDKs)* | 10,799 | 116.8% | 0.0% | 116.8% | 108.12 | 0.0 (0.0) | 236.5 (222.2) | `0.00%` |
| **sustained** *(10.8k RPS)* | `sidecar-4x` *(4× OTLP+gzip)* | 10,798 | 98.0% | 23.8% | 121.7% | 112.73 | 40.6 (37.4) | 184.9 (157.3) | `0.00%` |
| **sustained** *(10.8k RPS)* | `node-daemon` *(1× OTLP+gzip)* | 10,799 | 96.5% | 21.4% | 118.0% | 109.22 | 23.9 (21.9) | 169.8 (146.2) | `0.00%` |
| **sustained** *(10.8k RPS)* | **`node-daemon-otap` (Direct Arrow)** | **10,798** | **97.0%** | **13.9%** | **110.9%** | **102.70** | **22.4 (20.2)** | **172.6 (144.9)** | **`0.00%`** |
| **flood** *(4-pod max RPS)* | `pure` *(In-process OTel SDKs)* | 106,945 | 380.5% | 0.0% | 380.5% | 35.58 | 0.0 (0.0) | 358.5 (341.2) | `0.00%` |
| **flood** *(4-pod max RPS)* | `sidecar-4x` *(4× OTLP+gzip)* | 102,326 | 286.9% | 135.1% | 422.0% | 41.24 | 154.8 (141.1) | 350.6 (280.1) | `0.00%` |
| **flood** *(4-pod max RPS)* | `node-daemon` *(1× OTLP+gzip)* | 94,462 | 301.4% | 195.8% | 497.2% | 52.63 | 192.8 (210.0) | 385.9 (343.2) | `0.00%` |
| **flood** *(4-pod max RPS)* | **`node-daemon-otap` (Direct Arrow)** | **116,312** | **305.2%** | **75.9%** | **381.1%** | **32.77** | **45.3 (36.3)** | **243.5 (170.8)** | **`0.00%`** |
| **fairness** *(Py 200 + 3-pod flood)* | `pure` *(In-process OTel SDKs)* | 117,004 | 342.3% | 0.0% | 342.3% | 29.25 | 0.0 (0.0) | 349.5 (335.4) | `0.00%` |
| **fairness** *(Py 200 + 3-pod flood)* | **`node-daemon-otap` (Direct Arrow)** | **136,159** | **261.8%** | **88.2%** | **350.0%** | **25.71** | **46.2 (40.4)** | **241.0 (176.9)** | **`0.00%`** |

**Key observations for deployment sizing:**

- **Use OTAP (`--export-protocol otap`) when your downstream collector supports `otelarrow`**: Direct `mmap → Arrow` encoding bypasses protobuf marshaling and cuts collector CPU by **2.6×** (`195.8% → 75.9%`) and collector RAM by **4.3×** (`192.8 → 45.3 MiB`) under 100k+ req/s flood—beating in-process SDKs on total node CPU/req (`-5.0%` sustained, `-7.9%` flood, `-12.1%` fairness), aggregate throughput (`+8.8%` to `+16.4%`), private Anon RSS (`-49.9%`), and p99 latency across all 4 languages simultaneously.
- **Per-node DaemonSet vs. Sidecars**: Consolidating 4 sidecars into 1 node daemon cut collector RAM by **-45% at steady state** (`40.6 → 22.4 MiB`) and **-71% under flood** (`154.8 → 45.3 MiB` in OTAP mode), while keeping quiet pods completely isolated during noisy-neighbor floods (Python p99 dropped **-82.6%** vs. `pure`, `27.50 → 4.79 ms`, with `0.00%` loss).

Full methodology, per-pod breakdowns, and delivery verification charts are in [`demos/node-daemon/README.md`](demos/node-daemon/README.md).

### Single-Service OTel SDK vs. OTLP-MMAP

Measured sequentially per language across 72 trials (7.73M+ requests, 2 vCPU app + 1 vCPU sidecar) using [`demos/vs-pure-sdk/run_comparison.sh --sweep`](demos/vs-pure-sdk/run_comparison.sh) with compression enabled on all stacks (**OTel SDK `OTLP+gzip`** vs. **OTLP-MMAP `OTLP+gzip`** / **OTLP-MMAP `OTAP+zstd`**):

![Single-Service Throughput Comparison](demos/vs-pure-sdk/charts/throughput-comparison.svg)

![Single-Service Network Bandwidth Comparison](demos/vs-pure-sdk/charts/network-comparison.svg)

| Workload | Metric (Delta vs. OTel SDK `OTLP+gzip`, shown as `OTLP / OTAP`) | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **Sustained** *(Java 4k, Go 8k, Py 350, Node 2k RPS)* | **Latency p99** | **`-56.8%`** / **`-60.4%`** | **`-81.9%`** / **`-82.0%`** | **`-99.2%`** / **`-99.2%`** | **`-88.4%`** / **`-87.9%`** | **`-81.6%`** / **`-82.4%`** |
| **Sustained** | **App CPU** | **`-12.0%`** / **`-15.8%`** | **`-4.3%`** / **`-5.9%`** | **`-52.0%`** / **`-51.9%`** | **`-22.2%`** / **`-21.2%`** | **`-22.6%`** / **`-23.7%`** |
| **Sustained** | **Total Private Anon RSS** | **`-15.0%`** / **`-15.2%`** | **`-47.2%`** / **`-40.8%`** | **`-45.7%`** / **`-45.5%`** | **`-38.4%`** / **`-39.3%`** | **`-36.6%`** / **`-35.2%`** |
| **Saturation** *(max RPS)* | **Throughput (req/s)** | **`+28.5%`** / **`+20.7%`** | **`+33.7%`** / **`+31.7%`** | **`+119.1%`** / **`+114.8%`** | **`+45.3%`** / **`+42.5%`** | **`+56.6%`** / **`+52.4%`** |
| **Saturation** | **Latency p99** | **`-1.3%`** / **`-1.5%`** | **`-58.7%`** / **`-57.5%`** | **`-84.5%`** / **`-84.3%`** | **`-52.4%`** / **`-51.0%`** | **`-49.2%`** / **`-48.6%`** |
| **Saturation** | **Wire B/req (`OTAP vs OTLP`)** | **`-11.6%`** | **`-12.3%`** | **`-5.6%`** | **`-11.2%`** | **`-10.2%`** |

See [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) for the compression isolation matrix (`none` vs `gzip` vs `zstd`), raw tables, and concurrency scaling plots.

### Tuning SDK Shims & Collector for Performance and Load-Shedding

Use the measured overload tradeoff curve below ([ADR-010](design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md), 4-pod saturation flood into a 2 vCPU `node-daemon-otap` collector) to pick the right SDK shim and collector profile for your workload:

| SDK Policy / Collector Backpressure | Aggregate RPS | Span / Log / Metric Drop % | Go p99 | Java p99 | Behavior Under Overload |
| :--- | ---: | :---: | ---: | ---: | :--- |
| **`drop`** / `drop` *(default)* | **113,365** | `48.87% / 35.84% / 0.00%` | `3.12 ms` | `3.10 ms` | Zero app stalls ever; tail-drops once ring is 100% full. |
| **`shed` (`75%`)** / `drop` | **109,382** | `31.86% / 26.67% / 0.00%` | `3.73 ms` | `3.50 ms` | Zero app stalls; proactively sheds low-severity logs and consistent `trace_id`-hashed routine traces at 75% fill to preserve `ERROR` spans/logs and metrics. |
| **`block_timeout` (`5 ms`)** / `block` | **83,489** | `0.55% / 0.00% / 0.00%` | `18.59 ms` | `11.10 ms` | Absorbs transient bursts and flush jitter with bounded tail latency; fails open on sustained overload or collector outage. |
| **`block`** / `block` *(Standard 8 MiB)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | `14.39 ms` | `4.59 ms` | Lossless end-to-end; throttles producer writes to match collector drain rate (fails open after `dead_collector_ms`). |
| **`block`** / `block` *(`HighThroughput 32 MiB`, `c=8`)* | **89,818** | **`0.00% / 0.00% / 0.00%`** | **`5.14 ms`** | **`3.84 ms`** | Lossless with larger ring absorption and higher export concurrency for low tail latency. |

#### Recommended Deployment Profiles

| Deployment Profile | SDK Shim Settings | Collector Settings | Best For |
| :--- | :--- | :--- | :--- |
| **1. Ultra-Low-Latency Microservice** *(default)* | Preset: `Standard` (`8 MiB`)<br>`OTLP_MMAP_OVERFLOW_POLICY=drop` | `--export-protocol otap`<br>`--export-backpressure drop` | Latency-critical APIs where observability must never add wait time. |
| **2. Resilient Production Service (Priority Load-Shedding)** | Preset: `Standard` (`8 MiB`) or `HighThroughput` (`32 MiB`)<br>`OTLP_MMAP_OVERFLOW_POLICY=block_timeout`<br>`OTLP_MMAP_OVERFLOW_TIMEOUT_MS=2`<br>`OTLP_MMAP_SHED_WATERMARK_PCT=75`<br>`OTLP_MMAP_SHED_MIN_LOG_SEVERITY=13` (`WARN`)<br>`OTLP_MMAP_SHED_TRACE_SAMPLE_RATE=0.1` | `--export-protocol otap`<br>`--export-backpressure drop`<br>`--priority-signals metrics` *(optional, single-file)* | Production web services that want to shed `DEBUG`/`INFO` chatter early, absorb brief micro-bursts (`<= 2 ms`), and keep `ERROR` spans/logs and metrics intact. |
| **3. Lossless / Audit / Batch Pipeline** | Preset: `HighThroughput` (`32 MiB`) or `Extreme` (`128 MiB`)<br>`OTLP_MMAP_OVERFLOW_POLICY=block`<br>`OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000` *(or `0` to block indefinitely in batch jobs)* | `--export-protocol otap`<br>`--export-backpressure block`<br>`--export-concurrency 8`<br>`--export-connections 0`<br>`--per-file-export-queue-cap 24` | Billing, compliance, audit pipelines, or batch jobs where zero telemetry loss matters more than request pacing. |
| **4. Multi-File Priority Isolation** | Open two `.otlp` files in the same pod mount:<br>• `audit.otlp`: `FilePriority::Critical` + `block` + `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`<br>• `app.otlp`: `FilePriority::Normal` + `drop` or `shed` | `--watch-subdirs`<br>`--max-files-per-subdir 4`<br>`--file-priority-scope pod` | Mixed workloads needing guaranteed `0%` loss for audit logs or head-sampled traces without blocking high-volume debug telemetry or sharing ring/dictionary budgets. |

#### Key SDK Shim Tuning Knobs

- **Sizing Presets** (chosen by the SDK; collector adapts automatically):
  - `Edge` (`2 MiB` ring / `8 MiB` max dict): small containers, CLIs, tight memory budgets.
  - `Standard` (`8 MiB` / `32 MiB`, default): most web services and APIs.
  - `HighThroughput` (`32 MiB` / `64 MiB`): high-RPS services or lossless backpressure workloads.
  - `Extreme` (`128 MiB` / `128 MiB`): gateways and batch jobs needing long collector-outage survival.
  - *Volume sizing rule of thumb*: size `emptyDir` / CSI `sizeLimit` / `tmpfs` to **2×–4×** the preset per service (e.g., `64Mi` for `Standard`) to leave headroom for dictionary growth and restart overlap.
- **Per-Lane Overflow Overrides**: Override `OTLP_MMAP_OVERFLOW_POLICY` independently per lane using `OTLP_MMAP_METRICS_OVERFLOW_POLICY`, `OTLP_MMAP_TRACES_OVERFLOW_POLICY`, and `OTLP_MMAP_LOGS_OVERFLOW_POLICY` (for example, `METRICS=block_timeout`, `TRACES=shed`, `LOGS=drop`).
- **Tail-Sampling-Safe Trace Shedding**: When `OTLP_MMAP_SHED_WATERMARK_PCT` triggers, routine traces are shed deterministically by `hash(trace_id)` so entire traces are either kept or shed together, avoiding broken partial traces. `ERROR` spans are always kept.

#### Key `otlp-mmap-collector` Tuning Knobs

- **Protocol & Compression**: Prefer `--export-protocol otap --otap-ipc-compression none --otap-grpc-compression zstd` (single-pass zstd on the gRPC stream avoids double-compression and minimizes CPU/RAM). For standard OTLP backends, use `--export-protocol otlp --otlp-compression gzip`.
- **Concurrency & Connection Pooling**: For per-node DaemonSets, set `--export-concurrency 4` (or `8` on high-core nodes) and `--export-connections 0` (auto-matches concurrency so each worker gets its own HTTP/2 channel / OTAP stream session).
- **Queue Sizing & Backpressure**: `--per-file-export-queue-cap` (default `64`; `24` under tight collector RAM limits) caps memory per watched file. Set `--export-backpressure block` to propagate downstream slowness back into only the saturated file's mmap ring without impacting sibling pods.
- **Multi-Tenant Safety**: Enable `--watch-subdirs`, `--max-files-per-subdir 4`, `--file-priority-scope pod`, and `--sigbus-guard true` (all enabled by default in the production Helm chart and Kustomize manifests).

See [Configuration & Tuning](docs/configuration-and-tuning.md) and [Deploying the Collector](docs/deploying-the-collector.md) for the complete flag and environment-variable tables.

### Microbenchmarks & Resilience Verification

Measured on Linux `x86_64` (Intel Xeon 2.20 GHz). Full reports are archived in [`completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md`](completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md) and [`completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md`](completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md):

| Benchmark / Verification Gate | Measured Result | Notes |
| :--- | ---: | :--- |
| **Collector Steady-State Audit (`zero_alloc_audit`)** | **0 allocs / 0 B** | Across 50k dict lookups + 52k metric aggregations (`CountingAllocator`, incl. atomic snapshot copy) |
| **Rust E2E Pipeline (SPSC + Columnar SoA + Histogram)** | **17.56M meas/s** (`57.0 ns/row`) | `0.00 allocs/op` single-consumer E2E ingest |
| **Rust Core IPC (`SPSC` / `Aeron MPSC`, 64 B batch64)** | **29.1M / 16.3M ops/s** | `34.4 ns/op` SPSC write + atomic snapshot drain |
| **Java FFM SDK (Raw SPSC / OTel Counter)** | **9.20M / 7.27M ops/s** | `0.0 B/op`, single VMA, Virtual Thread safe |
| **Go SDK (Columnar / Single-Record / OTel Counter)** | **14.3M / 8.17M / 3.97M ops/s** | `0 B/op, 0 allocs/op`, pure Go (`CGO_ENABLED=0`) |
| **Node.js SDK (Native SoA / OTel Counter)** | **2.29M / 558k ops/s** | C++20 N-API + TypeScript |
| **Python SDK (Bound Histogram / Bound Counter)** | **1.33M / 1.13M ops/s** | PyO3 with GIL released (`py.detach`) |
| **Cross-Container Shared `futex` Wakeup** | **68 µs median** | Isolated PID namespaces (`0.064–0.082 ms`) |
| **Producer `SIGKILL` Crash Durability (5 Languages)** | **0 committed events lost** | Exit `137`; `50/50` spans + `50/50` logs recovered per language |
| **3-Second Collector Restart Survival (`8 MiB` Preset)** | **0 dropped frames** | `989/989` spans, metrics & logs intact |
| **Live `ftruncate(0)` `SIGBUS` Quarantine Guard** | **0 collector restarts** | Offending file quarantined; sibling pods continue at `100%` delivery |

---

## Architecture

```text
+--------------------------------------+         +-------------------------------------------+
| Application Pod / Process            |         | otlp-mmap-collector (Rust, Unprivileged)  |
| (Rust / Java / Go / Python / Node)   |         |  - Native Sidecar OR Per-Node DaemonSet   |
|  - Per-thread SPSC ring shards       |         |  - Shared futex / AF_UNIX wakeup          |
|  - Shared Aeron MPSC overflow ring   |         |  - Atomic snapshot copy + SIGBUS guard    |
|  - Binary dictionary & overflow ctrl |         |  - Zero-alloc metric agg & span assembly  |
+------------------+-------------------+         |  - Fair per-file queues & priority sched  |
                   | mmap + atomics + wakeup     +--------------------^-------+--------------+
                   v (emptyDir: Memory OR                             |       | Direct Arrow OTAP
                      CSI Ephemeral per-pod tmpfs)                    |       | or OTLP/gRPC
+---------------------------------------------------------------------+   +---+-------------------+
| Header | Lane Directory | Metrics | Traces | Logs | Binary Dict     |   | OTel Collector /      |
| (CL0-2)| (M, T, L)      | Rings   | Rings  | Rings| (String/Attr)   |   | OTLP or OTAP Backend  |
+---------------------------------------------------------------------+   +-----------------------+
```

In **Per-Node DaemonSet mode**, `otlp-mmap-csi-driver` (a lightweight Rust CSI v1 Ephemeral node plugin registered via `csi-node-driver-registrar`) mounts a dedicated, size-capped `tmpfs` (`0770`, `noexec,nosuid,nodev`) for each Pod at `/run/otlp-mmap/pods/<volume-id>` and bind-mounts it into the Pod. `otlp-mmap-collector` remains completely unprivileged (`UID/GID 10001`, `readOnlyRootFilesystem: true`, `cap_drop: [ALL]`) and watches subdirectories via `HostToContainer` mount propagation.

### Specifications, Design Docs & ADRs

| Document | Summary |
| :--- | :--- |
| **[User Guide (`docs/README.md`)](docs/README.md)** | Adoption guides: [Getting Started](docs/getting-started.md), [Deploying the Collector](docs/deploying-the-collector.md), [Kubernetes Deployment](docs/kubernetes-deployment.md), [Configuration & Tuning](docs/configuration-and-tuning.md), and all 5 [SDK guides](docs/sdks/). |
| **[Protocol Specification (`spec/OTLP_MMAP_SPEC.md`)](spec/OTLP_MMAP_SPEC.md)** | Normative RFC-2119 binary wire specification: layout, memory ordering, SPSC/MPSC rings, record encodings, dictionary format, and wakeup/backpressure protocol. |
| **[Binary Conformance Vectors (`spec/CONFORMANCE_VECTORS.md`)](spec/CONFORMANCE_VECTORS.md)** | Byte-exact hex test vectors verified across all five SDKs. |
| **[System Requirements (`design/REQUIREMENTS.md`)](design/REQUIREMENTS.md)** | Functional and non-functional requirements and verification gates. |
| **[Security Threat Model (`design/THREAT_MODEL.md`)](design/THREAT_MODEL.md)** | Trust boundaries, STRIDE analysis, shared-memory failure modes (`SIGBUS`, TOCTOU, bounds, FFI safety), and audit register. |
| **[Publishing Plan (`design/PUBLISHING_PLAN.md`)](design/PUBLISHING_PLAN.md)** | GitHub-only distribution architecture (GHCR, GitHub Releases, GitHub Pages). |
| **[ADR-001: Failure-Domain & Crash-Loss Model](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)** | Failure-mode guarantees (`SIGKILL`, mid-write crash, collector outage), handshake, and security bounds. |
| **[ADR-002: Hybrid SPSC + Aeron MPSC & Shared Futex](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)** | Ring-buffer concurrency design and Linux shared `futex` wakeup mechanism. |
| **[ADR-003: Dual-Mode Binary & Columnar SoA Wire](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md)** | Single-record trace/log encoding alongside columnar micro-batched metric encoding. |
| **[ADR-004: Collector Caching & Zero-Alloc Pipelines](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)** | Collector dictionary caching, metric aggregation by interned attribute sets, and burst-drain pipelines. |
| **[ADR-005: Binary Dictionary & Memoized `start_time`](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)** | Binary dictionary format for strings, resources, scopes, metrics, and attribute sets with bounded growth. |
| **[ADR-006: Multi-Language SDK & Collector Architecture](design/decisions/ADR-006-multi-language-sdk-architecture.md)** | Shared architecture across Rust, Java FFM, pure Go, Python PyO3, and Node.js N-API SDKs. |
| **[ADR-007: File Sizing, Cache Locality & Outage Survival](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)** | Buffer sizing tradeoffs and standard presets (`Edge`, `Standard`, `HighThroughput`, `Extreme`). |
| **[ADR-008: Docker & Kubernetes E2E Architecture](design/decisions/ADR-008-docker-and-kubernetes-e2e-architecture.md)** | Sidecar topology, Docker chaos verification, and Kubernetes native-sidecar E2E suite. |
| **[ADR-009: Per-Node DaemonSet, CSI Ephemeral & `SIGBUS` Isolation](design/decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md)** | Multi-pod node DaemonSet design, `mmap-collector.otlp.io` CSI driver, `SIGBUS` quarantine guard, and fair per-file export queuing. |
| **[ADR-010: Configurable Overflow Backpressure & Load-Shedding](design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)** | Per-lane `drop`/`shed`/`block_timeout`/`block` policies, `HAS_BACKPRESSURE_WAKEUP`, multi-file `HAS_FILE_PRIORITY` channels, and collector backpressure propagation. |

### Repository Map

| Path | Description |
| :--- | :--- |
| [`rust/crates/otlp-mmap-core`](rust/crates/otlp-mmap-core) | Core protocol library: ring buffers, shared-memory mapping, `SIGBUS` guard, wakeups, dictionary, codecs, and Criterion benchmarks. |
| [`rust/crates/otlp-mmap-collector`](rust/crates/otlp-mmap-collector) | Multi-file Rust collector daemon (`otlp-mmap-collector`) with metric aggregation, span/log assembly, fair per-file queuing, and direct Arrow OTAP or OTLP/gRPC export. |
| [`rust/crates/otlp-mmap-csi-driver`](rust/crates/otlp-mmap-csi-driver) | Kubernetes CSI v1 Ephemeral node plugin (`mmap-collector.otlp.io`) provisioning bounded per-pod `tmpfs` mounts. |
| [`rust/crates/otlp-mmap-sdk`](rust/crates/otlp-mmap-sdk) | Rust producer SDK and demo binary (`otlp-mmap-rust-demo`). |
| [`rust/crates/otlp-mmap-pybindings`](rust/crates/otlp-mmap-pybindings) | PyO3 extension exposing the Rust SDK to Python. |
| [`sdk/java`](sdk/java) | Java 25 FFM SDK, Maven build, tests, and benchmarks. |
| [`sdk/go`](sdk/go) | Pure Go SDK (`CGO_ENABLED=0`) implementing `go.opentelemetry.io/otel` providers, tests, and benchmarks. |
| [`sdk/python`](sdk/python) | Python OpenTelemetry SDK wrapping `otlp-mmap-pybindings`, pytest suite, and benchmarks. |
| [`sdk/nodejs`](sdk/nodejs) | Node.js SDK combining a C++20 N-API addon with a TypeScript `@opentelemetry/api` wrapper. |
| [`deploy/helm/otlp-mmap-collector/`](deploy/helm/otlp-mmap-collector/) | Production Helm chart deploying the `mmap-collector.otlp.io` CSI driver and `otlp-mmap-collector` DaemonSet (no demo workloads). |
| [`deploy/k8s/`](deploy/k8s/) | Production Kustomize bundle deploying the `mmap-collector.otlp.io` CSI driver and `otlp-mmap-collector` DaemonSet (no demo workloads). |
| [`deploy/e2e/`](deploy/e2e/) | Automated Docker chaos E2E ([`test_docker_e2e.sh`](deploy/e2e/test_docker_e2e.sh)), Kubernetes native-sidecar E2E ([`test_k8s_e2e.sh`](deploy/e2e/test_k8s_e2e.sh), [`deploy/e2e/k8s/`](deploy/e2e/k8s/)), and OTLP JSON verifier. |
| [`demos/`](demos/) | 5-language Docker Compose demo ([`demos/README.md`](demos/README.md)), single-service benchmark ([`demos/vs-pure-sdk/`](demos/vs-pure-sdk/)), and 4-pod node-daemon flood/isolation benchmark ([`demos/node-daemon/`](demos/node-daemon/)). |
| [`docs/`](docs/) | User-facing adoption, deployment, tuning, and language SDK guides. |
| [`.github/workflows/`](.github/workflows/) | CI + `kind` E2E ([`ci.yml`](.github/workflows/ci.yml)), container publishing ([`docker-build.yml`](.github/workflows/docker-build.yml)), one-click releases ([`release.yml`](.github/workflows/release.yml)), version bumping ([`bump-version.yml`](.github/workflows/bump-version.yml)), and security audits ([`security-audit.yml`](.github/workflows/security-audit.yml)). |

---

## Contributors, Security & License

### Contributing & Local Development

Contributions, bug reports, protocol reviews, and benchmarks are welcome via GitHub Issues and Pull Requests. Before opening a PR, run the relevant local checks:

```bash
# Rust (core, collector, csi-driver, sdk)
cd rust \
  && cargo fmt --all -- --check \
  && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings \
  && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked

# Java (Maven)
cd sdk/java && mvn -B test

# Go (race detector enabled)
cd sdk/go && go vet ./... && go test -race -count=1 ./...

# Python (containerized pytest)
docker build --target test -f sdk/python/Dockerfile -t otlp-mmap-demo-python:test . \
  && docker run --rm --entrypoint python otlp-mmap-demo-python:test -m pytest -v /app/sdk/python/tests

# Node.js
cd sdk/nodejs && npm ci --ignore-scripts && npm run build && npm test

# Manifests & version parity
kubectl kustomize deploy/k8s/ >/dev/null
kubectl kustomize deploy/e2e/k8s/ >/dev/null
python3 scripts/bump_version.py --check
```

See the [GitHub Contributors graph](https://github.com/jsuereth/otlp-mmap/graphs/contributors) for everyone who has contributed to OTLP-MMAP.

### Security & Releasing

- **Security**: See [`SECURITY.md`](SECURITY.md) for supported versions, private vulnerability reporting, and production hardening.
- **Releasing**: See [`RELEASING.md`](RELEASING.md) for version bumps (`scripts/bump_version.py`) and cutting/verifying releases.

### License

Licensed under the **Apache License, Version 2.0** — see [`LICENSE.md`](LICENSE.md).
