# OTLP-MMAP

An open-source OpenTelemetry shared-memory transport, Rust collector daemon (`otlp-mmap-collector`), Kubernetes CSI ephemeral shared-memory driver (`otlp-mmap-csi-driver`), and multi-language SDK shim suite for **Rust, Java, Go, Python, and Node.js**.

Instead of aggregating metrics, serializing protobuf, and managing gRPC connections inside your application process, OTLP-MMAP SDK shims write traces, metrics, and logs into a fixed-size memory-mapped file. A co-located `otlp-mmap-collector` (running as a per-node Kubernetes DaemonSet or Pod sidecar) drains shared memory and exports downstream over **OTAP (OpenTelemetry with Apache Arrow)** or **OTLP/gRPC**.

## Table of Contents

- [What & Why](#what--why)
  - [Project Goals](#project-goals)
  - [Design Principles](#design-principles)
- [Getting Started with Released Artifacts](#getting-started-with-released-artifacts)
  - [1. Deploy the Collector](#1-deploy-the-collector)
  - [2. Install a Language SDK Shim](#2-install-a-language-sdk-shim)
  - [3. Try the Local Demos & Verification Suites](#3-try-the-local-demos--verification-suites)
  - [When to Use OTLP-MMAP](#when-to-use-otlp-mmap)
- [Performance Benchmarks & Tuning](#performance-benchmarks--tuning)
  - [Multi-Pod Node DaemonSet vs. Sidecars vs. OTel SDKs](#multi-pod-node-daemonset-vs-sidecars-vs-otel-sdks)
  - [Single-Service OTel SDK vs. OTLP-MMAP](#single-service-otel-sdk-vs-otlp-mmap)
  - [Sizing, Tuning & Load-Shedding](#sizing-tuning--load-shedding)
  - [Microbenchmarks & Resilience Verification](#microbenchmarks--resilience-verification)
- [Architecture](#architecture)
  - [Specifications, Design Docs & ADRs](#specifications-design-docs--adrs)
  - [Repository Map](#repository-map)
- [Contributing, Security & License](#contributing-security--license)

---

## What & Why

Standard OpenTelemetry SDKs run batch processors, metric aggregation tables, protobuf encoders, compression, retry queues, and HTTP/2 networking inside every application process. That adds GC/heap pressure, tail-latency jitter, and duplicate memory across every container on a host—and if the process crashes (`SIGKILL` or OOM-kill), buffered telemetry in its heap disappears.

OTLP-MMAP moves export work out of the application into a local Rust collector over shared memory.

### Project Goals

- **Fast, predictable application hot path**: Lock-free per-thread ring buffers keep telemetry writes off TCP, HTTP, and protobuf paths, reducing application CPU, private heap memory, and p99 request latency.
- **Process-crash survivability**: Committed traces and logs live in OS-backed shared memory. If an application exits abruptly (`SIGSEGV`, `SIGKILL`, or OOM-kill), `otlp-mmap-collector` drains and exports the final records out of band.
- **Collector-outage buffering**: Separate fixed-size lanes for metrics, traces, and logs absorb traffic during collector restarts or downstream stalls without growing the application's heap.
- **Tunable latency vs. lossless delivery**: Applications choose their exact point on the zero-stall (`drop`), bounded-wait (`block_timeout`), or lossless (`block`) continuum—globally, per signal lane, or via isolated priority files—paired with collector-side backpressure and per-lane load-shedding policies.
- **Production-safe multi-pod sharing on Kubernetes**: Run either one native sidecar per Pod or a single per-node `otlp-mmap-collector` DaemonSet paired with the ephemeral shared-memory CSI driver so workload Pods remain unprivileged and Restricted Pod Security Standards (PSS) compliant.

### Design Principles

- **Limited Persistence**: Survive application crashes on a machine without requiring durable disk persistence.
- **Failure-Domain Isolation**: High-volume bursts cannot starve crash-critical signals, and noisy pods cannot starve quiet neighbors.
- **Lock-Free Concurrent Access**: Scale across different runtime threading models (virtual threads, goroutines, event loops, OS threads) with a single reader per file and lock-free producer rings.
- **Safe, Bounded Protocols**: Enforce fixed-size bounded buffers, atomic snapshot copies, symlink rejection, and fault isolation against corrupt or misbehaving writers.
- **The SDK Makes the Decisions**: The SDK creates the `.otlp` file and chooses its sizing preset, overflow policy, and priority; the collector discovers files dynamically and adapts automatically.
- **Shared Schema**: Producer and consumer agree on a compact binary wire and dictionary contract ahead of time.
- **Measure-Driven Performance**: Optimize based on real benchmark data—including direct shared-memory to Apache Arrow (OTAP) encoding with zero intermediate protobuf serialization.

---

## Getting Started with Released Artifacts

All official releases are published via GitHub Releases, GitHub Container Registry (GHCR), GitHub Pages (static Maven and PEP 503 Python indexes), and git tags—no external registry accounts or tokens required. See [Releases](https://github.com/jsuereth/otlp-mmap/releases/tag/v0.2.0) for checksums (`SHA256SUMS.txt`) and the [User Guide](docs/README.md) for full walkthroughs.

Adopting OTLP-MMAP takes two steps: **(1) deploy `otlp-mmap-collector`** (plus the CSI driver if using Kubernetes DaemonSet mode) and **(2) swap your service's OpenTelemetry SDK initialization** to the OTLP-MMAP shim for your language. Your existing `Tracer`, `Meter`, and `Logger` instrumentation stays unchanged.

### 1. Deploy the Collector

#### Option A: Kubernetes Per-Node DaemonSet + Shared-Memory CSI (Recommended for Dense Clusters)

Deploys the shared-memory CSI Ephemeral driver (`mmap-collector.otlp.io`), an OpenTelemetry `1.0` Declarative Configuration `ConfigMap` mounted read-only at `/etc/otlp-mmap/config.yaml`, the unprivileged `otlp-mmap-collector` DaemonSet, `ServiceAccount`, and least-privilege `NetworkPolicy`:

**With Helm** ([`deploy/helm/otlp-mmap-collector/`](deploy/helm/otlp-mmap-collector/)):

```bash
helm install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --create-namespace \
  --set collector.endpoint=http://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.exportProtocol=otap
```

Customize Metric Views, per-scope log filtering, policies, or pass a full OpenTelemetry `1.0` YAML configuration via [`deploy/helm/otlp-mmap-collector/values.yaml`](deploy/helm/otlp-mmap-collector/values.yaml) (`collector.views`, `collector.loggerConfigurator`, `collector.config`, or `collector.configYaml`); `helm upgrade` rolls the DaemonSet automatically when the rendered `ConfigMap` changes.

**With Kustomize** ([`deploy/k8s/`](deploy/k8s/)):

```bash
kubectl apply -k deploy/k8s/
```

Customize [`deploy/k8s/otlp-mmap-collector-config.yaml`](deploy/k8s/otlp-mmap-collector-config.yaml) via a Kustomize overlay (`configMapGenerator` with `behavior: replace`); Kustomize content-hashes the generated `ConfigMap` to trigger rolling restarts on config updates.

Then mount an ephemeral shared-memory volume in any Restricted-PSS application Pod (no sidecar container, no `hostPath`, no root privileges):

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

> **Sizing `sizeLimit`**: Set `sizeLimit` to **at least 2× your SDK ring buffer preset size** (for example, `64Mi` for the default `Standard` `8 MiB` preset, which leaves room for up to `32 MiB` of dictionary growth plus brief restart overlap). `sizeLimit` caps how large the ring buffers and string/attribute dictionaries can grow in shared memory. See [Configuration & Tuning](docs/configuration-and-tuning.md) for sizing guidance.

#### Option B: Kubernetes Native Sidecar (1 Collector per Pod, Zero Cluster-Scoped Resources)

Run `ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0` as a Kubernetes 1.29+ native sidecar (`initContainers` with `restartPolicy: Always`) configured via a read-only `ConfigMap` (`--config /etc/otlp-mmap/config.yaml`) and sharing an `emptyDir: { medium: Memory, sizeLimit: 64Mi }` volume with your app container.

See the [Kubernetes Deployment Guide](docs/kubernetes-deployment.md) for a side-by-side comparison of Mode 1 (Native Sidecar) vs. Mode 2 (Per-Node DaemonSet + CSI) and complete production manifests.

#### Option C: Docker Compose or Linux Host

Pull and run the collector container against a shared memory directory (or run the binary directly against `/dev/shm/otlp-export`):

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

> **Downstream OTAP receiver**: To export using Apache Arrow streaming (`OTLP_MMAP_EXPORT_PROTOCOL=otap`), enable the `otelarrow` receiver in OpenTelemetry Collector Contrib. Otherwise set `OTLP_MMAP_EXPORT_PROTOCOL=otlp` (with `OTEL_EXPORTER_OTLP_COMPRESSION=gzip`) for any standard OTLP/gRPC backend. See [Deploying the Collector](docs/deploying-the-collector.md) for declarative YAML configuration, Docker Compose, bare-metal, and `otelarrow` setup.

### 2. Install a Language SDK Shim

| Language | Requirements | Install Released Artifact (`v0.2.0`) | Guide |
| :--- | :--- | :--- | :--- |
| **Rust** | Rust 1.100+ (2024 ed.) | `otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }` | [docs/sdks/rust.md](docs/sdks/rust.md) |
| **Go** | Go 1.26+, pure Go (`CGO_ENABLED=0`) | `go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0` | [docs/sdks/go.md](docs/sdks/go.md) |
| **Java** | Java 25+ (`--enable-native-access=ALL-UNNAMED`) | Maven repo `https://jsuereth.github.io/otlp-mmap/maven`<br>`com.github.jsuereth:otlp-mmap-sdk:0.2.0` | [docs/sdks/java.md](docs/sdks/java.md) |
| **Python** | Python 3.13 / 3.14 (Linux `x86_64`, `aarch64`) | `pip install --extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/ otlp-mmap-sdk==0.2.0` | [docs/sdks/python.md](docs/sdks/python.md) |
| **Node.js** | Node.js 24 (Linux `x86_64` tarball; source build for ARM64/macOS) | `npm install https://github.com/jsuereth/otlp-mmap/releases/download/v0.2.0/jsuereth-otlp-mmap-0.2.0.tgz` | [docs/sdks/nodejs.md](docs/sdks/nodejs.md) |

Each SDK guide includes complete drop-in provider initialization code, attribute interning tips, and shutdown hooks. See [Getting Started](docs/getting-started.md) for an end-to-end adoption checklist and [SDK Conformance](docs/sdk-conformance.md) (plus the [live interactive diff dashboard](https://jsuereth.github.io/otlp-mmap/conformance/)) for cross-language OpenTelemetry specification equivalence results.

### 3. Try the Local Demos & Verification Suites

Run the local multi-language demos, benchmark suites, and end-to-end verification tests directly from the repository root:

```bash
# 5-language Docker Compose demo (Rust, Java, Go, Python, Node.js -> otlp-mmap-collector -> OTel Collector)
docker compose -f demos/docker-compose.yml up --build

# Run all benchmark suites (vs-pure-sdk, node-daemon, micro) and regenerate all SVG charts
./demos/run_all_benchmarks.sh

# Regenerate all SVG charts deterministically from existing results.json files
./demos/run_all_benchmarks.sh --charts-only

# Automated Docker chaos E2E (5-language interop, SIGKILL survival, collector restart)
./deploy/e2e/test_docker_e2e.sh

# Automated Kubernetes native-sidecar E2E (kind or ephemeral k3s)
./deploy/e2e/test_k8s_e2e.sh

# Multi-language OpenTelemetry SDK differential equivalence suite (Go, Java, Python, Node.js, Rust)
./tests/equivalence/run_all.sh
```

See [`demos/README.md`](demos/README.md), [`demos/node-daemon/README.md`](demos/node-daemon/README.md), and [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) for details.

### When to Use OTLP-MMAP

Use OTLP-MMAP when your services run on Linux (Kubernetes, Docker, or VMs) and can share a memory-backed directory with a co-located `otlp-mmap-collector`. Stick with a standard in-process OTLP/gRPC or OTLP/HTTP exporter where a local collector cannot run alongside your service (such as serverless functions without sidecar support, browsers, or mobile clients).

---

## Performance Benchmarks & Tuning

### Multi-Pod Node DaemonSet vs. Sidecars vs. OTel SDKs

#### Benchmark Setup & Scenarios

Measured with [`demos/run_all_benchmarks.sh --suite node-daemon`](demos/run_all_benchmarks.sh) running **4 polyglot HTTP services simultaneously on one host** — **Java 25**, **Python 3.14**, **Node.js 24**, and **Go 1.26** (each capped at `1.5 vCPU / 768 MiB`). Every HTTP request emits **1 span, 1 trace-correlated log record, and 2 metric observations** (1 counter + 1 histogram), alongside standard OpenTelemetry runtime/system metrics on Java and Python identically in every topology. Four topologies are compared at **`0.00%` span, log, and metric loss** across all 12 trials:

- `pure`: Standard in-process OpenTelemetry SDKs (`OTLP+gzip`) exporting directly to the downstream OTel Collector.
- `sidecar-4x`: OTLP-MMAP SDKs with 4 separate `otlp-mmap-collector` sidecars (`0.5 vCPU / 192 MiB` each, `OTLP+gzip`).
- `node-daemon`: OTLP-MMAP SDKs sharing 1 per-node `otlp-mmap-collector` (`3 vCPU / 512 MiB`, `OTLP+gzip`).
- `node-daemon-otap`: Same 1 shared per-node `otlp-mmap-collector` exporting direct Apache Arrow streams (`OTAP+zstd`).

Each topology is tested under three load patterns:

- **`sustained`**: Steady, paced production-style traffic across all 4 services at once (**10.8k RPS total**: Go `6,000` + Java `3,000` + Node.js `1,500` + Python `300` RPS). Tests steady-state CPU, memory, and tail latency.
- **`flood`**: Unthrottled saturation across all 4 services simultaneously (24 concurrent workers each for Go, Java, and Node.js; 12 for Python). Tests peak aggregate throughput and collector headroom under heavy multi-pod bursts.
- **`fairness`**: Noisy-neighbor isolation test holding Python at a steady paced **200 RPS** while Go, Java, and Node.js saturate at maximum throughput. Tests whether flooding pods degrade a quiet neighbor sharing the same node collector.

![Stacked Per-Language Throughput Comparison](demos/node-daemon/charts/throughput-comparison.svg)

![Stacked Per-Pod CPU Comparison](demos/node-daemon/charts/cpu-comparison.svg)

![Stacked Per-Pod Memory Comparison](demos/node-daemon/charts/memory-comparison.svg)

| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | 3-Signal Drop % |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **sustained** *(target 10.8k RPS)* | `pure` *(In-process OTel SDKs)* | 9,451 | 424.9% | 0.0% | 424.9% | 449.60 | 0.0 (0.0) | 246.1 (221.6) | `0.00%` |
| **sustained** *(target 10.8k RPS)* | `sidecar-4x` *(4× OTLP+gzip)* | 9,631 | 349.0% | 90.6% | 439.6% | 456.44 | 30.2 (26.4) | 181.8 (151.1) | `0.00%` |
| **sustained** *(target 10.8k RPS)* | `node-daemon` *(1× OTLP+gzip)* | 9,110 | 357.5% | 124.2% | 481.7% | 528.78 | 24.7 (21.9) | 176.4 (146.8) | `0.00%` |
| **sustained** *(target 10.8k RPS)* | **`node-daemon-otap` (Direct Arrow)** | **10,772** | **264.7%** | **46.6%** | **311.3%** | **289.04** | **20.1 (17.1)** | **176.4 (142.3)** | **`0.00%`** |
| **flood** *(4-pod max RPS)* | `pure` *(In-process OTel SDKs)* | 23,103 | 472.6% | 0.0% | 472.6% | 204.58 | 0.0 (0.0) | 276.4 (257.6) | `0.00%` |
| **flood** *(4-pod max RPS)* | `sidecar-4x` *(4× OTLP+gzip)* | 26,830 | 441.5% | 135.4% | 576.9% | 215.03 | 86.5 (82.6) | 270.1 (222.0) | `0.00%` |
| **flood** *(4-pod max RPS)* | `node-daemon` *(1× OTLP+gzip)* | 21,878 | 455.9% | 286.1% | 742.1% | 339.18 | 140.2 (138.6) | 331.6 (280.6) | `0.00%` |
| **flood** *(4-pod max RPS)* | **`node-daemon-otap` (Direct Arrow)** | **26,823** | **437.2%** | **126.0%** | **563.2%** | **209.99** | **27.5 (24.4)** | **195.8 (150.3)** | **`0.00%`** |
| **fairness** *(Py 200 + 3-pod flood)* | `pure` *(In-process OTel SDKs)* | 23,083 | 432.6% | 0.0% | 432.6% | 187.43 | 0.0 (0.0) | 269.2 (244.6) | `0.00%` |
| **fairness** *(Py 200 + 3-pod flood)* | **`node-daemon-otap` (Direct Arrow)** | **26,192** | **350.0%** | **119.1%** | **469.1%** | **179.09** | **28.9 (24.7)** | **191.8 (151.9)** | **`0.00%`** |

#### Key Observations & Per-Language Recommendations

- **Enable OTAP (`OTLP_MMAP_EXPORT_PROTOCOL=otap`) whenever your downstream collector supports `otelarrow`**: Direct shared-memory-to-Arrow encoding cuts collector CPU by **2.3×–2.7×** (`124.2% → 46.6%` sustained; `286.1% → 126.0%` flood) and collector RAM by **5.1×** (`140.2 → 27.5 MiB`) under heavy load—using less total node CPU per request than in-process SDKs at steady state (`-35.7%`) and under noisy-neighbor fairness (`-4.4%`), and roughly **42% less private memory** (`-41.7%` Anon RSS under flood).
- **Prefer the per-node DaemonSet on multi-pod hosts**: Consolidating 4 sidecars into 1 shared collector cuts collector memory by **33% at steady state** (`30.2 → 20.1 MiB`) and **68% under flood** (`86.5 → 27.5 MiB` with OTAP), while keeping quiet pods isolated during noisy-neighbor bursts (Python p99 dropped **96.6%** vs. `pure`, `105.94 → 3.59 ms`, with `0.00%` loss).

What to expect by language (combining multi-pod and single-service measurements):

- **Python — Biggest win across every metric (strongest candidate)**: Moving serialization, aggregation, and networking off the Python GIL cuts steady-state p99 latency by **99%** (`238.6 → 2.17 ms` multi-pod; `170.5 → 1.23 ms` single-service), cuts app CPU by **57–67%**, cuts private memory by **36–43%**, and more than **doubles peak throughput (`+117%` to `+134%`)**.
- **Node.js — Major event-loop & latency win**: Keeping telemetry export off the single-threaded event loop cuts steady-state p99 by **91–96%** (`27.9 → 1.15 ms` multi-pod; `6.87 → 0.64 ms` single-service), boosts peak throughput by **+30% to +39%**, cuts app CPU by **21–51%**, and cuts private memory by **31–61%** at `0.00%` loss across all 3 signals.
- **Java — Strong memory, GC, and throughput win**: Offloading protobuf/gRPC heap churn cuts Java private memory by **up to 45–53% under load** (`146.4 → 72.3 MiB` single-service saturation; `108.4 → 59.5 MiB` multi-pod flood), cuts steady-state p99 by **44–65%**, lifts single-service throughput **+31% to +46%**, and lowers total CPU (app + collector) by **-17% to -19%** at saturation.
- **Go — Major tail-latency, memory & wire-efficiency win; pair with OTAP for best CPU efficiency**: Go's in-process OTel SDK is already CPU-light, so a dedicated 1:1 `OTLP+gzip` sidecar adds modest total CPU (`+11%` to `+19%`), whereas **OTAP** cuts Go fixed-rate p99 by **-88%** (`4.02 → 0.50 ms`), cuts Go app private RSS by **-68%** (`31.6 → 9.7 MiB`), lifts peak throughput **+25%**, cuts wire bytes **-17%**, and beats `pure` on total CPU per request across the entire concurrency sweep (`c=1, 4, 16, 32`) as well as multi-pod sustained load (`-36%` node CPU ms/1k req).

Full methodology, per-pod breakdowns, and delivery verification charts are in [`demos/node-daemon/README.md`](demos/node-daemon/README.md).

### Single-Service OTel SDK vs. OTLP-MMAP

Measured sequentially per language across 72 isolated trials (8.49M+ measured requests; 2 vCPU app + 1 vCPU sidecar; identical 1 span + 1 log + 2 metrics per request, plus standard runtime metrics on Java and Python) using [`demos/run_all_benchmarks.sh --suite vs-pure-sdk`](demos/run_all_benchmarks.sh) with compression enabled on all stacks (**OTel SDK `OTLP+gzip`** vs. **OTLP-MMAP `OTLP+gzip`** / **OTLP-MMAP `OTAP+zstd`**):

![Single-Service Throughput Comparison](demos/vs-pure-sdk/charts/throughput-comparison.svg)

![Single-Service Network Bandwidth Comparison](demos/vs-pure-sdk/charts/network-comparison.svg)

| Workload | Metric (Delta vs. OTel SDK `OTLP+gzip`, shown as `OTLP / OTAP`) | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **Sustained** *(Java 4k, Go 8k, Py 350, Node 2k RPS)* | **Latency p99** | **`-64.7%`** / **`-48.7%`** | **`-87.5%`** / **`-87.6%`** | **`-99.3%`** / **`-99.3%`** | **`-90.8%`** / **`-90.6%`** | **`-85.6%`** / **`-81.5%`** |
| **Sustained** | **App CPU** | **`-18.2%`** / **`-9.1%`** | **`-7.2%`** / **`-8.7%`** | **`-56.7%`** / **`-56.9%`** | **`-21.6%`** / **`-20.7%`** | **`-25.9%`** / **`-23.8%`** |
| **Sustained** | **Total Private Anon RSS** | **`-27.0%`** / **`-23.0%`** | **`-38.7%`** / **`-42.7%`** | **`-36.1%`** / **`-36.1%`** | **`-30.2%`** / **`-30.8%`** | **`-33.0%`** / **`-33.1%`** |
| **Saturation** *(max RPS)* | **Throughput (req/s)** | **`+46.4%`** / **`+30.5%`** | **`+32.3%`** / **`+24.6%`** | **`+116.9%`** / **`+118.7%`** | **`+38.8%`** / **`+33.2%`** | **`+58.6%`** / **`+51.8%`** |
| **Saturation** | **Latency p99** | **`-5.6%`** / **`-0.8%`** | **`-57.7%`** / **`-46.9%`** | **`-86.2%`** / **`-86.3%`** | **`-57.5%`** / **`-32.4%`** | **`-51.8%`** / **`-41.6%`** |
| **Saturation** | **Wire B/req (`OTAP vs 100%-del. OTLP`)** | **`-14.7%`** | **`-16.6%`** | **`-6.6%`** | **`-14.8%`** | **`-13.2%`** |

See [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) for the compression isolation matrix (`none` vs `gzip` vs `zstd`), raw tables, and concurrency scaling plots.

### Sizing, Tuning & Load-Shedding

Out of the box, every SDK defaults to the **`Standard` (`8 MiB`)** ring buffer preset and the **`Production`** overflow profile (`block_timeout` `2 ms` on metrics and traces, `drop` on logs, failing open immediately when no collector is attached), and `otlp-mmap-collector` adapts automatically to whatever preset the SDK selects.

For workloads with stricter guarantees or latency budgets, you can select the **`Critical`** profile (`block` on all three lanes for lossless delivery), opt into explicit drop-everything (`OTLP_MMAP_OVERFLOW_POLICY=drop`), tune buffer sizing presets (`Edge` `2 MiB` through `Extreme` `128 MiB`), configure per-signal overrides (`metrics`, `traces`, `logs`), use multi-file priority channels, and tune collector concurrency, backpressure, or per-lane load-shedding behavior.

- **[Tuning & Load-Shedding Guide](docs/tuning-and-load-shedding.md)** — Named overflow profiles (`Production` default and `Critical`), per-signal overrides, MPSC fallback sizing guidance, measured overload tradeoffs, and collector backpressure tuning.
- **[Configuration & Tuning](docs/configuration-and-tuning.md)** — Sizing presets, shared memory volume sizing, shutdown/crash behavior, environment variables, and production security checklist.
- **[Deploying the Collector](docs/deploying-the-collector.md)** — OpenTelemetry Declarative Configuration (`file_format: "1.0"`), environment variable reference, Kubernetes/Docker deployment examples, health probes, and self-observability ([live interactive telemetry reference](https://jsuereth.github.io/otlp-mmap/telemetry/) / [in-repo Markdown](docs/telemetry/otlp-mmap/metrics.md)).

### Microbenchmarks & Resilience Verification

Measured on Linux `x86_64` (Intel Xeon 2.20 GHz):

| Benchmark / Verification Gate | Measured Result | Notes |
| :--- | ---: | :--- |
| **Collector Steady-State Allocation Audit** | **0 allocs / 0 B** | Across 50k dict lookups + 52k metric aggregations (incl. atomic snapshot copy) |
| **Rust E2E Pipeline (Columnar Metrics + Histogram)** | **18.93M meas/s** (`52.8 ns/row`) | `0.00 allocs/op` single-consumer E2E write + drain + aggregate (`collector_bench`) |
| **Collector Aggregation (Columnar SoA / O(1) AttrSet)** | **24.87M / 19.52M meas/s** | `40.2 ns/row` columnar batch / `51.2 ns/op` single-record; `19.14M meas/s` with 10 non-matching views |
| **Rust Core IPC (Per-Thread / Shared Overflow, 64 B)** | **29.1M / 16.3M ops/s** | `34.4 ns/op` write + atomic snapshot drain |
| **Java FFM SDK (Raw Ring / OTel Counter)** | **9.20M / 7.27M ops/s** | `0.0 B/op`, single VMA, Virtual Thread safe |
| **Go SDK (Columnar / Single-Record / OTel Counter)** | **14.3M / 8.17M / 3.97M ops/s** | `0 B/op, 0 allocs/op`, pure Go (`CGO_ENABLED=0`) |
| **Node.js SDK (Native Columnar / OTel Counter)** | **2.29M / 558k ops/s** | C++20 N-API + TypeScript |
| **Python SDK (Bound Histogram / Bound Counter)** | **1.33M / 1.13M ops/s** | PyO3 with GIL released |
| **Cross-Container Shared Wakeup** | **68 µs median** | Isolated PID namespaces (`0.064–0.082 ms`) |
| **Producer `SIGKILL` Crash Durability (5 Languages)** | **0 committed events lost** | Exit `137`; `50/50` spans + `50/50` logs recovered per language |
| **3-Second Collector Restart Survival (`8 MiB` Preset)** | **0 dropped frames** | `989/989` spans, metrics & logs intact |
| **Live File-Truncation Fault Isolation** | **0 collector restarts** | Offending file quarantined; sibling pods continue at `100%` delivery |

---

## Architecture

![OTLP-MMAP Architecture](docs/images/architecture.svg)

In **Per-Node DaemonSet mode**, `otlp-mmap-csi-driver` (a lightweight Rust CSI v1 Ephemeral node plugin registered via `csi-node-driver-registrar`) mounts a dedicated, size-capped memory-backed volume for each Pod and bind-mounts it into the Pod. `otlp-mmap-collector` runs completely unprivileged (`UID/GID 10001`, read-only root filesystem, all capabilities dropped) and watches per-pod directories automatically.

### Specifications, Design Docs & ADRs

Engineering specifications, protocol conformance vectors, and architectural decision records for contributors and implementers:

| Document | Summary |
| :--- | :--- |
| **[User Guide (`docs/README.md`)](docs/README.md)** | Adoption guides: [Getting Started](docs/getting-started.md), [Deploying the Collector](docs/deploying-the-collector.md), [Collector Self-Observability Metrics](docs/telemetry/otlp-mmap/metrics.md) ([live HTML](https://jsuereth.github.io/otlp-mmap/telemetry/)), [Kubernetes Deployment](docs/kubernetes-deployment.md), [Configuration & Tuning](docs/configuration-and-tuning.md), [Tuning & Load-Shedding](docs/tuning-and-load-shedding.md), [SDK Conformance](docs/sdk-conformance.md), and all 5 [SDK guides](docs/sdks/). |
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
| **[ADR-010: Configurable Overflow Backpressure & Load-Shedding](design/decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)** | Backpressure wakeups (`HAS_BACKPRESSURE_WAKEUP`), multi-file priority channels (`HAS_FILE_PRIORITY`), and collector backpressure propagation (Section 4 superseded and defaults updated by ADR-015). |
| **[ADR-011: OpenTelemetry Declarative Configuration](design/decisions/ADR-011-otel-declarative-configuration.md)** | OpenTelemetry Declarative Configuration (`file_format: "1.0"`) for `otlp-mmap-collector`: embedded default YAML, pre-compiled zero-alloc Metric Views, Entity-aware resource merging, limits, logger configurator, and named policies. |
| **[ADR-012: SDK / Collector Config Boundary & Bridging](design/decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md)** | Responsibility split between zero-YAML producer SDKs and `otlp-mmap-collector`, plus shared-ConfigMap and future bridging tradeoffs. |
| **[ADR-013: Automated OTel Config Schema Codegen](design/decisions/ADR-013-otel-config-schema-codegen.md)** | Vendored upstream OTel Declarative Config JSON Schema + `spec/otlp-mmap-configuration.json` unified Draft 2020-12 codegen. |
| **[ADR-014: Weaver v2 Collector Self-Observability](design/decisions/ADR-014-weaver-self-observability.md)** | OpenTelemetry Weaver v2 registry, zero-alloc Rust codegen, generated Markdown/HTML telemetry docs, CI drift checks, and GitHub Pages `/telemetry/` publishing. |
| **[ADR-015: Ringbuffer Overflow & Seqlocked SPSC Overwrite Chunks](design/decisions/ADR-015-ringbuffer-overflow-and-overwrite-chunks.md)** | Strictly three producer overflow modes (`block`, `drop`, `overwrite`), named `Production` (default) and `Critical` profiles, and seqlocked fixed-size SPSC chunk overwrite with MPSC `drop` fallback. |

### Repository Map

| Path | Description |
| :--- | :--- |
| [`rust/crates/otlp-mmap-core`](rust/crates/otlp-mmap-core) | Core protocol library: ring buffers, shared-memory mapping, fault isolation, wakeups, dictionary, codecs, and Criterion benchmarks. |
| [`rust/crates/otlp-mmap-collector`](rust/crates/otlp-mmap-collector) | Multi-file Rust collector daemon (`otlp-mmap-collector`) with metric aggregation, span/log assembly, fair per-file queuing, and direct Arrow OTAP or OTLP/gRPC export. |
| [`rust/crates/otlp-mmap-csi-driver`](rust/crates/otlp-mmap-csi-driver) | Kubernetes CSI v1 Ephemeral node plugin (`mmap-collector.otlp.io`) provisioning bounded per-pod shared-memory mounts. |
| [`rust/crates/otlp-mmap-sdk`](rust/crates/otlp-mmap-sdk) | Rust producer SDK and demo binary (`otlp-mmap-rust-demo`). |
| [`rust/crates/otlp-mmap-pybindings`](rust/crates/otlp-mmap-pybindings) | PyO3 extension exposing the Rust SDK to Python. |
| [`sdk/java`](sdk/java) | Java 25 FFM SDK, Maven build, tests, and benchmarks. |
| [`sdk/go`](sdk/go) | Pure Go SDK (`CGO_ENABLED=0`) implementing `go.opentelemetry.io/otel` providers, tests, and benchmarks. |
| [`sdk/python`](sdk/python) | Python OpenTelemetry SDK wrapping `otlp-mmap-pybindings`, pytest suite, and benchmarks. |
| [`sdk/nodejs`](sdk/nodejs) | Node.js SDK combining a C++20 N-API addon with a TypeScript `@opentelemetry/api` wrapper. |
| [`deploy/helm/otlp-mmap-collector/`](deploy/helm/otlp-mmap-collector/) | Helm chart deploying the `mmap-collector.otlp.io` CSI driver and `otlp-mmap-collector` DaemonSet. |
| [`deploy/k8s/`](deploy/k8s/) | Kustomize bundle deploying the `mmap-collector.otlp.io` CSI driver and `otlp-mmap-collector` DaemonSet. |
| [`deploy/e2e/`](deploy/e2e/) | Automated Docker chaos E2E ([`test_docker_e2e.sh`](deploy/e2e/test_docker_e2e.sh)), Kubernetes native-sidecar E2E ([`test_k8s_e2e.sh`](deploy/e2e/test_k8s_e2e.sh), [`deploy/e2e/k8s/`](deploy/e2e/k8s/)), and OTLP JSON verifier. |
| [`demos/`](demos/) | 5-language Docker Compose demo ([`demos/README.md`](demos/README.md)), single-service benchmark ([`demos/vs-pure-sdk/`](demos/vs-pure-sdk/)), and 4-pod node-daemon flood/isolation benchmark ([`demos/node-daemon/`](demos/node-daemon/)). |
| [`docs/`](docs/) | User-facing adoption, deployment, tuning, and language SDK guides. |
| [`.github/workflows/`](.github/workflows/) | CI + `kind` E2E ([`ci.yml`](.github/workflows/ci.yml)), multi-language SDK conformance & Pages publishing ([`conformance.yml`](.github/workflows/conformance.yml)), Weaver telemetry docs & Pages publishing ([`telemetry-docs.yml`](.github/workflows/telemetry-docs.yml)), container publishing ([`docker-build.yml`](.github/workflows/docker-build.yml)), one-click releases ([`release.yml`](.github/workflows/release.yml)), version bumping ([`bump-version.yml`](.github/workflows/bump-version.yml)), and security audits ([`security-audit.yml`](.github/workflows/security-audit.yml)). |

---

## Contributing, Security & License

- **Contributing**: See [`CONTRIBUTORS.md`](CONTRIBUTORS.md) for contributor guidelines, local build/test commands across all 5 languages, and pre-PR verification checks.
- **Security**: See [`SECURITY.md`](SECURITY.md) for supported versions, private vulnerability reporting, and production hardening.
- **Releasing**: See [`RELEASING.md`](RELEASING.md) for version bumps (`scripts/bump_version.py`) and cutting or verifying releases.
- **License**: Licensed under the **Apache License, Version 2.0** — see [`LICENSE.md`](LICENSE.md).
