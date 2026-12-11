# OTLP-MMAP

An open-source OpenTelemetry transport, collector, and multi-language SDK suite that uses OS-backed memory-mapped files (`mmap`) to pass telemetry between an application and a local collector.

OTLP-MMAP provides SDKs for Rust, Java, Go, Python, and Node.js alongside a Rust collector daemon (`otlp-mmap-collector`) that reads shared memory and exports over OTLP/gRPC or OTAP (OpenTelemetry with Apache Arrow). Writing telemetry to local shared memory keeps the application hot path fast, preserves committed traces and logs if the application crashes, buffers bursts during collector restarts or downstream outages, and moves aggregation, serialization, compression, and network export out of the application process.

- [User Guide](docs/README.md)
- [Why mmap?](#why-mmap)
- [Design Principles](#design-principles)
- [Architecture & Design Decisions](#architecture--design-decisions)
- [Repository Map](#repository-map)
- [Benchmark Results](#benchmark-results)
- [Try It Yourself](#try-it-yourself)

## Why mmap?

Using memory-mapped files for local telemetry export requires local shared memory and a co-located collector sidecar or node daemon. In exchange, it provides four practical benefits over in-process OTLP/gRPC export:

- **Fast local handoff**: Separate processes (and containers sharing a memory-backed volume) exchange telemetry through shared RAM pages using lock-free ring buffers and OS wakeups, avoiding TCP, HTTP, and protobuf serialization on the application thread.
- **Process-crash survivability**: If an application crashes (`SIGSEGV`, `SIGKILL`, or OOM-kill), telemetry already written to the OS-backed `mmap` file remains in kernel memory. The out-of-band `otlp-mmap-collector` drains and exports the final traces and logs after the application exits.
- **Collector-outage buffering**: If the local collector restarts or the downstream backend is unreachable, the shared ring buffers hold telemetry without blocking the application or growing its heap. Separate lanes for metrics, traces, and logs keep metric spikes from evicting traces or error logs.
- **Offloading export work**: Metric aggregation, attribute hashing, protobuf encoding, retries, and gRPC networking move out of the application process (and away from its GC heap, Python GIL, or Node.js event loop) into `otlp-mmap-collector`.

## Design Principles

The design of OTLP-MMAP is guided by the following principles:

- **Limited Persistence**: We do not require durable disk persistence, but can survive process crashes on a machine.
- **Failure-Domain Isolation**: High-volume data bursts cannot starve crash-critical signals (see [ADR-001](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)).
- **Lock-Free Concurrent Access**: We assume a model that can scale to different threading solutions across different SDK languages. We assume we can limit to one reader at a time AND we prefer lock-free concurrency to avoid slowing down high performance SDKs (See [ADR-002](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)).
- **Safe, Bounded Protocols**: Start with security from day zero—use fixed-size, bounded buffers rather than ever-growing files requiring rotation and truncation detection, and enforce strict limits to protect against corrupt writers (see [ADR-001](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md), [ADR-007](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)).
- **The SDK Makes the Decisions**: The SDK creates the `mmap` file and chooses its size and layout; the collector discovers files dynamically and adapts to what the SDK configures (see [ADR-007](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)).
- **Shared Schema (Not Self-Describing)**: An OTLP-MMAP file is not a self-describing format; producer and consumer agree on the data contract ahead of time (see [ADR-003](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md), [ADR-005](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)).
- **Focus on Performance**: Aggressively measure and optimize the protocol based on real data—such as replacing heavyweight serialization libraries like Protobuf with purpose-built codecs when benchmarks prove they are a bottleneck (see [ADR-003](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md), [ADR-005](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md), [ADR-006](design/decisions/ADR-006-multi-language-sdk-architecture.md)).
- **Out-of-Band Collector Offload**: Keep the application hot path minimal—perform only fast, bounded writes in the application and move aggregation, batching, retries, and network export into the separate collector process (see [ADR-004](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)).

---

## Architecture & Design Decisions

```text
+--------------------------------------+        +--------------------------------------+
| Application Process                  |        | Local Sidecar / Node Daemon          |
| (Rust / Java / Go / Python / Node.js)|        | otlp-mmap-collector (Rust)           |
|  - Per-thread SPSC ring shards       |        |  - Shared futex / AF_UNIX wakeup     |
|  - Shared MPSC overflow ring         |        |  - Binary & columnar decoders        |
|  - Binary dictionary & ring writer   |        |  - Metric aggregation & span assembly|
+------------------+-------------------+        +------------------^-----+-------------+
                   |  mmap + atomics + wakeup                      |     | OTLP / OTAP
                   v  (tmpfs / emptyDir: Memory)                   |     v
+------------------------------------------------------------------+  +-------------------+
| Header | Lane Directory | Metrics | Traces | Logs | Dictionary   |  | OTel Collector /  |
|        | (M, T, L)      | Rings   | Rings  | Rings|              |  | OTLP/OTAP Backend |
+------------------------------------------------------------------+  +-------------------+
```

### Specifications, Requirements & ADRs

Wire layouts, alignment rules, requirements, and architecture decisions are documented below:

| Document | Summary |
| :--- | :--- |
| **[Protocol Specification (`spec/OTLP_MMAP_SPEC.md`)](spec/OTLP_MMAP_SPEC.md)** | Normative RFC-2119 binary wire specification: layout, memory ordering, SPSC/MPSC ring buffers, record encodings, dictionary format, and wakeup protocol. |
| **[Binary Conformance Vectors (`spec/CONFORMANCE_VECTORS.md`)](spec/CONFORMANCE_VECTORS.md)** | Byte-exact hex test vectors verified across all five SDKs. |
| **[System Requirements (`design/REQUIREMENTS.md`)](design/REQUIREMENTS.md)** | Functional and non-functional requirements and verification gates. |
| **[Security Threat Model (`design/THREAT_MODEL.md`)](design/THREAT_MODEL.md)** | Trust boundaries, STRIDE analysis, shared-memory failure modes (`SIGBUS`, TOCTOU, bounds, FFI safety), and audit register. |
| **[Publishing Plan (`design/PUBLISHING_PLAN.md`)](design/PUBLISHING_PLAN.md)** | Release and distribution plan via GHCR, GitHub Releases, and GitHub Pages. |
| **[ADR-001: Failure-Domain & Crash-Loss Model](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)** | Failure-mode guarantees (`SIGKILL`, mid-write thread crash, collector outage, unexported state), initialization handshake, and security bounds. |
| **[ADR-002: Hybrid SPSC + Aeron MPSC & Shared Futex](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)** | Ring-buffer concurrency design and Linux shared `futex` wakeup mechanism. |
| **[ADR-003: Dual-Mode Binary & Columnar SoA Wire](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md)** | Rationale for immediate single-record trace/log encoding alongside columnar micro-batched metric encoding. |
| **[ADR-004: Collector Caching & Zero-Alloc Pipelines](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)** | Collector dictionary caching, metric aggregation by interned attribute sets, and burst-drain pipeline design. |
| **[ADR-005: Binary Dictionary & Memoized `start_time`](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)** | Binary dictionary format for strings, resources, scopes, metrics, and interned attribute sets, with bounded growth. |
| **[ADR-006: Multi-Language SDK & Collector Architecture](design/decisions/ADR-006-multi-language-sdk-architecture.md)** | Shared design across the Rust, Java, Go, Python, and Node.js SDKs and collector. |
| **[ADR-007: File Sizing, Cache Locality & Outage Survival](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)** | Buffer sizing tradeoffs and standard presets (`edge` 2 MiB, `standard` 8 MiB, `high_throughput` 32 MiB, `extreme` 128 MiB). |
| **[ADR-008: Docker & Kubernetes E2E Architecture](design/decisions/ADR-008-docker-and-kubernetes-e2e-architecture.md)** | Sidecar topology (`emptyDir: { medium: Memory }`, Kubernetes native sidecars) and end-to-end test scenarios. |

---

## Repository Map

| Path | Description |
| :--- | :--- |
| [`rust/crates/otlp-mmap-core`](rust/crates/otlp-mmap-core) | Core protocol library: ring buffers, shared-memory mapping, wakeups, dictionary, codecs, and Criterion benchmarks. |
| [`rust/crates/otlp-mmap-collector`](rust/crates/otlp-mmap-collector) | Multi-file Rust collector daemon (`otlp-mmap-collector`) with metric aggregation, span assembly, log collection, and OTLP/gRPC or OTAP export. |
| [`rust/crates/otlp-mmap-sdk`](rust/crates/otlp-mmap-sdk) | Rust producer SDK and demo binary (`otlp-mmap-rust-demo`). |
| [`rust/crates/otlp-mmap-pybindings`](rust/crates/otlp-mmap-pybindings) | PyO3 extension exposing the Rust SDK to Python. |
| [`sdk/java`](sdk/java) | Java SDK using the Foreign Function & Memory (FFM) API, Maven build, demo app, and benchmarks. |
| [`sdk/go`](sdk/go) | Pure Go SDK (`CGO_ENABLED=0`) implementing `go.opentelemetry.io/otel` providers, tests, and benchmarks. |
| [`sdk/python`](sdk/python) | Python OpenTelemetry SDK wrapping `otlp-mmap-pybindings`, with pytest suite, demo app, and benchmarks. |
| [`sdk/nodejs`](sdk/nodejs) | Node.js SDK combining a C++ N-API native addon with a TypeScript `@opentelemetry/api` wrapper, tests, demo, and benchmarks. |
| [`demos/`](demos/) | Five-language Docker Compose demo stack ([`docker-compose.yml`](demos/docker-compose.yml)), throughput comparison script ([`bench-compare.sh`](demos/bench-compare.sh)), and [`demos/README.md`](demos/README.md). |
| [`demos/vs-pure-sdk/`](demos/vs-pure-sdk/) | Four-language Docker benchmark comparing the official OpenTelemetry SDKs (OTLP) against OTLP-MMAP + sidecar (OTLP and OTAP) across Java, Go, Python, and Node.js ([`README.md`](demos/vs-pure-sdk/README.md), [`RESULTS.md`](demos/vs-pure-sdk/RESULTS.md), [`results.json`](demos/vs-pure-sdk/results.json), [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)). |
| [`deploy/e2e/`](deploy/e2e/) | Automated Docker E2E/chaos suite ([`test_docker_e2e.sh`](deploy/e2e/test_docker_e2e.sh)), Kubernetes native-sidecar E2E suite ([`test_k8s_e2e.sh`](deploy/e2e/test_k8s_e2e.sh)), and OTLP JSON verifier ([`verify_otlp_output.py`](deploy/e2e/verify_otlp_output.py)). |
| [`deploy/k8s/`](deploy/k8s/) | Kubernetes Kustomize manifests using native sidecars, `emptyDir: { medium: Memory }`, non-root containers, and Restricted Pod Security Standards. |
| [`.github/workflows/`](.github/workflows/) | GitHub Actions workflows for CI + `kind` E2E ([`ci.yml`](.github/workflows/ci.yml)), container image builds ([`docker-build.yml`](.github/workflows/docker-build.yml)), releases ([`release.yml`](.github/workflows/release.yml)), and security audits ([`security-audit.yml`](.github/workflows/security-audit.yml)). |
| [`completed-tasks/otlp-mmap-v2/`](completed-tasks/otlp-mmap-v2/) | Archived implementation plan ([`PLANNING.md`](completed-tasks/otlp-mmap-v2/PLANNING.md)) and phase verification reports ([`reports/`](completed-tasks/otlp-mmap-v2/reports/)). |

---

## Benchmark Results

### Traditional OTel SDK vs. OTLP-MMAP (OTLP & OTAP)

Measured across Java, Go, Python, and Node.js using [`./demos/vs-pure-sdk/run_comparison.sh --sweep`](demos/vs-pure-sdk/run_comparison.sh) on Linux (cgroup v2). All three stacks run with wire compression enabled: **OTel SDK (`OTLP+gzip`)**, **OTLP-MMAP (`OTLP+gzip`)**, and **OTLP-MMAP (`OTAP+zstd`)**. Each trial runs sequentially without CPU contention: the app container is capped at 2 vCPU / 1 GiB RAM, and the `otlp-mmap-collector` sidecar at 1 vCPU / 256 MiB RAM. Every HTTP request (50/50 `/hello` and `/fib?n=15`) emits one server span, one counter update, one histogram recording, and one trace-correlated log record. Across 72 trials (7.73M+ measured requests, 0 HTTP errors), all 24 OTAP trials delivered 100.00% of spans and logs with 0 dropped mmap frames.

See the full report in [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) (raw dataset: [`results.json`](demos/vs-pure-sdk/results.json), chart generator: [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)).

![Throughput Comparison](demos/vs-pure-sdk/charts/throughput-comparison.svg)

![CPU Comparison](demos/vs-pure-sdk/charts/cpu-comparison.svg)

![Memory Comparison](demos/vs-pure-sdk/charts/memory-comparison.svg)

![Network Bandwidth Comparison](demos/vs-pure-sdk/charts/network-comparison.svg)

#### Case 1: Sustained Load (Fixed-Rate: Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

Deltas are relative to OTel SDK (`OTLP+gzip`), shown as `OTLP / OTAP`:

| Metric | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | `0.0%` / `0.0%` | `0.0%` / `0.0%` | **`+8.8%`** / **`+8.8%`** | `0.0%` / `0.0%` | **`+2.2%`** / **`+2.2%`** |
| **Latency p99 (ms)** | **`-56.8%`** / **`-60.4%`** | **`-81.9%`** / **`-82.0%`** | **`-99.2%`** / **`-99.2%`** | **`-88.4%`** / **`-87.9%`** | **`-81.6%`** / **`-82.4%`** |
| **App CPU (%)** | **`-12.0%`** / **`-15.8%`** | **`-4.3%`** / **`-5.9%`** | **`-52.0%`** / **`-51.9%`** | **`-22.2%`**\* / **`-21.2%`**\* | **`-22.6%`** / **`-23.7%`** |
| **Total CPU (App + Sidecar %)** | `+1.4%` / **`-3.4%`** | `+20.8%` / `+15.9%` | **`-42.9%`** / **`-41.9%`** | `+18.6%`\* / `+19.1%`\* | **`-0.5%`** / **`-2.6%`** |
| **Total CPU ms / 1k req** | `+1.4%` / **`-3.5%`** | `+21.1%` / `+16.0%` | **`-47.5%`** / **`-46.6%`** | `+18.6%`\* / `+19.2%`\* | **`-1.6%`** / **`-3.7%`** |
| **Total RAM Avg (MiB)** | **`-29.3%`** / **`-42.7%`** | **`-56.2%`** / **`-52.4%`** | **`-64.5%`** / **`-65.8%`** | **`-76.1%`** / **`-76.7%`** | **`-56.5%`** / **`-59.4%`** |
| **Total Private Anon RSS (MiB)** | **`-15.0%`** / **`-15.2%`** | **`-47.2%`** / **`-40.8%`** | **`-45.7%`** / **`-45.5%`** | **`-38.4%`** / **`-39.3%`** | **`-36.6%`** / **`-35.2%`** |
| **Wire B/req (`OTAP vs MMAP-OTLP`)** | **`-12.0%`** *(83.6 → 73.6)* | **`-11.7%`** *(82.4 → 72.8)* | `+6.4%` *(89.7 → 95.5)* | **`-9.7%`** *(83.2 → 75.2)* | **`-6.8%`** |

#### Case 2: Peak Saturation Load (Max-RPS: Java c=32, Go c=32, Python c=16, Node.js c=32)

| Metric | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | **`+28.5%`** / **`+20.7%`** | **`+33.7%`**† / **`+31.7%`** | **`+119.1%`** / **`+114.8%`** | **`+45.3%`**\* / **`+42.5%`**\* | **`+56.6%`** / **`+52.4%`** |
| **Latency p99 (ms)** | **`-1.3%`** / **`-1.5%`** | **`-58.7%`** / **`-57.5%`** | **`-84.5%`** / **`-84.3%`** | **`-52.4%`**\* / **`-51.0%`**\* | **`-49.2%`** / **`-48.6%`** |
| **App CPU ms / 1k req** | **`-22.0%`** / **`-17.2%`** | **`-26.4%`** / **`-25.4%`** | **`-47.1%`** / **`-46.2%`** | **`-38.8%`**\* / **`-37.6%`**\* | **`-33.6%`** / **`-31.6%`** |
| **Total CPU ms / 1k req** | **`-7.0%`** / **`-3.8%`** | `+9.9%` / `+8.8%` | **`-42.1%`** / **`-40.9%`** | `+17.3%`\* / `+17.7%`\* | **`-5.5%`** / **`-4.5%`** |
| **App RAM Avg (MiB)** | **`-37.3%`** / **`-34.9%`** | **`-48.4%`** / **`-49.4%`** | **`-40.6%`** / **`-40.2%`** | **`-43.9%`** / **`-43.7%`** | **`-42.5%`** / **`-42.0%`** |
| **Wire B/req (`OTAP vs 100%-del. OTLP`)** | **`-11.6%`** *(82.7 → 73.1)* | **`-12.3%`**† *(82.0 → 71.9)* | **`-5.6%`** *(84.3 → 79.6)* | **`-11.2%`** *(82.2 → 73.0)* | **`-10.2%`** |

*\*Note on Node.js `pure` log delivery: Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `1,000 ms` timer tick, dropping 56.8% of logs at fixed-rate and 88.2% at saturation (skipping their export CPU and wire bytes). Both OTLP-MMAP modes delivered 100.0% of all spans and logs with 0 dropped frames.*

*†At Go saturation (~29k req/s), the 1-vCPU sidecar on `OTLP+gzip` saturated (`91.8%` CPU, `148 MiB` RAM) and dropped 8.4% of spans / 6.0% of logs. Switching the sidecar to `OTAP+zstd` reduced sidecar CPU to `85.0%` and RAM to `88.7 MiB` (`-40%`) with 0.0% drops (`727,281 / 727,281` spans and logs).*

**Takeaways:**
- **Consistent gains across all four languages:** With wire compression enabled on all stacks, OTLP-MMAP achieved +52% to +57% max throughput, -82% sustained p99 latency (-49% at saturation), -23% to -24% App CPU (-0.5% to -2.6% Total CPU including the sidecar) at fixed load, and -35% to -37% Total Private Anon RSS.
- **OTAP wire savings (apples-to-apples):** On Go at 8,000 req/s, holding the compressor identical, OTAP reduces wire bytes by **-40.5%** uncompressed (`377.1 → 224.2 B/req`), **-5.6%** under `gzip` (`82.5 → 77.9 B/req`), and **-8.8%** under `zstd` (`80.1 → 73.1 B/req`, or **-12.4%** vs `OTel SDK OTLP+gzip`). Across 4-language saturation, `OTAP+zstd` cuts wire bytes by **-10.2%** on average (`72–80 B/req`) with zero app-side impact and better sidecar headroom under high load.
- **Low sidecar overhead:** Across fixed-rate runs, `otlp-mmap-collector` in OTAP mode used 4.3–8.9 MiB avg RAM (2.6–7.3 MiB private RSS). One daemon serves all `*.otlp` files in a shared pod or node directory.

See [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) and [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) for the compression isolation matrix, raw tables, concurrency scaling data, and reproduction commands.

### Microbenchmarks & E2E Verification

Measured on Linux `x86_64` (Intel Xeon 2.20 GHz). Full reports are archived in [`completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md`](completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md) and [`completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md`](completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md):

| Benchmark / Verification Gate | Measured Result | Heap Allocs / Notes |
| :--- | ---: | :--- |
| **Collector Steady-State Audit (`zero_alloc_audit`)** | **0 allocs / 0 B** | Across 50k dict lookups + 52k metric aggregations (`CountingAllocator`, incl. atomic snapshot drain) |
| **Rust E2E Pipeline (SPSC + Columnar SoA + `ExplicitHistogram`)** | **17.56M meas/s** (`57.0 ns/row`) | **0.00 allocs/op** (single-consumer E2E ingest with atomic snapshot copy) |
| **Rust Core IPC (`SPSC` / `Aeron MPSC`, 64 B batch64)** | **29.1M / 16.3M ops/s** | `34.4 ns/op` SPSC write + atomic snapshot drain |
| **Rust Dictionary L1 Cache (`String` / `Scope` / `Resource`)** | **18.6 / 18.6 / 18.8 ns** | **0.00 allocs/op** (`53.3M–53.9M lookups/s`) |
| **Java FFM SDK (Raw SPSC / OTel Counter)** | **9.20M / 7.27M ops/s** | **0.0 B/op** (`4.02M ops/s` columnar SoA; single VMA) |
| **Go SDK (Columnar / Single-Record / OTel Counter)** | **14.3M / 8.17M / 3.97M ops/s** | **0 B/op, 0 allocs/op** (`CGO_ENABLED=0`, with `closeMu` lifecycle guard) |
| **Node.js SDK (Native SoA / OTel Counter)** | **2.29M / 558k ops/s** | C++ N-API + TypeScript |
| **Python SDK (Bound Histogram / Bound Counter)** | **1.33M / 1.13M ops/s** | GIL released (`py.detach`); `4.73M/s` Rust PRNG trace IDs |
| **Cross-Container Shared `futex` Wakeup (Docker, isolated PID NS)** | **68 µs median** (`0.064–0.082 ms`) | `woken=[1, 1, 1]` across container namespaces |
| **Producer `SIGKILL` Crash Durability (All 5 Languages)** | **0 committed events lost** | Exit `137`; `50/50` spans + `50/50` logs recovered per language |
| **3-Second Collector Restart Outage Survival (`8 MiB` Preset)** | **0 dropped frames** | `989/989` spans, metrics & logs intact (`dropped_frames=0`) |
| **Kubernetes Native-Sidecar E2E (All 5 Languages, `k3s`)** | **5/5 Services PASS** | Restricted PSS (`UID 10001`, `readOnlyRootFilesystem: true`) |

---

## Try It Yourself

> **Note:** OTLP-MMAP requires a local filesystem or memory-backed mount (`tmpfs` or Kubernetes `emptyDir: { medium: Memory }`) where `mmap` pages are shared in host RAM across processes.

### 1. Five-Language Docker Compose Demo

Runs Rust, Java, Go, Python, and Node.js producers writing into a shared `tmpfs` volume, drained by `otlp-mmap-collector` and exported via OTLP/gRPC to OpenTelemetry Collector Contrib:

```bash
docker compose -f demos/docker-compose.yml up --build

# Tear down and clean up volumes
docker compose -f demos/docker-compose.yml down -v
```

### 2. Traditional OTel SDK vs. OTLP-MMAP Benchmark

Runs sequential Docker benchmarks comparing the official OpenTelemetry SDKs (OTLP/gRPC) against OTLP-MMAP + `otlp-mmap-collector` across Java, Go, Python, and Node.js (see [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) and [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md)):

```bash
# Fixed-rate + saturation across all 4 languages (add --sweep for c = 1, 4, 16, 32 scaling):
./demos/vs-pure-sdk/run_comparison.sh --sweep

# Regenerate all four SVG benchmark charts from demos/vs-pure-sdk/results.json
python3 demos/vs-pure-sdk/generate_charts.py

# Or launch the interactive compose stack directly
docker compose -f demos/vs-pure-sdk/docker-compose.yml up --build
```

### 3. Docker E2E & Chaos Suite

Runs the four ADR-008 verification scenarios: 5-language interop, `SIGKILL` crash durability, 3-second collector restart survival, and cross-container shared `futex` wakeup latency:

```bash
./deploy/e2e/test_docker_e2e.sh
```

### 4. Kubernetes Native-Sidecar E2E Suite

Applies [`deploy/k8s/`](deploy/k8s/) Kustomize manifests to a Kubernetes cluster (`kind`, ephemeral `rancher/k3s` in Docker, or your active context with `USE_EXISTING_CONTEXT=1`) and verifies all five languages end-to-end:

```bash
./deploy/e2e/test_k8s_e2e.sh
```

### 5. Local Build & Test Commands

```bash
# Rust (core, collector, sdk)
cd rust \
  && cargo fmt --all -- --check \
  && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings \
  && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked

# Java (Maven)
cd sdk/java && mvn -B test

# Go (race detector enabled)
cd sdk/go && go vet ./... && go test -race -count=1 ./...

# Python (containerized pytest, or local pytest after maturin develop)
docker build -f sdk/python/Dockerfile -t otlp-mmap-demo-python:v2 . \
  && docker run --rm --entrypoint python otlp-mmap-demo-python:v2 -m pytest -v /app/sdk/python/tests

# Node.js
cd sdk/nodejs && npm install && npm run build && npm test
```

---

## Security & Releasing

- **Security**: See [`SECURITY.md`](SECURITY.md) for supported versions, private vulnerability reporting, and deployment hardening.
- **Releasing**: See [`RELEASING.md`](RELEASING.md) for cutting and verifying releases.

## License

Apache-2.0 — see [`LICENSE.md`](LICENSE.md).
