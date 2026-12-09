# OTLP-MMAP

An open-source OpenTelemetry transport, collector, and multi-language SDK suite that uses OS-backed memory-mapped files (`mmap`) to pass telemetry between an application and a local collector.

OTLP-MMAP provides SDKs for Rust, Java, Go, Python, and Node.js alongside a Rust collector daemon (`otlp-mmap-collector`) that reads shared memory and exports over OTLP/gRPC. Writing telemetry to local shared memory keeps the application hot path fast, preserves committed traces and logs if the application crashes, buffers bursts during collector restarts or downstream outages, and moves aggregation, serialization, and network export out of the application process.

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
                   |  mmap + atomics + wakeup                      |     | OTLP/gRPC
                   v  (tmpfs / emptyDir: Memory)                   |     v
+------------------------------------------------------------------+  +-------------------+
| Header | Lane Directory | Metrics | Traces | Logs | Dictionary   |  | OTel Collector /  |
|        | (M, T, L)      | Rings   | Rings  | Rings|              |  | OTLP Backend      |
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
| [`rust/crates/otlp-mmap-collector`](rust/crates/otlp-mmap-collector) | Multi-file Rust collector daemon (`otlp-mmap-collector`) with metric aggregation, span assembly, log collection, and OTLP/gRPC export. |
| [`rust/crates/otlp-mmap-sdk`](rust/crates/otlp-mmap-sdk) | Rust producer SDK and demo binary (`otlp-mmap-rust-demo`). |
| [`rust/crates/otlp-mmap-pybindings`](rust/crates/otlp-mmap-pybindings) | PyO3 extension exposing the Rust SDK to Python. |
| [`sdk/java`](sdk/java) | Java SDK using the Foreign Function & Memory (FFM) API, Maven build, demo app, and benchmarks. |
| [`sdk/go`](sdk/go) | Pure Go SDK (`CGO_ENABLED=0`) implementing `go.opentelemetry.io/otel` providers, tests, and benchmarks. |
| [`sdk/python`](sdk/python) | Python OpenTelemetry SDK wrapping `otlp-mmap-pybindings`, with pytest suite, demo app, and benchmarks. |
| [`sdk/nodejs`](sdk/nodejs) | Node.js SDK combining a C++ N-API native addon with a TypeScript `@opentelemetry/api` wrapper, tests, demo, and benchmarks. |
| [`demos/`](demos/) | Five-language Docker Compose demo stack ([`docker-compose.yml`](demos/docker-compose.yml)), throughput comparison script ([`bench-compare.sh`](demos/bench-compare.sh)), and [`demos/README.md`](demos/README.md). |
| [`demos/vs-pure-sdk/`](demos/vs-pure-sdk/) | Four-language Docker benchmark comparing the official OpenTelemetry SDKs (OTLP/gRPC) against OTLP-MMAP + sidecar across Java, Go, Python, and Node.js ([`README.md`](demos/vs-pure-sdk/README.md), [`RESULTS.md`](demos/vs-pure-sdk/RESULTS.md), [`results.json`](demos/vs-pure-sdk/results.json), [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)). |
| [`deploy/e2e/`](deploy/e2e/) | Automated Docker E2E/chaos suite ([`test_docker_e2e.sh`](deploy/e2e/test_docker_e2e.sh)), Kubernetes native-sidecar E2E suite ([`test_k8s_e2e.sh`](deploy/e2e/test_k8s_e2e.sh)), and OTLP JSON verifier ([`verify_otlp_output.py`](deploy/e2e/verify_otlp_output.py)). |
| [`deploy/k8s/`](deploy/k8s/) | Kubernetes Kustomize manifests using native sidecars, `emptyDir: { medium: Memory }`, non-root containers, and Restricted Pod Security Standards. |
| [`.github/workflows/`](.github/workflows/) | GitHub Actions workflows for CI + `kind` E2E ([`ci.yml`](.github/workflows/ci.yml)), container image builds ([`docker-build.yml`](.github/workflows/docker-build.yml)), releases ([`release.yml`](.github/workflows/release.yml)), and security audits ([`security-audit.yml`](.github/workflows/security-audit.yml)). |
| [`completed-tasks/otlp-mmap-v2/`](completed-tasks/otlp-mmap-v2/) | Archived implementation plan ([`PLANNING.md`](completed-tasks/otlp-mmap-v2/PLANNING.md)) and phase verification reports ([`reports/`](completed-tasks/otlp-mmap-v2/reports/)). |

---

## Benchmark Results

### Traditional OTel SDK vs. OTLP-MMAP (Docker)

Measured across Java, Go, Python, and Node.js using [`./demos/vs-pure-sdk/run_comparison.sh --sweep`](demos/vs-pure-sdk/run_comparison.sh) on Linux (cgroup v2). Each trial runs sequentially without CPU contention: the app container is capped at 2 vCPU / 1 GiB RAM, and the `otlp-mmap-collector` sidecar at 1 vCPU / 256 MiB RAM. Every HTTP request (50/50 `/hello` and `/fib?n=15`) emits one server span, one counter update, one histogram recording, and one trace-correlated log record. Across 48 trials (5.18M+ measured requests, 0 HTTP errors), OTLP-MMAP had 0.00% log drops across all 24 MMAP trials and 0 dropped mmap frames on 22 of 24 trials (99.89%–99.97% span delivery during Go saturation on the 8 MiB `standard` preset).

See the full report in [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) (raw dataset: [`results.json`](demos/vs-pure-sdk/results.json), chart generator: [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)).

![Throughput Comparison](demos/vs-pure-sdk/charts/throughput-comparison.svg)

![CPU Comparison](demos/vs-pure-sdk/charts/cpu-comparison.svg)

![Memory Comparison](demos/vs-pure-sdk/charts/memory-comparison.svg)

#### Case 1: Sustained Load (Fixed-Rate: Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

| Metric (`(mmap - pure) / pure`) | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | `0.0%` *(4,000/s)* | `0.0%` *(8,000/s)* | **`+6.4%`** *(pure fell to 328.8/s)* | `0.0%` *(2,000/s)* | **`+1.6%`** |
| **Latency p50 (ms)** | `0.0%` *(0.28 -> 0.28)* | **`-3.8%`** *(0.21 -> 0.20)* | **`-86.0%`** *(7.34 -> 1.03)* | **`-7.1%`** *(0.37 -> 0.34)* | **`-24.2%`** |
| **Latency p99 (ms)** | **`-25.8%`** *(1.48 -> 1.10)* | **`-67.4%`** *(1.70 -> 0.56)* | **`-99.2%`** *(208.10 -> 1.56)* | **`-87.1%`** *(5.83 -> 0.75)* | **`-69.9%`** |
| **App CPU (%)** | **`-11.2%`** | **`-7.2%`** | **`-54.3%`** | **`-19.9%`**\* | **`-23.1%`** |
| **Total CPU (App + Sidecar %)** | `+0.2%` | `+10.8%` | **`-46.4%`** | `+17.6%`\* | **`-4.5%`** |
| **App CPU ms / 1k req** | **`-10.6%`** | **`-7.2%`** | **`-56.9%`** | **`-19.7%`**\* | **`-23.6%`** |
| **Total CPU ms / 1k req** | `+0.9%` | `+10.8%` | **`-49.5%`** | `+17.8%`\* | **`-5.0%`** |
| **App RAM Avg (MiB)** | **`-14.1%`** | **`-54.4%`** | **`-44.5%`** | **`-45.1%`** | **`-39.5%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-8.1%`** | **`-34.8%`** | **`-39.8%`** | **`-37.9%`** | **`-30.1%`** |
| **App RAM Peak (MiB)** | **`-21.6%`** | **`-55.2%`** | **`-42.5%`** | **`-42.8%`** | **`-40.5%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-8.2%`** | **`-13.2%`** | **`-29.1%`** | **`-27.3%`** | **`-19.4%`** |
| **App Private Anon RSS (MiB)** | **`-18.8%`** | **`-62.4%`** | **`-49.9%`** | **`-47.1%`** | **`-44.5%`** |
| **Total Private Anon RSS (MiB)** | **`-14.0%`** | **`-42.0%`** | **`-47.8%`** | **`-41.6%`** | **`-36.4%`** |
| **Log Delivery (Pure / MMAP)** | `100%` / **`100%`** | `100%` / **`100%`** | `100%` / **`100%`** | `42.1%` (**57.9% drop**) / **`100%`** | **0.00% MMAP drops** |

*Sidecar footprint (fixed-rate): `2.7–6.8 MiB` avg RAM (`1.1–5.4 MiB` private anon RSS) and `5.9–21.4%` of 1 core across all 4 languages.*

#### Case 2: Peak Saturation Load (Max-RPS: Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc)

| Metric (`(mmap - pure) / pure`) | Java | Go | Python | Node.js | 4-Lang Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | **`+32.1%`** *(8,416 -> 11,119)* | **`+12.4%`** *(24,742 -> 27,822)* | **`+128.9%`** *(465 -> 1,064)* | **`+47.9%`**\* *(7,473 -> 11,052)* | **`+55.3%`** |
| **Latency p50 (ms)** | **`-7.2%`** *(1.15 -> 1.06)* | `+0.1%` *(0.95 -> 0.96)* | **`-15.0%`** *(17.15 -> 14.57)* | **`-21.5%`**\* *(3.23 -> 2.54)* | **`-10.9%`** |
| **Latency p99 (ms)** | **`-8.5%`** *(72.10 -> 65.97)* | **`-31.9%`** *(5.89 -> 4.01)* | **`-87.3%`** *(215.79 -> 27.32)* | **`-58.6%`**\* *(13.15 -> 5.44)* | **`-46.6%`** |
| **App CPU (%)** | **`-0.9%`** | **`-1.8%`** | `+16.4%` | **`-6.2%`** | `+1.9%` |
| **Total CPU (App + Sidecar %)** | `+14.7%` | `+40.8%` | `+26.0%` | `+72.8%`\* | `+38.6%` |
| **App CPU ms / 1k req** | **`-25.0%`** | **`-12.1%`** | **`-49.2%`** | **`-36.6%`**\* | **`-30.7%`** |
| **Total CPU ms / 1k req** | **`-13.1%`** | `+26.1%` | **`-45.0%`** | `+16.9%`\* | **`-3.8%`** |
| **App RAM Avg (MiB)** | **`-31.4%`** | **`-48.1%`** | **`-40.2%`** | **`-47.2%`** | **`-41.7%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-25.0%`** | **`-1.4%`** | **`-30.5%`** | **`-38.5%`** | **`-23.8%`** |
| **App RAM Peak (MiB)** | **`-40.9%`** | **`-49.3%`** | **`-38.4%`** | **`-47.4%`** | **`-44.0%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-27.2%`** | `+39.9%` | **`-16.5%`** | **`-32.8%`** | **`-9.2%`** |
| **App Private Anon RSS (MiB)** | **`-36.5%`** | **`-66.3%`** | **`-51.4%`** | **`-49.6%`** | **`-51.0%`** |
| **Total Private Anon RSS (MiB)** | **`-31.3%`** | **`-9.1%`** | **`-44.7%`** | **`-42.6%`** | **`-31.9%`** |
| **Log Delivery (Pure / MMAP)** | `100%` / **`100%`** | `100%` / **`100%`** | `100%` / **`100%`** | `11.6%` (**88.4% drop**) / **`100%`** | **99.99%+ MMAP delivery** |

*\*Note on Node.js `pure` log delivery: Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `1,000 ms` timer tick, dropping 57.9% of logs at 2,000 req/s (`20,992 / 49,892`), 88.4% at saturation (`20,992 / 181,122`), and 66.1%–84.8% across the concurrency sweep — skipping their export CPU. OTLP-MMAP delivered 100.0% of all spans and logs with 0 dropped frames.*

**Takeaways:**
- **Consistent gains across all four languages:** On average across Java, Go, Python, and Node.js, OTLP-MMAP achieved +55.3% max throughput, -69.9% sustained p99 latency (-46.6% at saturation), -23.1% App CPU (-4.5% Total CPU including the sidecar) at fixed load, and -30.1% Total RAM (-36.4% Total Private Anon RSS).
- **Java:** +32.1% max throughput (`11,119` vs `8,416 req/s`), -13.1% Total CPU ms/1k req at saturation (beating `pure` on Total CPU per request across `c = 1..32`), -25.8% sustained p99, and -14.0% to -31.3% Total Anon RSS.
- **Go:** +12.4% max throughput (`27,822` vs `24,742 req/s`), -67.4% sustained p99 (-31.9% at saturation), -12.1% App CPU ms/1k req at saturation, and -34.8% Total RAM at fixed load (with Go App Private Anon RSS flat at 9.5–9.9 MiB).
- **Python:** 2.29× max throughput (`1,064` vs `465 req/s`), -99.2% sustained p99, -46.4% Total CPU, and -39.8% Total RAM at fixed load by moving aggregation, protobuf encoding, and gRPC off the Python runtime and GIL.
- **Node.js:** +47.9% max throughput (`11,052` vs `7,473 req/s`), -87.1% sustained p99, -19.9% fixed-rate App CPU, -37.9% Total RAM, and 0.0% log drops (versus 57.9%–88.4% drops in `@opentelemetry/sdk-logs`).
- **Low sidecar overhead:** `otlp-mmap-collector` used 2.7–6.8 MiB avg RAM (1.1–5.4 MiB private RSS) across fixed-rate runs and 18.1 MiB at 27,822 req/s Go saturation. One daemon serves all `*.otlp` files in a shared pod or node directory.

See [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md) and [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) for raw tables, concurrency scaling data, optimization history, and reproduction commands.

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

# Regenerate all three SVG benchmark charts from demos/vs-pure-sdk/results.json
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

## License

Apache-2.0 — see [`LICENSE.md`](LICENSE.md).
