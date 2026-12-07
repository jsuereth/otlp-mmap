# OTLP-MMAP (Protocol v2)

An open-source OpenTelemetry transport and polyglot SDK/collector suite using **OS-backed Memory-Mapped Files (`mmap`)** as a local, out-of-band transport mechanism between an observed application and a local telemetry collector.

**OTLP-MMAP v2** is a clean-slate binary protocol (`magic = "OTLPMMP2"`, `version = 2`) and 5-language implementation (**Rust, Java 22+ FFM, Go, Python PyO3, Node.js C++20 N-API**) engineered for **zero steady-state heap allocations**, **multi-million ops/sec**, **~77 µs cross-container shared-`futex` wakeup**, **7×–26× higher collector-outage survival density**, and **zero-transposition export to OTLP/gRPC & OTAP (Apache Arrow)**.

- [Why mmap?](#why-mmap)
- [Design Principles](#design-principles)
- [Architecture & Design Decisions (ADRs)](#architecture--design-decisions-adrs)
- [Repository & Code Map](#repository--code-map)
- [Results: Traditional OTel SDK vs. OTLP-MMAP v2 & Microbenchmarks](#results-traditional-otel-sdk-vs-otlp-mmap-v2--microbenchmarks)
- [Try It Yourself](#try-it-yourself)

---

## Why mmap?

Using memory-mapped files for local telemetry export has real tradeoffs (it requires local shared memory / `tmpfs` and a co-located sidecar or node agent), but it unlocks four major advantages over in-process OTLP/gRPC export:

- **Shared-Memory Concurrency Primitives**: An OS-backed `mmap` region lets separate processes (and separate Kubernetes containers sharing an `emptyDir: { medium: Memory }` volume) communicate directly over shared RAM pages using lock-free atomics and Linux shared `futex` wakeups — with zero TCP/HTTP serialization overhead on the application thread.
- **Airplane "Black Box" Process-Crash Durability**: If the observed application dies abruptly (`SIGSEGV`, `SIGKILL`, or OOM-kill), every telemetry record already committed into the OS-backed `mmap` file survives in kernel memory. Just like a flight data recorder on an airplane, the out-of-band `otlp-mmap-collector` drains and exports the application's final traces and logs *after* the process is gone.
- **Collector-Outage Shock Absorption**: If the local collector crashes, restarts, or faces a downstream network outage, the shared ring buffers absorb seconds to minutes of telemetry without blocking the application or triggering in-process memory spikes. Separate signal lanes ensure metric storms can never evict crash-diagnostic traces or error logs.
- **Offloading Heavy Telemetry Work Off the Hot Path**: Metric aggregation, attribute hashing, protobuf encoding, compression, retry loops, and gRPC networking all move out of the application process (and out of its GC heap / Python GIL / Node.js event loop) into the single Rust `otlp-mmap-collector` daemon.

---

## Design Principles

OTLP-MMAP v2 evolves the core principles from our initial prototype into strict, auditable protocol guarantees:

- **Limited Persistence & Failure-Domain Isolation**: We do not require durable disk persistence (shared `tmpfs` / Kubernetes `emptyDir: { medium: Memory }` gives zero disk I/O latency while surviving independent crashes of either the application or the collector; disk backing remains optional for node-reboot survival). Metrics (`1`), Traces (`2`), and Logs (`3`) live in **three signal-isolated lanes** so high-volume metric bursts cannot starve crash-critical traces or logs ([ADR-001](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)).
- **Lock-Free Concurrent Access (Hybrid SPSC + Aeron MPSC)**: We assume 1+ producer threads and at most 1 consumer per file. Each lane pairs zero-CAS per-thread **SPSC byte-stream shards** (`128 B` header, zero `memset`, zero Head-of-Line crash stalls) with a shared **Aeron-style MPSC overflow shard** (`192 B` header, 2-phase negative-length tombstone crash recovery, L1-hot batch zeroing) that transparently handles Java Virtual Threads, Go goroutines, full-shard spill, or minimal `S = 0` pure-MPSC deployments — coordinated by a single global shared `futex` / `AF_UNIX` wakeup doorbell ([ADR-002](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)).
- **Bounded Security-Boundary Buffers & Zero Dictionary Spilling**: Rings use fixed power-of-two byte-stream capacities rather than ever-growing log files requiring rotation and truncation detection. Every reader and writer enforces hard shared-memory security limits: `max_frame_size <= min(shard_caps) / 8`, columnar `row_count <= 256` and `total_attrs <= 4096`, recursive TLV nesting depth `<= 64`, bounded `max_dict_bytes` with clean `file_generation` rotation, and **zero unbounded dictionary spilling** for oversized frames.
- **SDK-Driven Layout & Sizing Presets**: The SDK creates the `mmap` file, selects a sizing preset (`Edge 2 MiB`, `Standard 8 MiB` default, `High-Throughput 32 MiB`, or `Extreme 128 MiB`), and publishes layout metadata via an atomic `INIT -> ACTIVE -> DRAINING -> CLOSED` lifecycle handshake that eliminates initialization races. The `otlp-mmap-collector` discovers files dynamically and adapts automatically to the SDK's lane layout and codecs ([ADR-007](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)).
- **Shared Non-Self-Describing Binary Contract (Zero Protobuf on the MMap Wire)**: An OTLP-MMAP file is *not* a self-describing format; producer and consumer share a strict little-endian binary contract with **zero `prost`, `protobuf`, or `protoc` dependencies** across all 5 SDKs. Every frame carries an 8-byte envelope selecting either **Codec `0x01`** (crash-immediate single-record binary, 0 committed events lost on `SIGKILL`) or **Codec `0x02`** (naturally aligned Columnar SoA micro-batches ready for Apache Arrow / OTAP), backed by pure binary **Dictionary v2** with `AttributeSet` interning and memoized `start_time_unix_nano` ([ADR-003](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md), [ADR-005](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)).
- **Out-of-Band Collector Offload**: Application threads perform only fast, bounded writes into shared RAM. `otlp-mmap-collector` handles wait-free L1/L2 dictionary caching (~20 ns, 0 allocs), zero-allocation metric aggregation (O(1) `attr_set_ref` fast path + stack-probed fallback), span lifecycle reconstruction, log batching, and downstream OTLP/gRPC (and Arrow/OTAP-ready) export ([ADR-004](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)).

---

## Architecture & Design Decisions (ADRs)

```text
+------------------------------------------+        +------------------------------------------+
| Application Process (Rust / Java / Go /  |        | Local Sidecar / Node Daemon              |
|   Python PyO3 / Node.js C++20 N-API)     |        | otlp-mmap-collector (Rust)               |
|  - Threads 1..S -> SPSC Byte Shards      |        |  - Shared Futex / AF_UNIX Wakeup         |
|  - VT / Goroutines / Spill -> Aeron MPSC |        |  - Zero-Copy 0x01 & 0x02 SoA Decoders    |
|  - Codec 0x01 (Traces/Logs) & 0x02 (SoA) |        |  - Wait-Free L1/L2 Dict Cache + 0-Alloc  |
|  - Zero Protobuf on MMap Wire            |        |    Metric Aggregator & Span Assembler    |
+--------------------+---------------------+        +--------------------^-----+---------------+
                     |  mmap + atomic Acq/Rel + shared futex             |     | OTLP/gRPC
                     v          (tmpfs / emptyDir: Memory)               |     | (or OTAP/Arrow)
+------------------------------------------------------------------------+     v
| Header (256B) | Lane Dir (192B) | Metrics | Traces | Logs | Dict v2 |   +--------------------+
| magic=OTLPMMP2| 3 x 64B Lanes   | SPSC+MP | SPSC+MP| SPSC+| Pure Bin|   | OTel Collector /   |
| state+futex   | 1=M, 2=T, 3=L   | (0x02)  | (0x01) | (0x01)| 5 Kinds |   | Backend Receiver   |
+---------------------------------------------------------------------+   +--------------------+
```

### Normative Specifications, Requirements & ADRs

All wire layouts, alignment rules, and empirical prototype findings from prior research branches (`perf/baseline`, `perf/ipc-prototypes`, `perf/wire-prototypes`, and `perf/collector-prototypes` — kept strictly in git history so `v2` remains clean-slate) are documented below:

| Document | Summary |
| :--- | :--- |
| **[Protocol Specification (`spec/OTLP_MMAP_SPEC.md`)](spec/OTLP_MMAP_SPEC.md)** | Normative RFC-2119 binary protocol specification (`version = 2`, `magic = "OTLPMMP2"`): exact byte offsets, atomic memory orderings, hybrid SPSC/MPSC algorithms, Codec `0x01` & `0x02`, Dictionary v2, and wakeup protocol. |
| **[Binary Conformance Vectors (`spec/CONFORMANCE_VECTORS.md`)](spec/CONFORMANCE_VECTORS.md)** | Byte-exact hex test vectors (Header, Lane Directory, Dictionary v2 entries, TLV attributes, Codec `0x01`, and Codec `0x02` SoA) enforced across all 5 SDK languages. |
| **[System Requirements (`design/REQUIREMENTS.md`)](design/REQUIREMENTS.md)** | Functional (FR-1..FR-6) and Non-Functional (NFR-1..NFR-8) requirements, v1 bottleneck diagnosis, and quantitative verification gates. |
| **[ADR-001: Failure-Domain & Crash-Loss Model](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)** | Formal 4-failure-mode guarantee table (`SIGKILL`, mid-write thread crash, collector outage, unexported state), `producer_state` init handshake, and hard security bounds. |
| **[ADR-002: Hybrid SPSC + Aeron MPSC & Shared Futex](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)** | Records empirical benchmarks from `perf/ipc-prototypes` (Proto A/B/C/D vs `perf/baseline`) justifying hybrid SPSC+MPSC byte-stream shards (`48–63.6M/s`, `7.1×–12.8×` density) and Linux shared `futex` wakeup (`~55 µs` @ `0.013%` idle CPU). |
| **[ADR-003: Dual-Mode Binary (`0x01`) & Columnar SoA (`0x02`)](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md)** | Records empirical benchmarks from `perf/wire-prototypes` (Proto A/B1/B2/C vs `prost`) justifying crash-immediate Codec `0x01` and Arrow/OTAP-ready Codec `0x02` SoA (`0 / 0` allocs, `6.5×–10.3×` faster encode, up to `-49.6%` wire size). |
| **[ADR-004: Collector Caching & Zero-Alloc Pipelines](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)** | Records incremental Opt 1–3 benchmarks from `perf/collector-prototypes` justifying wait-free L1/L2 dictionary caching (`~20 ns`, `0` allocs), O(1) `attr_set_ref` metric aggregation, and burst-drain pipelines. |
| **[ADR-005: Pure Binary Dictionary v2 & Memoized `start_time`](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)** | Eliminates protobuf from the dictionary (`String`, `Resource`, `InstrumentationScope`, `MetricRef`, `AttributeSet`), adds `AttributeSet` interning (`~18–22 B/row` warm metrics), memoizes `start_time_unix_nano`, and bounds growth via `max_dict_bytes`. |
| **[ADR-006: Multi-Language SDK & Collector Architecture](design/decisions/ADR-006-multi-language-sdk-architecture.md)** | Architecture for all 5 byte-interoperable SDKs: Rust, pure Java 22+ FFM (zero Scala, 1 VMA), pure Go (zero cgo), Python PyO3 (GIL-releasing + fast PRNG), and Node.js C++20 N-API + TypeScript. |
| **[ADR-007: File Sizing, Cache Locality & Outage Survival](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)** | Decouples L2-hot working set (`4–32 KiB`) from multi-second outage survival (`7×–26×` density vs v1) and defines the 4 standard presets (`Edge 2 MiB`, `Standard 8 MiB`, `High-Throughput 32 MiB`, `Extreme 128 MiB`). |
| **[ADR-008: Docker & Kubernetes E2E Architecture](design/decisions/ADR-008-docker-and-kubernetes-e2e-architecture.md)** | Sidecar Pod topology (`emptyDir: { medium: Memory }`, K8s 1.29+ native sidecars, cross-namespace shared `futex`) and the 4 mandatory chaos/interop E2E scenarios. |

---

## Repository & Code Map

| Path | Description |
| :--- | :--- |
| [`rust/crates/otlp-mmap-core`](rust/crates/otlp-mmap-core) | Pure-binary protocol core (`#![deny(unsafe_code)]` on all codecs, dictionary, and ring logic; `unsafe` isolated to `shm.rs`): Header, Lane Directory, SPSC/Aeron MPSC rings, shared `futex`/`AF_UNIX` wakeup, Dictionary v2, Codec `0x01`/`0x02`, and Criterion benches. |
| [`rust/crates/otlp-mmap-collector`](rust/crates/otlp-mmap-collector) | Multi-file watching Rust daemon (`otlp-mmap-collector`): synchronous burst drain, wait-free L1/L2 dictionary cache, zero-alloc `MetricStorage` (Gauge/Sum/ExplicitHistogram/ExponentialHistogram/Summary + Exemplars), `ActiveSpans`, `EventCollector`, OTLP/gRPC exporter, and `CountingAllocator` zero-alloc audit. |
| [`rust/crates/otlp-mmap-sdk`](rust/crates/otlp-mmap-sdk) | Native Rust producer SDK (`OtlpMmapSdk`) with sizing presets, thread-local SPSC leasing + MPSC spill, `AttributeSet` interning, Codec `0x01`/`0x02` writers, and `otlp-mmap-rust-demo`. |
| [`rust/crates/otlp-mmap-pybindings`](rust/crates/otlp-mmap-pybindings) | PyO3 native extension exposing `otlp-mmap-core`/`otlp-mmap-sdk` to Python 3.13/3.14 with GIL release (`py.detach`) and fast Rust xorshift64\* trace/span ID generation. |
| [`sdk/java`](sdk/java) | Pure Java 22+ (tested on JDK 25) FFM `MemorySegment` + `VarHandle` SDK (zero Scala, zero protobuf, single `FileChannel.map` VMA, Virtual Thread MPSC routing, Linux FFM `SYS_futex`), Maven build, demo app, and `MmapBenchmark`. |
| [`sdk/go`](sdk/go) | Pure Go (`CGO_ENABLED=0`, zero protobuf) SDK over `unix.Mmap` + `sync/atomic`, `sync.Pool` SPSC + Aeron MPSC, Linux `SYS_FUTEX`, idiomatic `go.opentelemetry.io/otel` providers, race tests, and zero-alloc benchmarks. |
| [`sdk/python`](sdk/python) | Python OpenTelemetry SDK (`MmapTracerProvider`, `MmapMeterProvider`, `MmapLoggerProvider`) wrapping `otlp-mmap-pybindings`, with pytest conformance suite, demo app, and benchmarks. |
| [`sdk/nodejs`](sdk/nodejs) | Zero-dependency C++20 N-API native addon (`-std=c++20 -Wall -Wextra -Werror`) + strict TypeScript `@opentelemetry/api`-compatible SDK (`worker_threads` MPSC support, `.unref()` timers, tests, demo, benchmarks). |
| [`demos/`](demos/) | Interactive 5-language polyglot Docker Compose stack ([`demos/docker-compose.yml`](demos/docker-compose.yml)), cross-language throughput runner ([`demos/bench-compare.sh`](demos/bench-compare.sh)), and [`demos/README.md`](demos/README.md). |
| [`demos/vs-pure-sdk/`](demos/vs-pure-sdk/) | Reproducible 4-language Docker head-to-head benchmark comparing **Traditional OTel SDK (OTLP/gRPC)** vs **OTLP-MMAP v2 SDK + sidecar** across Java 25, Go 1.26, Python 3.14, and Node.js 24 ([`README.md`](demos/vs-pure-sdk/README.md), [`RESULTS.md`](demos/vs-pure-sdk/RESULTS.md), [`results.json`](demos/vs-pure-sdk/results.json), [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)). |
| [`deploy/e2e/`](deploy/e2e/) | Automated 4-scenario Docker E2E/chaos suite ([`test_docker_e2e.sh`](deploy/e2e/test_docker_e2e.sh)), live Kubernetes native-sidecar E2E suite ([`test_k8s_e2e.sh`](deploy/e2e/test_k8s_e2e.sh)), and OTLP JSON verifier ([`verify_otlp_output.py`](deploy/e2e/verify_otlp_output.py)). |
| [`deploy/k8s/`](deploy/k8s/) | Production-hardened Kubernetes Kustomize manifests (K8s 1.29+ native sidecars, `emptyDir: { medium: Memory }`, non-root UID `10001`, `readOnlyRootFilesystem: true`, Restricted PSS). |
| [`.github/workflows/`](.github/workflows/) | SHA-pinned GitHub Actions workflows for polyglot CI + Docker/Kubernetes `kind` E2E ([`ci.yml`](.github/workflows/ci.yml)), GHCR provenance/SBOM image builds ([`docker-build.yml`](.github/workflows/docker-build.yml)), and SLSA security audits ([`security-audit.yml`](.github/workflows/security-audit.yml)). |
| [`completed-tasks/otlp-mmap-v2/`](completed-tasks/otlp-mmap-v2/) | Archived implementation plan ([`PLANNING.md`](completed-tasks/otlp-mmap-v2/PLANNING.md)) and phase-by-phase verification & benchmark reports ([`reports/`](completed-tasks/otlp-mmap-v2/reports/)). |

---

## Results: Traditional OTel SDK vs. OTLP-MMAP v2 & Microbenchmarks

### 1. Head-to-Head Docker Comparison: Traditional OTel SDK (OTLP/gRPC) vs. OTLP-MMAP v2

Measured live across **4 languages (Java 25, Go 1.26, Python 3.14, Node.js 24)** via [`./demos/vs-pure-sdk/run_comparison.sh`](demos/vs-pure-sdk/run_comparison.sh) on Linux cgroup v2 (`--cpus=2 --memory=1g` app container, `--cpus=1 --memory=256m` `otlp-mmap-collector` sidecar, 5 s warmup + 20 s measured sequentially with zero CPU contention, plus a Go `c = 1, 4, 16, 32` concurrency sweep). Every HTTP request (50/50 `/hello` and `/fib?n=15`) emits **1 Server Span** (attributes + event), **1 Counter**, **1 Histogram**, and **1 trace-correlated Log**; **0 HTTP errors** across **2.29M+ measured requests** (**2.8M+ incl. warmup**), **0 dropped mmap frames** on 7 of 8 20s trials & all 4 concurrency-sweep trials (`99.89%` span / `100.0%` log delivery at 30,260 req/s Go saturation on the 8 MiB `standard` preset), and **verified downstream OTel Collector telemetry ingestion** on every trial.

> **Full Report, Concurrency Scaling Table, Raw Trials & Methodology:** **[Performance Comparison Report (`demos/vs-pure-sdk/RESULTS.md`)](demos/vs-pure-sdk/RESULTS.md)** · Raw Dataset: [`results.json`](demos/vs-pure-sdk/results.json) · Chart Generator: [`generate_charts.py`](demos/vs-pure-sdk/generate_charts.py)

![Throughput Comparison](demos/vs-pure-sdk/charts/throughput-comparison.svg)

![CPU Comparison](demos/vs-pure-sdk/charts/cpu-comparison.svg)

![Memory Comparison](demos/vs-pure-sdk/charts/memory-comparison.svg)

#### Case 1: Sustained Production Load (Fixed-Rate: Java 4,000, Go 8,000, Python 350, Node.js 2,000 req/s)

| Metric (`(mmap - pure) / pure`) | Java 25 | Go 1.26 | Python 3.14 | Node.js 24 | 4-Lang Overall Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | `0.0%` *(4,000/s)* | `0.0%` *(8,000/s)* | **`+9.5%`** *(pure fell to 319/s)* | `0.0%` *(2,000/s)* | **`+2.4%`** |
| **Latency p50 (ms)** | `+2.5%` *(0.28 -> 0.29)* | **`-1.9%`** *(0.21 -> 0.20)* | **`-85.2%`** *(7.15 -> 1.06)* | `+15.7%` *(0.38 -> 0.44)* | **`-17.2%`** |
| **Latency p99 (ms)** | **`-32.7%`** *(1.62 -> 1.09)* | **`-61.5%`** *(1.69 -> 0.65)* | **`-99.2%`** *(208.61 -> 1.59)* | **`-74.3%`** *(6.30 -> 1.62)* | **`-66.9%`** |
| **App CPU (%)** | **`-1.0%`** | **`-6.2%`** | **`-54.0%`** | `+7.6%`\* | **`-13.4%`** |
| **Total CPU (App + Sidecar %)** | `+10.2%` | `+12.7%` | **`-46.0%`** | `+37.0%`\* | `+3.5%` |
| **App CPU ms / 1k req** | **`-0.9%`** | **`-6.1%`** | **`-58.9%`** | `+9.7%`\* | **`-14.0%`** |
| **Total CPU ms / 1k req** | `+10.3%` | `+12.9%` | **`-51.8%`** | `+39.6%`\* | `+2.8%` |
| **App RAM Avg (MiB)** | **`-12.3%`** | **`-58.9%`** | **`-43.4%`** | **`-32.5%`** | **`-36.8%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-8.4%`** | **`-42.6%`** | **`-38.8%`** | **`-29.0%`** | **`-29.7%`** |
| **App RAM Peak (MiB)** | **`-13.8%`** | **`-58.0%`** | **`-41.3%`** | **`-30.5%`** | **`-35.9%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-6.8%`** | **`-31.3%`** | **`-27.7%`** | **`-21.8%`** | **`-21.9%`** |
| **App Private Anon RSS (MiB)** | **`-18.0%`** | **`-64.3%`** | **`-49.3%`** | **`-33.4%`** | **`-41.2%`** |
| **Total Private Anon RSS (MiB)** | **`-15.2%`** | **`-47.3%`** | **`-47.4%`** | **`-31.7%`** | **`-35.4%`** |

*Sidecar footprint (fixed-rate): `2.6–6.2 MiB` avg RAM (`1.0–4.6 MiB` private anon RSS) and `6.1–22.4%` of 1 core across all 4 languages.*

#### Case 2: Peak Saturation Load (Max-RPS: Java 32 conc, Go 32 conc, Python 16 conc, Node.js 32 conc)

| Metric (`(mmap - pure) / pure`) | Java 25 | Go 1.26 | Python 3.14 | Node.js 24 | 4-Lang Overall Avg |
| :--- | ---: | ---: | ---: | ---: | ---: |
| **Throughput (req/s)** | `-16.0%` *(8,927 -> 7,495)* | **`+24.1%`** *(24,375 -> 30,260)* | **`+122.3%`** *(469 -> 1,043)* | `-29.0%`\* *(8,174 -> 5,799)* | **`+25.4%`** |
| **Latency p50 (ms)** | `+0.1%` *(1.13 -> 1.13)* | **`-6.0%`** *(0.97 -> 0.91)* | **`-13.0%`** *(17.13 -> 14.90)* | `+62.6%`\* *(3.09 -> 5.03)* | `+10.9%` |
| **Latency p99 (ms)** | `+7.5%` *(70.71 -> 76.03)* | **`-46.1%`** *(5.85 -> 3.15)* | **`-84.8%`** *(183.35 -> 27.94)* | **`-11.5%`** *(10.56 -> 9.34)* | **`-33.7%`** |
| **App CPU (%)** | `+0.3%` | **`-1.9%`** | `+16.1%` | **`-4.6%`** | `+2.5%` |
| **Total CPU (App + Sidecar %)** | `+10.5%` | `+41.1%` | `+25.8%` | `+22.6%` | `+25.0%` |
| **App CPU ms / 1k req** | `+19.6%` | **`-20.8%`** | **`-47.9%`** | `+34.4%`\* | **`-3.7%`** |
| **Total CPU ms / 1k req** | `+31.9%` | `+13.9%` | **`-43.5%`** | `+72.8%`\* | `+18.8%` |
| **App RAM Avg (MiB)** | **`-32.7%`** | **`-46.5%`** | **`-41.2%`** | **`-29.0%`** | **`-37.4%`** |
| **Total RAM Avg (App + Sidecar MiB)** | **`-28.0%`** | **`-7.4%`** | **`-36.0%`** | **`-25.4%`** | **`-24.2%`** |
| **App RAM Peak (MiB)** | **`-37.4%`** | **`-49.3%`** | **`-39.6%`** | **`-28.9%`** | **`-38.8%`** |
| **Total RAM Peak (App + Sidecar MiB)** | **`-28.6%`** | `+26.9%` | **`-26.8%`** | **`-20.3%`** | **`-12.2%`** |
| **App Private Anon RSS (MiB)** | **`-40.0%`** | **`-65.5%`** | **`-51.4%`** | **`-30.6%`** | **`-46.9%`** |
| **Total Private Anon RSS (MiB)** | **`-36.6%`** | **`-19.5%`** | **`-49.1%`** | **`-28.7%`** | **`-33.5%`** |

*\*Note on Node.js 24 `pure` log delivery: Upstream `@opentelemetry/sdk-logs@0.202.0`'s `BatchLogRecordProcessor` only flushes one 512-record batch per `1,000 ms` timer tick, silently dropping **58%** of logs at 2,000 req/s (`21,029 / 50,000`) and **89%** at saturation (`20,992 / ~204,000`) and skipping their serialization/export CPU. OTLP-MMAP v2 delivered **100.0%** of all spans and logs with **0 dropped frames**.*

**Honest Engineering Takeaways:**
- **Go 1.26 (dramatic win across throughput, p99 latency, App CPU & RAM):** Eliminating `google.golang.org/grpc` + Protobuf heap churn yields **`+24.1%` max throughput** (`30,260` vs `24,375 req/s`), **`-61.5%` sustained p99** (`0.65` vs `1.69 ms`), **`-46.1%` saturation p99**, **`-20.8%` App CPU ms/1k req**, **`-58.9%` App RAM (`-42.6%` Total RAM)** at 8,000 req/s, and **`+13.7%` to `+21.6%` higher RPS with `-11%` to `-38%` lower Total RAM** across all concurrency levels (`c = 1..32`, 0 drops).
- **Python 3.14 (decisive win across every metric, including sidecar total):** Offloading SDK aggregation, protobuf encoding, and `grpcio` out of the Python runtime & GIL delivers **`2.22×` max throughput (`+122.3%`)**, **`131×` lower p99 latency at 350 req/s (`-99.2%`, `208.6 -> 1.59 ms`)**, **`-46.0%` Total CPU** (`-54.0%` App CPU), and **`-38.8%` Total RAM** (`-43.4%` App RAM).
- **Java 25 (lower RAM, lower sustained p99 & crash durability vs. peak saturation CPU):** Under sustained load (`4,000 req/s`), OTLP-MMAP v2 cuts p99 latency by **`-32.7%`** (`1.09` vs `1.62 ms`), App CPU by **`-1.0%`**, and Total RAM by **`-8.4%`** (`-12.3%` App RAM, `-18.0%` App Private Anon RSS) with `+10.2%` Total CPU from the sidecar. Under 100% 2-vCPU saturation against HotSpot C2's in-memory `BatchSpanProcessor`, synchronous crash-immediate Codec `0x01` commits trade `-16.0%` peak RPS for **`-32.7%` App RAM (`-28.0%` Total RAM)**, **`-40.0%` App Private Anon RSS**, and **zero-loss `SIGKILL`/OOM crash durability**.
- **Node.js 24 (`-74.3%` sustained p99, `-29.0%` Total RAM & 100% delivery vs. N-API crossing cost at saturation):** Removing `@grpc/grpc-js` and JS Protobuf cuts sustained p99 by **`-74.3%`** (`1.62` vs `6.30 ms`) and Total RAM by **`-29.0%`** (`-32.5%` App RAM) while delivering **100% of logs** (vs `89%` silent drops in `pure`). At saturation, 7 separate V8 -> C++ N-API boundary crossings per request trade `-29.0%` raw RPS (batching JS span mutations until `span.end()` is a clear future optimization).
- **Tiny, amortizable sidecar:** `otlp-mmap-collector` uses just **`2.6–6.2 MiB` avg RAM** (`1.0–4.6 MiB` private RSS) across all fixed-rate runs (and only `15.0 MiB` at `30,260 req/s` Go saturation), and a single daemon serves all `*.otlp` files in a shared pod/node directory.

See the complete **[Performance Comparison Report (`demos/vs-pure-sdk/RESULTS.md`)](demos/vs-pure-sdk/RESULTS.md)** and runner guide ([`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md)) for full raw tables, Go concurrency scaling data, and reproduction commands.

### 2. Microbenchmarks, Zero-Allocation Audit & Container E2E Verification

Verified on Linux `x86_64` (Intel Xeon 2.20 GHz) — full details in [`completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md`](completed-tasks/otlp-mmap-v2/reports/task_7_1_perf_and_alloc_verification.md) and [`completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md`](completed-tasks/otlp-mmap-v2/reports/task_8_docker_k8s_e2e_and_ci.md):

| Benchmark / Verification Gate | Measured Result | Heap Allocs / Notes |
| :--- | ---: | :--- |
| **Collector Steady-State Audit (`zero_alloc_audit`)** | **0 allocs / 0 B** | Across 50k dict lookups + 52k metric aggregations (`CountingAllocator`) |
| **Rust E2E Pipeline (`SPSC` + `0x02` SoA + `ExplicitHistogram` Agg)** | **18.1M meas/s** (`55.2 ns/row`) | **0.00 allocs/op** (single-consumer E2E ingest) |
| **Rust Core IPC (`SPSC` / `Aeron MPSC`, 64 B batch64)** | **40.0M / 19.5M ops/s** | `25.0 ns/op` SPSC write+drain |
| **Rust Dictionary v2 L1 Cache (`String` / `Scope` / `Resource`)** | **18.8 / 19.0 / 22.9 ns** | **0.00 allocs/op** (`43.6M–53.3M lookups/s`) |
| **Java 25 FFM SDK (`Raw SPSC 0x01` / `OTel Counter 0x01`)** | **9.20M / 7.27M ops/s** | **0.0 B/op** (`4.02M ops/s` on `0x02` SoA; single VMA) |
| **Go Native SDK (`Codec 0x02` / `Codec 0x01` / `OTel Counter`)** | **9.79M / 3.73M / 1.21M ops/s** | **0 B/op, 0 allocs/op** (`CGO_ENABLED=0`) |
| **Node.js SDK (`Native 0x02 SoA` / `OTel Counter`)** | **2.29M / 558k ops/s** | C++20 N-API + TypeScript |
| **Python PyO3 SDK (`Bound Histogram` / `Bound Counter` `0x02`)** | **1.33M / 1.13M ops/s** | GIL released (`py.detach`); `4.73M/s` Rust PRNG trace IDs |
| **Cross-Container Shared `futex` Wakeup (Docker, isolated PID NS)** | **77 µs median** (`0.065–0.080 ms`) | `woken=[1, 1, 1]` across container namespaces |
| **Producer `SIGKILL` Crash Durability (All 5 Languages)** | **0 committed events lost** | Exit `137`; `50/50` spans + `50/50` logs recovered per language |
| **3-Second Collector Restart Outage Survival (`8 MiB` Preset)** | **0 dropped frames** | `989/989` spans, metrics & logs intact (`dropped_frames=0`) |
| **Live Kubernetes Native-Sidecar E2E (All 5 Languages, `k3s`)** | **5/5 Services 100% PASS** | Restricted PSS (`UID 10001`, `readOnlyRootFilesystem: true`) |

---

## Try It Yourself

> **Note:** OTLP-MMAP requires a local filesystem or memory-backed mount (`tmpfs` / Kubernetes `emptyDir: { medium: Memory }`) where `mmap` pages are shared in host RAM across processes.

### 1. Polyglot 5-Language Docker Compose Demo

Runs Rust, Java 25, Go, Python 3.14, and Node.js 24 producers simultaneously writing into a shared `tmpfs` volume, drained by `otlp-mmap-collector` and exported via OTLP/gRPC to OpenTelemetry Collector Contrib:

```bash
docker compose -f demos/docker-compose.yml up --build

# Tear down and clean up volumes
docker compose -f demos/docker-compose.yml down -v
```

### 2. Head-to-Head Traditional OTel SDK vs. OTLP-MMAP v2 Benchmark

Runs controlled, sequential Docker benchmarks comparing official Traditional OTel SDK (OTLP/gRPC batching) against OTLP-MMAP v2 + `otlp-mmap-collector` sidecar across Java 25, Go 1.26, Python 3.14, and Node.js 24 (see [`demos/vs-pure-sdk/README.md`](demos/vs-pure-sdk/README.md) and [`demos/vs-pure-sdk/RESULTS.md`](demos/vs-pure-sdk/RESULTS.md)):

```bash
./demos/vs-pure-sdk/run_comparison.sh

# Regenerate all three SVG benchmark charts from demos/vs-pure-sdk/results.json
python3 demos/vs-pure-sdk/generate_charts.py

# Or launch the interactive compose stack directly
docker compose -f demos/vs-pure-sdk/docker-compose.yml up --build
```

### 3. Automated 5-Language Docker E2E & Chaos Suite

Executes all 4 ADR-008 verification scenarios (**5-language interop**, **`SIGKILL` 0-loss durability**, **3-second collector restart outage survival**, and **cross-container shared `futex` wakeup latency**):

```bash
./deploy/e2e/test_docker_e2e.sh
```

### 4. Live Kubernetes Native-Sidecar E2E Suite

Applies [`deploy/k8s/`](deploy/k8s/) Kustomize manifests to a real Kubernetes cluster (`kind`, ephemeral `rancher/k3s` in Docker, or your active context with `USE_EXISTING_CONTEXT=1`) and verifies all 5 languages end-to-end:

```bash
./deploy/e2e/test_k8s_e2e.sh
```

### 5. Local Per-Language Build & Test Commands

```bash
# Rust (core, collector, sdk — zero warnings, fmt, clippy, unit + integration + zero-alloc audit)
cd rust \
  && cargo fmt --all -- --check \
  && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings \
  && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked

# Java (JDK 25 FFM — Maven, -Xlint:all -Werror)
cd sdk/java && mvn -B test

# Go (pure Go, zero cgo, race detector enabled)
cd sdk/go && go vet ./... && go test -race -count=1 ./...

# Python (PyO3 extension + pytest in container, or local pytest after maturin develop)
docker build -f sdk/python/Dockerfile -t otlp-mmap-demo-python:v2 . \
  && docker run --rm --entrypoint python otlp-mmap-demo-python:v2 -m pytest -v /app/sdk/python/tests

# Node.js (C++20 N-API + TypeScript)
cd sdk/nodejs && npm install && npm run build && npm test
```

---

## License

Apache-2.0 — see [`LICENSE.md`](LICENSE.md).
