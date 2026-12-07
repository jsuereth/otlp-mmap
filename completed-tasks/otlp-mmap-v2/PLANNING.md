# OTLP-MMAP v2 Implementation Plan

This checklist tracks all workstreams for the clean-slate OTLP-MMAP v2 protocol, collector, 5-language SDKs, benchmarks, and containerized E2E verification.

Normative references:
- Protocol Specification: [`spec/OTLP_MMAP_SPEC.md`](spec/OTLP_MMAP_SPEC.md)
- Binary Conformance Vectors: [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md)
- System Requirements & ADRs: [`design/REQUIREMENTS.md`](design/REQUIREMENTS.md), [`design/decisions/`](design/decisions/)

---

## Phase 1 — Specification, ADRs & Project Bootstrap (`v2-spec`)

- [x] **Task 1.1: Formal RFC-2119 Protocol Specification** (`spec/OTLP_MMAP_SPEC.md`)
  - *Verification*: Every struct offset, size, cache-line boundary, alignment rule, atomic ordering, and bitfield is verified and internally consistent.
- [x] **Task 1.2: Byte-Exact Binary Conformance Vectors** (`spec/CONFORMANCE_VECTORS.md`)
  - *Verification*: Programmatically generated and verified hex dumps for File Header, Lane Descriptor, Dictionary v2 (all 5 kinds), Codec `0x01` (Measurement, StartSpan/AddEvent/EndSpan, LogEvent), and Codec `0x02` (SoA Metrics `N=2`).
- [x] **Task 1.3: System Requirements & ADRs (`ADR-001`..`ADR-008`)** (`design/`)
  - *Verification*: Captures all empirical findings from `perf/baseline`, `perf/ipc-prototypes`, `perf/wire-prototypes`, and `perf/collector-prototypes` without carrying prototype code.
- [x] **Task 1.4: Root Scaffolding** (`AGENT.md`, `PLANNING.md`, `README.md`)
  - *Verification*: Accurate environment profile, invariants, verification commands, and clean links.

---

## Phase 2 — Rust Core, Collector & Native Rust SDK (`rust/`)

- [x] **Task 2.1: `otlp-mmap-core` File Format, Hybrid Ring & Wakeup** (`rust/crates/otlp-mmap-core`)
  - Implement 256 B File Header + `INIT -> ACTIVE -> DRAINING -> CLOSED` handshake, 3×64 B Lane Directory, SPSC byte-stream shards (`128 B` header, zero CAS, zero `memset`, full-shard spill), Aeron MPSC overflow shard (`192 B` header, 2-phase negative-length reservation, tombstone recovery, L1-hot batch zeroing, `S = 0` mode), and Linux shared `futex` + `AF_UNIX` `SOCK_DGRAM` wakeup.
  - *Verification*: Unit tests, multi-threaded stress tests, cross-process `fork()` futex & `SIGKILL`/tombstone recovery tests, `cargo clippy -- -D warnings`.
- [x] **Task 2.2: `otlp-mmap-core` Dictionary v2 & Dual-Mode Wire Codecs (`0x01`, `0x02`)**
  - Implement `#![deny(unsafe_code)]` Dictionary v2 (all 5 entry kinds + wait-free L1 `OnceLock` + 16-shard L2 cache + sound `RwLock<Mmap>` remap), shared TLV encoder/decoder (depth cap `64`), Codec `0x01` (`Measurement`, all 7 `SpanEvent`s, `LogEvent`), and Codec `0x02` (Columnar SoA Metrics/Traces/Logs + CSR validation + single-pass UTF-8 `string_arena`).
  - *Verification*: 100% byte-for-byte match against every vector in `spec/CONFORMANCE_VECTORS.md` + exhaustive prefix-truncation & adversarial fuzz tests (0 panics).
- [x] **Task 2.3: `otlp-mmap-collector` Zero-Alloc Ingestion & OTLP/gRPC Exporter** (`rust/crates/otlp-mmap-collector`)
  - Implement directory watcher + file rotation (`file_generation`), 3-lane synchronous burst drain (`SYNC_DRAIN_BURST = 256`) + futex wait, `MetricStorage` (O(1) `attr_set_ref` fast path + borrowed-probe fallback + inline `AggregationState` for Gauge/Sum/ExplicitHistogram/ExponentialHistogram/Summary + Exemplars), `ActiveSpans`, `EventCollector`, and zero-clone OTLP/gRPC exporter (plus Arrow/OTAP columnar bridge hook).
  - *Verification*: Integration tests exporting Metrics/Traces/Logs to an in-process mock OTLP gRPC server; `0.00` steady-state metric aggregation allocs verified via `CountingAllocator`.
- [x] **Task 2.4: `otlp-mmap-sdk` Ergonomic Rust Producer SDK** (`rust/crates/otlp-mmap-sdk`)
  - Implement thread-local SPSC shard leasing with automatic MPSC spill, `AttributeSet` interning cache, bounded Codec `0x02` Metrics micro-batcher (`<= 2 ms` flush + shutdown hook), crash-immediate Codec `0x01` Traces & Logs, and 4 sizing presets (`2/8/32/128 MiB`).
  - *Verification*: Rust SDK → mmap → `otlp-mmap-collector` round-trip tests + `SIGKILL` crash-salvage integration test.

---

## Phase 3 — Pure Java 22+ FFM SDK (`sdk/java/`)

- [x] **Task 3.1: Java FFM MMap Transport, Dictionary v2 & Wire Codecs**
  - Implement single-`FileChannel.map` `MemorySegment` layout (`VarHandle` `Acquire`/`Release`/`compareAndSet`, `ValueLayout.*_UNALIGNED` LE), pure binary Dictionary v2, Codec `0x01`, optional Codec `0x02` Metrics batcher, Virtual-Thread-safe MPSC routing, and FFM `SYS_futex` / `AF_UNIX` wakeup.
  - *Verification*: Byte-for-byte conformance vector tests (`CONFORMANCE_VECTORS.md`), zero-GC allocation check, and cross-process test drained by Rust `otlp-mmap-collector`.
- [x] **Task 3.2: OpenTelemetry Java API Bridge**
  - Provide idiomatic OpenTelemetry Java `TracerProvider`, `MeterProvider`, and `LoggerProvider` integrations + demo producer binary for Docker E2E.
  - *Verification*: `./gradlew check` (zero warnings, 100% pass). *(Verified with Maven `mvn -B test` on Java 25 with `-Xlint:all -Werror`, 25/25 PASS.)*

---

## Phase 4 — Native Go SDK (`sdk/go/`)

- [x] **Task 4.1: Go `unix.Mmap` Transport, Dictionary v2 & Wire Codecs**
  - Implement pure-Go (zero cgo) `unix.Mmap` + `sync/atomic` hybrid ring writer (goroutine-safe MPSC / `sync.Pool` shard lease), Dictionary v2, Codec `0x01`, optional Codec `0x02`, and `SYS_FUTEX` / `unixgram` wakeup.
  - *Verification*: Byte-for-byte conformance tests, `go vet ./...`, `go test -race -count=1 ./...`, and Rust collector interop test.
- [x] **Task 4.2: OpenTelemetry Go SDK Integration**
  - Provide idiomatic `go.opentelemetry.io/otel` Tracer/Meter/Logger implementations + demo producer binary for Docker E2E.
  - *Verification*: `go test -race ./...` + zero-alloc `testing.AllocsPerRun` benchmarks on hot write paths.

---

## Phase 5 — Python SDK via PyO3 (`rust/crates/otlp-mmap-pybindings`, `sdk/python/`)

- [x] **Task 5.1: PyO3 Native Bindings Over `otlp-mmap-core`**
  - Expose zero-double-alloc Python bindings releasing the GIL during ring writes/flushes, with fast PRNG trace/span ID generation (no per-span `secrets.token_bytes`), `AttributeSet` interning, and clean shutdown flush.
  - *Verification*: `cargo clippy` + `pytest` conformance & round-trip tests against Rust `otlp-mmap-collector`.
- [x] **Task 5.2: OpenTelemetry Python API Integration**
  - Implement standard `opentelemetry.trace`, `opentelemetry.metrics`, and `opentelemetry._logs` providers + demo producer script for Docker E2E.
  - *Verification*: `pytest sdk/python/tests` 100% pass.

---

## Phase 6 — Node.js SDK (`sdk/nodejs/`)

- [x] **Task 6.1: C++20 N-API Native Addon**
  - Implement C++20 `mmap()` + `std::atomic_ref` hybrid ring writer, Dictionary v2, Codec `0x01` + `0x02` Metrics, and `SYS_futex` / `AF_UNIX` wakeup with zero protobuf dependency.
  - *Verification*: Native C++ & Node.js unit tests verifying byte-for-byte compliance against `CONFORMANCE_VECTORS.md` + Rust collector interop test.
- [x] **Task 6.2: TypeScript OpenTelemetry API Wrapper**
  - Expose `@opentelemetry/api` compatible `TracerProvider`, `MeterProvider`, and `LoggerProvider` + demo producer for Docker E2E.
  - *Verification*: `npm run build && npm test` (zero TS/lint errors).

---

## Phase 7 — Performance & Allocation Verification (`rust/benches/`)

- [x] **Task 7.1: Steady-State Allocation, Throughput & Wakeup Benchmark Suite**
  - Verify against `design/REQUIREMENTS.md` NFR targets: `0.00` steady-state heap allocs/op, `>2M–3.5M ops/s` single-consumer E2E, `>45M raw ops/s` multi-core SPSC IPC, `~55 µs` p50 futex wakeup at `<0.02%` idle CPU.
  - *Verification*: Automated Criterion + `CountingAllocator` report archived under `.reports/`.

---

## Phase 8 — Docker & Kubernetes Polyglot E2E (`deploy/`)

- [x] **Task 8.1: Dockerfiles & Polyglot Compose E2E Matrix** (`deploy/docker/`, `deploy/e2e/`)
  - Build images for `otlp-mmap-collector` and all 5 language demo apps (Rust, Java, Go, Python, Node.js) + automated OTLP gRPC verifier.
  - *Verification*: All 4 chaos/interop E2E scenarios pass (5-language matrix, `SIGKILL` 0-loss durability, 3 s collector restart 0-drop survival, cross-container shared `futex` wakeup).
- [x] **Task 8.2: Kubernetes Sidecar Manifests & Smoke Verification** (`deploy/k8s/`)
  - Author production-ready Pod sidecar manifests (`emptyDir: { medium: Memory }`, non-root `securityContext`, native sidecar) and Kustomize overlays.
  - *Verification*: `kubectl apply --dry-run=client -k deploy/k8s/` passes cleanly. *(Plus full live Kubernetes `rancher/k3s:v1.31.4-k3s1` native-sidecar 5-language E2E verification via `deploy/e2e/test_k8s_e2e.sh` — 100% PASS!)*
