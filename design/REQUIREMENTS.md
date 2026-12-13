# OTLP-MMAP v2 System Requirements

## 1. Mission & Problem Statement

OTLP-MMAP transfers OpenTelemetry signals (Metrics, Traces, Logs) from application processes to a local collector daemon via an OS-backed memory-mapped file. While v1 proved the viability of shared-memory telemetry transport, comprehensive profiling (`perf/baseline` @ `0723461`) revealed six structural ceilings:

1. **Metric Aggregation Allocation Tax**: `9–14` discarded heap allocations (~1 KiB) per warm measurement (`693k ops/s`, `1,393 ns/op`).
2. **Double Protobuf Decode & Conversion Allocations**: `10–30` heap allocations per event/span across `prost` decode and `opentelemetry_proto` conversion (`681k` meas/s, `162k` spans/s, `272k` logs/s).
3. **MPSC RingBuffer False Sharing & Fixed-Slot Waste**: Negative multi-core scaling (`2.08M → 1.47M ops/s` from 1T to 8T, `33–98` CAS retries/op, `456 µs` p99.9) and `90.4%` slot waste on `49 B` measurements in `512 B` fixed slots.
4. **Uncached Immutable Dictionary Reads**: `69 ns` per key string, `705 ns` per `Scope`, `1,721 ns` per `Resource` re-decoded on every lookup.
5. **Polling Backoff Cliff & Per-Log Timer Churn**: `1.2–4.7 ms` wakeup latency under sporadic traffic, `6.24%` CPU at `500 msg/s`, and `555–1,024 ms` latency after idle.
6. **Cross-Language Complexity & Syscall Overhead**: Protobuf codegen required across every SDK language, plus per-slot `mmap()` VMAs in the Scala/Java prototype.

OTLP-MMAP v2 is a clean-slate protocol and multi-language implementation grounded in four empirical prototype branches (`perf/baseline`, `perf/ipc-prototypes`, `perf/wire-prototypes`, `perf/collector-prototypes`).

---

## 2. Functional Requirements

| ID | Requirement | Verification Gate |
| :--- | :--- | :--- |
| **FR-1** | **Full OTLP v1 Signal Fidelity**: Support Metrics (Gauge, Sum, ExplicitHistogram, ExponentialHistogram, Summary, Exemplars, `allowed_attribute_keys`, metadata, staleness flags), Traces (all 7 `SpanEvent` lifecycle operations, `SpanFlags`, `TraceState`, Links, Events, Status), and Logs (`observed_time_unix_nano`, `SeverityNumber`, `severity_text`, `event_name`, `SpanContext`, recursive `AnyValue` body & attributes up to depth 64). | Cross-language conformance & collector OTLP export integration tests. |
| **FR-2** | **Byte-for-Byte Multi-Language Interoperability**: Rust, Java (JDK 22+ FFM), Go, Python (PyO3), and Node.js (C++20 N-API) SDKs MUST produce byte-identical wire frames and dictionary entries readable by a single `otlp-mmap-collector` binary. | All 5 SDKs pass [`CONFORMANCE_VECTORS.md`](../spec/CONFORMANCE_VECTORS.md) and Docker/K8s E2E tests. |
| **FR-3** | **Zero Protobuf Dependency on MMap Wire**: Dictionary v2 (`String`, `Resource`, `InstrumentationScope`, `MetricRef`, `AttributeSet`) and wire codecs (`0x01`, `0x02`) MUST use pure compact little-endian binary formats. | No `prost`/`protobuf` dependency in `otlp-mmap-core` or SDK wire layers. |
| **FR-4** | **Signal-Isolated Lanes**: Metrics (`1`), Traces (`2`), and Logs (`3`) MUST occupy independent lanes so metric bursts cannot evict crash-critical traces or logs during collector outages. | Outage-isolation stress test verifying 0 trace/log drops during metric lane saturation. |
| **FR-5** | **Dual-Mode Framing (`0x01` & `0x02`)**: Support crash-immediate single-record framing (`0x01`, default for Traces/Logs) and high-density Arrow/OTAP-ready columnar SoA micro-batching (`0x02`, ideal for Metrics/high-volume Logs). | Unit tests + round-trip collector ingest tests for both codecs. |
| **FR-6** | **OTLP gRPC & OTAP/Arrow Export Readiness**: Collector exports standard OTLP/gRPC and preserves columnar SoA buffers cleanly for direct OTAP/Apache Arrow export without row-to-column transposition. | Collector integration test against mock OTLP gRPC receiver + Arrow bridge tests. |
| **FR-7** | **Per-Node Multi-Pod DaemonSet & Standard CSI Ephemeral Volume Support**: Collector supports bounded depth-1 non-symlink subdirectory discovery (`--watch-subdirs`, `--max-files-per-subdir`) paired with a standard Kubernetes CSI v1 Ephemeral node driver (`mmap-collector.otlp.io`) and Helm/Kustomize packaging so Restricted-PSS workload Pods share one node collector without `hostPath`. | CSI unit tests, `helm lint`/`kubectl kustomize`, Docker 4-pod isolation demo, and live Kubernetes verification ([ADR-009](./decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md)). |
| **FR-8** | **Configurable Overflow Policies, Multi-File Priority Channels & End-to-End Backpressure**: SDKs support configurable global and per-lane overflow policies (`drop`, `block_timeout`, `block`, and user-configured `shed` with tail-sampling-safe `trace_id` hashing), dead-collector `collector_heartbeat_ns` fail-open, `HAS_BACKPRESSURE_WAKEUP` `futex` signaling, and multi-file priority channels (`HAS_FILE_PRIORITY`, e.g., isolated `audit.otlp` with hard-block alongside `app.otlp` with shed/drop); collector supports inter-pod fair / intra-pod strict priority scheduling, configurable `--priority-signals`, and per-file `--export-backpressure=drop\|block`. | Cross-language overflow policy tests, multi-file priority & dead-collector fail-open tests, and 3-signal lossiness benchmarks ([ADR-010](./decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)). |

---

## 3. Non-Functional Requirements (Performance, Durability, Security)

| ID | Category | Target | Basis |
| :--- | :--- | :--- | :--- |
| **NFR-1** | **Crash Durability (App `SIGKILL`)** | **0 committed events lost** on Codec `0x01` (and MMap-Staged SoA); `<= (N-1)` rows (`<= 2 ms`) on process-local Codec `0x02`. | [ADR-001](./decisions/ADR-001-failure-domain-and-crash-loss-model.md) |
| **NFR-2** | **Mid-Write Thread Crash Recovery** | **0 torn reads**; **0 permanent Head-of-Line stalls** (SPSC zero-HoL + MPSC 2-phase negative-length tombstone skip). | [ADR-002](./decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md) |
| **NFR-3** | **Outage Survival Density** | **7×–21×** more events per MiB than v1 (`~10–14 s` survival @ 10k ev/s in `8 MiB` Standard preset). | [ADR-007](./decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md) |
| **NFR-4** | **Steady-State Heap Allocations** | **0.00 heap allocs/op** on hot producer write, wire decode, cached dictionary lookup, and warm metric aggregation. | [ADR-003](./decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md), [ADR-004](./decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md) |
| **NFR-5** | **Throughput & Scaling** | **>2M–3.5M ops/s** single-consumer E2E ingest; **>45M raw ops/s** multi-core IPC ceiling via SPSC sharding. | `perf/ipc-prototypes`, `perf/wire-prototypes` |
| **NFR-6** | **Idle Wakeup Latency & CPU** | **~55 µs p50** burst wakeup (even after >1s idle) at **<0.02% idle CPU** (~130 µs/s) via shared Linux `futex`. | `perf/ipc-prototypes` (Proto D1) |
| **NFR-7** | **Untrusted Shared-Memory Safety** | Hard `max_frame_size <= shard_cap / 8`, `row_count <= 256`, `total_attrs <= 4096`, TLV depth `<= 64`, zero dictionary spilling, zero panics on truncated/corrupted mmap bytes. | Exhaustive truncation & adversarial fuzz test suites |
| **NFR-8** | **Clean-Slate Maintainability** | Zero legacy v1 or prototype code carried into `v2`; strict zero-warning builds (`-D warnings`), automated formatting, and containerized K8s E2E verification. | [ADR-006](./decisions/ADR-006-multi-language-sdk-architecture.md), [ADR-008](./decisions/ADR-008-docker-and-kubernetes-e2e-architecture.md) |
| **NFR-9** | **Multi-Tenant Node Isolation, `SIGBUS` Quarantine & Fairness** | Per-pod bounded `tmpfs` (`0770`/`0660`), `0 ns` hot-path `SIGBUS` → `MAP_FIXED\|MAP_ANONYMOUS` single-file quarantine on `ftruncate(0)` (`0` collector restarts), and fair per-file round-robin export queuing keeping quiet pods at `100%` delivery during sibling saturation floods. | [ADR-009](./decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [`THREAT_MODEL.md`](./THREAT_MODEL.md) |
