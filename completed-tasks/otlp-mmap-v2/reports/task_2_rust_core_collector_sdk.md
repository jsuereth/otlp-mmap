# Task Report: Phase 2 (Tasks 2.1–2.4) - Rust Core, Collector & Native Rust SDK

## 📋 Metadata
- **Status**: Completed & Verified
- **Target Files**: `rust/Cargo.toml`, `rust/Cargo.lock`, `rust/crates/otlp-mmap-core/`, `rust/crates/otlp-mmap-collector/`, `rust/crates/otlp-mmap-sdk/`, `rust/collector.Dockerfile`, `rust/sdk-demo.Dockerfile`

## 🛠️ Implementation Summary
- **`otlp-mmap-core`**: Implemented 256 B File Header, 3×64 B Lane Directory, SPSC byte-stream shards (`128 B` header, zero CAS, zero `memset`, `HAS_MMAP_STAGED_SOA` 4 KiB salvage), Aeron MPSC overflow shard (`192 B` header, 2-phase negative-length reservation, tombstone timeout & same-NS dead-PID recovery, L1-hot batch zeroing, `S=0` mode), Linux shared `SYS_futex` + `AF_UNIX` `SOCK_DGRAM` wakeup, pure binary Dictionary v2 (wait-free L1 `OnceLock` + 16-shard L2 cache + `RwLock<ShmReadOnlyMapping>` remap), TLV (depth cap 64), Codec `0x01`, and Codec `0x02` Columnar SoA (Metrics/Traces/Logs). `#![deny(unsafe_code)]` enforced on all codec/dict/ring/file modules (`unsafe` isolated strictly to `shm.rs`).
- **`otlp-mmap-collector`**: Implemented `otlp-mmap-collector` daemon with directory/file watching, `file_generation` rotation, 3-lane synchronous burst drain (`SYNC_DRAIN_BURST = 256`), zero-alloc `MetricStorage` (O(1) `attr_set_ref` fast path + stack-probed fallback + inline `AggregationState` for Gauge/Sum/ExplicitHistogram/ExponentialHistogram/Summary + Exemplars), Cumulative reset epoch (`start_time_unix_nano`) handling on collector re-attach, cross-container PID-namespace liveness hardening, `ActiveSpans`, `EventCollector`, and zero-clone OTLP/gRPC exporter (`opentelemetry-proto 0.33.1`, `tonic 0.14.9`).
- **`otlp-mmap-sdk`**: Implemented ergonomic `OtlpMmapSdk` with 4 sizing presets (`2/8/32/128 MiB`), thread-local SPSC leasing + MPSC spill, `AttributeSet` interning cache, crash-immediate Codec `0x01` Traces & Logs, bounded Codec `0x02` Metrics micro-batcher (`<= 2 ms` + shutdown flush), and `otlp-mmap-rust-demo`.
- **Container Images**: Multi-stage `rust/collector.Dockerfile` and `rust/sdk-demo.Dockerfile` (`rust:1.100.1-alpine3.23` -> `alpine:3.24`, UID `10001`, read-only rootfs compatible).

## 🧪 Verification & QA Results
- **Code Formatting (`cargo fmt --all -- --check`)**: Passed
- **Linting & Static Analysis (`CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --all-targets -- -D warnings`)**: Zero warnings, zero errors
- **Test Suite (`cd rust && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked`)**: **25 passed, 0 failed**
  - `otlp-mmap-core`: 19/19 passed (all 20/20 binary conformance vectors byte-for-byte, prefix-truncation fuzz, depth 64/65 cap, hybrid SPSC+MPSC stress, dynamic dict remap, staged SOA salvage, tombstone timeout, cross-process `fork()` shared-futex + dead-PID recovery)
  - `otlp-mmap-collector`: 4/4 passed (mock OTLP/gRPC E2E, all 5 aggregations + allowed-key filtering, `collector_restart_resets_cumulative_start_time_epoch`, `CountingAllocator` **0 allocs / 0 B** steady-state audit)
  - `otlp-mmap-sdk`: 2/2 passed (full SDK -> collector -> gRPC round-trip, real `SIGKILL` crash-salvage)
- **Live Container E2E**: Passed in 5-language Docker E2E (`interop`, `sigkill` exit 137 50/50 spans+logs, `restart` 3s outage 0 drops 989/989/989/989, `wakeup` median `0.077 ms`) and live k3s Kubernetes native-sidecar E2E (`demo-rust` 50/100/100/50 PASS).
