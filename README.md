# OTLP-MMAP (Protocol v2)

High-throughput, crash-resilient OpenTelemetry telemetry transport over OS-backed shared memory (`mmap`), designed for **zero steady-state heap allocations**, **multi-million ops/sec**, **~55 µs cross-process wakeup**, **7×–26× higher outage-survival density**, and **zero-transposition export to OTLP & OTAP (Apache Arrow)**.

---

## Architecture Highlights

- **Signal-Isolated Hybrid Ring Buffers** ([ADR-002](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)): Separate lanes for **Metrics**, **Traces**, and **Logs**, each combining zero-CAS per-thread **SPSC byte-stream shards** (`128 B` header, zero `memset`, zero HoL crash stalls) with a shared **Aeron-style MPSC overflow shard** (`192 B` header, 2-phase negative-length crash recovery, L1-hot batch zeroing, plus minimal `S = 0` pure-MPSC mode).
- **Dual-Mode Wire Codecs** ([ADR-003](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md)):
  - **Codec `0x01`** (Single-Record Compact Binary): Crash-immediate commit (0 committed events lost on `SIGKILL`); default for Traces & Logs.
  - **Codec `0x02`** (Columnar SoA Micro-Batch): Naturally aligned Arrow/OTAP-ready columns (`<= 8 KiB`, `<= 256` rows), CSR attributes, and single-pass UTF-8 `string_arena`.
- **Pure Binary Dictionary v2** ([ADR-005](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)): Zero protobuf dependency on the mmap wire, 5 immutable entry kinds (`String`, `Resource`, `InstrumentationScope`, `MetricRef`, `AttributeSet`), memoized `start_time_unix_nano`, and wait-free L1/L2 caching (~20 ns, 0 allocs).
- **Cross-Process Shared `futex` Wakeup**: Single global `wait_state` doorbell achieving **~55 µs p50** burst wakeup at **0.013% idle CPU** (with portable `AF_UNIX` `SOCK_DGRAM` fallback).
- **5 Native Interoperable SDKs** ([ADR-006](design/decisions/ADR-006-multi-language-sdk-architecture.md)): Rust, Pure Java 22+ (`MemorySegment`), Go (`unix.Mmap`), Python (PyO3), and Node.js (C++20 N-API + TypeScript).

---

## Repository Layout

```text
.
├── spec/
│   ├── OTLP_MMAP_SPEC.md          # Formal RFC-2119 binary protocol specification (version = 2)
│   └── CONFORMANCE_VECTORS.md     # Byte-exact hex test vectors for all 5 languages
├── design/
│   ├── REQUIREMENTS.md            # Functional & non-functional requirements and NFR gates
│   └── decisions/                 # ADR-001 through ADR-008 (architecture & empirical benchmarks)
├── rust/                          # Cargo workspace: otlp-mmap-core, otlp-mmap-collector,
│                                  #   otlp-mmap-sdk, otlp-mmap-pybindings
├── sdk/
│   ├── java/                      # Pure Java 22+ FFM MemorySegment SDK (zero Scala)
│   ├── go/                        # Native Go unix.Mmap + sync/atomic SDK (zero cgo)
│   ├── python/                    # Python OpenTelemetry SDK wrapping PyO3
│   └── nodejs/                    # C++20 N-API native addon + TypeScript OTel SDK
├── deploy/
│   ├── docker/                    # Multi-stage Dockerfiles & 5-language E2E Docker Compose
│   ├── k8s/                       # Kubernetes sidecar Pod & Kustomize manifests
│   └── e2e/                       # Interop, SIGKILL crash-durability & outage-survival tests
├── AGENT.md                       # Environment profile, invariants & agent directives
└── PLANNING.md                    # Phased implementation checklist & verification gates
```

---

## Documentation & Specifications

- **Protocol Specification**: [`spec/OTLP_MMAP_SPEC.md`](spec/OTLP_MMAP_SPEC.md)
- **Binary Conformance Vectors**: [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md)
- **Requirements**: [`design/REQUIREMENTS.md`](design/REQUIREMENTS.md)
- **Architecture Decision Records**:
  - [ADR-001: Failure-Domain Isolation & Crash-Loss Model](design/decisions/ADR-001-failure-domain-and-crash-loss-model.md)
  - [ADR-002: Hybrid SPSC + Aeron MPSC Ring Buffer & Shared Futex Wakeup](design/decisions/ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)
  - [ADR-003: Dual-Mode Compact Binary (`0x01`) & Columnar SoA (`0x02`) Wire Codecs](design/decisions/ADR-003-dual-mode-binary-and-columnar-soa-wire.md)
  - [ADR-004: Collector Dictionary Caching & Zero-Alloc Pipelines](design/decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md)
  - [ADR-005: Pure Binary Dictionary v2 & Memoized `start_time_unix_nano`](design/decisions/ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md)
  - [ADR-006: Multi-Language SDK & Collector Architecture](design/decisions/ADR-006-multi-language-sdk-architecture.md)
  - [ADR-007: File Sizing, CPU Cache Utilization & Outage Survival](design/decisions/ADR-007-file-sizing-cache-utilization-and-crash-survival.md)
  - [ADR-008: Docker & Kubernetes E2E Architecture](design/decisions/ADR-008-docker-and-kubernetes-e2e-architecture.md)

---

## Verification Commands

*(Run per-language verification as each phase in [`PLANNING.md`](PLANNING.md) lands.)*

```bash
# Rust (core, collector, sdk)
cd rust \
  && cargo fmt --all -- --check \
  && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings \
  && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings

# Java (JDK 22+ FFM)
cd sdk/java && ./gradlew check

# Go (pure Go, race detector enabled)
cd sdk/go && go vet ./... && go test -race -count=1 ./...

# Python (PyO3 + pytest)
pytest sdk/python/tests

# Node.js (C++20 N-API + TypeScript)
cd sdk/nodejs && npm ci && npm run build && npm test

# Full 5-Language Docker E2E Matrix (Interop + SIGKILL + Collector Restart)
docker compose -f deploy/docker/docker-compose.e2e.yml up --build --abort-on-container-exit
```

---

## License

Apache-2.0 — see [`LICENSE.md`](LICENSE.md).
