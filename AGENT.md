# Agent Directives & Project Environment

## Core Directives

- **Specification-First & Zero Ambiguity**: [`spec/OTLP_MMAP_SPEC.md`](spec/OTLP_MMAP_SPEC.md) and [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md) are the single source of truth for every byte offset, bitfield, alignment rule, and atomic ordering across all 5 languages. Update the spec and conformance vectors *before* changing any wire format.
- **Clean-Slate `v2` Discipline**: Never copy v1 or prototype code from historical branches (`main`, `perf/*`, `pr/*`). Keep crate, package, and document names clean without `-v2` suffixes (`otlp-mmap-core`, `otlp-mmap-collector`, `otlp-mmap-sdk`, `otlp-mmap-pybindings`), while keeping the wire header `magic = b"OTLPMMP2"` and `version = 2`.
- **Always Green & Zero Warnings**: Every commit must build cleanly with warnings denied (`-D warnings` / `CARGO_BUILD_WARNINGS=deny`), pass formatting checks, and pass 100% of unit, conformance, truncation/fuzz, and integration tests.
- **Least Visibility**: Default to private / module-scoped (`pub(crate)`, package-private) symbols unless explicitly part of the public SDK or collector API.
- **Workspace-Relative Paths**: Never embed machine-absolute paths in source code, tests, scripts, or documentation.

---

## Resolved Environment Profile

Aligned with Dockerfiles and GitHub Actions CI (`.github/workflows/ci.yml`, `ubuntu-24.04` runners):

| Component | Path | Toolchain / Container Image | Primary Build & Verify Commands |
| :--- | :--- | :--- | :--- |
| **Rust Core, Collector, SDK** | `rust/` | Rust `1.100.1` (`rust:1.100.1-alpine3.23`) | `cd rust && cargo fmt --all -- --check && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked` |
| **Java SDK** | `sdk/java/` | Eclipse Temurin JDK `25` + Maven `3.9` (`maven:3.9-eclipse-temurin-25`, targets **Java 22+** FFM `MemorySegment`, zero Scala) | `cd sdk/java && mvn -B test` |
| **Go SDK** | `sdk/go/` | Go `1.26` (`sdk/go/go.mod`, `golang:alpine`, pure Go, zero cgo) | `cd sdk/go && test -z "$(gofmt -l .)" && go vet ./... && go test -race -count=1 ./...` |
| **Python SDK** | `rust/crates/otlp-mmap-pybindings` + `sdk/python/` | Python `3.14` + Rust `1.100.1` + `maturin` (`python:3.14-alpine`, PyO3) | `docker build -f sdk/python/Dockerfile -t otlp-mmap-demo-python:v2 . && docker run --rm --entrypoint python otlp-mmap-demo-python:v2 -m pytest -v /app/sdk/python/tests` |
| **Node.js SDK** | `sdk/nodejs/` | Node.js `24` (`node:24-alpine`, C++20 N-API + TypeScript) | `cd sdk/nodejs && npm install && npm run build && npm test` |
| **Containers & K8s E2E** | `deploy/` | Docker + Docker Compose, `kubectl`, `kind` (`kindest/node:v1.32.2` in CI) | `./deploy/e2e/test_docker_e2e.sh` and `./deploy/e2e/test_k8s_e2e.sh` |

---

## Mandatory Architectural & Safety Invariants

1. **Zero Protobuf on MMap Wire**: `otlp-mmap-core` and all 5 SDK wire layers MUST NOT depend on `prost`, `protobuf`, or `protoc` (protobuf/OTLP gRPC dependencies live strictly inside `otlp-mmap-collector`'s downstream OTLP exporter).
2. **Unsafe Isolation in Rust**: All wire codecs (`0x01`, `0x02`), Dictionary v2 parsers, and collector aggregation logic MUST compile under `#![deny(unsafe_code)]`. `unsafe` is permitted only inside minimal, audited mmap slice/atomic and `SYS_futex` primitives with `// SAFETY:` comments.
3. **Hard Shared-Memory Security Bounds**: Every reader and writer MUST enforce `max_frame_size <= min(shard_caps) / 8`, `row_count <= 256`, `total_attrs <= 4096`, TLV recursion depth `<= 64`, overflow-safe ring capacity checks (`cur + needed > cached_head + cap`), and zero-panic behavior on exhaustive truncation and corrupted inputs.
4. **Zero Steady-State Heap Allocations**: Hot producer writes, zero-copy decoders (`0x01`/`0x02`), cached dictionary lookups, and warm metric aggregation MUST maintain `0.00` heap allocations/op in release benchmarks.
5. **Conformance Vector Parity**: Every language implementation MUST pass byte-for-byte encode and decode tests against [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md).

---

## Skill Delegation

- **Rust Development (build, clippy, fmt, tests)**: Use `rust-development`.
- **Rust Benchmarks, Allocation Audits & QA**: Use `rust-performance-and-qa`.
- **Feature Lifecycle, Planning & Task Reports**: Use `feature-development`.
- **Unit Testing & Test Design**: Use `unit-test`.
