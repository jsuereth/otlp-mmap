# Agent Directives & Project Environment

## Core Directives

- **Specification-First & Zero Ambiguity**: [`spec/OTLP_MMAP_SPEC.md`](spec/OTLP_MMAP_SPEC.md) and [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md) are the single source of truth for every byte offset, bitfield, alignment rule, and atomic ordering across all 5 languages. Update the spec and conformance vectors *before* changing any wire format.
- **Clean-Slate `v2` Discipline**: Never copy v1 or prototype code from historical branches (`main`, `perf/*`, `pr/*`). Keep crate, package, and document names clean without `-v2` suffixes (`otlp-mmap-core`, `otlp-mmap-collector`, `otlp-mmap-sdk`, `otlp-mmap-pybindings`), while keeping the wire header `magic = b"OTLPMMP2"` and `version = 2`.
- **Always Green & Zero Warnings**: Every commit must build cleanly with warnings denied (`-D warnings` / `CARGO_BUILD_WARNINGS=deny`), pass formatting checks, and pass 100% of unit, conformance, truncation/fuzz, and integration tests.
- **Least Visibility**: Default to private / module-scoped (`pub(crate)`, package-private) symbols unless explicitly part of the public SDK or collector API.
- **Workspace-Relative Paths**: Never embed machine-absolute paths in source code, tests, scripts, or documentation.
- **Public-Repository Hygiene (No External Skills or Internal Tooling)**: Never reference external/non-repo skills or internal tooling in `AGENT.md` (or any tracked file) unless scrubbed of internal references and committed directly in this repository.

---

## Resolved Environment Profile

Aligned with Dockerfiles and GitHub Actions CI (`.github/workflows/ci.yml`, `ubuntu-24.04` runners):

| Component | Path | Toolchain / Container Image | Primary Build & Verify Commands |
| :--- | :--- | :--- | :--- |
| **Rust Core, Collector, SDK** | `rust/` | Rust `1.100.1` (`rust:1.100.1-alpine3.24`) | `cd rust && cargo fmt --all -- --check && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked` |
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

## Documentation Guidelines & Audience Boundaries

Every agent and swarm worker authoring or updating documentation MUST follow these rules:

### 1. Strict Audience Separation
- **`README.md` and `docs/`**: **User-facing guides** for application developers adopting the SDKs and operators deploying `otlp-mmap-collector`.
- **`design/` (`ADR-*.md`, `THREAT_MODEL.md`, `REQUIREMENTS.md`, `*_PLAN.md`, `*_EXPLORATION.md`) and `spec/`**: **Internal engineering, wire-protocol, and security specifications**.
- **`CONTRIBUTORS.md`**: **Contributor workflow**, local build/test commands, and pre-PR verification checks.

### 2. Never Leak Agent, Session, or Internal Design Context into User Docs (`README.md` & `docs/`)
- **No agent-prompt or defensive framing**: Never include instructions or guardrails meant for AI agents or past PRs (for example, `"(no demo workloads)"`, `"(separate from the production manifests)"`, or `"clean-slate v2"`).
- **Timeless present tense**: Describe what OTLP-MMAP does today. Never write session-history or migration prose (`"unlike v1"`, `"replaces previous..."`, `"no longer uses Scala"`, `"fixed in v2"`).
- **No internal IDs or ADR sprinkles**: Never cite internal threat-model/audit IDs (`R-04`, `I-07`, `P-04`, `N-01`), sprinkle ADR citations (`ADR-009`, `ADR-010`), or link to internal `design/` exploration/plan docs inside user-facing guides. Only a dedicated **"Architecture & Specifications"** section near the bottom of `README.md` may link to `spec/` and `design/` for engineers and contributors.
- **Progressive disclosure over internal jargon**: Never drop low-level OS, kernel, or wire internals (`tmpfs / emptyDir`, `MAP_FIXED | MAP_ANONYMOUS`, `FairExportHub`, `HAS_FILE_PRIORITY`, `MetricRef.agg_flags`, or design-only wire flags) into high-level introductions or quickstarts. Introduce technical details progressively, only when the user needs them to configure or operate the system.

### 3. User-First Clarity & Structure
- **Explain benchmarks before showing data**: Always describe the workload, test setup, and scenario names before presenting benchmark charts or tables so readers can interpret every column.
- **Give per-language recommendations**: Call out concrete expectations per language (Python, Node.js, Java, Go, Rust) rather than hiding meaningful runtime differences behind aggregate averages.
- **Lead with the common production setup**: Present the recommended general-purpose production profile first, not extreme edge profiles. Clearly distinguish current code defaults from recommended production tuning.
- **Use clean SVG diagrams**: Prefer crisp, high-contrast SVG diagrams (under `docs/images/`) over dense ASCII art.
- **Keep `README.md` scannable**: Put action-oriented adoption steps and high-level summaries in `README.md`; place deep tuning guides, overload tables, and complete flag/env references in `docs/`.
