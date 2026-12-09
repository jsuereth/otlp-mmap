# ADR-008: Docker and Kubernetes End-to-End Architecture

- **Status**: Accepted
- **Date**: 2026-12-07
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2, 3, 4, 10)

---

## Context

Because OTLP-MMAP relies on OS-level cross-process shared memory (`mmap`), Linux shared `futex` (`FUTEX_WAIT`/`FUTEX_WAKE` without `FUTEX_PRIVATE_FLAG`), `tmpfs` page durability across process crashes, and container lifecycle semantics, unit tests inside a single process are insufficient. Real-world deployments run application containers alongside a collector sidecar (or node DaemonSet) inside Docker and Kubernetes.

Specific container/Kubernetes constraints must be designed explicitly:
1. **Separate PID Namespaces**: By default in Kubernetes Pods (`shareProcessNamespace: false`), the app container and collector sidecar cannot inspect each other via `kill(producer_pid, 0)`. Thus crash/liveness detection MUST NOT rely solely on PID checks — it must combine `producer_heartbeat_ns`, `producer_state`, `tombstone_timeout_ms`, and `file_generation`.
2. **Cross-Container Shared `futex` Semantics**: Linux shared `futex` keys wait queues on the underlying `(backing_inode, page_offset)` in the host kernel, so two separate containers mounting the same `emptyDir: { medium: Memory }` (`tmpfs`) volume wake each other via `SYS_futex` **even across separate PID and mount namespaces**!
3. **Crash Durability Volume**: Backing the shared directory with `emptyDir: { medium: Memory }` ensures zero disk I/O latency while surviving `SIGKILL` / OOM-kill of either the application container or the collector sidecar independently.

## Decision

Provide a complete, runnable containerized deployment and E2E verification harness under `deploy/`:

### 1. Container Topology (`deploy/docker/` & `deploy/k8s/`)

```text
+------------------------------------------------------------------------+
| Kubernetes Pod / Docker Compose Shared tmpfs (/var/run/otlp-mmap)      |
|                                                                        |
|  +-----------------------+          +-------------------------------+  |
|  | App Container         |  mmap +  | Collector Sidecar             |  |
|  | (Rust / Java / Go /   |--futex-->| otlp-mmap-collector           |  |
|  |  Python / Node.js)    |  tmpfs   | (watches /var/run/otlp-mmap)  |  |
|  +-----------------------+          +---------------+---------------+  |
|                                                     | OTLP/gRPC        |
+-----------------------------------------------------+------------------+
                                                      v
                                      +-------------------------------+
                                      | OTLP Receiver / Verifier      |
                                      | (or OpenTelemetry Collector)  |
                                      +-------------------------------+
```

- **Collector Image (`deploy/docker/Dockerfile.collector`)**: Multi-stage minimal Rust release binary (`otlp-mmap-collector`) watching a configurable directory (`--watch-dir /var/run/otlp-mmap`) with automatic discovery of `*.otlp` v2 files, file-rotation handling (`file_generation`), and OTLP/gRPC export.
- **Polyglot App Images (`deploy/docker/Dockerfile.{rust,java,go,python,nodejs}`)**: Minimal demo producer apps for all 5 languages emitting known deterministic metrics (Sum, Gauge, ExplicitHistogram), 3-event span lifecycles (`StartSpan` → `AddEvent` → `EndSpan` with links/attributes), and structured logs (`AnyValue` bodies + `SpanContext`).
- **Docker Compose Polyglot E2E Matrix (`deploy/docker/docker-compose.e2e.yml`)**: Runs all 5 language containers simultaneously writing into a shared `tmpfs` volume (`mode=1777,size=256m`), drained by a single `otlp-mmap-collector` exporting to an automated OTLP gRPC verifier service that asserts 100% receipt of every signal from all 5 languages.
- **Kubernetes Manifests (`deploy/k8s/`)**:
  - `pod-sidecar.yaml`: Production-style Pod with `emptyDir: { medium: Memory, sizeLimit: 128Mi }`, non-root `securityContext`, liveness/readiness probes, and `otlp-mmap-collector` native sidecar (`initContainers` with `restartPolicy: Always` for K8s 1.29+).
  - `kustomization.yaml` + optional `kind` smoke script for local cluster validation.

### 2. Mandatory Containerized Chaos & Crash-Survival E2E Scenarios

The E2E test harness (`deploy/e2e/`) MUST verify four scenarios automatically:
1. **5-Language Interop Matrix**: Rust, Java 22+ FFM, Go, Python PyO3, and Node.js N-API simultaneously produce Metrics (`0x02` + `AttributeSet`), Traces (`0x01`), and Logs (`0x01`); verifier asserts exact OTLP counts, values, attributes, trace/span IDs, and resource metadata.
2. **Producer `SIGKILL` Crash Durability**: Producer writes a known sequence of spans and logs via Codec `0x01` and immediately receives `SIGKILL` (`kill -9`); collector drains and exports **100% of committed events** (0 lost).
3. **Collector Restart Outage Survival**: Collector container is stopped/killed for 3 seconds while producer sustains load into the `8 MiB` Standard preset; collector restarts, resumes from mmap, and exports **0 dropped frames** (`dropped_frames == 0`).
4. **Cross-Container Shared `futex` Wakeup**: Verifies sub-millisecond end-to-end wakeup across separate containers sharing the `tmpfs` mount (confirming `FUTEX_WAIT`/`FUTEX_WAKE` without `FUTEX_PRIVATE_FLAG` works across container namespaces).

## Consequences

- **Positive**: Proves true cross-language binary interoperability, real `SIGKILL` durability, collector restart resilience, and cross-namespace shared-futex wakeup in CI rather than relying solely on in-process unit tests.
- **Negative**: Full E2E requires Docker (and `kubectl` / `kind` for optional K8s verification); fast local unit/conformance tests remain runnable without containers.
