# ADR-009: Per-Node DaemonSet Collector, CSI Ephemeral Isolation, and In-Process `SIGBUS` Defense

- **Status**: Accepted
- **Date**: 2026-12-12
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2.2, 3.1, 10)
- **Related ADRs**: [ADR-001](ADR-001-failure-domain-and-crash-loss-model.md), [ADR-008](ADR-008-docker-and-kubernetes-e2e-architecture.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-03`, `R-04`, `R-08`, `R-10`, `R-12`, `I-07`)

---

## Context

[ADR-008](ADR-008-docker-and-kubernetes-e2e-architecture.md) established the **Native Sidecar** Kubernetes topology (`1 otlp-mmap-collector` per Pod sharing a Pod-local `emptyDir: { medium: Memory }`). Native sidecars provide strong process-level isolation, zero cluster-scoped resources, and Restricted Pod Security Standards (PSS) out of the box—making them ideal for low-to-medium pod density or untrusted multi-tenant workloads.

On dense Kubernetes nodes (30–100+ Pods per node), however, running one sidecar per Pod multiplies baseline collector RAM (`N × ~8–10 MiB`) and maintains `N` separate downstream gRPC/OTAP connections to the observability tier. Platform teams want an optional **"1 `otlp-mmap-collector` per node" (`DaemonSet`)** deployment mode.

Naively sharing one flat `tmpfs` directory (`OTLP_MMAP_DIR=/otlp/export`) across Pods on a node creates five unacceptable security and operational hazards:
1. **Cross-Pod Eavesdropping & Tampering**: Any Pod could list, read PII from, overwrite, unlink, or exhaust `tmpfs` space for sibling Pods' `.otlp` files.
2. **`hostPath` & Ownership Friction on Kubernetes**: Mounting node-local `hostPath` with `subPathExpr: $(POD_UID)` violates Kubernetes **Restricted PSS**, does not enforce per-pod `tmpfs` `sizeLimit`, does not apply `fsGroup` (requiring a `CAP_CHOWN` `initContainer` on every workload Pod), and leaks orphaned `<pod-uid>` directories when Pods terminate.
3. **Process-Wide `SIGBUS` via `ftruncate()` (`R-04`)**: Because an application holds an `O_RDWR` descriptor on its regular `tmpfs` `.otlp` file, a *compromised* Pod invoking `ftruncate(fd, 0)` while the shared node collector holds an active `MAP_SHARED` mapping triggers a kernel `SIGBUS` page fault that crashes the shared collector process (enabling a node-wide telemetry availability DoS via `CrashLoopBackOff`).
4. **Noisy-Neighbor & Quota Starvation**: A single global `max_active_files = 128` cap allows one rogue Pod creating 128 dummy `.otlp` files to starve all sibling Pods, and a single shared export channel (`mpsc::channel(256)`) drained serially allows one flooding Pod to fill the channel and drop batches from quiet sibling Pods.
5. **Cross-UID `umask` Permission Masking**: Under standard container `umask 0022`, SDKs calling `open(..., 0660)` without explicit `fchmod(fd, 0660)` produce `0640` files, breaking group-write access when workload Pods and the node collector run under distinct non-root UIDs.

---

## Options Considered

| Option | K8s Pod Volume | Pod-to-Pod Isolation | Restricted PSS (App Pods)? | Orphan Cleanup | `ftruncate` → `SIGBUS` Blast Radius | SDK / Wire Changes |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **A. Native Sidecar** *(1 / Pod, ADR-008)* | Pod-local `emptyDir: Memory` | Complete (separate Pod & process) | Yes | Automatic (Kubelet) | Isolated to that Pod's own sidecar | None |
| **B. DaemonSet + `hostPath` (`subPathExpr`)** | Node `/run/otlp-mmap` + `subPathExpr: $(POD_UID)` | Mount-namespace + UID/GID | **No** (`hostPath` + `CAP_CHOWN` init) | Manual GC | Mitigated by collector `SIGBUS` guard | None |
| **C. DaemonSet + Standard CSI Ephemeral `tmpfs` + `SIGBUS` Guard *(Accepted)*** | `csi: { driver: mmap-collector.otlp.io }` per-pod bounded `tmpfs` | Mount-namespace + per-pod `sizeLimit` + UID/GID (`0770`/`0660`) | **Yes** (`csi` inline ephemeral volumes allowed in Restricted PSS) | Automatic (`NodeUnpublishVolume`) | **Quarantined per-file** via in-process `SIGBUS` → `MAP_FIXED\|MAP_ANONYMOUS` guard (zero collector crash) | None (`fchmod(0660)` parity across SDKs) |
| **D. DaemonSet + `memfd` (`F_SEAL_SHRINK`) over UDS (`SCM_RIGHTS`)** | Single read-only CSI socket mount | Complete (zero filesystem paths; anonymous `memfd`) | **Yes** | Automatic (kernel refcount) | Impossible at kernel level (`EPERM`) | Linux `memfd` + `SCM_RIGHTS` transport in collector & all 5 SDKs |

---

## Decision

Adopt **Option C** as the supported per-node Kubernetes architecture alongside **Option A (Native Sidecar)**, while retaining **Option D (`memfd` + `F_SEAL_SHRINK`)** as a future protocol-level enhancement if zero-filesystem multi-tenant DaemonSets are desired.

### 1. Standard Kubernetes CSI v1 Ephemeral Driver (`otlp-mmap-csi-driver`)
- Implement a minimal, zero-extra-dependency Rust CSI v1 Ephemeral node plugin (`rust/crates/otlp-mmap-csi-driver`, image `ghcr.io/jsuereth/otlp-mmap-csi-driver`, driver name `mmap-collector.otlp.io`) registered via the official `csi-node-driver-registrar` sidecar (`storage.k8s.io/v1` `CSIDriver`, `volumeLifecycleModes: ["Ephemeral"]`, `podInfoOnMount: true`).
- **`NodePublishVolume`**: Sanitizes `volume_id` to a single path-traversal-proof directory segment, clamps `sizeLimit` to `[4 MiB, max_size_bytes]` (default `64 MiB`, ceiling `256 MiB`), rejects `uid == 0` and `readonly == true`, mounts a dedicated bounded `tmpfs` (`size=<bytes>,uid=<uid>,gid=<collector_gid>,mode=0770,noexec,nosuid,nodev`) at `/otlp/pods/<volume_id>`, and bind-mounts it onto Kubelet's `target_path`.
- **`NodeUnpublishVolume`**: Unmounts `target_path`, waits a configurable grace window (`250 ms`) so `otlp-mmap-collector` drains final buffered bytes, unmounts the per-pod `tmpfs`, and removes `/otlp/pods/<volume_id>`. Because the directory name derives deterministically from Kubelet's `volume_id`, the driver is stateless across restarts.
- Application namespaces enforce **Restricted PSS** with zero `hostPath`, zero `initContainers`, and zero root privileges; only the CSI node plugin container in the infrastructure namespace (`observability`) holds mount privileges, while `otlp-mmap-collector` runs unprivileged (`UID/GID 10001:10001`, `readOnlyRootFilesystem: true`, `cap_drop: ["ALL"]`, `mountPropagation: HostToContainer`).

### 2. Bounded Depth-1 Subdirectory Discovery & `0660` SDK Parity
- Add `--watch-subdirs` (`OTLP_MMAP_WATCH_SUBDIRS`, default `false`) and `--max-files-per-subdir` (`OTLP_MMAP_MAX_FILES_PER_SUBDIR`, default `4`) to `otlp-mmap-collector`.
- Discovery scans strictly depth-1 non-symlink subdirectories (`symlink_metadata` on both child directories and `.otlp` files, `R-03`) and caps accepted files per subdirectory so one rogue Pod cannot exhaust global `max_active_files`.
- Enforce explicit `fchmod(0660)` after `O_CREAT | O_EXCL` across all SDKs (including Node.js `mmap_writer.hpp` and Go `writer.go`) so container `umask 0022` never strips group-write permissions in multi-UID deployments.

### 3. In-Process `SIGBUS` Quarantine Guard (`otlp-mmap-core/src/shm.rs`)
- Maintain a fixed-size, lock-free atomic table (`MAX_SLOTS = 512`) tracking active `ShmMapping` and `ShmReadOnlyMapping` ranges `(base, len, prot, poisoned)` with **0 ns hot-path overhead**.
- Install a process-wide `SA_SIGINFO` `SIGBUS` handler (`install_sigbus_guard()`, enabled by default via `--sigbus-guard=true`).
- On `SIGBUS` inside a tracked range: atomically transition `ACTIVE -> FAULTING`, replace the truncated VMA in place via `mmap(base, len, prot, MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0)` (swapping in demand-paged kernel zero pages with zero `siglongjmp` and zero Rust unwinding UB), set `poisoned = true`, and return normally so the faulting instruction completes safely. Unrelated `SIGBUS` addresses restore `SIG_DFL` and re-raise.
- `GuardHandle` is declared before `_mmap` so `Drop` synchronizes past any in-flight `FAULTING` state and clears the slot **before** `munmap`.
- `MmapReader`, `DictionaryReader`, and `FileProcessor` observe `is_poisoned()`, return `ProtocolError::MappingTruncated`, and quarantine only the offending `(path, generation)` while sibling Pods continue uninterrupted.

### 4. Fair Per-File Export Queuing, Concurrency & Connection Pooling
- Replace the single shared export channel in `run_collector` with `FairExportHub`: each watched `.otlp` file receives its own bounded queue (`DEFAULT_PER_FILE_EXPORT_QUEUE_CAP = 64`), drained in strict round-robin order across `--export-concurrency` (`1..=16`, default `1`, recommended `4` for DaemonSets) concurrent async export tasks.
- Add `--export-connections` (`OTLP_MMAP_EXPORT_CONNECTIONS`, `0..=16`, default `0`): when `0`, automatically matches `--export-concurrency` (`effective_export_connections()`), provisioning independent downstream `TelemetryExporter` instances (distinct Tonic HTTP/2 `Channel`s in OTLP mode and independent per-signal Arrow stream sessions in OTAP mode) assigned round-robin to workers (`worker_idx % connections`). Operators can set `1` to force a single shared TCP/HTTP/2 connection when minimizing backend socket count is preferred.
- A flooding Pod can only overflow and drop from its own per-file queue; quieter sibling Pods retain dedicated queue slots and guaranteed round-robin dispatch turns.

### 5. Packaging, Least-Privilege Networking & Documentation
- Provide both a configurable **Helm chart** (`deploy/helm/otlp-mmap-collector/`) and **Kustomize manifests** (`deploy/k8s/node-daemonset/`) deploying into `observability` (overridable), with default-deny `NetworkPolicy` scoping DNS (`UDP/TCP 53`) strictly to `kube-system` (`k8s-app: kube-dns`) and gRPC (`TCP 4317`) strictly to the downstream `otel-collector` pods.
- Publish the side-by-side Kubernetes deployment guide in [`docs/kubernetes-deployment.md`](../../docs/kubernetes-deployment.md) and the 4-language Docker flood comparison harness in [`demos/node-daemon/`](../../demos/node-daemon/README.md).

---

## Empirical Validation & Sidecar vs. DaemonSet Tradeoffs

### Live Verification
1. **Rust Linux Security & Zero-Alloc Suite**: `cargo fmt --check`, `cargo clippy --all-targets -D warnings`, `r04_sigbus_quarantine_guard_survives_ftruncate_and_isolates_sibling`, `r04_collector_survives_malicious_ftruncate_and_keeps_draining_sibling`, `watch_subdirs_enforces_depth_1_per_subdir_cap_and_rejects_symlinks`, `fair_export_hub_isolates_flooding_pod_and_round_robins_quiet_pod`, CSI driver unit tests, and `zero_alloc_audit` (`0.00` steady-state allocs) — **all PASS**.
2. **Live Kubernetes (Talos v1.14.0 / K8s v1.37.0)**: Deployed via Helm (`otlp-mmap-collector` + `otlp-mmap-csi-driver` + `csi-node-driver-registrar`, `3/3 Running`) alongside 4 Restricted-PSS polyglot Pods (Java, Python, Node.js, Go). Verified `64 MiB` per-pod `tmpfs` isolation (`0770`/`0660`, UIDs `10011`–`10014`), automatic `HostToContainer` attachment, live `ftruncate(0)` `SIGBUS` quarantine (`RESTARTS = 0`), post-attack OTAP+zstd delivery through enforced `kube-network-policies`, and clean `NodeUnpublishVolume` unmount/removal on pod scale-down.
3. **4-Pod Concurrent Flood Benchmark with Connection Pooling & 3-Signal Drop Flagging (`demos/node-daemon/results.json`)**:
   - **Sustained Polyglot Load (`10,798 req/s` across Java + Python + Node.js + Go)**: `node-daemon` and `node-daemon-otap` (`--export-concurrency 4 --export-connections 0`) cut **collector RAM by −65.4% to −65.9%** vs. `sidecar-4x` (`21.3–21.6` vs. `62.4 MiB`) and **total node RAM by −65.4% RSS (−35.9% anon)** vs. `pure` OTel SDKs (`162.2` vs. `468.4 MiB`), and delivered **`0.00%` span / `0.00%` log / `0.00%` metric drops** (whereas `pure` Node.js silently dropped `100.0%` of logs, `13.89%` aggregate log drop).
   - **Noisy-Neighbor Fairness (Go + Java + Node.js flooding at `123k–130k req/s` while Python runs at `200 req/s`)**: Quiet Python delivered **`0.00%` span drop, `0.00%` log drop, `0.00%` metric drop, and `0` mmap drops** in both `node-daemon` and `node-daemon-otap`, even while the flooding pods saturated the 2-vCPU collector.
   - **Extreme 4-Pod Saturation Flood (`>100k req/s` = >200k spans+logs/sec + >200k metric obs/sec on one `2 vCPU` collector — 3-Signal Drops Explicitly Flagged)**:
     - Enabling pooled connections (`--export-connections 0` → 4 dedicated HTTP/2 channels / OTAP stream sessions) cut flood collector RAM by **20–40%** (`175 → 105–122 MiB`) and made `node-daemon-otap` (`102.1k req/s`) cut flood drops nearly in half vs. `OTLP+gzip` (`29.73%` vs. `53.70%` spans; `24.12%` vs. `39.72%` logs; `4.07%` vs. `9.50%` metrics; `−48.2%` fewer mmap drops).
     - Per-lane mmap accounting confirmed **`0` Metrics-lane ring drops** across every `node-daemon` flood trial (Go, Node.js, and Python achieved `0.00%` metric drop even at `130k req/s`); the `4–11%` aggregate metric drop came strictly from Java's periodic `ExportMetricsServiceRequest` competing with Trace/Log batches inside Java's 64-slot `FairExportHub` queue (`queue_drop_events=6..12`).
     - Because OTLP-MMAP is intentionally non-blocking on ring full (never stalling app RPS), the remaining drops above `>100k req/s` on a `2 vCPU` daemon reflect collector encoding/compression CPU saturation, whereas `sidecar-4x` (`4 × 0.5 vCPU` independent processes) kept flood drops lower (`6.78%` spans / `0.98%` logs / `0.00%` metrics).

### Deployment Guidance
- **Choose Per-Node DaemonSet (Option C)** for dense Kubernetes nodes (20–100+ Pods/node) running typical steady/bursty production workloads (`10k–30k+ req/s` per node per `2 vCPU` collector) where consolidating `N × 8–10 MiB` sidecar RAM and `N` downstream gRPC/OTAP connections delivers large fleet savings while preserving Restricted PSS, per-pod isolation, `SIGBUS` resilience, and quiet-pod fairness.
- **Choose Native Sidecar (Option A)** for small pod counts, zero-cluster-admin environments, strict separate-address-space multi-tenancy, or extreme outlier Pods pushing >30k–50k req/s each where dedicated per-Pod collector CPU budgets prevent single-daemon saturation.

---

## Consequences

- **Positive**: Enables safe, Restricted-PSS, Helm-installable per-node DaemonSet deployment with zero SDK wire changes; closes the `R-04` `SIGBUS` node-wide DoS blast radius at runtime; protects quiet pods from noisy neighbors (`0.00%` drops under 103k req/s sibling flood); pools downstream HTTP/2/OTAP connections automatically (`--export-connections 0`); halves collector RAM at just 4 pods (scaling linearly with node pod density).
- **Negative**: Requires one cluster-scoped `CSIDriver` object and privileged mount permissions on the `otlp-mmap-csi-driver` infrastructure container (workload Pods remain strictly Restricted-PSS). Under extreme single-node floods (`>100k req/s` / `>200k` spans+logs/sec on a `2 vCPU` daemon), collector encoding/compression CPU saturates and drops flooder overflow (flagged explicitly by the benchmark harness)—operators running ultra-high-rate nodes should scale DaemonSet CPU (`4 vCPU`) or use Native Sidecars for outlier services. Future Option D (`memfd` + `F_SEAL_SHRINK` over `SCM_RIGHTS`) remains available if zero-filesystem multi-tenant isolation is needed.
