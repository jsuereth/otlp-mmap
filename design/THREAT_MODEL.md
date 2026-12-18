# OTLP-MMAP v2 Security Threat Model

- **Status**: Active (Remediation Complete & Verified)
- **Protocol Scope**: OTLP-MMAP v2 (`magic = "OTLPMMP2"`, `version = 2`)
- **Components Covered**: `otlp-mmap-core` (Rust), `otlp-mmap-collector` (Rust), `otlp-mmap-csi-driver` (Rust CSI v1 Ephemeral plugin), 5 language SDKs (Rust, Java 22+ FFM, Go, Python PyO3, Node.js C++20 N-API), Docker/Kubernetes deployments (`deploy/`, `demos/`), and CI/CD supply chain (`.github/`).
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../spec/OTLP_MMAP_SPEC.md), [`design/decisions/ADR-001`](decisions/ADR-001-failure-domain-and-crash-loss-model.md), [`design/decisions/ADR-009`](decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [`design/decisions/ADR-010`](decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)

---

## 1. Security Philosophy & Core Invariants

OTLP-MMAP treats **shared memory as an untrusted security boundary from day zero**:

1. **Collector Resilience Against Untrusted Producers**: A buggy, crashing, or compromised application writing to a shared `.otlp` file MUST NOT crash `otlp-mmap-collector` (no panic, no OOB memory access, no Rust aliasing UB, no infinite loop, no unbounded memory/CPU amplification), nor interfere with other co-tenant applications sharing the same collector.
2. **Host Application Resilience (No-Throw / No-Crash SDKs)**: OpenTelemetry SDKs MUST NEVER crash, deadlock, or OOM the instrumented application—even on shutdown races, high-cardinality telemetry, full dictionaries, oversized payloads, deeply nested/cyclic inputs, or a dead/malicious collector.
3. **Least-Privilege Local Isolation**: Shared memory files, wakeup sockets, and tmpfs mounts MUST restrict access to only the intended producer/collector UID/GID (`0600`/`0660`, never world-readable `0644` or world-writable `1777`), prevent symlink/FIFO attacks (`O_NOFOLLOW`, `O_NONBLOCK`, `S_ISREG`), and enforce Kubernetes Restricted Pod Security Standards with bounded tmpfs `sizeLimit`.
4. **Deterministic Supply Chain**: All CI actions are SHA-pinned, dependency installs use committed lockfiles without arbitrary build scripts, container images run non-root with minimal attack surface, and automated vulnerability scans fail on HIGH/CRITICAL findings.

---

## 2. Architecture & Trust Boundaries

```text
+=============================================================================+
| Trust Boundary B2: Application Process (Rust / Java / Go / Python / Node)   |
|  - Untrusted external HTTP/RPC inputs -> OTel attributes, spans, logs       |
|  - SDK caches, thread-local buffers, FFI / FFM / mmap lifecycle             |
+======================================+======================================+
                                       |
         Trust Boundary B1: Shared Memory (.otlp on tmpfs / emptyDir: Memory)
         + Local Filesystem Discovery + shared futex / AF_UNIX wakeup
                                       |
                                       v
+=============================================================================+
| Trust Boundary B3: otlp-mmap-collector (Rust Sidecar / Node Daemon)         |
|  - File discovery & open (O_NOFOLLOW, fstat, max files, max size)           |
|  - Snapshot-copy frame & dict decoding (atomic loads -> private scratch)    |
|  - Bounded ActiveSpans, MetricStorage, EventCollector, DictCache            |
+======================================+======================================+
                                       |
         Trust Boundary B4: Downstream OTLP/gRPC Network Export (TLS / HTTP2)
                                       |
                                       v
+=============================================================================+
| Downstream OTel Collector / Observability Backend                           |
+=============================================================================+
  (Enveloped by Trust Boundary B5: Container / K8s Runtime & CI/CD Supply Chain)
```

### Protected Assets

| Asset | Confidentiality | Integrity | Availability |
| :--- | :--- | :--- | :--- |
| **Telemetry Data (Traces, Logs, Metrics)** | High — may contain PII, URLs, headers, stacktraces, internal service names | High — accurate observability for incident response & forensics | High — crash-critical traces/logs must survive app crashes and metric bursts |
| **Host Application Process** | High — SDK runs in-process with app secrets/memory | Critical — SDK FFI/FFM/mmap code must never corrupt app memory | Critical — SDK must never panic, deadlock, throw uncaught exceptions, or OOM the app |
| **`otlp-mmap-collector` Daemon** | Medium — holds multi-tenant telemetry in memory before export | High — must not follow symlinks or corrupt unrelated files | High — one poisoned file must not crash, hang, or OOM the daemon for other tenants |
| **Node / Pod Host RAM & OS Resources** | N/A | Medium — `emptyDir: Memory` and FDs/threads must stay bounded | High — prevent tmpfs exhaustion, PID/FD exhaustion, and container escape |
| **Build Artifacts & Supply Chain** | Medium — CI `GITHUB_TOKEN` / registry credentials | Critical — published crates, SDKs, and container images | Medium — reproducible, deterministic builds |

---

## 3. Threat Actors

| ID | Threat Actor | Capabilities & Position | Primary Goals / Risks |
| :--- | :--- | :--- | :--- |
| **TA-1** | **Compromised or Buggy Producer Application** | Has R/W access to its `.otlp` file and shared directory (`OTLP_MMAP_DIR`). Can mutate mmap bytes concurrently with collector reads, plant symlinks/FIFOs, create many `.otlp` files, or call `ftruncate()`. | Crash `otlp-mmap-collector` (DoS), trigger memory corruption / OOM / CPU spin, pivot to collector-accessible files via symlinks, or starve co-tenant telemetry. |
| **TA-2** | **Remote External Attacker (Via Instrumented App)** | Sends crafted HTTP/RPC inputs that become span names, log bodies, exception stacktraces, or high-cardinality attribute keys/values. | OOM the application via unbounded SDK caches, crash the app via uncaught SDK exceptions / stack overflow / buffer overflow, or amplify memory/CPU in `otlp-mmap-collector`. |
| **TA-3** | **Co-Tenant Local User / Sidecar Container** | Shares a host or node with other pods/processes (outside the app's UID/GID). | Eavesdrop on world-readable `.otlp` files (`0644`) or tamper with `mode=1777` tmpfs volumes; pivot via mounted K8s ServiceAccount tokens or missing `NetworkPolicy`. |
| **TA-4** | **Network Attacker (On-Path / Compromised Cluster Pod)** | Sniffs or injects traffic on cluster/host network. | Intercept plaintext OTLP/gRPC telemetry, spoof telemetry into `otel-collector:4317`, or slowloris-stall downstream exports. |
| **TA-5** | **Supply-Chain / CI Attacker** | Compromises an upstream PyPI/npm/container package or submits a malicious PR. | Achieve RCE during `npm install` / unpinned `pip install` / floating base image builds, exfiltrate persisted CI `GITHUB_TOKEN`, or sneak CVEs past non-failing security scans. |

---

## 4. STRIDE Threat Analysis

| STRIDE | Threat Scenario | Boundaries | Findings |
| :--- | :--- | :--- | :--- |
| **Spoofing** | Unauthenticated pod sends forged OTLP telemetry to `otel-collector:4317`; malicious producer spoofs `producer_pid` to influence liveness checks. | B1, B4, B5 | `I-07` *(Note: `kill(pid, 0)` already rejects `pid <= 1` and negative PIDs)* |
| **Tampering** | Concurrent shared-memory mutation (TOCTOU) defeats decoder validation and triggers Rust aliasing UB or panic; symlink clobbering overwrites arbitrary collector/app files; detached JS `ArrayBuffer` causes C++ UAF; unpinned npm/PyPI/Docker deps alter build outputs. | B1, B2, B3, B5 | `R-01`, `R-03`, `R-10`, `N-01`, `N-03`, `N-04`, `G-03`, `J-03`, `P-03`, `I-01`, `I-02`, `I-06`, `I-10` |
| **Repudiation** | Silent drops or non-failing security scans hide telemetry loss or CRITICAL CVEs; unvalidated UDS unlink disrupts wakeup notifications. | B3, B5 | `R-15`, `I-03`, `I-08` |
| **Information Disclosure** | World-readable `.otlp` files (`0644`/`0666`) and `mode=1777` tmpfs expose telemetry PII; leaked `O_CLOEXEC`-missing FDs expose mmap to child processes; plaintext OTLP/gRPC exposes telemetry in transit; missing `.dockerignore` leaks local secrets into images; `persist-credentials` leaks `GITHUB_TOKEN`. | B1, B2, B4, B5 | `R-10`, `R-16`, `N-04`, `G-03`, `J-03`, `J-07`, `P-03`, `I-07`, `I-08`, `I-09`, `I-10` |
| **Denial of Service** | Unaligned/wrapping ring cursors panic collector; `ftruncate` causes `SIGBUS`; sparse mmap / unbounded `MetricStorage` / `ActiveSpans` / `EventCollector` / `DictCache` / SDK caches cause OOM; poisoned frames / backwards `tail` / stale `write_lock` spinlocks freeze CPU; concurrent `Close()`/`Munmap`/`Arena.close()` crashes host apps (`SIGSEGV`/`ISE`); uncaught SDK exceptions / cyclic TLV crash host apps; unbounded watched files exhaust threads/FDs; FIFO blocks collector discovery. | B1, B2, B3 | `R-02`, `R-03`, `R-04`, `R-05`, `R-06`, `R-07`, `R-08`, `R-09`, `R-11`, `R-12`, `R-13`, `R-14`, `R-15`, `N-01`, `N-02`, `N-05`, `N-06`, `N-07`, `N-09`, `N-10`, `N-11`, `G-01`, `G-02`, `G-04`, `G-05`, `G-07`, `G-08`, `J-01`, `J-02`, `J-04`, `J-05`, `J-06`, `J-08`, `P-01`, `P-02`, `P-04`, `P-05`, `P-06` |
| **Elevation of Privilege** | Collector follows symlinks in `OTLP_MMAP_DIR` with collector's UID/GID; K8s pods auto-mount `default` ServiceAccount tokens; `loadgen` container runs as UID 0 (`root`); npm lifecycle scripts execute arbitrary code in CI/Docker. | B1, B5 | `R-03`, `I-01`, `I-04`, `I-05`, `I-08` |

---

## 5. Architectural Boundary: Shared-Memory `SIGBUS` on `ftruncate()`

On POSIX systems, if an untrusted process retains write permission to a file descriptor backed by a regular file on `tmpfs` and invokes `ftruncate(fd, 0)` while `otlp-mmap-collector` holds an active `mmap`, the kernel delivers `SIGBUS` to the collector on the next page fault (`R-04`).

**Mitigation Strategy (Defense-in-Depth):**
1. **SDK-Side Elimination (Accidental Truncation)**: All 5 SDKs MUST create new `.otlp` files atomically via a unique temporary file (`O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`) followed by `rename()`, NEVER calling `O_TRUNC` on an existing path.
2. **In-Process `SIGBUS` Quarantine Guard (Per-Node DaemonSet Runtime Defense)**: `otlp-mmap-core` installs an async-signal-safe `SA_SIGINFO` `SIGBUS` handler (`--sigbus-guard=true`) backed by a lock-free active-mapping table (`0 ns` hot-path overhead). If a compromised pod calls `ftruncate(fd, 0)` on its own `.otlp` file, the handler atomically replaces only that truncated virtual range via `mmap(..., MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0)`, flags `poisoned = true`, and returns cleanly so `FileProcessor` immediately quarantines only the offending `(path, generation)` while sibling pods continue draining uninterrupted.
3. **Deployment Isolation**: In Kubernetes, choose either the **native sidecar pattern** (`deploy/e2e/k8s/polyglot-sidecar-pods.yaml`) or the **per-node DaemonSet + CSI Ephemeral `tmpfs` driver** (`deploy/helm/otlp-mmap-collector/`, `deploy/k8s/`, `docs/kubernetes-deployment.md`), which gives each Restricted-PSS Pod its own bounded `tmpfs` mount + `--watch-subdirs` + `--max-files-per-subdir` + fair per-file export queuing.
4. **Future Protocol-Level Hardening**: For zero-filesystem multi-tenant node daemons, Linux `memfd_create` + `F_SEAL_SHRINK` passed over `SCM_RIGHTS` can reject shrinking at the kernel syscall boundary (`EPERM`).

---

## 6. Findings Register & Remediation Tracker

### 6.1 Rust Core, Collector & SDK (`rust/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **R-01** | **CRITICAL** | Shared-memory aliasing UB & TOCTOU bypass via direct `&[u8]`/`&str` borrows of `MAP_SHARED` pages (`shm.rs`, `ring.rs`, `dict.rs`, `metrics.rs`) | **Fixed** (`5bc7ca4`) — relaxed atomic snapshot copy into reusable private scratch (`0.00` steady-state allocs) |
| **R-02** | **CRITICAL** | Unaligned `head` / padding `frame_len` & `u64` cursor wrap trigger collector panics, OOB reads & infinite replay (`ring.rs`, `shm.rs`, `pipeline.rs`, `spec/OTLP_MMAP_SPEC.md`) | **Fixed** (`5bc7ca4`) — alignment/bounds/checked-cursor checks + non-panicking `ShmMapping::try_*` + RAII guard |
| **R-03** | **CRITICAL** | Symlink following & missing `fstat` regular-file check in collector discovery/open (`pipeline.rs`, `file.rs`) | **Fixed** (`5bc7ca4`) — `symlink_metadata` + `O_NOFOLLOW \| O_NONBLOCK \| O_CLOEXEC` + `fstat` `is_file()` |
| **R-04** | **HIGH** | Process-wide `SIGBUS` via malicious producer `ftruncate` shrink (`shm.rs`, `file.rs`, `dict.rs`) | **Mitigated (Runtime Guard + Atomic Create)** — SDKs use atomic `rename()` (`R-10`); `otlp-mmap-core::shm::install_sigbus_guard()` catches `SIGBUS` on tracked mappings via `MAP_FIXED \| MAP_ANONYMOUS` replacement and quarantines only the offending file generation (verified by live multi-file `ftruncate(0)` regression tests) |
| **R-05** | **HIGH** | Unbounded sparse-file mapping, `DictionaryReader` remap ignoring `max_dict_bytes`, & uncapped cache byte budget (`file.rs`, `layout.rs`, `dict.rs`) | **Fixed** (`5bc7ca4`) — 448 B header probe first + hard ceilings (`256 MiB` file, `128 MiB` ring/dict, `64 KiB` frame/entry, `16 MiB` dict cache) |
| **R-06** | **HIGH** | Unbounded `MetricStorage` cardinality & ~100,000× `ExplicitHistogram` memory amplification + phantom invalid `attr_set_ref` series (`metrics.rs`, `dict_codec.rs`) | **Fixed** (`5bc7ca4`) — `<= 1024` boundaries / `<= 64` quantiles, `Arc<[f64]>`, reject invalid `attr_set_ref`, `4096` metrics / `2000` series caps + Delta pruning |
| **R-07** | **HIGH** | Unbounded `ActiveSpans` growth (10 s GC bypass, uncapped events/links/attrs/completed) & O(N²) `merge_attributes` (`traces.rs`, `pipeline.rs`) | **Fixed** (`5bc7ca4`) — insert-time `max_inflight` cap, `128` cap on attrs/events/links, O(1) `attr_index`, capped `completed` + immediate flush |
| **R-08** | **HIGH** | Unbounded watched files, panicking `std::thread::spawn`, & unbounded `completed_generations` (`pipeline.rs`) | **Fixed** (`5bc7ca4`) — `max_active_files` (128), fallible `thread::Builder::spawn`, stale-generation pruning |
| **R-09** | **HIGH** | Unthrottled 100% CPU spin-loop & log flood on poisoned frame or backwards SPSC `tail` (`ring.rs`, `pipeline.rs`) | **Fixed** (`5bc7ca4`) — `tail > head` check, regressed-tail error, poisoned `(path, generation)` quarantine |
| **R-10** | **HIGH** | Core/SDK file creation uses world-readable `0o644` & follows symlinks / in-place `O_TRUNC` (`file.rs`) | **Fixed** (`5bc7ca4`) — `0o750` dir + `create_new` + `O_NOFOLLOW \| O_CLOEXEC` + `0o660` + atomic `rename()` |
| **R-11** | **MEDIUM** | `EventCollector` O(N²) scope-bucket scan & single-burst memory amplification (`logs.rs`, `pipeline.rs`) | **Fixed** (`5bc7ca4`) — capped batch/scope buckets + seeded O(1) bucket index |
| **R-12** | **MEDIUM** | Cross-tenant export queue starvation (`blocking_send`), priority-elevation abuse, blocking `join()` on Tokio runtime, & shutdown hang (`pipeline.rs`, `exporter.rs`) | **Fixed** (`5bc7ca4`) + **Extended** ([ADR-010](decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)) — fair per-file bounded queues (`FairExportHub`) with inter-pod round-robin + intra-pod strict `FilePriority` (so a pod marking a file `Critical` cannot starve sibling pods), `spawn_blocking` joins, shutdown-cancellable retries; optional per-file `--export-backpressure=block` / `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` pauses *only* the offending file's drain worker, and producer blocking policies enforce pre-reservation MPSC waits + `collector_heartbeat_ns` dead-collector fail-open |
| **R-13** | **MEDIUM** | `ExponentialHistogram::record` `i32` subtraction overflow & missing `is_finite()` check (`metrics.rs`) | **Fixed** (`5bc7ca4`) — `!is_finite()` rejection + `i64` offset subtraction |
| **R-14** | **MEDIUM** | Unseeded `AHasher::default()` in `MetricTable` enables O(N²) HashDoS (`metrics.rs`) | **Fixed** (`5bc7ca4`) — per-storage `ahash::RandomState::new()` |
| **R-15** | **MEDIUM** | `AF_UNIX` doorbell unchecked `unlink`, permissive mode, rotation-unlink race, & non-draining wakeup flood (`wakeup.rs`) | **Fixed** (`5bc7ca4`) — `is_socket()` check, `0o660`, `(dev, ino)`-checked `Drop`, bounded datagram drain |
| **R-16** | **LOW** | Plaintext gRPC default & missing TLS support in `OtlpGrpcExporter` / `OtapGrpcExporter` (`transport.rs`, `exporter.rs`, `otap.rs`, `config/`, `Cargo.toml`) | **Fixed & Verified** — unified `tonic` (`tls-ring` + `tls-native-roots`) TLS, custom CA (`tls.ca_file` / `OTEL_EXPORTER_OTLP_CERTIFICATE`), mTLS (`tls.cert_file` & `tls.key_file`), SNI override (`tls.server_name`), redacted percent-decoded `headers`/`headers_list` (`RedactedHeaders`) for both `otlp_grpc` and `otap_grpc` in Declarative Config `1.0`, fail-fast PEM & `--validate-config` checks, non-loopback plaintext warning / `tls.insecure`, Helm secret mounts, and live loopback TLS/mTLS + OTAP E2E tests (`tls_and_headers_e2e`) |
| **R-17** | **LOW** | ARM64 Acquire ordering on header probe, `u64->u32` `dict_ref` truncation, unchecked `salvage_staging` flags, unchecked `align_up` (`file.rs`, `convert.rs`, `ring.rs`, `layout.rs`) | **Fixed** (`5bc7ca4`) |

### 6.2 Node.js C++20 N-API + TypeScript SDK (`sdk/nodejs/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **N-01** | **CRITICAL** | Unvalidated shared-memory offsets & `uint64_t` layout overflows in `open_attach`/`open_create`/`append_dict_raw` (`mmap_writer.hpp`, `protocol.hpp`) | **Fixed** (`eaf8c33`) — checked `uint64_t` math + full layout/non-overlap/`fstat` validation |
| **N-02** | **CRITICAL** | OOB reads, `INT32_MIN` signed-overflow UB & infinite OOM loop in `drain_mmap_file` (`mmap_reader.hpp`) | **Fixed** (`eaf8c33`) — alignment/bounds checks, `int64_t` negation, `cap/2` incremental MPSC zeroing |
| **N-03** | **HIGH** | Use-After-Free on detached `ArrayBuffer` & `tl_scratch()`/`attrScratch` re-entrancy corruption (`addon.cpp`, `client.ts`) | **Fixed** (`eaf8c33`) — immediate stack `std::array` copy + RAII `ScratchGuard` & TS re-entrancy fallback |
| **N-04** | **HIGH** | Symlink overwrite, `0666` mode, missing `O_CLOEXEC` & `SIGBUS` in file ops (`mmap_writer.hpp`, `mmap_reader.hpp`, `addon.cpp`) | **Fixed** (`eaf8c33`) — atomic temp-file `O_CREAT \| O_EXCL \| O_NOFOLLOW \| O_CLOEXEC` (`0660`) + `S_ISREG`/size guards |
| **N-05** | **HIGH** | C++ stack overflow on cyclic `__tlvKind: 10` (missing `depth + 1`) & uncaught exceptions calling `std::terminate()` (`addon.cpp`) | **Fixed** (`eaf8c33`) — `depth + 1` enforced + `NAPI_TRY_BEGIN/END` (`catch (...)`) on all exports |
| **N-06** | **HIGH** | Post-shutdown dict writes, FD/mmap leaks on `shutdown()`/ctor throw, & infinite dict spinlock (`mmap_writer.hpp`) | **Fixed** (`eaf8c33`) — atomic `closed_`, immediate unmap/FD close in `shutdown()`, ctor RAII guard, bounded lock timeout |
| **N-07** | **HIGH** | Unbounded `string_cache_`/`keyRefCache` OOM & uncaught `ProtocolError` crashing host app (`mmap_writer.hpp`, `client.ts`, `trace.ts`, `metrics.ts`, `logs.ts`) | **Fixed** (`eaf8c33`) — `16,384` caps + no-throw TS `try/catch` drop boundaries |
| **N-08** | **MEDIUM** | Missing `argc` checks, `double->u64` UB, narrowing before range validation, & `memcpy` alias UB (`addon.cpp`) | **Fixed** (`eaf8c33`) — `argc`/range/BigInt checks + `memmove` + zero-alloc `validate_tlv_attr_wire` |
| **N-09** | **MEDIUM** | `uint32_t` underflow (`max_sz - 128`) in SoA batcher & non-recursive split drop (`mmap_writer.hpp`) | **Fixed** (`eaf8c33`) — guarded subtraction + recursive halving down to Codec `0x01` fallback |
| **N-10** | **MEDIUM** | Decoder pre-allocation OOM amplification & `NaN` validation bypasses (`tlv.hpp`, `codecs.hpp`, `metrics.ts`) | **Fixed** (`eaf8c33`) — `count * min_elem <= remaining` before `.reserve()` + `std::isfinite`/`Number.isFinite` checks |
| **N-11** | **MEDIUM** | `Object.prototype` enumeration leakage, `O(N²)` duplicate observable collectors, unhandled promise rejection, & unsafe `JSON.stringify`/timestamp casts (`addon.cpp`, `metrics.ts`, `client.ts`, `types.ts`) | **Fixed** (`eaf8c33`) — `napi_key_own_only`, single collector registration, `.catch()`, safe casts, stale-`WeakMap` verification |

### 6.3 Go Native SDK (`sdk/go/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **G-01** | **CRITICAL** | Use-After-Unmap (`SIGSEGV`) & `udsFD` race on concurrent `Writer.Close()` (`writer.go`, `ring.go`, `wakeup_*.go`) | **Fixed** (`8c19f17`) — `closeMu sync.RWMutex` across all mmap/FD ops + `udsMu` guard (verified under `-race`) |
| **G-02** | **CRITICAL** | Nil-slice panic in `Dictionary` during/after `Shutdown()` (`dict.go`, `otel/*.go`) | **Fixed** (`8c19f17`) — `closed` + `d.buf == nil` guards + provider `closed` checks |
| **G-03** | **HIGH** | Symlink overwrite, permissive `0o644`/`0o755` modes, non-atomic `O_TRUNC`, & missing `CLOEXEC` on non-Linux (`writer.go`, `wakeup_other.go`) | **Fixed** (`8c19f17`) — `0o750` dir, `O_EXCL \| O_NOFOLLOW \| O_CLOEXEC` (`0o660`) + atomic `os.Rename()`, `CloseOnExec` |
| **G-04** | **HIGH** | Unbounded in-process caches (OOM) & silent attribute drop on `ErrDictFull` (`dict.go`, `otel/convert.go`, `otel/meter.go`) | **Fixed** (`8c19f17`) — `16,384` cache caps + inline attribute fallback on full cache / `ErrDictFull` |
| **G-05** | **HIGH** | Integer overflows (`growLocked`, layout math), `uint32(minCap/8)` truncation, & infinite `acquireWriteLock()` spinlock (`dict.go`, `header.go`, `writer.go`) | **Fixed** (`8c19f17`) — `math/bits` checked math, `uint64` `maxAllowed` cap, bounded lock timeout |
| **G-06** | **MEDIUM** | Missing UTF-8 validation on encode, missing `MetricRef` NaN/monotonicity checks, & non-zero padding acceptance (`dict.go`, `tlv.go`, `codec02.go`) | **Fixed** (`8c19f17`) |
| **G-07** | **MEDIUM** | Ring drain alignment/bounds checks & `scratchPool` oversized buffer retention (`ring.go`, `writer.go`) | **Fixed** (`8c19f17`) |
| **G-08** | **MEDIUM** | Unrecovered async metric callback panics, `nil` context panic in `tracer.Start`, & negative `UnixNano()` wrap (`otel/*.go`) | **Fixed** (`8c19f17`) |

### 6.4 Java 25 FFM SDK (`sdk/java/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **J-01** | **CRITICAL** | Concurrent `Arena.close()` use-after-close, native `udsFd` double-close/reuse race, & leaked `Arena.ofAuto()` dict mappings (`MmapFile.java`, `WakeupNotifier.java`, `LaneWriter.java`, `DictionaryStore.java`) | **Fixed** (`253f0e0`) — `StampedLock` lifecycle guard, idempotent `WakeupNotifier.close()`, tracked `Arena.ofShared()`, scheduler termination await |
| **J-02** | **HIGH** | Uncaught `WireException`/`NPE` crashing host app & pre-drop dictionary spilling (`DictionaryStore.java`, `MmapTracerProvider.java`, `MmapLoggerProvider.java`, `MmapMeterProvider.java`) | **Fixed** (`253f0e0`) — no-throw OTel API boundaries, pre-intern size checks, null-filtered bucket boundaries |
| **J-03** | **HIGH** | Symlink-following truncation & world-readable `.otlp` permissions (`MmapFile.java`) | **Fixed** (`253f0e0`) — symlink rejection, `0750` dir, `CREATE_NEW` (`0660`) + atomic `Files.move(ATOMIC_MOVE)` |
| **J-04** | **HIGH** | Unbounded in-process caches & uncleaned `ThreadLocal` buffers (`DictionaryStore.java`, providers, `MetricsBatcher.java`, `LaneWriter.java`) | **Fixed** (`253f0e0`) — bounded caches (`16,384`/`4,096`) + `WeakReference` clearable `ThreadLocal` holders |
| **J-05** | **HIGH** | Integer overflows, silent `u16` truncation, & missing recursion depth cap in `TlvCodec.encodedPayloadSize` (`SpscShard.java`, `MpscShard.java`, `DictionaryStore.java`, `Codec01.java`, `FileHeaderLayout.java`, `WireBuffer.java`, `TlvCodec.java`) | **Fixed** (`253f0e0`) |
| **J-06** | **MEDIUM** | Unbounded spin-lock in `DictionaryStore.acquireSharedWriteLock()` (`DictionaryStore.java`) | **Fixed** (`253f0e0`) — bounded spin + `LockSupport.parkNanos` + 50 ms timeout |
| **J-07** | **MEDIUM** | Missing `SOCK_CLOEXEC` on native UDS socket, FD leak on alloc error, & `catch (Throwable)` swallowing JVM `Error`s (`WakeupNotifier.java`) | **Fixed** (`253f0e0`) |
| **J-08** | **MEDIUM** | `NaN`/negative bypass on monotonic Counters/Histograms, `setStatus` race, & unsigned ring wraparound math (`MmapMeterProvider.java`, `MmapTracerProvider.java`, `SpscShard.java`, `MpscShard.java`) | **Fixed** (`253f0e0`) |
| **J-09** | **LOW** | Pooled builder retention, `Instant` nanosecond overflow, & invalid hex silently encoded as `0xFF` (`MmapTracerProvider.java`, `MmapLoggerProvider.java`, `OtelConverters.java`) | **Fixed** (`253f0e0`) |

### 6.5 Python PyO3 Bindings & SDK (`rust/crates/otlp-mmap-pybindings/`, `sdk/python/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **P-01** | **CRITICAL** | Uncaught `OverflowError`/`RuntimeError`/`ValueError`/`TypeError` crashing host Python app (`convert.rs`, `writer.rs`, `client.py`, `trace.py`, `metrics.py`, `logs.py`) | **Fixed** (`da934da`) — no-throw Python SDK boundaries, safe huge-int/timestamp clamping, `DictError` graceful drop |
| **P-02** | **HIGH** | Unbounded Rust/Python caches, missing instrument deduplication, & `NaN` cache-poisoning OOM (`writer.rs`, `client.py`, `trace.py`, `metrics.py`, `logs.py`) | **Fixed** (`da934da`) — bounded Rust/Python caches, instrument dedup, canonicalized `NaN` keys |
| **P-03** | **HIGH** | Symlink-following truncation & world-readable `.otlp` permissions (via `otlp-mmap-core` + `TestReader`) (`writer.rs`, `reader.rs`, `file.rs`) | **Fixed** (`5bc7ca4` + `da934da`) — atomic `0o660` create in `otlp-mmap-core` + `O_NOFOLLOW \| O_NONBLOCK` + `is_file()` in `TestReader` |
| **P-04** | **HIGH** | Post-shutdown writes, `TL_STATE` cross-writer collision/retention, blocking `join()` under GIL, & `os.fork()` hazard (`writer.rs`, `client.py`) | **Fixed** (`da934da`) — `is_usable()` shutdown + `creator_pid` fork guard, monotonic instance ID + `Weak` leases, non-blocking `Drop` |
| **P-05** | **MEDIUM** | Pre-bounds heap exhaustion / `Vec::with_capacity(sys.maxsize)` Rust panic across FFI (`convert.rs`, `writer.rs`) | **Fixed** (`da934da`) — capped pre-allocations (`<= 4096`), `ExtractionBudget`, `saturating_add` |
| **P-06** | **MEDIUM** | `NaN`/Inf metrics bypass, `MmapSpan` lock gap, untruncated tracebacks, & `u64->u32` truncation in `TestReader` (`metrics.py`, `trace.py`, `logs.py`, `convert.rs`, `reader.rs`) | **Fixed** (`da934da`) |

### 6.6 Infrastructure, Containers, Kubernetes & Supply Chain (`deploy/`, `demos/`, `.github/`)

| ID | Sev | Title & Location | Status |
| :--- | :--- | :--- | :--- |
| **I-01** | **HIGH** | Missing `package-lock.json` (gitignored), caret ranges, & `npm install` executing lifecycle scripts (`sdk/nodejs/`, `demos/vs-pure-sdk/nodejs-server/`, `ci.yml`, `security-audit.yml`) | **Fixed** (`5704895`) — committed lockfiles + `npm ci --ignore-scripts` + both lockfiles audited |
| **I-02** | **HIGH** | Unpinned PyPI installs & `pytest` shipped in Python runtime image (`sdk/python/Dockerfile`, `demos/vs-pure-sdk/python-server/Dockerfile`, `ci.yml`) | **Fixed** (`5704895`) — split `runtime` vs `test` targets + SHA-256 `--require-hashes` requirements lockfiles |
| **I-03** | **HIGH** | Trivy scans never fail builds (`exit-code: 0`) & coverage blind spots (`security-audit.yml`) | **Fixed** (`5704895`) — `exit-code: '1'` on `CRITICAL,HIGH`, pinned `cargo-audit`, expanded `govulncheck`, demo Dockerfiles, & `pip-audit` |
| **I-04** | **HIGH** | Missing `automountServiceAccountToken: false` on all Kubernetes Pods (`deploy/k8s/`) | **Fixed** (`5704895`) — dedicated `ServiceAccount`s + `automountServiceAccountToken: false` on all 6 PodSpecs |
| **I-05** | **HIGH** | `loadgen` container & ad-hoc E2E container helpers run as `root` (`demos/vs-pure-sdk/loadgen/Dockerfile`, scripts) | **Fixed** (`5704895`) — `USER 10001:10001` & `--user 10001:10001` everywhere |
| **I-06** | **MEDIUM** | Floating container tags (`golang:alpine`, `curlimages/curl:latest`) & Renovate digest pinning (Dockerfiles, scripts, `.github/renovate.json`) | **Fixed** (`5704895`) — pinned tags + `"docker:pinDigests"` in Renovate |
| **I-07** | **MEDIUM** | Missing Kubernetes `NetworkPolicy` & exposed health port on ClusterIP Service (`deploy/k8s/`) | **Fixed** (`5704895`) — default-deny `deploy/k8s/network-policy.yaml` + removed port `13133` from Service |
| **I-08** | **MEDIUM** | Unused top-level `attestations`/`id-token` permissions & missing `persist-credentials: false` on `actions/checkout` (`.github/workflows/`) | **Fixed** (`5704895`) — `persist-credentials: false` on all checkouts + least-privilege job-level permissions |
| **I-09** | **MEDIUM** | World-writable `mode=1777` tmpfs volumes, permissive `/otlp/export`, unhardened Compose services, & `0.0.0.0` demo port binds (`deploy/docker/`, `demos/`, Dockerfiles) | **Fixed** (`5704895`) — `mode=0770`/`0750`, `read_only: true`, `cap_drop: [ALL]`, `no-new-privileges:true`, `127.0.0.1` binds |
| **I-10** | **MEDIUM** | Missing root & per-SDK `.dockerignore` files + `go mod tidy` mutating modules in Docker build (repo root, `sdk/*/`, `demos/vs-pure-sdk/go-server/Dockerfile`) | **Fixed** (`5704895`) — root & per-SDK `.dockerignore` + `go build -mod=readonly` |
| **I-11** | **MEDIUM** | Renovate mega-grouping blocks security patches & omits `minimumReleaseAge` (`.github/renovate.json`) | **Fixed** (`5704895`) — 3-day `minimumReleaseAge`, per-ecosystem grouping, ungrouped `vulnerabilityAlerts` |
| **I-12** | **LOW** | Shell-bearing runtime images for static binaries & E2E-only sidecar in K8s manifests (`rust/*.Dockerfile`, `sdk/go/Dockerfile`, `deploy/k8s/`) | **Fixed** — Native `--shutdown-drain-grace-ms` / `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` replaces K8s `preStop` shell sleeps; `rust/collector.Dockerfile`, `rust/csi-driver.Dockerfile` (direct `libc::mount(2)`/`umount2(2)` syscalls), `rust/sdk-demo.Dockerfile`, and `sdk/go/Dockerfile` now run on `FROM scratch` (zero shell, zero `apk`, zero OS CVE surface, `USER 10001:10001`, CA certs bundled in collector) |
| **I-13** | **LOW** | Missing K8s `ephemeral-storage` limits, Job TTL/deadline, & writable `/app` ownership (`deploy/k8s/`, Dockerfiles) | **Fixed** (`5704895`) |
| **I-14** | **LOW** | CI workflow timeouts/concurrency/`env:` indirection, `K3S_KUBECONFIG_MODE=600`, `infra-lint` demo script coverage, & `sdk/go/go.mod` hygiene | **Fixed** (`5704895` + `8c19f17`) |

---

## 7. Verification Evidence

All fixes were verified on the integrated `v2` tree:
- **Rust (`otlp-mmap-core`, `otlp-mmap-collector`, `otlp-mmap-sdk`)**: `cargo fmt --check`, `cargo clippy --all-targets -D warnings`, and `cargo test --all-targets --locked` — **41/41 tests PASS** (including 16 new `R-01`..`R-17` security regression tests and `zero_alloc_audit` proving `0.00` steady-state heap allocations with atomic snapshot ring drain).
- **Java 25 FFM (`sdk/java`)**: `mvn -B test` (`-Xlint:all -Werror` in `maven:3.9-eclipse-temurin-25`) — **48/48 tests PASS** (including 20 new `J-01`..`J-09` security regression tests).
- **Go 1.26 (`sdk/go`)**: `gofmt`, `go vet ./...`, and `go test -race -count=1 ./...` — **100% PASS** (including concurrent `Write*`/`Dictionary`/`Close()` `-race` stress tests).
- **Python 3.14 PyO3 (`rust/crates/otlp-mmap-pybindings` + `sdk/python`)**: Built against hardened `otlp-mmap-core` inside hash-pinned `sdk/python/Dockerfile --target test`, `pytest -v` — **28/28 tests PASS** (including 17 new `P-01`..`P-06` security regression tests).
- **Node.js 24 C++20 N-API (`sdk/nodejs`)**: `npm ci --ignore-scripts && FORCE_REBUILD=1 npm run build && npm test` — **59/59 tests PASS** (including 25 new `N-01`..`N-11` security regression tests, 0 `-Wall -Wextra -Werror -Wpedantic` warnings).
- **Infrastructure & Supply Chain**: `infra-lint` YAML/JSON/40-char SHA pinning, `bash -n`, `kubectl kustomize deploy/k8s/`, and `docker compose config` — **100% PASS**.
- **Live 5-Language Docker E2E & Chaos Suite (`./deploy/e2e/test_docker_e2e.sh`)**: All 4 scenarios **PASS** under tightened `0770` tmpfs, `0660` atomic files, `read_only: true`, and `cap_drop: [ALL]` (5/5 polyglot interop, 100% `SIGKILL` survival, 0-drop 3s collector restart, and 68 µs median cross-container shared `futex` wakeup).

---

## 8. Already-Verified Baseline Controls

The audit also verified the following security controls already present in OTLP-MMAP v2:
- **Rust `#![deny(unsafe_code)]`**: All wire codecs (`0x01`, `0x02`), TLV, Dictionary v2, collector pipelines, SDK, and PyO3 bindings compile with `unsafe` forbidden (isolated exclusively to `otlp-mmap-core/src/shm.rs`).
- **POSIX `kill(pid, 0)` Hardening**: `is_pid_alive()` rejects `pid == 0`, `pid == 1`, self PID, and negative `i32` casts (preventing `kill(-1, 0)` / `kill(0, 0)` hazards).
- **Kubernetes Restricted PSS & Bounded `emptyDir: Memory`**: Namespace enforces `restricted` PSS; all PodSpecs enforce `runAsNonRoot`, UID/GID `10001`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`, and explicit `sizeLimit` on every memory volume.
- **GitHub Actions SHA Pinning**: All 37 external `uses:` references are pinned to 40-character commit SHAs and verified automatically by `infra-lint`.
- **Zero Dictionary Spilling**: Oversized frames are rejected/split rather than spilled into the append-only dictionary.
- **MPSC Tombstone & Wrap Safety**: Rust/Java/Go handle `i32::MIN` safely via widened/unsigned arithmetic; Rust/Go cap MPSC unzeroed sweeps at `cap / 2`.
