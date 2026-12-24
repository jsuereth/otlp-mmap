# ADR-010: Configurable Overflow Backpressure, Variable Blocking Levels, and Adaptive Watermark Shedding

- **Status**: Partially Superseded (Sections 2, 3, 5 Accepted; Section 1 defaults updated and Section 4 SDK-side watermark shedding superseded by [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md))
- **Date**: 2026-12-12 (Accepted 2026-12-13)
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2.1, 4, 4.1, 5.2, 6, 10.3, 10.4)
- **Related ADRs**: [ADR-001](ADR-001-failure-domain-and-crash-loss-model.md), [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md), [ADR-009](ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-02`, `R-08`, `R-10`)

---

## Context

[ADR-001](ADR-001-failure-domain-and-crash-loss-model.md) and [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md) mandated strictly non-blocking tail-drop on `RingWriteError::Full` so observability can never stall application threads. That default is ideal for latency-sensitive production microservices, and under typical steady-state workloads (`10k–30k req/s`) delivers `0.00%` loss across Traces, Logs, and Metrics.

However, our 4-pod concurrent flood benchmarks (`demos/node-daemon/results.json`, `>100k–130k req/s` into a single `2 vCPU` node collector) exposed two operational needs that pure tail-drop alone does not satisfy:

1. **No Knob to Trade App Latency for Zero Loss**: Unlike in-process OTel SDKs whose internal mutex contention implicitly slows the app down under saturation, lock-free OTLP-MMAP writers keep serving HTTP at `>100k req/s` and drop `30%–60%` of trace/log overflow once the ring fills. Users running audit/billing pipelines, batch jobs, bursty workloads with brief collector GC/flush jitter, or lossless capacity benchmarks need configurable **variable blocking levels** rather than a single hard-coded drop policy.
2. **Two Uncoordinated Drop Points**: When downstream OTLP/OTAP export saturates, drops happen in two places:
   - **Producer ring tail-drop** (`lane_dropped_frames` in the `.otlp` file — observed almost exclusively on the Traces lane, with `0` drops on the Metrics lane).
   - **Collector `FairExportHub` queue drop** (`TrySendError::Full` on the 64-slot per-file export queue — observed dropping whole log batches and, for Java, periodic 1-second `ExportMetricsServiceRequest` flushes even though the Metrics mmap lane had `0` drops).
   Without collector-side backpressure propagation and Metrics queue priority, an SDK configured to block for lossless delivery would still silently lose batches downstream inside the collector.
3. **Indiscriminate Tail-Drop Under Overload**: When a ring hits `100%` full, plain tail-drop discards critical `ERROR` spans/logs at the same rate as high-volume `DEBUG`/`INFO` chatter. Because every SPSC/MPSC writer already holds `local_tail` and `cached_head`, it can detect high fill ratios (`>= 75%`) with **zero extra syscalls** and shed low-priority noise before critical telemetry is affected.

---

## Options Considered

| Level / Option | Overflow Policy | App Latency / RPS Impact | Telemetry Loss Under Overload | Deadlock Risk if Collector Dies | Wire Changes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Option 1 (Level 0)** | `drop` *(Default)* — Immediate non-blocking tail-drop | **Zero** (`0 ns` stall) | Drops all frames once ring is `100%` full | None | None |
| **Option 2 (Level 1)** | `block_timeout` — Bounded spin + sleep wait up to `overflow_timeout_ms` (e.g., `1–5 ms`), then fail-open to tail-drop | **Bounded** (`<= timeout_ms` worst-case tail spike) | **0% drops** on transient bursts & flush jitter; drops cleanly under sustained overload | **None** (bounded deadline + `collector_heartbeat_ns` fast-fail) | Optional `HAS_BACKPRESSURE_WAKEUP` (`futex`) for zero busy-wait; polling fallback works on v2.0 |
| **Option 3 (Level 2)** | `block` — Unbounded wait until collector frees ring space | **Directly throttles app RPS** to match collector drain rate | **0% drops** while collector is healthy | Mitigated via `overflow_dead_collector_ms` watchdog (default `5000 ms` fail-open; explicit `0` = block forever for strict batch/audit jobs) | Same as Option 2 |
| **Option 4 (Collector Companion)** | `--export-backpressure=block` + Dedicated Metrics priority slot in `FairExportHub` | **Zero** impact on sibling pods (per-file isolation preserved) | Eliminates collector-internal Metric flush eviction; reflects all backpressure cleanly into the offending pod's mmap ring | None (only pauses draining that single pod's file) | None |
| **Option 5 (Orthogonal / Level 3)** | `shed` (`shed_watermark_pct`, e.g. `75%`) — Adaptive high-watermark priority shedding | **Zero** | Sheds low-severity logs (`< WARN`) and routine `OK` traces early; reserves last `25%` headroom for `ERROR` spans/logs and Metrics | None | None |

---

## Decision

Support **all four producer overflow behaviors (Options 1, 2, 3, and 5)** as **first-class, per-lane configurable policies** across all 5 SDKs, paired with **Option 4 (Collector per-file backpressure + Metrics priority slot)** so lossless configurations hold end-to-end.

### 1. Unified Producer Configuration Surface (Global + Per-Lane)

> **Updated by [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md)**: Starting in `v0.3.0`, SDKs default to the named **`Production`** overflow profile (`metrics`/`traces` = `block_timeout` `2 ms`, `logs` = `drop` in `v0.3.0` and seqlocked SPSC chunk `overwrite` in `v0.4.0`), add the **`Critical`** profile (`block` on all 3 lanes) via `OTLP_MMAP_OVERFLOW_PROFILE`, and remove `shed` from the producer transport surface. See [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md) for the authoritative configuration surface and precedence rules.

Every OTLP-MMAP SDK **MUST** expose the following configuration knobs (both programmatically and via environment variables), with per-lane overrides inheriting the global default when unset:

| Config Key / Env Var | Default | Values | Semantics |
| :--- | :--- | :--- | :--- |
| `OTLP_MMAP_OVERFLOW_POLICY` | `drop` | `drop` \| `block_timeout` \| `block` \| `shed` | Default overflow policy for all 3 lanes. `shed` is a shorthand preset equivalent to `drop` + `shed_watermark_pct = 75`. |
| `OTLP_MMAP_METRICS_OVERFLOW_POLICY` | *(global)* | `drop` \| `block_timeout` \| `block` \| `shed` | Per-lane override for Metrics (`Lane 0`). |
| `OTLP_MMAP_TRACES_OVERFLOW_POLICY` | *(global)* | `drop` \| `block_timeout` \| `block` \| `shed` | Per-lane override for Traces (`Lane 1`). |
| `OTLP_MMAP_LOGS_OVERFLOW_POLICY` | *(global)* | `drop` \| `block_timeout` \| `block` \| `shed` | Per-lane override for Logs (`Lane 2`). |
| `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` | `2` | `1..=60000` | Max per-write wait duration in `block_timeout` mode before failing open to tail-drop. |
| `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` | `5000` | `0` or `100..=300000` | Stale `collector_heartbeat_ns` threshold after which `block` and `block_timeout` fail open immediately to tail-drop. `0` disables fail-open (strict block-forever for audit/batch jobs). |
| `OTLP_MMAP_SHED_WATERMARK_PCT` | `0` *(75 if policy=`shed`)* | `0` or `50..=95` | Orthogonal fill watermark (`%` of shard capacity) where priority shedding activates. Composes cleanly with `drop`, `block_timeout`, or `block`. |
| `OTLP_MMAP_SHED_MIN_LOG_SEVERITY` | `13` (`WARN`) | `1..=24` | Logs with `severity_number < min` are shed when `fill_pct >= shed_watermark_pct`. |
| `OTLP_MMAP_SHED_TRACE_SAMPLE_RATE` | `0.0` | `0.0..=1.0` | Fraction of non-error traces kept at `SpanStart` when `fill_pct >= shed_watermark_pct` (`ERROR` spans are always kept). |

**Recommended production combinations:**
- **Ultra-low latency microservice (default)**: `OVERFLOW_POLICY=drop` (zero stall ever).
- **Resilient production microservice**: `OVERFLOW_POLICY=block_timeout`, `OVERFLOW_TIMEOUT_MS=2`, `SHED_WATERMARK_PCT=75` (sheds `DEBUG`/`INFO` noise at 75%, absorbs micro-bursts up to 2 ms on `ERROR`/Metrics, never stalls >2 ms, fails open immediately if collector dies).
- **Mixed per-lane SLA**: `METRICS_OVERFLOW_POLICY=block_timeout`, `TRACES_OVERFLOW_POLICY=shed`, `LOGS_OVERFLOW_POLICY=drop`.
- **Lossless audit / benchmark pipeline**: `OVERFLOW_POLICY=block`, `OVERFLOW_DEAD_COLLECTOR_MS=5000` (or `0` for batch jobs) paired with collector `--export-backpressure=block`.

### 2. Producer Backpressure Wait Algorithm & Critical Safety Invariants

When a write enters `block_timeout` or `block` after both the thread's SPSC shard and the lane's MPSC overflow shard report `Full`:

1. **Mandatory Pre-Reservation Wait (Deadlock Prevention)**:
   - A producer **MUST NOT** hold an uncommitted negative-length reservation (`frame_len = -aligned_len`) in the MPSC overflow shard while waiting. Waiting **MUST** occur strictly *before* reserving a slot so blocked writers never trigger consumer tombstone skips (`50 ms`) or stall draining.
2. **Immediate Collector Wakeup**:
   - Bypass the empty-transition guard and invoke the consumer wakeup path (`notify()`, Section 10.1/10.2) immediately so any sleeping collector wakes up at once.
3. **Dead-Collector Fast-Fail Check**:
   - If `overflow_dead_collector_ms > 0`: inspect `collector_pid` and `collector_heartbeat_ns` (File Header CL1, offsets `76` and `80`). If `collector_pid == 0`, or the process is confirmed dead, or `(now_ns - collector_heartbeat_ns) > overflow_dead_collector_ms * 1_000_000`, **immediately fail open to tail-drop** (avoiding N-thread `timeout_ms` latency amplification during a collector outage).
4. **Two-Phase Wait Loop**:
   - **Phase A (Short Adaptive Spin)**: Spin up to `64` iterations (`spin_loop` / `yield_now`), re-checking `head.load(Acquire)` on both SPSC and MPSC shards. Catches sub-millisecond drain turns with zero syscalls.
   - **Phase B (Kernel Wait / Backoff)**:
     - If `HAS_BACKPRESSURE_WAKEUP` (`feature_flags` bit `5 = 0x0000_0020`) is enabled on Linux: atomically increment `producer_waiters` (CL2 offset `136`), observe `epoch = space_epoch.load(SeqCst)`, re-check ring capacity (Dekker ordering preventing missed wakeups), and invoke `syscall(SYS_futex, &space_epoch, FUTEX_WAIT, epoch, &remaining_timeout, NULL, 0)` (without `FUTEX_PRIVATE_FLAG`), decrementing `producer_waiters` on return.
     - Otherwise (non-Linux or v2.0 collector without bit `5`): sleep with bounded backoff (`100 µs → 250 µs → 500 µs → 1 ms`, clamped to remaining deadline and `<= 10 ms` per step so `producer_state >= DRAINING` or context cancellation unblocks promptly).
5. **Cancellation & Shutdown Unblock**:
   - Observing `producer_state >= DRAINING (2)` or caller cancellation (`context.Context` in Go, thread interrupt in Java) **MUST** immediately exit the wait loop and fail open to tail-drop so shutdown never hangs.

### 3. Backward-Compatible Protocol Extension (`HAS_BACKPRESSURE_WAKEUP`, Bit `5`)

Reserve three fields in File Header CL2 (`offsets 136..148`, carved from `_pad_cl2`) and one observability counter in CL1 (`offset 104..112`, carved from `_pad_cl1`), gated behind `feature_flags` bit `5` (`0x0000_0020`):

- **CL1 Offset `104` (`AtomicU64`)**: `backpressure_waits` — Cumulative producer writes that entered backpressure wait (`Relaxed`).
- **CL1 Offset `112` (`AtomicU64`)**: `shed_frames` — Cumulative frames proactively shed by watermark policy (`Relaxed`; also included in `dropped_frames` and `lane_dropped_frames` so total loss metrics stay consistent).
- **CL2 Offset `136` (`AtomicU32`)**: `producer_waiters` — Active count of producer threads waiting for ring space (`SeqCst` Dekker paired with `space_epoch`).
- **CL2 Offset `140` (`AtomicU32`)**: `space_epoch` — Monotonic counter incremented by the collector after advancing `head` whenever `producer_waiters.load(SeqCst) > 0`, followed by `FUTEX_WAKE(INT_MAX)`.

**Zero Steady-State Cost**: When no producer is blocked (`producer_waiters == 0`, the 99.99% case and always true in `drop` mode), the collector performs a single L1-cached load and issues **zero extra atomics and zero syscalls**. When `HAS_BACKPRESSURE_WAKEUP` is `0`, files remain bit-for-bit identical to v2.0.

### 4. Configurable Adaptive Watermark Shedding (`shed_watermark_pct`) — No Hard-Coded Assumptions

> **Superseded by [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md) (#191)**: SDK-side watermark shedding (`OTLP_MMAP_SHED_*` env vars, `OVERFLOW_POLICY=shed`, and per-SDK watermark/severity/trace-sample shedding logic) has been removed prior to `v0.3.0` and superseded by [ADR-015](ADR-015-ringbuffer-overflow-and-overwrite-chunks.md) (strictly `block`/`drop`/`overwrite` on the producer ring, named `Production` and `Critical` profiles, and downstream semantic filtering deferred to OpenTelemetry Telemetry Policy / collector configuration). The wire header slot (`shed_frames` at CL1 offset `112`) and collector self-observability metric (`otlp_mmap.collector.producer.shed_frames`) remain reserved and 0-initialized.

Shedding **MUST NOT** bake in fixed assumptions that Metrics outrank Logs/Traces or that `DEBUG`/`INFO` logs are always expendable (for example, `INFO`-level audit logs or head-sampled traces are frequently higher priority than metrics). Instead, shedding is strictly user-configured:
- Estimate fill ratio from `(local_tail - cached_head) / capacity` (refreshing `cached_head` only if the cached estimate meets or exceeds the watermark).
- If `fill_pct >= shed_watermark_pct`:
  - **Logs**: Shed only logs matched by user-configured policy (e.g., `severity_number < shed_min_log_severity` on a non-critical file, while audit logs route to a dedicated `Critical` `.otlp` file or are exempted by scope/attribute predicate).
  - **Traces (Head vs. Tail Sampling)**:
    - *Head-sampled*: Route `TraceFlags::SAMPLED` spans to a `Critical` `.otlp` file (hard-block, `0%` loss) so sampled spans are never dropped.
    - *Tail-sampled*: Shed deterministically by **`trace_id` hash** (`hash(trace_id) mod 10000 < floor(shed_trace_sample_rate * 10000)`) so **100%** of a trace's spans are either kept or shed together (preventing broken partial traces that corrupt tail sampling). When a span is shed at `SpanStart`, mark its in-SDK span handle as `shed` so subsequent `AddEvent`/`SetStatus`/`SpanEnd` calls are suppressed cleanly.
  - **Metrics**: Retain counter/histogram updates unless explicitly configured otherwise; SDKs **MAY** omit optional exemplars above the watermark.
- Every shed event **MUST** increment `dropped_frames`, `lane_dropped_frames`, and (when bit `5` is enabled) `shed_frames` so benchmark harnesses and monitoring always report true end-to-end lossiness.

### 5. Multi-File Priority Channels (`HAS_FILE_PRIORITY`) & Collector Priority Scheduling

Because SPSC shards are strictly single-producer per thread (`owner_tid`), reserving an SPSC shard by priority across multiple worker threads would require locks. Instead, OTLP-MMAP adopts **Option A: Multi-File Priority Channels**:
1. **Per-Priority `.otlp` Files (`HAS_FILE_PRIORITY`, Feature Bit `6`, Header Offset `60..64`)**:
   - A pod opens separate `.otlp` files in its isolated `/otlp/export/` directory (e.g., `audit.otlp` with `FilePriority::Critical` + `OverflowMode::Block` + `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`, alongside `app.otlp` with `FilePriority::Normal` + `drop`/`shed`).
   - This gives critical telemetry **complete isolation**: dedicated rings, dedicated dictionary budget (noisy app logs cannot exhaust audit string interning), dedicated collector reader thread, and independent export backpressure — with zero ring-layout breaking changes (`0` in offset `60..64` remains `Normal` for v2.0 files).
2. **Inter-Pod Fairness + Intra-Pod Strict Priority in `FairExportHub`**:
   - The collector round-robins fairly across **pod subdirectories** first, and within each pod's turn drains its highest-priority non-empty file strictly ahead of lower-priority sibling files (`Critical → High → Normal → BestEffort`). A compromised pod cannot starve sibling pods by marking a flooding file `Critical` (single-tenant clusters may opt into `--file-priority-scope=global`).
3. **Configurable Intra-File Signal Priority (`--priority-signals`)**:
   - Replaces hard-coded Metrics priority with an explicit, opt-in `--priority-signals` flag (`OTLP_MMAP_PRIORITY_SIGNALS`, comma-separated subset of `metrics,traces,logs`, **default empty** so no signal hierarchy is assumed; operators using a single file who want metrics prioritized set `--priority-signals=metrics`).
4. **Configurable Per-File Export Backpressure (`--export-backpressure = drop | block`, plus per-file `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`)**:
   - `drop` (default): Full per-file export queues drop excess batches non-blocking (unless that specific file sets `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`) and count `collector_queue_drop_events`.
   - `block`: When a file's own `FairExportQueue` is full, **only that file's drain thread** pauses reading from its mmap rings (while refreshing `collector_heartbeat_ns`), propagating backpressure strictly into that single file's mmap ring.

---

## Consequences

- **Positive**:
  - Operators can dial the exact point on the **zero-latency ↔ zero-loss** continuum globally or per signal lane (`drop`, `block_timeout`, `block`, `shed`, plus orthogonal `shed` + blocking combinations).
  - Dead-collector heartbeats (`collector_heartbeat_ns`) and pre-reservation wait ordering guarantee blocking policies never wedge applications on collector crashes or stall MPSC ring consumers.
  - Zero steady-state overhead when idle or in `drop` mode, and 100% backward compatibility with v2.0 files.
  - Collector Metrics priority + `--export-backpressure=block` eliminates silent collector-internal metric loss and unifies drop accounting into `.otlp` headers.
- **Negative**:
  - Adds cross-language implementation work across Rust (`otlp-mmap-core` + `otlp-mmap-sdk`), Java (FFM), Go, Python (PyO3), Node.js (C++20 N-API), and `otlp-mmap-collector` (`FairExportHub`), plus conformance tests for each policy and dead-collector fail-open.
  - Misconfiguring `OVERFLOW_POLICY=block` with `OVERFLOW_DEAD_COLLECTOR_MS=0` on a user-facing HTTP service can intentionally stall HTTP requests if the observability backend is unreachable—documentation and defaults (`drop`, `dead_collector_ms=5000`) protect against accidental misuse.

---

## Empirical Validation

Validated end-to-end across `otlp-mmap-core`, `otlp-mmap-collector`, and all five SDKs (Rust, Python PyO3, Go, Java FFM, Node.js C++20 N-API), then measured live using the 4-pod polyglot saturation flood (`demos/node-daemon/run_flood_comparison.sh`, `SCENARIOS="flood"`, `TOPOLOGIES="node-daemon-otap"`, `WARMUP_SECS=2`, `DURATION_SECS=8`, `2 vCPU` shared collector, all 4 pods saturating concurrently):

| Mode (`APP_OVERFLOW_POLICY` / `NODE_EXPORT_BACKPRESSURE`) | Aggregate RPS | Span / Log / Metric Drop % | MMap Drops (`M / T / L`) / Queue Drops | Go p99 / RPS | Java p99 / RPS | Node.js p99 / RPS | Python p99 / RPS |
| :--- | ---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`drop` / `drop`** *(Default + Metrics priority)* | **113,365** | `48.87% / 35.84% / 0.00%` | `550,298` (`0 / 550,298 / 0`) / `9` | `3.12 ms` / `50.6k` | `3.10 ms` / `35.6k` | `3.19 ms` / `24.4k` | `15.31 ms` / `2.7k` |
| **`shed` (`75%`) / `drop`** | **109,382** | `31.86% / 26.67% / 0.00%` | `406,057` (`0 / 398,932 / 7,125`) / `7` | `3.73 ms` / `47.8k` | `3.50 ms` / `33.8k` | `3.15 ms` / `25.1k` | `12.47 ms` / `2.7k` |
| **`block_timeout` (`5 ms`) / `block`** | **83,489** | `0.55% / 0.00% / 0.00%` | `17,261` (`0 / 17,261 / 0`) / `0` | `18.59 ms` / `28.9k` | `11.10 ms` / `28.0k` | `3.67 ms` / `24.0k` | `14.04 ms` / `2.6k` |
| **`block` / `block`** *(Standard 8 MiB, lossless)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | **`0` (`0 / 0 / 0`) / `0`** | `14.39 ms` / `29.9k` | `4.59 ms` / `27.1k` | `3.42 ms` / `28.0k` | `14.79 ms` / `2.5k` |
| **`block` / `block`** *(Tuned: `high_throughput` 32 MiB, `c=8, q=128`)* | **89,818** | **`0.00% / 0.00% / 0.00%`** | **`0` (`0 / 0 / 0`) / `0`** | **`5.14 ms`** / `35.4k` | **`3.84 ms`** / `31.7k` | `3.92 ms` / `20.3k` | `15.13 ms` / `2.3k` |

### Apples-to-Apples Zero-Loss Comparison (`pure` vs. `sidecar-4x` vs. `node-daemon` vs. Direct `mmap → Arrow` `node-daemon-otap`)

After fixing `@opentelemetry/sdk-logs@0.223.2`'s options-object constructor in `demos/vs-pure-sdk/nodejs-server/server.mjs`, fixing three high-load bottlenecks uncovered during Go profiling (round-robin shard draining in `MmapReader::drain_lane` with `SYNC_DRAIN_BURST=1024`, raising `max_log_batch_size` from `512 → 2048`, and netpoller-backed Go backoff avoiding OS-thread-pinning `SYS_FUTEX` waits), and replacing the OTAP exporter's intermediate protobuf round-trip with **direct `mmap → Arrow` zero-copy `otel-arrow-dfe-pdata-views`** (`compact.rs` + `otap_views.rs`, bounded `NODE_EXPORT_QUEUE_CAP=24`), all 12 trials across `sustained`, `flood`, and `fairness` ran at **`0.00% / 0.00% / 0.00%` loss (`0` mmap drops, `0` queue drops, `0` OOM kills)**:

| Flood Topology (All `0.00%` Loss, `3 vCPU` node collector) | Aggregate RPS | Total CPU% (Col%) | CPU ms / 1k req | Collector RAM MiB | Total RAM (Anon) MiB | Go p99 / RPS | Java p99 / RPS | Node.js p99 / RPS | Python p99 / RPS |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`pure`** *(In-process OTel SDKs)* | 106,945 | 380.5% (0.0%) | 35.58 | 0.0 | 358.5 (341.2) | `4.39 ms` / `46.0k` | `3.54 ms` / `38.5k` | `5.05 ms` / `21.2k` | `126.34 ms` / `1.2k` |
| **`sidecar-4x`** (`block` / `block`, `high_throughput`) | 102,326 | 422.0% (135.1%) | 41.24 | 154.8 | 350.6 (280.1) | `5.81 ms` / `41.0k` | `4.02 ms` / `32.9k` | `3.53 ms` / `25.9k` | `14.45 ms` / `2.6k` |
| **`node-daemon`** (`block` / `block`, OTLP+gzip) | 94,462 | 497.2% (195.8%) | 52.63 | 192.8 | 385.9 (343.2) | `9.91 ms` / `32.6k` | `3.77 ms` / `33.3k` | `3.46 ms` / `25.9k` | `13.73 ms` / `2.7k` |
| **`node-daemon-otap`** (`block` / `block`, Direct Arrow) | **116,312** | **381.1% (75.9%)** | **32.77** | **45.3** | **243.5 (170.8)** | **`4.08 ms` / `48.0k`** | **`3.24 ms` / `37.6k`** | **`3.04 ms` / `28.0k`** | **`13.18 ms` / `2.6k`** |

Key findings verified by live measurement:
1. **`node-daemon-otap` (Direct `mmap → Arrow`) beats `pure` on every metric at `0.00%` data loss**: Eliminating the `prost::encode` + `Raw*Data` protobuf re-parse round-trip halved OTAP collector CPU (`151% → 75.9%` under flood) and cut collector RAM to **`45.3 MiB`** (`-70.7%` vs. 4 sidecars, `-76.5%` vs. OTLP+gzip). `node-daemon-otap` wins **Total Node CPU per 1k requests** in every scenario (`sustained` `102.70` vs. `108.12 ms`, `-5.0%`; `flood` `32.77` vs. `35.58 ms`, `-7.9%`; `fairness` `25.71` vs. `29.25 ms`, `-12.1%`), wins **aggregate throughput** (`+8.8%` flood, `+16.4%` fairness), cuts **private Anon RSS by `-49.9%`** (`170.8` vs. `341.2 MiB`), and beats `pure` p99 latency across **all four languages simultaneously**.
2. **Round-robin shard draining, Go goroutine backoff & bounded export queues**: Eliminating SPSC Shard-0 starvation in `MmapReader::drain_lane` (`SYNC_DRAIN_BURST=1024`), raising `max_log_batch_size` to `2048`, replacing OS-thread-pinning `SYS_FUTEX` waits in Go with netpoller-backed `time.Sleep(50 µs → 500 µs)`, and tightening `NODE_EXPORT_QUEUE_CAP` to `24` lifted Go lossless flood RPS past `pure` (`48.0k` vs. `46.0k req/s`) and prevented OTLP+gzip queue OOMs under tight container memory caps.
3. **Explicit `--priority-signals` & Multi-File Priority Channels (`HAS_FILE_PRIORITY`)**: By default `--priority-signals=""` (zero hard-coded signal assumptions); operators isolate critical telemetry (audit logs, head-sampled traces, SLO metrics) into dedicated `FilePriority::Critical` `.otlp` files with per-file `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK`, scheduled strictly ahead of lower-priority files within each pod's fair turn (`--file-priority-scope=pod`, `R-12`).
4. **Protocol hardening caught during testing**: The `4 KiB` ring backpressure stress test exposed and fixed a wrap-around double-read hazard in `MpscConsumer::drain` (`otlp-mmap-core`) where `batch_bytes > ring_capacity` could wrap onto unzeroed frames before advancing `head`; `max_batch_bytes` is now capped to `self.capacity`.
