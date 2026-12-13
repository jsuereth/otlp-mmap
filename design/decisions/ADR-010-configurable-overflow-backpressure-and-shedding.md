# ADR-010: Configurable Overflow Backpressure, Variable Blocking Levels, and Adaptive Watermark Shedding

- **Status**: Accepted
- **Date**: 2026-12-12 (Accepted 2026-12-13)
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2.1, 4, 4.1, 5.2, 6, 10.3, 10.4)
- **Related ADRs**: [ADR-001](ADR-001-failure-domain-and-crash-loss-model.md), [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md), [ADR-009](ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md)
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

### 4. Adaptive Watermark Shedding Semantics (`shed_watermark_pct`)

Before encoding a frame into a shard (when `shed_watermark_pct > 0`):
- Estimate fill ratio from `(local_tail - cached_head) / capacity` (refreshing `cached_head` only if the cached estimate meets or exceeds the watermark).
- If `fill_pct >= shed_watermark_pct`:
  - **Logs**: Drop if `severity_number < shed_min_log_severity` (default `< WARN [13]`).
  - **Traces**: At `SpanStart`, probabilistically keep only `shed_trace_sample_rate` (default `0.0`) of routine spans unless flagged as high-priority/error; if a span is shed at `SpanStart`, mark its in-SDK span handle as `shed` so subsequent `AddEvent`/`SetStatus`/`SpanEnd` calls are skipped cleanly (preventing orphan partial span events in the collector). If a shed span later records `StatusCode::ERROR`, the SDK **MAY** still emit a compact error log or promote-on-end if span attributes were retained.
  - **Metrics**: Never drop counter/histogram updates at the watermark (metrics are compact and critical for alerting); SDKs **MAY** omit optional exemplars above the watermark.
- Every shed event **MUST** increment `dropped_frames`, `lane_dropped_frames`, and (when bit `5` is enabled) `shed_frames` so benchmark harnesses and monitoring always report true end-to-end lossiness.

### 5. Collector End-to-End Backpressure & Metrics Priority (`--export-backpressure`)

To keep producer blocking guarantees intact end-to-end in `otlp-mmap-collector`:
1. **Metrics Priority Slot in `FairExportHub`**: Each watched `.otlp` file reserves a dedicated slot for `ExportMessage::Metrics` separate from its 64-slot Trace/Log queue, drained ahead of Traces/Logs. Trace/Log floods can never evict periodic metric exports.
2. **Configurable `--export-backpressure` (`OTLP_MMAP_EXPORT_BACKPRESSURE = drop | block`, default `drop`)**:
   - `drop`: Current behavior — drain threads never block on full `FairExportHub` queues and count `collector_queue_drop_events`.
   - `block`: When a file's own `FairExportQueue` is full, **only that file's drain thread** pauses reading from its mmap rings until a queue slot opens (checked periodically for shutdown/SIGBUS). Backpressure propagates strictly back into that single pod's mmap ring (preserving full sibling-pod isolation in multi-pod DaemonSets), where the pod's configured `OverflowPolicy` (`drop`, `block_timeout`, `block`, or `shed`) governs behavior cleanly.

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
| **`block` / `block`** *(Lossless end-to-end)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | **`0` (`0 / 0 / 0`) / `0`** | `14.39 ms` / `29.9k` | `4.59 ms` / `27.1k` | `3.42 ms` / `28.0k` | `14.79 ms` / `2.5k` |

Key findings verified by live measurement:
1. **Dedicated Metrics Priority Slot eliminated metric loss across all modes**: Even under `113.4k req/s` tail-drop saturation, `metric_drop_pct` dropped from `4%–34%` (pre-ADR-010) to **`0.00%`** across every pod (`Go`, `Java`, `Node.js`, `Python`).
2. **Per-file backpressure preserves strict sibling-pod isolation**: In `block` / `block` mode, only the flooding pods (`Go` and `Java`) experienced backpressure pacing; `Node.js` throughput actually *increased* (`24.4k → 28.0k req/s`, `p99 = 3.42 ms`) and `Python` (`p99 = 14.79 ms`, `0.0%` loss) was completely unaffected.
3. **End-to-end lossless delivery at `87.5k req/s`**: `block` + `--export-backpressure=block` achieved **`0` mmap drops, `0` collector queue drops, and `0.00% / 0.00% / 0.00%` aggregate loss** across all three telemetry signals.
4. **Protocol hardening caught during testing**: The `4 KiB` ring backpressure stress test exposed and fixed a wrap-around double-read hazard in `MpscConsumer::drain` (`otlp-mmap-core`) where `batch_bytes > ring_capacity` could wrap onto unzeroed frames before advancing `head`; `max_batch_bytes` is now capped to `self.capacity`.
