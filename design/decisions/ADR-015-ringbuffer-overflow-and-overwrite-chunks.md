# ADR-015: Ringbuffer Overflow Semantics (`block`, `drop`, `overwrite`), Named Profiles, and Seqlocked SPSC Overwrite Chunks

- **Status**: Accepted (`v0.3.0`: Named Overflow Profiles & `block`/`block_timeout`/`drop` across all 5 SDKs; `v0.4.0`: Seqlocked Fixed-Size Chunk `overwrite` on SPSC Shards)
- **Date**: 2026-12-24
- **Tracking Issue**: #191
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 4, 5.1, 5.2, 6.1, 6.2, 10.3, 10.4)
- **Related ADRs**: [ADR-001](ADR-001-failure-domain-and-crash-loss-model.md), [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md), [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md) *(supersedes Section 4 and updates Section 1 defaults)*, [ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-02`, `R-08`, `R-10`, `R-12`)

---

## Context

[ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md) introduced producer overflow policies (`drop`, `block_timeout`, `block`), SDK-side watermark shedding (`shed`), and multi-file priority channels (`HAS_FILE_PRIORITY`), keeping non-blocking `drop` across all three lanes as the default.

Design review (#191) identified three issues to address across `v0.3.0` and `v0.4.0`:

1. **SDK-side semantic shedding blurs the transport boundary**: [ADR-010 Section 4](ADR-010-configurable-overflow-backpressure-and-shedding.md) put log-severity and trace-sampling logic inside all five polyglot SDK ring writers. That duplicated policy logic across five languages, broke [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)'s thin-shim principle, and overlapped with OpenTelemetry's **Telemetry Policy** layer (`opentelemetry-proto`). Producer rings should expose strictly **transport-level overflow mechanics**.
2. **`drop`-all is a poor default for production services**: Brief collector flush jitter drops spans and metrics needlessly when a bounded `2 ms` wait (`block_timeout`) absorbs micro-bursts safely—provided writes fail open immediately when no collector is attached (`collector_pid == 0`). Meanwhile, logs are high-volume diagnostic streams that should never block and benefit more from retaining the **newest** crash-proximate records (`overwrite` / drop-oldest) than old pre-outage entries (`drop`).
3. **Variable-length byte-stream rings cannot safely overwrite**: Advancing `head` from a producer on [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)'s variable-length ring requires parsing frame headers concurrently with the consumer, risking torn reads, corrupt `frame_len`, and MPSC reservation races. Safe lock-free `overwrite` needs fixed-size seqlocked chunks on SPSC shards with explicit MPSC fallback.

---

## Decision

### 1. Strictly Three App ↔ Ringbuffer Producer Overflow Decisions

When a lane's buffer is full, the producer ring supports **strictly three** decisions:

| Decision | Semantics | App Latency Impact | Retained Under Overload |
| :--- | :--- | :--- | :--- |
| **`block`** *(and bounded **`block_timeout`**)* | Wait for the collector to advance `head` (bounded by `overflow_timeout_ms` in `block_timeout`, or until space frees in `block`). Guarded by `overflow_dead_collector_ms` (default `5000 ms`; `0` = block indefinitely). | Bounded (`<= timeout_ms`) or paces app RPS to drain rate | **0% loss** on transient bursts (`block_timeout`) or sustained load (`block` + collector backpressure) |
| **`drop`** *(drop-newest / tail-drop)* | Discard the incoming frame immediately and increment `dropped_frames`, `dropped_bytes`, and `lane_dropped_frames`. | **Zero** (`0 ns`) | Oldest unread frames in the ring |
| **`overwrite`** *(drop-oldest / head-evict)* | Evict the oldest unread chunk on the thread's SPSC shard (`v0.4.0`). MPSC overflow falls back to `drop`. | **Zero** (`0 ns`) | **Newest** frames (e.g., crash-proximate logs), with evicted frames accounted in drop counters |

Mandatory safety invariants from [ADR-010 Section 2](ADR-010-configurable-overflow-backpressure-and-shedding.md) remain enforced for `block` and `block_timeout`:
- **Pre-reservation MPSC wait only**: Never hold an uncommitted negative-length MPSC reservation while waiting.
- **Immediate dead/unattached-collector fail-open**: Whenever `overflow_dead_collector_ms > 0`, producers **MUST** fail open immediately to `drop` (zero wait, zero `backpressure_waits`) if `collector_pid == 0`, `collector_heartbeat_ns == 0`, or `(now_ns - collector_heartbeat_ns) > overflow_dead_collector_ms * 1_000_000`.
- **Shutdown & cancellation unblock**: `producer_state >= DRAINING (2)` or caller cancellation exits waiting immediately.

### 2. Per-Signal Granularity Only; Multi-File Priority for Mixed Intra-Signal Policies

Overflow policies are configured **strictly per signal (`metrics`, `traces`, `logs`)**—one policy per lane in a `.otlp` file.

Services needing mixed policies within the **same** signal (e.g., lossless audit logs alongside droppable/overwritable debug logs, or head-sampled traces alongside best-effort traces) **MUST** open separate `.otlp` files using [ADR-010 Section 5](ADR-010-configurable-overflow-backpressure-and-shedding.md) Multi-File Priority Channels (`HAS_FILE_PRIORITY`). Separate files isolate rings, dictionary budgets, and collector scheduling with zero hot-path complexity.

### 3. Named Overflow Profiles (Default: `Production`)

All five SDKs (`Rust`, `Go`, `Java`, `Python`, `Node.js`) ship two named overflow profiles plus an explicit drop-everything helper:

| Profile | `metrics` | `traces` | `logs` | `timeout_ms` | `dead_collector_ms` | Target Workload |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| **`Production`** *(Default)* | `block_timeout` | `block_timeout` | `overwrite` *(uses `drop` in `v0.3.0` until `v0.4.0`)* | `2` | `5000` | General production services: absorbs bursts on metrics/traces (`<= 2 ms`), never blocks logs, fails open immediately if collector is absent/down. |
| **`Critical`** | `block` | `block` | `block` | `2` | `5000` *(set `0` for strict batch/audit)* | Lossless audit, billing, compliance, and capacity benchmarks. Protected by `dead_collector_ms` unless explicitly `0`. |
| *(Opt-in: `drop_all`)* | `drop` | `drop` | `drop` | `2` | `5000` | Ultra-low-latency edge/trading paths (`OTLP_MMAP_OVERFLOW_POLICY=drop` or `OverflowConfig::drop_all()`). |

#### Configuration Precedence Across All 5 SDKs

Resolved in order (later entries override earlier ones):

1. Default: **`Production`** (`metrics = block_timeout`, `traces = block_timeout`, `logs = drop` in `v0.3.0` / `overwrite` in `v0.4.0`, `timeout_ms = 2`, `dead_collector_ms = 5000`).
2. `OTLP_MMAP_OVERFLOW_PROFILE` (`production` | `critical`, case-insensitive).
3. `OTLP_MMAP_OVERFLOW_POLICY` (`drop` | `block_timeout` | `block` [| `overwrite` in `v0.4.0`]) — overrides all 3 lanes.
4. Per-lane overrides: `OTLP_MMAP_METRICS_OVERFLOW_POLICY`, `OTLP_MMAP_TRACES_OVERFLOW_POLICY`, `OTLP_MMAP_LOGS_OVERFLOW_POLICY`.
5. Timings: `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (`1..=60000`, default `2`) and `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (`0` or `100..=300000`, default `5000`).

Programmatic builders expose `production()` (default), `critical()`, `drop_all()` / `dropAll()`, and per-lane setters across all five languages.

### 4. Safe Lock-Free `overwrite` Design (`v0.4.0`): Seqlocked Fixed-Size Chunks on SPSC Shards

#### Chunk Layout

An SPSC shard configured for `overwrite` partitions its power-of-two `capacity` into `N = capacity / chunk_size` fixed-size **seqlocked chunks**, where `chunk_size` is **`4 KiB`** (`4096 B`) or **`16 KiB`** (`16384 B`) (`chunk_size >= max_frame_size + 64`, `N >= 4`):

```text
SPSC Overwrite Shard Data Buffer (capacity = N * chunk_size):
+--------------------+--------------------+-----+--------------------+
| Chunk 0            | Chunk 1            | ... | Chunk N-1          |
| [ChunkHeader 64B]  | [ChunkHeader 64B]  |     | [ChunkHeader 64B]  |
| [Packed 8B frames] | [Packed 8B frames] |     | [Packed 8B frames] |
+--------------------+--------------------+-----+--------------------+

ChunkHeader (64 B, 1 cache line):
  offset  0: seq              AtomicU64  // even = readable/stable; odd = producer recycling chunk
  offset  8: committed_bytes  AtomicU32  // monotonic valid frame byte length within chunk data
  offset 12: frame_count      AtomicU32  // frames committed in this chunk generation (eviction accounting)
  offset 16: _pad             [u8; 48]   // zeroed
```

Standard 8-byte aligned frames pack sequentially inside `[64 .. chunk_size)` and **never span chunk boundaries**.

#### Producer Algorithm (Lock-Free, Crash-Immediate, Single Writer)

The shard-owning thread tracks `chunk_tail: u64`, `active_used: u32`, and `active_frames: u32`:

1. Compute `aligned_len = align_up(8 + payload_len, 8)`. If `aligned_len > chunk_size - 64` or `aligned_len > max_frame_size`, increment drop counters and return `MessageTooLarge`.
2. **Fits in Active Chunk (`idx = chunk_tail & (N - 1)`)**:
   - Write frame at `chunk[idx].data[active_used .. active_used + aligned_len]` (safe while `seq` is **even** because the consumer reads strictly `< committed_bytes`).
   - Update `active_used += aligned_len`, `active_frames += 1`, store `frame_count` (`Relaxed`), and publish `committed_bytes.store(active_used, Release)` (preserving `SIGKILL` crash-immediate durability).
3. **Chunk Rollover / Head Eviction (Active Chunk Full)**:
   - Advance `chunk_tail += 1`; `next_idx = chunk_tail & (N - 1)`; `old_seq = chunk[next_idx].seq.load(Relaxed)` (even).
   - **Seqlock begin (odd)**: `chunk[next_idx].seq.store(old_seq + 1, Release)` + `fence(Release)` (or `fetch_add(1, AcqRel)`), invalidating any concurrent reader snapshot.
   - **Eviction accounting**: If `old_seq > 0` and unread (`chunk_tail - N >= shard.head.load(Acquire)`), add `chunk[next_idx].frame_count` and `committed_bytes` to `dropped_frames`, `dropped_bytes`, and `lane_dropped_frames`.
   - **Reset & write first frame**: Zero `committed_bytes`, write frame at offset `0`, set `frame_count = 1`, `committed_bytes = aligned_len`.
   - **Seqlock end (even)**: `chunk[next_idx].seq.store(old_seq + 2, Release)`, publish `shard.tail.store(chunk_tail, Release)`, update local `active_used = aligned_len`, `active_frames = 1`.

#### Consumer Algorithm (Lock-Free, Torn-Free Snapshot Copy)

The collector tracks `(local_chunk_head: u64, local_byte_off: u32)`:

1. Load `avail_chunk_tail = shard.tail.load(Acquire)`. If `avail_chunk_tail >= local_chunk_head + N`, fast-forward `local_chunk_head = avail_chunk_tail - (N - 1)` and reset `local_byte_off = 0`.
2. For `idx = local_chunk_head & (N - 1)`:
   - Load `seq1 = chunk[idx].seq.load(Acquire)`. If `(seq1 & 1) != 0` (recycling in progress), skip ahead (`local_chunk_head += 1`, `local_byte_off = 0`) and retry.
   - Load `avail_bytes = chunk[idx].committed_bytes.load(Acquire)` and validate `local_byte_off <= avail_bytes <= chunk_size - 64`.
   - Copy `chunk[idx].data[local_byte_off .. avail_bytes]` into private scratch via relaxed atomic loads, execute `fence(Acquire)`, and load `seq2 = chunk[idx].seq.load(Acquire)`.
   - If `seq1 != seq2`, the writer lapped during our copy: discard scratch, fast-forward `local_chunk_head = max(local_chunk_head + 1, shard.tail.load(Acquire).saturating_sub(N - 1))`, reset `local_byte_off = 0`, and retry.
   - Otherwise decode private scratch, set `local_byte_off = avail_bytes`, and if `local_chunk_head < avail_chunk_tail`, advance `local_chunk_head += 1`, `local_byte_off = 0`, and store `shard.head.store(local_chunk_head, Release)`.

#### Aeron MPSC Does NOT Allow `overwrite` (Falls Back to `drop`)

MPSC shards allow concurrent CAS reservations and negative-length in-flight slots (`frame_len = -aligned_len`), making head-eviction unsafe without locks.

- **MPSC always executes `drop` (drop-newest)** when the lane's configured overflow mode is `overwrite`.
- Leased SPSC shards in `overwrite` mode evict their own oldest chunk directly instead of spilling to MPSC.

> **Operational Caveat (MPSC `drop` Fallback)**: Even in **`overwrite`** mode, records **can still be dropped (drop-newest)** if concurrent active writer threads exceed `num_spsc_shards` and spill onto the shared Aeron MPSC shard—or when `num_spsc_shards == 0` (`Edge` `2 MiB` preset), or for virtual threads / excess goroutines routed to MPSC. Operators relying on `overwrite` **MUST** size `num_spsc_shards` (up to `63` per lane) for their peak concurrent writer thread count.

### 5. Clean `0.x` Wire Evolution (No Legacy Feature-Flag Churn Before `1.0`)

During `0.x` development, we avoid backward-compatibility feature-flag sprawl for wire refinements. In `v0.4.0`, `LaneDescriptor` (`64 B`) will add first-class `overflow_mode` (`0 = StandardByteStream`, `1 = SeqlockChunkOverwrite`) and `chunk_size_log2` (`12 = 4 KiB`, `14 = 16 KiB`) fields directly (e.g., `default_codec: u16` at offset `44`, `overflow_mode: u8` at `46`, `chunk_size_log2: u8` at `47`). Strict wire freezes begin at `v1.0.0`.

### 6. Downstream Export Filtering Explicitly Out of Scope

This ADR covers strictly the **App ↔ Ringbuffer** transport boundary. Semantic filtering, severity gating, trace sampling, and downstream load-shedding are deferred to OpenTelemetry's **Telemetry Policy** specification (`opentelemetry-proto`) and collector-side configuration ([ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)).

---

## Phased Delivery Plan

- **Phase 1 (`v0.3.0`)**:
  - Remove legacy SDK-side watermark shedding (`OTLP_MMAP_SHED_*`, `OVERFLOW_POLICY=shed`) *(prerequisite PR #197)*.
  - Switch all 5 SDKs (`Rust`, `Go`, `Java`, `Python`, `Node.js`) to the **`Production`** default profile (`metrics`/`traces` = `block_timeout` `2 ms`, `logs` = `drop`), add **`Critical`** (`block` all 3 lanes) and **`drop_all`**, support `OTLP_MMAP_OVERFLOW_PROFILE`, and enforce immediate `collector_pid == 0` fail-open when `dead_collector_ms > 0`.
  - Update user documentation (`README.md`, `docs/tuning-and-load-shedding.md`, `docs/configuration-and-tuning.md`).
- **Phase 2 (`v0.4.0`)**:
  - Add `overflow_mode` and `chunk_size_log2` directly to `LaneDescriptor` in `spec/OTLP_MMAP_SPEC.md`, `otlp-mmap-core`, collector, and all 5 SDKs.
  - Implement seqlocked fixed-size chunk (`4 KiB`/`16 KiB`) `overwrite` on SPSC shards with MPSC `drop` fallback and eviction accounting; switch `Production` `logs` lane to `overwrite`.

---

## Consequences

- **Positive**:
  - Clean boundary: SDK shims implement only three transport primitives (`block`/`block_timeout`, `drop`, `overwrite`) with zero semantic filtering.
  - Safe default: `Production` absorbs micro-bursts (`<= 2 ms`) on metrics/traces without blocking logs or hanging when no collector is attached (`collector_pid == 0` fail-open).
  - Torn-free `overwrite`: Seqlocked SPSC chunks deliver crash-immediate drop-oldest logs without locks or MPSC races.
  - Lean `0.x` wire format: Direct `LaneDescriptor` fields avoid pre-1.0 feature-flag sprawl.
- **Negative**:
  - Workloads relying on `overwrite` across many threads must size `num_spsc_shards` appropriately to avoid MPSC `drop` fallback.
  - Services with an attached but severely stalled collector may observe up to `2 ms` waits on metrics/traces under the default `Production` profile unless they opt into `OTLP_MMAP_OVERFLOW_POLICY=drop`.
