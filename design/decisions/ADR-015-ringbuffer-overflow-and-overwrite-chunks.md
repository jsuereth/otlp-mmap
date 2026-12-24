# ADR-015: Ringbuffer Overflow Semantics (`block`, `drop`, `overwrite`), Named Profiles, and Seqlocked SPSC Overwrite Chunks

- **Status**: Accepted (`v0.3.0`: Named Overflow Profiles & `block`/`block_timeout`/`drop` across all 5 SDKs; `v0.4.0`: Seqlocked Fixed-Size Chunk `overwrite` on SPSC Shards)
- **Date**: 2026-12-24
- **Tracking Issue**: #191
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 4, 5.1, 5.2, 6.1, 6.2, 10.3, 10.4)
- **Related ADRs**: [ADR-001](ADR-001-failure-domain-and-crash-loss-model.md), [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md), [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md) *(supersedes Section 4 and updates Section 1 defaults)*, [ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-02`, `R-08`, `R-10`, `R-12`)

---

## Context

[ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md) introduced configurable producer overflow policies (`drop`, `block_timeout`, `block`), SDK-side adaptive watermark shedding (`shed`), and multi-file priority channels (`HAS_FILE_PRIORITY`), keeping non-blocking `drop` across all three signal lanes as the default.

Subsequent production design review (#191) identified three architectural improvements needed before `v0.3.0` and `v0.4.0`:

1. **SDK-Side Semantic Shedding Violates the Transport Boundary**: [ADR-010 Section 4](ADR-010-configurable-overflow-backpressure-and-shedding.md) embedded log-severity filtering and trace-ID sampling directly into all five polyglot SDK ring writers. That duplicated policy semantics across Rust, Go, Java, Python, and Node.js, violated [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)'s zero-policy producer shim principle, and conflicted with OpenTelemetry's emerging **Telemetry Policy** layer (`opentelemetry-proto`). The App ↔ Ringbuffer boundary should expose strictly **transport-level ringbuffer overflow mechanics**, not semantic telemetry filtering.
2. **`drop`-All Is a Suboptimal Default for Production Services**: Under normal operation with brief collector GC/flush jitter or micro-bursts, immediately tail-dropping metrics and spans wastes observability when a bounded `2 ms` wait (`block_timeout`) absorbs transient bursts at negligible cost while still failing open immediately if the collector is down or absent (`collector_pid == 0`). Meanwhile, logs are high-volume diagnostic streams where applications should never block—and where keeping the **newest** crash-proximate logs (`overwrite` / drop-oldest) is strictly more useful during an outage than preserving stale pre-outage logs (`drop` / drop-newest).
3. **Lock-Free `overwrite` Cannot Be Bolted Onto Variable-Length Byte-Stream Rings**: In [ADR-002](ADR-002-hybrid-spsc-aeron-mpsc-ringbuffer.md)'s variable-length byte-stream ring, advancing `head` from the producer side requires parsing arbitrary frame headers and races directly with concurrent consumer reads (torn frames, corrupt `frame_len`, and MPSC multi-writer reservation races). Safe lock-free `overwrite` requires a dedicated chunked seqlock data structure on SPSC shards with explicit MPSC fallback rules.

---

## Decision

### 1. Strictly Three App ↔ Ringbuffer Producer Overflow Decisions

The producer ringbuffer transport boundary supports **strictly three** overflow decisions when a lane's buffer is full:

| Decision | Semantics | App Latency Impact | Telemetry Retained Under Sustained Overload |
| :--- | :--- | :--- | :--- |
| **`block`** *(and bounded **`block_timeout`**)* | Wait for the collector to advance `head` (up to `overflow_timeout_ms` in `block_timeout`, or until space frees in `block`). Guarded by `overflow_dead_collector_ms` watchdog (default `5000 ms`, failing open immediately when `collector_pid == 0` or heartbeat is stale; `0` = block indefinitely for strict batch/audit jobs). | Bounded (`<= timeout_ms`) or directly throttles app RPS to match drain rate | **0% loss** on transient bursts (`block_timeout`) or sustained load (`block` + collector backpressure) |
| **`drop`** *(drop-newest / tail-drop)* | Immediately discard the incoming frame and atomically increment `dropped_frames`, `dropped_bytes`, and `lane_dropped_frames`. | **Zero** (`0 ns` stall) | Oldest unread frames currently buffered in the ring |
| **`overwrite`** *(drop-oldest / head-evict)* | Evict the oldest unread chunk on the thread's SPSC shard to retain the newest frame (`v0.4.0` seqlocked fixed-size chunks). MPSC overflow falls back to `drop`. | **Zero** (`0 ns` stall) | **Newest** frames (e.g., crash-proximate diagnostic logs), while accounting evicted frames in drop counters |

All safety invariants from [ADR-010 Section 2](ADR-010-configurable-overflow-backpressure-and-shedding.md) remain mandatory for `block` and `block_timeout`:
- **Pre-reservation MPSC wait only**: Producers **MUST NOT** hold an uncommitted negative-length MPSC reservation while waiting.
- **Immediate dead-collector / unattached-collector fail-open**: Whenever `overflow_dead_collector_ms > 0`, if `collector_pid == 0`, `collector_heartbeat_ns == 0`, or `(now_ns - collector_heartbeat_ns) > overflow_dead_collector_ms * 1_000_000`, producers **MUST** fail open immediately to `drop` with zero wait and zero `backpressure_waits`. This ensures local runs, unit tests without a collector, and collector outages never incur `timeout_ms` latency amplification.
- **Shutdown & cancellation unblock**: `producer_state >= DRAINING (2)` or caller cancellation exits the wait loop immediately.

### 2. Per-Signal Granularity Only; Multi-File Priority for Mixed Intra-Signal Policies

Overflow decisions are configured **strictly per signal (`metrics`, `traces`, `logs`)**—one overflow policy per lane inside a given `.otlp` file.

Applications that need mixed overflow semantics within the **same** signal (for example, lossless `block` audit logs alongside `drop`/`overwrite` debug logs, or lossless head-sampled spans alongside best-effort traces) **MUST** open separate `.otlp` files in the same shared-memory directory using [ADR-010 Section 5](ADR-010-configurable-overflow-backpressure-and-shedding.md) Multi-File Priority Channels (`HAS_FILE_PRIORITY`, e.g., `audit.otlp` with `FilePriority::Critical` + `Critical` overflow profile alongside `app.otlp` with `FilePriority::Normal` + `Production` overflow profile). Separate files provide isolated rings, isolated dictionary budgets, and strict intra-pod collector scheduling priority with zero extra complexity on the hot path.

### 3. Named Overflow Profiles (Default: `Production`)

To make safe production behavior the out-of-the-box default across all five SDKs (`Rust`, `Go`, `Java`, `Python`, `Node.js`), OTLP-MMAP defines two canonical named overflow profiles plus an explicit drop-everything helper:

| Profile | `metrics` Lane | `traces` Lane | `logs` Lane | `timeout_ms` | `dead_collector_ms` | Intended Workload |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| **`Production`** *(Default)* | `block_timeout` | `block_timeout` | `overwrite` *(uses `drop` in `v0.3.0` until `v0.4.0` chunked `overwrite` lands)* | `2` | `5000` | General-purpose production services and APIs: absorbs micro-bursts & flush jitter with `<= 2 ms` tail bound on metrics/traces, never blocks on logs, fails open immediately if collector is absent/down. |
| **`Critical`** | `block` | `block` | `block` | `2` | `5000` *(set `0` for strict batch/audit)* | Lossless audit, billing, compliance, and capacity benchmarks where zero loss outweighs request pacing. Still protected by the `dead_collector_ms` watchdog unless explicitly configured to `0`. |
| *(Explicit opt-in: `drop_all`)* | `drop` | `drop` | `drop` | `2` | `5000` | Ultra-low-latency edge/trading paths where observability must never add even bounded wait time (`OTLP_MMAP_OVERFLOW_POLICY=drop` or `OverflowConfig::drop_all()`). |

#### Configuration Precedence Across All 5 SDKs

Every SDK resolves overflow settings in the following deterministic order (later entries override earlier ones):

1. Built-in default: **`Production`** (`metrics = block_timeout`, `traces = block_timeout`, `logs = drop` in `v0.3.0` / `overwrite` in `v0.4.0`, `timeout_ms = 2`, `dead_collector_ms = 5000`).
2. `OTLP_MMAP_OVERFLOW_PROFILE` (`production` | `critical`, case-insensitive).
3. `OTLP_MMAP_OVERFLOW_POLICY` (`drop` | `block_timeout` | `block` [| `overwrite` in `v0.4.0`]) — overrides all 3 lanes.
4. Per-lane overrides:
   - `OTLP_MMAP_METRICS_OVERFLOW_POLICY`
   - `OTLP_MMAP_TRACES_OVERFLOW_POLICY`
   - `OTLP_MMAP_LOGS_OVERFLOW_POLICY`
5. Timing overrides:
   - `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (`1..=60000`, default `2`)
   - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (`0` or `100..=300000`, default `5000`)

Programmatic builders expose idiomatic constructors matching the same concepts across all five languages: `production()` (default), `critical()`, and `drop_all()` / `dropAll()`, plus per-lane setters.

### 4. Safe Lock-Free `overwrite` Design (`v0.4.0`): Seqlocked Fixed-Size Chunks on SPSC Shards

#### Why Seqlocked Fixed-Size Chunks?

A variable-length byte-stream ring cannot safely allow a producer to overwrite unread bytes while a lock-free consumer is concurrently reading them: the producer would have to parse and advance the consumer's `head`, creating TOCTOU races on `frame_len` and torn frame reads.

Instead, when an SPSC shard is configured in `overwrite` mode, its data buffer (`capacity`, power-of-two) is partitioned into `N = capacity / chunk_size` fixed-size **seqlocked chunks**, where `chunk_size` is **`4 KiB`** (`4096 B`) or **`16 KiB`** (`16384 B`) (chosen so `chunk_size >= max_frame_size + 64` and `N >= 4`):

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
  offset 12: frame_count      AtomicU32  // frames committed in this chunk generation (for eviction accounting)
  offset 16: _pad             [u8; 48]   // zeroed
```

Frames are packed sequentially inside a chunk's `[64 .. chunk_size)` payload region using the standard 8-byte aligned frame envelope and **never span across chunk boundaries**.

#### Producer Algorithm (Zero Locks, Crash-Immediate, Single Writer)

The single thread owning the SPSC shard tracks `chunk_tail: u64` (monotonic chunk index), `active_used: u32`, and `active_frames: u32`:

1. Compute `aligned_len = align_up(8 + payload_len, 8)`. If `aligned_len > chunk_size - 64` or `aligned_len > max_frame_size`, increment drop counters and return `MessageTooLarge`.
2. **Fast Path (Fits in Active Chunk `idx = chunk_tail & (N - 1)`)**:
   - Write the 8-byte frame envelope + payload at `chunk[idx].data[active_used .. active_used + aligned_len]`. (Safe while `chunk[idx].seq` is **even** because the consumer only reads bytes `< committed_bytes`, strictly disjoint from `[active_used .. active_used + aligned_len)`.)
   - Update `active_used += aligned_len`, `active_frames += 1`.
   - Store `chunk[idx].frame_count.store(active_frames, Relaxed)` and `chunk[idx].committed_bytes.store(active_used, Release)`.
   - Because each frame is published immediately with `Release`, **crash durability (`SIGKILL` = 0 committed logs lost)** is preserved without waiting for a chunk to fill.
3. **Chunk Rollover / Head-Eviction Path (Active Chunk Full)**:
   - Increment `chunk_tail += 1`; let `next_idx = chunk_tail & (N - 1)`.
   - Load `old_seq = chunk[next_idx].seq.load(Relaxed)` (guaranteed even).
   - **Seqlock Begin (Mark Odd)**: `chunk[next_idx].seq.store(old_seq + 1, Release)` followed by `fence(Release)` (or `fetch_add(1, AcqRel)`). Any consumer currently copying `next_idx` will observe either the odd `seq` or `seq1 != seq2` and discard its private copy.
   - **Overwrite Accounting**: If `old_seq > 0` and the consumer has not yet consumed the previous generation of `next_idx` (`chunk_tail - N >= shard.head.load(Acquire)`), read the evicted chunk's `evicted_frames = chunk[next_idx].frame_count.load(Relaxed)` and `evicted_bytes = chunk[next_idx].committed_bytes.load(Relaxed)` and add them to `dropped_frames`, `dropped_bytes`, and `lane_dropped_frames` so total loss observability remains exact.
   - **Reset & Write First Frame**: Reset `chunk[next_idx].committed_bytes.store(0, Relaxed)`, write the new frame at `chunk[next_idx].data[0 .. aligned_len]`, store `frame_count = 1`, `committed_bytes = aligned_len`.
   - **Seqlock End (Mark Even)**: `chunk[next_idx].seq.store(old_seq + 2, Release)` (even again, new generation published).
   - Publish `shard.tail.store(chunk_tail, Release)` and update local `active_used = aligned_len`, `active_frames = 1`.

#### Consumer Algorithm (Zero Locks, Zero Torn Reads, Snapshot Copy)

The single collector thread tracks `(local_chunk_head: u64, local_byte_off: u32)`:

1. Load `avail_chunk_tail = shard.tail.load(Acquire)`.
2. **Lag Fast-Forward**: If `avail_chunk_tail >= local_chunk_head + N`, the producer has already lapped `local_chunk_head`. Fast-forward `local_chunk_head = avail_chunk_tail - (N - 1)` and reset `local_byte_off = 0`.
3. For chunk `idx = local_chunk_head & (N - 1)`:
   - Load `seq1 = chunk[idx].seq.load(Acquire)`.
   - If `(seq1 & 1) != 0` (writer is recycling this chunk right now), skip ahead (`local_chunk_head += 1`, `local_byte_off = 0`) and re-check against `avail_chunk_tail`.
   - Load `avail_bytes = chunk[idx].committed_bytes.load(Acquire)`. Clamp/validate `local_byte_off <= avail_bytes <= chunk_size - 64`.
   - If `avail_bytes > local_byte_off`:
     - Copy `chunk[idx].data[local_byte_off .. avail_bytes]` into consumer-private scratch memory via relaxed atomic snapshot loads (preventing aliasing UB and TOCTOU mutation).
     - Execute `fence(Acquire)` and load `seq2 = chunk[idx].seq.load(Acquire)`.
     - **Seqlock Validation**: If `seq1 != seq2`, the producer overwrote this chunk concurrently during our copy! Discard the private scratch buffer, advance `local_chunk_head = max(local_chunk_head + 1, shard.tail.load(Acquire).saturating_sub(N - 1))`, reset `local_byte_off = 0`, and loop.
     - Otherwise, the private copy is guaranteed torn-free and consistent: decode all frames in private scratch and set `local_byte_off = avail_bytes`.
   - If `local_chunk_head < avail_chunk_tail` (producer has already sealed this chunk and moved to a newer one): advance `local_chunk_head += 1`, `local_byte_off = 0`, and publish `shard.head.store(local_chunk_head, Release)`.

#### Aeron MPSC Overflow Shard Does NOT Allow `overwrite` (Falls Back to `drop`)

Aeron-style MPSC shards allow multiple concurrent producers to contend on `tail` via CAS and hold in-flight negative-length reservations (`frame_len = -aligned_len`). Permitting `overwrite` on MPSC would race with concurrent in-flight writers and corrupt both reservation commits and tombstone skipping.

Therefore:
- **MPSC overflow shards NEVER execute `overwrite`.** When a lane's configured overflow mode is `overwrite`, writes that route to the MPSC overflow shard execute **`drop` (drop-newest)** when the MPSC shard is full.
- Furthermore, when a leased SPSC shard is configured in `overwrite` mode, it **evicts its own oldest chunk directly** rather than spilling onto MPSC, so leased threads get true `overwrite` behavior under saturation.

> **Important Operational Caveat (MPSC Fallback to `drop`)**: Even when a signal lane (such as `logs` under the `Production` profile in `v0.4.0+`) is configured for **`overwrite`**, records **can still be dropped (drop-newest)** if the number of concurrent active writer threads exceeds `num_spsc_shards` and spills onto the shared Aeron MPSC overflow shard—or if `num_spsc_shards == 0` (such as in the `Edge` `2 MiB` preset), or for runtimes that route virtual threads / excess goroutines directly to MPSC. Operators relying on `overwrite` (drop-oldest) semantics **MUST** size `num_spsc_shards` appropriately for their peak concurrent writer thread count (up to `63` SPSC shards per lane).

### 5. Clean `0.x` Wire Evolution (No Legacy Feature-Flag Churn Before `1.0`)

While OTLP-MMAP is in `0.x` pre-1.0 releases, we will **not** accumulate backward-compatibility feature-flag indirection for every wire refinement. When Phase 2 (`v0.4.0`) introduces seqlocked chunk `overwrite`, `LaneDescriptor` (`64 B`) will carry clean, first-class wire fields for `overflow_mode` (`0 = StandardByteStream`, `1 = SeqlockChunkOverwrite`) and `chunk_size_log2` (`12 = 4 KiB`, `14 = 16 KiB`) directly in the `LaneDescriptor` layout (for example, narrowing advisory `default_codec` at offset `44` from `u32` to `u16` and placing `overflow_mode: u8` at offset `46` and `chunk_size_log2: u8` at offset `47`, keeping the `64 B` descriptor alignment intact without extra feature-flag negotiation). Strict wire-compatibility freezes apply starting at `v1.0.0`.

### 6. Downstream Export Filtering Explicitly Out of Scope

This ADR governs **strictly the App ↔ Ringbuffer producer overflow boundary**. Semantic telemetry filtering, severity gating, trace sampling, and downstream export load-shedding are explicitly **out of scope** for the shared-memory producer ring layer; they are a secondary concern deferred to OpenTelemetry's **Telemetry Policy** specification in `opentelemetry-proto` and collector-side configuration ([ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)).

---

## Phased Delivery Plan

- **Phase 1 (`v0.3.0`)**:
  - Remove legacy SDK-side watermark shedding (`OTLP_MMAP_SHED_*`, `OVERFLOW_POLICY=shed`) across all 5 SDKs *(completed in prerequisite commit)*.
  - Switch default overflow profile across all 5 SDKs (`Rust`, `Go`, `Java`, `Python`, `Node.js`) from `drop`-all to **`Production`** (`metrics = block_timeout 2 ms`, `traces = block_timeout 2 ms`, `logs = drop` until Phase 2).
  - Add **`Critical`** named profile (`block` on all 3 lanes, guarded by `dead_collector_ms = 5000` unless explicitly `0`), **`drop_all`** explicit opt-in, and `OTLP_MMAP_OVERFLOW_PROFILE=production|critical` env var with clean per-lane override precedence.
  - Enforce immediate dead/unattached-collector fail-open (`collector_pid == 0` → immediate `drop` when `dead_collector_ms > 0`) across all 5 SDKs.
  - Update user documentation (`README.md`, `docs/tuning-and-load-shedding.md`, `docs/configuration-and-tuning.md`).
- **Phase 2 (`v0.4.0`)**:
  - Add clean `overflow_mode` and `chunk_size_log2` fields directly to `LaneDescriptor` in `spec/OTLP_MMAP_SPEC.md` and `otlp-mmap-core` / collector / all 5 SDKs.
  - Implement seqlocked fixed-size chunk (`4 KiB` / `16 KiB`) `overwrite` on SPSC shards with MPSC `drop` fallback and exact eviction accounting.
  - Switch `Production` profile `logs` lane from `drop` to `overwrite`.

---

## Consequences

- **Positive**:
  - Clean separation of concerns: SDK shims implement only three transport-level overflow primitives (`block`/`block_timeout`, `drop`, `overwrite`) and zero semantic filtering rules.
  - Out-of-the-box `Production` default gives typical services transient-burst resilience (`<= 2 ms` bounded wait on metrics/traces) without risking stalls on logs or hangs when no collector is attached (`collector_pid == 0` immediate fail-open).
  - Seqlocked fixed-size SPSC chunks provide lock-free, torn-read-free, crash-immediate `overwrite` semantics for logs without compromising MPSC safety or introducing mutexes.
  - Clean `0.x` `LaneDescriptor` evolution avoids premature feature-flag sprawl before `v1.0.0`.
- **Negative**:
  - Operators relying on `overwrite` on high-concurrency multi-threaded services must size `num_spsc_shards` appropriately so active writer threads do not spill onto MPSC (which falls back to `drop`).
  - Changing the SDK default from `drop`-all to `Production` (`block_timeout` on metrics/traces) means services with an attached but severely stalled collector can experience up to `2 ms` write waits on metrics/traces unless they opt into `OTLP_MMAP_OVERFLOW_POLICY=drop` (ultra-low-latency paths).
