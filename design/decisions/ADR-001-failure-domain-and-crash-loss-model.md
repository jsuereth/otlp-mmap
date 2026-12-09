# ADR-001: Failure-Domain Isolation and Crash-Loss Model

- **Status**: Accepted
- **Date**: 2026-12-07
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2, 3.1, 4, 5)

---

## Context

`otlp-mmap` exists to deliver **crash-resilient, low-overhead telemetry**: when an application crashes (`SIGSEGV`, `SIGKILL`, OOM-kill) or when the local telemetry collector crashes/restarts, the OS-backed memory-mapped file acts as the durable boundary between two independent failure domains.

Auditing v1 (`perf/baseline`) and prototyping v2 transport/wire options surfaced four critical failure-domain gaps:
1. **Initialization Race**: v1 wrote header fields without a publishing state machine, causing a collector opening a newly created file mid-init to fail with `VersionMismatch`.
2. **Cross-Signal Starvation**: During a collector outage, a burst of low-priority metrics could saturate shared buffers or memory budgets and drop crash-forensic traces and error logs.
3. **Mid-Write Crash Head-of-Line (HoL) Stalls**: A thread killed between reserving an MPSC slot and committing it permanently wedged the ring in v1.
4. **Unbounded Dictionary Spilling Risk**: Allowing oversized events to spill into the append-only dictionary turns transient spikes or malformed inputs into permanent memory leaks.

## Decision

Every protocol mechanism in OTLP-MMAP v2 is anchored to an explicit **4-Failure-Mode Model**:

1. **Producer Process Crash (`SIGKILL`/`SIGSEGV`/OOM)**:
   - Crash-critical signals (Traces, Logs) default to **Codec `0x01`** (Single-Record Compact Binary), committing directly into mmap on every SDK call (**0 committed events lost**).
   - High-density Metrics use **Codec `0x02`** (Columnar SoA Micro-Batch) with a strict cap (`N <= 256`, recommended `N = 16`, flush `<= 2 ms`), or optional **MMap-Staged SPSC** (`HAS_MMAP_STAGED_SOA`) where the collector salvages the shard's `4 KiB` staging slab on producer death (**0 committed rows lost**).
2. **Single Producer Thread Crash Mid-Write**:
   - SPSC shards advance `tail` strictly *after* complete frame writes (**0 torn reads, 0 HoL stall**).
   - MPSC overflow shards use 2-phase negative-length reservation (`frame_len = -aligned_len`), allowing the collector to skip a stalled writer cleanly after `tombstone_timeout_ms` (default `50 ms`) or dead `producer_pid` detection.
3. **Collector Crash / Restart / Downstream Stall**:
   - **3 Signal-Isolated Lanes** (Metrics `1`, Traces `2`, Logs `3`) with independent byte capacities prevent metric storms from starving traces or logs.
   - Overflow drops are non-blocking tail-drops recorded in atomic `dropped_frames`, `dropped_bytes`, and per-lane `lane_dropped_frames`.
   - The `producer_state` handshake (`0=INIT -> 1=ACTIVE -> 2=DRAINING -> 3=CLOSED`) and `file_generation` ID eliminate init races and detect file rotation even under inode reuse.
4. **Collector Crash Holding Unexported State**:
   - Shards expose an optional `acked_head` cursor so collectors can defer advancing `head`/`acked_head` until OTLP/OTAP export ACK for at-least-once delivery.
5. **Hard Security Boundary**:
   - Every lane enforces `max_frame_size <= min(shard_capacities) / 8`, TLV nesting depth `<= 64`, and **zero unbounded dictionary spilling**.

## Consequences

- **Positive**: Deterministic, auditable loss bounds for every crash mode; clean post-mortem salvage; complete isolation between metric bursts and crash-diagnostic traces/logs; zero init races.
- **Negative**: Three separate lane descriptors add `192 B` to the file preamble, and oversized single frames `> max_frame_size` must be split (for `UpdateAttributes`/`AddLink`), truncated, or dropped rather than spilled.
