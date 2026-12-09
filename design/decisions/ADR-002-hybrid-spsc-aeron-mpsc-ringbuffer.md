# ADR-002: Hybrid Sharded SPSC + Aeron MPSC Byte-Stream Ring Buffer & Shared Futex Wakeup

- **Status**: Accepted
- **Date**: 2026-12-07
- **Evidence Source**: `perf/ipc-prototypes:docs/perf-ipc-prototypes.md` and `perf/baseline:docs/perf-baseline.md` *(empirical results recorded here; prototype code is intentionally excluded from the clean-slate `v2` branch)*
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 5, 6, 10)

---

## Context

In `perf/baseline` (Intel Xeon 2.20 GHz, 8c/16t, Rust 1.100.1), v1's fixed-slot MPSC ring buffer exhibited severe scalability and density bottlenecks:
- **Negative multi-core scaling**: `Measurement` (49 B) throughput regressed from `2.08M ops/s` (1T) to `1.47M ops/s` (8T, -29%) with `33.1` CAS retries/op and `456 µs` p99.9 write latency (up to `97.7` retries/op on logs).
- **Header & availability-array false sharing**: All 4 header fields (`32 B`) shared a single 64-byte cache line with `availability_array[0..8]`.
- **90.4% memory waste**: `49 B` measurements occupied `512 B` fixed slots (`1,024` messages per `512 KiB`).
- **Exponential polling cliff**: `10× yield_now` + `1 ms..1,024 ms` sleep caused `1.2–4.7 ms` wakeup latency under sporadic load, `6.24%` CPU at `500 msg/s`, and `555–837 ms` wakeup spikes after idle.

## Prototypes Evaluated (`perf/ipc-prototypes`)

Four distinct transport & wakeup architectures were implemented and benchmarked on `perf/ipc-prototypes` (512 KiB ring budget, 200k messages, median of 3 trials):

1. **Proto A (Cache-Line Optimized Fixed-Slot MPSC + Batch Drain)**: 256 B 4-cache-line header, inline `avail_seq`, per-writer `cached_reader`, internal CAS loop, `try_read_batch`.
2. **Proto B (Aeron-Style Variable-Size Byte-Stream MPSC)**: Contiguous byte-stream with 8-byte aligned frames, atomic wraparound padding, L1-hot batch zeroing, strict `max_frame_size <= capacity / 8`.
3. **Proto C (Sharded Per-Thread SPSC)**: Exclusive per-thread SPSC shards (zero CAS, plain `Release` store on `tail`) with round-robin batch fan-in.
4. **Proto D (Cross-Process Wakeup)**: D0 (Baseline ExpBackoff), D0-1ms (Fixed 1 ms poll), D1 (Adaptive Spin + Linux Shared `futex`), D2 (`eventfd`), D3 (`AF_UNIX` `SOCK_DGRAM`).

### Empirical Throughput & Density Results (`perf/ipc-prototypes`)

| Implementation (64 B Payload, 512 KiB Ring) | 1T Throughput | 1T wr p50/p99 | 2T Throughput | 4T Throughput | 8T Throughput | 8T wr p50/p99 | Density (Msgs / 512 KiB) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Baseline (v1, 512×1028 B)** | 7.06 M/s (1.00×) | 155 / 262 ns | 5.94 M/s | 5.91 M/s | 1.74 M/s (1.00×) | 199 / 2,517 ns | 1,024 (12.5% @ 512 B) |
| **Proto A (MPSC + Batch, 512×1088 B)** | 21.64 M/s (3.06×) | 38 / 112 ns | 9.47 M/s | 8.19 M/s | 3.76 M/s (2.16×) | 405 / 4,275 ns | 481–4,096 (fixed) |
| **Proto B (Aeron Byte-Stream, 512 KiB)** | 22.43 M/s (3.18×) | 37 / 203 ns | 12.21 M/s | 7.12 M/s | 3.55 M/s (2.04×) | 47 / 935 ns | **7,281 (88.9%, 7.1×)** |
| **Proto C (Sharded SPSC, 1088 B)** | 21.41 M/s (3.03×) | 84 / 429 ns | 45.54 M/s | 21.27 M/s | **48.40 M/s (27.78×)** | 39 / 4,861 ns | 512–4,096 (fixed) |
| **Proto C (Sharded SPSC, 128 B L2-hot)** | **45.99 M/s (6.52×)** | **36 / 102 ns** | **57.99 M/s** | **44.40 M/s** | **63.56 M/s (36.49×)** | **38 / 4,179 ns** | 4,096 (L2-resident) |

- **256 B Payload (8T)**: Baseline `5.45 M/s` (1.33 GB/s) vs Proto A `5.51 M/s`, Proto B `5.76 M/s`, **Proto C `57.81 M/s` (14.11 GB/s, 10.60×)**.
- **1024 B Payload (4T)**: Baseline `4.39 M/s` (4.29 GB/s) vs Proto A `5.63 M/s`, Proto B `6.51 M/s`, **Proto C `40.86 M/s` (39.90 GB/s, 9.31×)**.
- **Memory Ordering Ablation (Proto A)**: Replacing `SeqCst` with `Acquire`/`Release` delivered **+33%–34% 1T throughput** (`29.49 → 39.60 M/s`) and **4.6× lower 4T median latency** (`232 → 50 ns`).
- **Byte-Stream Density Gain (Proto B vs v1 512 B fixed slots)**: **12.8×** on 32 B (`13,107` vs `1,024`, 80.0% util), **7.1×** on 64 B (`7,281` vs `1,024`, 88.9% util), **1.9×** on 256 B (`1,985` vs `1,024`, 97.0% util).

### Empirical Cross-Process Wakeup Results (`perf/ipc-prototypes`, Proto D)

| Wakeup Strategy | 20 ms-Gap p50 | 20 ms-Gap p99 | 1.2 s Deep-Idle | Idle CPU (`µs/s`) | Sporadic 500 msg/s |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **D0: Baseline ExpBackoff (`1ms..1s`)** | 1,500–2,498 µs | 16,932–17,228 µs | **837 ms** | 995–1,099 µs/s (0.10%) | 1.2–1.8 ms p50, **6.24% CPU** |
| **D0-1ms: Fixed `1 ms` Poll** | ~500 µs | ~1,000 µs | ~500 µs | 12,311–20,417 µs/s (1.2–2.0%) | ~500 µs p50, ~1.5% CPU |
| **D1: Adaptive Spin + Shared `futex`** | **52.5–55.2 µs** | **102.5 µs** | **~55 µs** | **129.5–154.4 µs/s (0.013%)** | **41.2 µs p50, 1.11% CPU** |
| **D2: Adaptive Spin + `eventfd`** | 69.3–83.6 µs | 815 µs | ~75 µs | 146.1–233.7 µs/s (0.015%) | ~70 µs p50 |
| **D3: Adaptive Spin + `AF_UNIX` DGRAM** | 73.0–133.8 µs | 2,371 µs | ~80 µs | 110.0–181.8 µs/s (0.011%) | ~75 µs p50 |

*(Note: Unconditional Dekker `fence(SeqCst)` per write cost `+86 ns/op` (`24.26 → 7.84 M/s`); guarding `notify()` to empty-ring transitions eliminates this cost on busy paths while keeping ~55 µs idle wakeup.)*

## Decision

Adopt the **Hybrid Proto B + Proto C Ring Buffer** paired with **Proto D1 (Shared `futex`) + D3 (`AF_UNIX` `SOCK_DGRAM`) fallback**:

1. **Per-Lane Hybrid Architecture**: Each of the 3 signal lanes (`Metrics`, `Traces`, `Logs`) has `S` (`0..=63`) **SPSC Byte-Stream Shards** (`128 B` header, zero CAS, zero `memset(0)`, zero HoL crash stalls) plus **1 Aeron-Style MPSC Overflow Byte-Stream Shard** (`192 B` header, 2-phase negative-length reservation `frame_len = -aligned_len`, L1-hot batch zeroing).
2. **Full-Shard Spill & Unbounded Thread Support**: Threads beyond `S` (including Java Virtual Threads and Go goroutines) and threads whose SPSC shard is full automatically spill into the lane's shared MPSC overflow shard before dropping.
3. **Minimal `S = 0` Pure-MPSC Mode**: Setting `num_spsc_shards = 0` degenerates cleanly into a single pure Aeron MPSC ring per lane for edge/lightweight deployments.
4. **Single Global Wakeup (`wait_state` + `wake_epoch`)**: All three lanes share File Header CL2 (`offset 128`) using Linux shared `futex` (without `FUTEX_PRIVATE_FLAG`, `250 ms` timeout safety net) with empty-transition guarding, plus optional `AF_UNIX` `SOCK_DGRAM` (`<path>.sock`) fallback for macOS / non-FFM runtimes.

## Consequences

- **Positive**: Combines Proto B's **7.1×–12.8× packing density** and variable-size framing with Proto C's **48–63.6 M/s zero-CAS scaling** and zero-HoL crash safety, while gracefully supporting unbounded virtual threads/goroutines and delivering **~55 µs** wakeup at **0.013%** idle CPU.
- **Negative**: Cross-thread FIFO order is relaxed to per-thread FIFO across SPSC shards (acceptable because OTLP events carry explicit nanosecond timestamps; spans mutated across threads are reconciled by the collector's `ActiveSpans` table).
- **Prototype Code Disposition**: All prototype crates from `perf/ipc-prototypes` remain archived on that git branch and are **not** carried onto `v2`.
