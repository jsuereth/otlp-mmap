# ADR-004: Collector Dictionary Caching, Zero-Alloc Metric Aggregation, and Burst-Drain Pipelines

- **Status**: Accepted
- **Date**: 2026-12-07
- **Evidence Source**: `perf/baseline:docs/perf-baseline.md` and `perf/collector-prototypes:docs/perf-collector-prototypes.md` *(empirical results recorded here; prototype code is intentionally excluded from the clean-slate `v2` branch)*
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 6, 9, 10)

---

## Context

`perf/baseline` revealed that even before wire deserialization, the v1 collector (`otlp-mmap-collector`) spent the majority of CPU time on avoidable allocations, uncached mmap reads, and Tokio timer churn:

- **Rank 1 (Metric Aggregation)**: `TimeSeriesIdentity::from_keyvalue_refs_filtered` allocated `9–14` heap objects (`~1 KiB`) per warm measurement (`BTreeMap<String, _>`, cloned `KeyValueRef`, uncached dictionary strings, `Vec<KeyValue>`) only to discard them on a series hit (`693k ops/s`, `1,393 ns/op`).
- **Rank 4 (Uncached Dictionary)**: Immutable dictionary entries were re-decoded on every lookup (`69 ns` / 1 alloc per string, `705 ns` / 7 allocs per Scope, `1,721 ns` / 21–30 allocs per Resource). Moreover, `UnsafeCell<MmapMut>` remapping lacked synchronization across concurrent signal tasks.
- **Rank 5 (Pipeline & Timer Churn)**: `EventCollector` allocated a new `tokio::time::sleep` timer and called `Instant::now()` on every single log (`272k logs/s`), `ActiveSpans` used SipHash and O(N²) attribute deduplication (`162k spans/s`), and `OtlpGrpcExporter` unconditionally cloned `Export*ServiceRequest` even when retries were disabled.

## Incremental Optimizations Validated (`perf/collector-prototypes`)

Three strictly incremental optimization phases were implemented and measured via `CountingAlloc` on `perf/collector-prototypes` (Intel Xeon 2.20 GHz, Rust 1.100.1, `--release`):

| Workload | Baseline (`0723461`) | +Opt 1 (Dict Cache) | +Opt 2 (Metrics) | +Opt 3 (Trace/Log/Pipe) | Total Speedup | Alloc Delta |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **`dict_lookup_string_arc`** | 58.4 ns (17.1M/s) | **20.2 ns (49.6M/s)** | 21.1 ns | **20.4 ns (49.0M/s)** | **2.86×** | **1.00 → 0.00 (0 B)** |
| **`dict_lookup_scope_arc`** | 494.9 ns (2.02M/s) | **20.8 ns (48.1M/s)** | 20.2 ns | **21.4 ns (46.8M/s)** | **23.1×** | **7.00 → 0.00 (0 B)** |
| **`dict_lookup_resource_arc`** | 2,594 ns (385k/s) | **20.2 ns (49.4M/s)** | 24.3 ns | **22.1 ns (45.2M/s)** | **117×–128×** | **30.00 → 0.00 (0 B)** |
| **`metric_sum_100series_5attrs`** | 585.7k/s (1,707 ns) | 641.4k/s | **1,849k/s (541 ns)** | 1,813k/s (552 ns) | **3.10–3.16×** | **11.02 → 0.02 (-99.9% B)** |
| **`metric_hist_100series_5attrs`** | 586.9k/s (1,704 ns) | 616.6k/s | **1,786k/s (560 ns)** | 1,769k/s (565 ns) | **3.01–3.04×** | **11.02 → 0.02 (-99.8% B)** |
| **`metric_sum_filtered_100series`** | 582.6k/s (1,716 ns) | 631.8k/s | 1,783k/s | **1,815k/s (551 ns)** | **3.12×** | **12.01 → 0.01 (-99.95% B)** |
| **`trace_lifecycle_1k_inflight_8attrs`** | 321.3k/s (3,113 ns) | 307.0k/s | 351.7k/s | **405.2k/s (2,468 ns)** | **1.26×** | 15.00 → 14.00 |
| **`trace_high_attrs_16_plus_4`** | 282.2k/s (3,544 ns) | 317.2k/s | 331.0k/s | **430.2k/s (2,325 ns)** | **1.52×** | 22.00 → 20.00 |
| **`log_batch_1000_4scopes`** | 437.4k/s (2,286 ns) | 477.7k/s | 490.3k/s | **563.5k/s (1,775 ns)** | **1.29×** | **1,460 B → 1,017 B (-30%)** |
| **`e2e_metrics_pipeline_100k`** | 367.1k/s (2,724 ns) | 398.7k/s | 671.3k/s | **721.9k/s (1,385 ns)** | **1.97×** | **17.25 → 6.13 (-67% B)** |
| **`e2e_traces_pipeline_15k`** | 250.3k/s (3,996 ns) | 265.1k/s | 243.8k/s | **294.9k/s (3,391 ns)** | **1.18×** | **2,197 B → 1,928 B (-12%)** |
| **`e2e_logs_pipeline_30k`** | 312.2k/s (3,203 ns) | 332.0k/s | 320.3k/s | **357.0k/s (2,801 ns)** | **1.14×** | **1,773 B → 1,331 B (-25%)** |

*(In the v1-compatible prototype, the remaining `6.13` allocs/op in `e2e_metrics_pipeline_100k` were 100% `prost::decode_length_delimited` — eliminated completely in v2 by ADR-003!)*

## Decision

Build `otlp-mmap-collector` on v2 with all proven Opt 1–3 architectural patterns from day one, enhanced with v2's `AttributeSet` fast path:

1. **Two-Tier Immutable Dictionary Cache + Sound `RwLock<Mmap>` Remapping**:
   - **L1 (`DirectL1Cache`)**: Power-of-two direct-mapped array of `OnceLock<(u32, Arc<T>)>` (~43 KiB total across Strings, Scopes, Resources, MetricRefs, and AttributeSets) — wait-free `Acquire` load (**~20 ns, 0 allocs**).
   - **L2 (`ShardedCache`)**: 16 cache-line-aligned (`#[repr(align(64))]`) `RwLock<FastHashMap>` shards with per-shard cardinality caps (`65,536` entries/shard) to prevent OOM.
   - Safe `RwLock<Mmap>` synchronization around dictionary remaps when the producer grows the dictionary via `ftruncate`.
2. **Zero-Alloc Metric Aggregator (`MetricStorage`)**:
   - **Direct `attr_set_ref` O(1) Fast Path**: When a measurement specifies an `attr_set_ref` with no inline overrides, index the series table directly by `attr_set_ref` without hashing or sorting attributes.
   - **Borrowed-Probe Fallback**: For inline/merged attributes, use a stack-allocated probe buffer (`<= 16` attrs, `Vec` fallback `> 16`), thread-private `key_cache`, per-metric `allowed_ref_cache`, and flat open-addressed linear-probing `SeriesEntry` table with statically dispatched inline `enum AggregationState` (`Gauge`, `Sum`, `ExplicitHistogram`, `ExponentialHistogram`, `Summary`) and lazy `bucket_exemplars`.
3. **Zero-Churn Trace, Log & Export Pipelines**:
   - **Synchronous Burst Drain (`SYNC_DRAIN_BURST = 256`)** directly from hybrid shard batches before yielding to the futex/async wakeup loop.
   - **`ActiveSpans`**: Randomly seeded fast `SpanIdBuildHasher`, lazy `Instant::now()`, stack-allocated dedup table (`<= 32` attrs), O(N) `gc_stale_spans` (`min_by_key` / `select_nth_unstable_by_key`).
   - **`EventCollector`**: Single pinned `tokio::time::sleep_until` timer per batch window, single-pass conversion into flat `ScopeLogBuckets` with single-scope fast path.
   - **Zero-Clone OTLP Exporter**: Move request directly when `max_retries == 0` or on the final retry attempt.

## Consequences

- **Positive**: Composing Opt 1–3 collector architecture with v2's zero-alloc wire codecs (ADR-003) and hybrid ring/futex wakeup (ADR-002) drives steady-state metric ingestion to **0.00 heap allocations/op** and projects **>2M–3.5M meas/s** single-core E2E throughput.
- **Negative**: Collector owns per-file dictionary caches that must be dropped promptly upon file rotation (`producer_state == CLOSED` and all lanes drained).
- **Prototype Code Disposition**: Prototype code on `perf/collector-prototypes` remains in git history only and is **not** copied onto `v2`.
