# Task Report: Phase 7 (Task 7.1) - Performance & Allocation Verification

## 📋 Metadata
- **Status**: Completed & Verified
- **Target Files**: `rust/crates/otlp-mmap-core/benches/core_bench.rs`, `rust/crates/otlp-mmap-collector/benches/collector_bench.rs`, `rust/crates/otlp-mmap-collector/tests/zero_alloc_audit.rs`, `sdk/java/src/main/java/io/opentelemetry/mmap/bench/MmapBenchmark.java`, `sdk/go/mmap/bench_test.go`, `sdk/python/bench.py`, `sdk/nodejs/bench/bench.mjs`

## 🛠️ Implementation Summary
- Built automated Criterion micro-benchmark suites for `otlp-mmap-core` (IPC SPSC/MPSC, Dictionary v2 L1 cache, Codec `0x01` & `0x02`) and `otlp-mmap-collector` (`MetricStorage` O(1) `attr_set_ref` & stack-probed aggregation, end-to-end SPSC write -> drain -> Codec `0x02` decode -> ExplicitHistogram aggregation).
- Built automated `CountingAllocator` zero-allocation regression test (`rust/crates/otlp-mmap-collector/tests/zero_alloc_audit.rs`) verifying **0 heap allocations / 0 bytes** across 50,000 dictionary lookups and 52,000 steady-state metric aggregations.
- Verified cross-container Linux shared `SYS_futex(FUTEX_WAIT / FUTEX_WAKE)` wakeup latency across isolated container PID namespaces in live Docker E2E.

## 🧪 Verification & QA Results
- **Zero Steady-State Heap Allocations (`zero_alloc_audit`)**: **0 allocs / 0 B** (PASS — target `0.00 allocs/op`)
- **Rust Criterion Benchmarks (`cargo bench -- --quick`, Xeon 2.20 GHz)**:
  - `dict_l1_lookup_{string,scope,resource}`: **18.8 ns (53.3M/s)** / **19.0 ns (52.6M/s)** / **22.9 ns (43.6M/s)**, **0.00 allocs**
  - `spsc_64b_batch64_write_drain`: **40.0M ops/s** (25.0 ns/op); `mpsc_64b_batch64_write_drain`: **19.5M ops/s**
  - `codec01_meas_attr_set_ref_enc_dec`: **35.4 ns (28.3M ops/s)**; `codec02_metrics_soa_n32_4attrs_enc_dec`: **9.08M rows/s**
  - `agg_0x01_attr_set_ref_o1` (ExplicitHistogram): **57.8 ns (17.3M meas/s)**, **0.00 allocs**
  - `agg_0x01_4attrs_stack_probe`: **316.0 ns (3.16M meas/s)**, **0.00 allocs**
  - `agg_0x02_soa_n32_attr_set_ref`: **18.4M meas/s**, **0.00 allocs**
  - `e2e_spsc_0x02_n32_write_drain_agg`: **18.1M meas/s** (55.2 ns/row), **0.00 allocs** (far exceeds `2M–3.5M ops/s` single-consumer E2E target)
- **Cross-Language Producer Benchmarks**:
  - **Java 25 FFM**: 9.20M ops/s raw SPSC `0x01` (**0.0 B/op**), 7.27M ops/s OTel Counter `0x01` (**0.0 B/op**), 4.02M ops/s OTel Counter `0x02`
  - **Go (zero cgo)**: 9.79M ops/s Codec `0x02` batch (**0 B/op, 0 allocs/op**), 3.73M ops/s Codec `0x01` (**0 B/op, 0 allocs/op**), 1.21M ops/s OTel Counter (**0 B/op, 0 allocs/op**)
  - **Node.js (C++20 N-API)**: 2.29M ops/s native Codec `0x02` SoA, 558k ops/s OTel Counter
  - **Python (PyO3, Python 3.14)**: 1.33M ops/s bound Histogram (`0x02` + `AttrSet`), 1.13M ops/s bound Counter (`0x02` + `AttrSet`)
- **Cross-Container Shared `futex` Wakeup Latency (Docker, isolated PID namespaces)**:
  - `woken=[1, 1, 1]` across 3 trials, **median `0.077 ms` (`77 µs`)**, samples `[0.065, 0.077, 0.080] ms` (well below 250 ms fallback polling timeout).
