# ADR-003: Dual-Mode Wire Codecs — Compact Fixed-Header Binary (`0x01`) and Columnar SoA Micro-Batch (`0x02`)

- **Status**: Accepted
- **Date**: 2026-12-07
- **Evidence Source**: `perf/wire-prototypes:docs/perf-wire-prototypes.md` and `perf/baseline:docs/perf-baseline.md` *(empirical results recorded here; prototype code is intentionally excluded from the clean-slate `v2` branch)*
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 7, 8)

---

## Context

In `perf/baseline`, `prost` protobuf encoding/decoding and `convert.rs` OTLP materialization accounted for `4–7` producer heap allocations and `7–9` consumer heap allocations per event (`13–16` total allocs/op, `37` allocs/3-event span), capping single-ring E2E throughput at `681k–684k meas/s`, `853k span-ev/s`, and `592k logs/s`.

Furthermore, exporting to **OTAP (OpenTelemetry with Apache Arrow)** from row-oriented protobuf requires costly row-to-column transposition and per-string UTF-8 validation.

## Prototypes Evaluated (`perf/wire-prototypes`)

All wire prototypes were implemented in 100% safe Rust (`#![deny(unsafe_code)]`) and audited with a `CountingAllocator` global allocator and Criterion benchmarks (Intel Xeon 2.20 GHz, Rust 1.100.1, `--release`):

1. **Baseline (`prost` + `convert.rs`)**: Standard v1 `mmap.proto` struct construction, length-delimited encode, owned `prost` decode, and OTLP conversion.
2. **Proto B2 (`prost` Scratch Struct Reuse)**: Thread-local `prost` struct reuse via `clear()` + `merge_length_delimited()`.
   - *Finding*: Only eliminated `1–2` outer `Vec` allocations (`4 → 3` on Measurements, `9 → 7` on Logs) because `Vec<KeyValueRef>::clear()` drops and reallocates inner `String` values.
3. **Proto B1 (Zero-Copy Protobuf Scanner + Direct Wire Writer)**: v1-compatible direct protobuf encoder + borrowing `WireScanner<'a>`.
   - *Finding*: Achieved `0 / 0` allocations and `1.7×–2.2×` speedup, but still paid varint decode overhead and could not support columnar SoA or `AttributeSet` ref compaction without breaking v1.
4. **Proto A (Compact Fixed-Header Binary + TLV)**: Little-endian fixed headers (zero varints on timestamps/IDs/refs) + compact 1-byte-tag TLV attributes + zero-copy views (`MeasurementView<'a>`, `SpanEventView<'a>`, `LogEventView<'a>`).
5. **Proto C (Columnar SoA Micro-Batch, `N = 8..64`, cap `8 KiB`)**: 32-byte header, `FLAG_DELTA_TS_U32`, `FLAG_UNIFORM_REF`, contiguous typed columns, CSR attribute arrays (`attr_offsets`, `attr_key_refs`, `attr_val_tags`, `attr_val_u32`, `wide_vals`), and intra-batch deduplicated single-pass UTF-8 `string_arena`.

### Empirical Wire Size, Allocation & Throughput Results (`perf/wire-prototypes`)

| Variant | Prod / Cons Allocs | Meas 4-Attr Size | Meas E2E (`wire_audit` / Criterion) | Span E2E (`wire_audit` / Criterion) | Log E2E (`wire_audit` / Criterion) |
| :--- | :---: | ---: | ---: | ---: | ---: |
| **Baseline (`prost` + `convert.rs`)** | 4–7 / 7–9 | 90.0 B | 684k / 638k (1.00×) | 853k / 814k (1.00×) | 592k / 607k (1.00×) |
| **Proto B2 (`prost` Scratch)** | 0* / 3–7 | 90.0 B | 1.02M / 953k (1.48×) | — | 724k (1.22×) |
| **Proto B1 (Zero-Copy Protobuf)** | **0 / 0** | 90.0 B | 1.17M / 1.31M (1.72–2.05×) | 1.87M / 1.69M (2.08–2.19×) | 1.08M / 1.04M (1.71–1.83×) |
| **Proto A (Fixed-Header Binary)** | **0 / 0** | 92.0 B *(32 B 0-attr)* | **2.16M / 2.30M (3.16–3.60×)** | **3.46M / 3.18M (3.91–4.06×)** | **2.20M / 2.14M (3.53–3.72×)** |
| **Proto C (Columnar SoA, `N=32`)** | **0 / 0** | **53.3 B (-40.8%)** | **2.73M / 2.60M (3.99–4.08×)** | **3.57M / 3.66M (4.18–4.50×)** | **2.74M / 2.78M (4.58–4.64×)** |

*\*Proto B2 excludes producer struct construction; constructing `prost` structs still allocates 4–7×/event.*

- **Encode-only Latency (4-attr Measurement / SpanEvent / Log)**:
  - Baseline: `400.3 ns` / `383.0 ns` / `818.5 ns`
  - **Proto A**: **`61.3 ns` (6.5×)** / **`43.6 ns` (8.8×)** / **`79.8 ns` (10.3×)**
  - **Proto C (`N=32`)**: `64.2 ns` / `65.9 ns` / `96.5 ns`
- **Columnar Wire Savings (Proto C vs Baseline)**: `-40.8%` on 4-attr Measurements (`53.3 B` vs `90 B`), `-33.4%` on Measurement+Exemplar (`83.3 B` vs `125 B`), `-28.6%` on 0-attr Measurements (`15.7 B` vs `22 B`), `-30.3%` on Span Lifecycle (`65.0 B` vs `93.3 B`), and **`-49.6%` on Logs (`92.7 B` vs `184 B`)**.
- **Small Batch Efficiency**: Even `Proto C (N=8)` reached `2.51M ops/s` (91% of `N=64`'s `2.74M ops/s`), keeping worst-case process-local crash loss tiny.

## Decision

Adopt a **Dual-Mode Wire Architecture** behind a common **8-byte aligned Frame Envelope** (`[frame_len: AtomicI32 | codec_id: u8 | signal_kind: u8 | frame_flags: u16]`):

1. **Codec `0x01` — Single-Record Compact Binary** *(evolved from Proto A)*:
   - Default for **Traces** and **Logs** (and supported for **Metrics**).
   - Commits directly into mmap on every SDK call (**0 committed events lost on `SIGKILL`**).
   - Fixed little-endian headers + shared compact TLV attributes (`Measurement` `24 B` base / `32 B` framed; `SpanEvent` `40 B` common header + all 7 OTLP event kinds; `LogEvent` `16 B` base header + full OTLP v1 fields + recursive `AnyValue` depth-capped at `64`).
2. **Codec `0x02` — Columnar SoA Micro-Batch** *(evolved from Proto C)*:
   - Default/recommended for high-volume **Metrics** (and optional for high-volume **Traces/Logs**).
   - 32-byte Batch Header + **naturally aligned columns** (`u64` @ 8B, `u32` @ 4B, `u16` @ 2B) mapping 1:1 to Apache Arrow / OTAP buffers with zero transposition, plus CSR attributes, single-pass UTF-8 `string_arena`, and optional `attr_set_refs` (`~18.25 B/row` for warm series!).
   - Strict caps: `frame_len <= 8 KiB`, `row_count <= 256`, `total_attrs <= 4096`.
   - Optional `HAS_MMAP_STAGED_SOA` slab provides zero-loss salvage on SPSC shards.

## Consequences

- **Positive**: Eliminates 100% of wire-layer heap allocations (`0 / 0`), cuts encode latency by `6.5×–10.3×`, increases ring packing density by `1.4×–4×` on top of byte-stream framing, eliminates protobuf runtime dependencies from all 5 SDKs, and feeds OTAP/Arrow natively.
- **Negative**: Breaking wire change from v1 (cleanly isolated via `magic = b"OTLPMMP2"`, `version = 2`); SDKs opting into Codec `0x02` must manage bounded batch flushing (`<= 2 ms` and on shutdown).
- **Prototype Code Disposition**: Prototype code on `perf/wire-prototypes` is preserved in git history only and is **not** copied onto `v2`.
