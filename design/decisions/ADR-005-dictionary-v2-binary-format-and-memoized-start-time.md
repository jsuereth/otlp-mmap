# ADR-005: Pure Binary Dictionary v2, `AttributeSet` Interning, and Memoized `start_time_unix_nano`

- **Status**: Accepted
- **Date**: 2026-12-07
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 4, 8.1, 8.2, 9)

---

## Context

In OTLP-MMAP v1, dictionary entries (`Resource`, `InstrumentationScope`, `MetricRef`, `AnyValue`) were encoded as Protobuf messages (`specification/mmap.proto`). This created four major drawbacks across the multi-language ecosystem:

1. **Multi-Language Protobuf Toolchain Tax**: Every SDK language (Rust, Java, Go, Python, Node.js/C++) required `protoc` code generation, runtime protobuf libraries, and heap-allocating message builders just to register resources, scopes, and metrics.
2. **Repeated Steady-State Metric Attributes**: A typical HTTP metric series repeats the exact same 4 attributes (`http.request.method`, `http.route`, `http.response.status_code`, `server.address`) millions of times per minute, costing `~60+ B` on every measurement (`90 B` total in v1, `53.3 B` even in Columnar SoA) and forcing the collector to hash and compare attributes on every sample.
3. **Per-Measurement `start_time_unix_nano` Bloat**: v1 added an optional `fixed64 start_time_unix_nano = 8` field directly to `Measurement`, bloating wire payloads and SDK structs even though cumulative start time is constant for the lifetime of the SDK or instrument.
4. **Unbounded Dictionary Growth**: v1 grew the dictionary indefinitely via `ftruncate` with no configured cap or clean rotation handshake.

## Decision

1. **Pure Compact Binary Dictionary v2 (Zero Protobuf on MMap Wire)**:
   - Replace protobuf dictionary entries with 8-byte aligned immutable little-endian binary entries (`[entry_len: AtomicU32 | entry_kind: u8 | flags: u8 | reserved: u16 | payload]`) starting at dictionary offset `64` (offset `0` reserved as EMPTY/UNSET).
   - Define exactly 5 entry kinds sharing the exact same compact `TlvAttr` primitive used by Codec `0x01`:
     - `1 = String` (raw UTF-8, length = `entry_len - 8`)
     - `2 = Resource` (`schema_url_ref`, `dropped_attributes_count`, TLV attrs, optional `EntityRef[]`)
     - `3 = InstrumentationScope` (`resource_ref`, `name_ref`, `version_ref`, `schema_url_ref`, `dropped_attributes_count`, TLV attrs)
     - `4 = MetricRef` (`scope_ref`, `name_ref`, `description_ref`, `unit_ref`, optional `start_time_unix_nano`, `agg_kind` + exact config for Gauge/Sum/ExplicitHistogram/ExponentialHistogram/Summary, `allowed_attr_key_refs`, metadata TLV)
     - `5 = AttributeSet` (canonical sorted list of TLV attributes)
2. **Add `AttributeSet` (`entry_kind = 5`) for Steady-State Metric Series**:
   - SDKs (or bound instruments / attribute-set caches) intern a recurring attribute set once in Dictionary v2 and emit a **4-byte `attr_set_ref: u32`** on subsequent measurements.
   - **Wire Impact**: Reduces a 4-attribute `Measurement` from **`90 B` (v1)** → **`53.3 B` (Codec `0x02` inline)** → **`~18.25–22 B` (Codec `0x02` + `attr_set_ref`)** (and `36 B` unpadded / `40 B` aligned in crash-immediate Codec `0x01`).
   - **Collector Impact**: Enables **O(1) direct series-table lookup by `attr_set_ref`** — zero attribute hashing, zero key resolution, zero sorting on warm metric series.
3. **Memoize `start_time_unix_nano` in File Header & `MetricRef` (Removed from `Measurement`)**:
   - File Header offset `16` (`start_time_unix_nano`) remains the default cumulative start time for the process.
   - Instruments created later or bridged from external sources set optional `MetricRef.start_time_unix_nano` **once** in Dictionary v2 (`0` = inherit header), keeping `Measurement` minimal (`24 B` base payload).
4. **Bounded Dictionary Growth & Clean File Rotation**:
   - File Header `max_dict_bytes` (default `64 MiB` when `0`) bounds dictionary expansion. When reached, the producer transitions `producer_state` to `DRAINING (2)` and rotates cleanly to a new file with a fresh `file_generation`.

## Consequences

- **Positive**: Zero `protoc` or protobuf runtime dependency across all 5 SDKs (`otlp-mmap-core` stays pure binary); **~4× wire reduction** and **O(1) collector lookup** on warm metric series; bounded memory footprint via `max_dict_bytes` rotation; 100% immutable entries retain wait-free **~20 ns / 0-alloc** L1 `OnceLock` caching.
- **Negative**: Dictionary entry layouts are now versioned by the binary spec rather than `.proto` reflection; all 5 languages must validate byte-for-byte compliance against [`spec/CONFORMANCE_VECTORS.md`](../../spec/CONFORMANCE_VECTORS.md).
