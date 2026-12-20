# OpenTelemetry Declarative Configuration (`1.0`) Implementation Plan for `otlp-mmap-collector`

- **Status**: Phase 1 Implemented & Verified (Benchmarked on `feat/otel-declarative-config-adr`)
- **Date**: 2026-12-18 (Revised 2026-12-19)
- **Architectural Decisions**:
  - [ADR-011: OpenTelemetry Declarative Configuration (`file_format: "1.0"`) for `otlp-mmap-collector`](./decisions/ADR-011-otel-declarative-configuration.md)
  - [ADR-012: SDK-Collector Configuration Boundary and Shared Declarative Configuration Topology](./decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security & Spec References**: [`design/THREAT_MODEL.md`](./THREAT_MODEL.md), [`spec/OTLP_MMAP_SPEC.md`](../spec/OTLP_MMAP_SPEC.md), [`design/decisions/ADR-004`](./decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md), [`design/decisions/ADR-009`](./decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [`design/decisions/ADR-010`](./decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)

---

## 1. Executive Summary & Core Invariants

This plan specifies the config-first OpenTelemetry Declarative Configuration (`file_format: "1.0"`) architecture for `otlp-mmap-collector`, incorporating all review directives:

1. **Config-First CLI + Embedded `default_config.yaml`**: Remove all 19 flat legacy CLI flags. `otlp-mmap-collector` exposes only `--config <PATH>` (`-c` / `OTEL_CONFIG_FILE`), `--validate-config`, and `--print-default-config`. Environment-variable deployments work seamlessly via `${ENV_VAR:-default}` substitution inside the embedded `default_config.yaml`.
2. **Zero Steady-State Heap Allocations (`NFR-4`)**: Warm metric ingestion (`MetricStorage::record_measurement_view` / `record_metrics_batch`) MUST maintain **`0.00` heap allocations/op** in `zero_alloc_audit` with active Views (`drop`, rename/re-agg, `attribute_keys` include/exclude on both inline attributes and `attr_set_ref` dedup, multi-view fan-out, and `exemplar_filter`).
3. **Zero `unsafe` Code (`AGENT.md` Invariant 2)**: The YAML parser (`serde-saphyr` with `default-features = false, features = ["deserialize"]`), scalar substitution engine, glob matcher, regex policy matcher, and compiled View/Logger/Entity engines compile cleanly under `#![deny(unsafe_code)]`.
4. **Entity-Friendly `Resource` Merging**: `resource_merge_mode` (`fill_missing` default, `override`, `sdk_only`) merges both `attributes` and OTel `entity_refs` (`type`, `schema_url`, `id_keys`, `description_keys`) without ever partially clobbering an Entity's `id_keys`.
5. **Strict Single-Reader Validation**: Fail fast with an explicit error if `meter_provider.readers` has `> 1` reader or any exporter other than `otlp_grpc` or `otap_grpc`. *(Pending / Future Work: multi-reader metrics and non-OTLP/OTAP readers are intentionally not designed yet.)*
6. **Named `policies` & `input.policy_rules`**: Reusable named policies governing file-level controls (`priority`, `export_backpressure`, `queue_cap`, `priority_signals`) and intra-file per-lane controls (`lanes.{metrics,traces,logs}` with `backpressure: drop|shed|block`, `shed_watermark_pct`, `min_severity`, `trace_sample_rate`), bound to files/subdirectories via `file_starts_with`, `subdir_starts_with`, `file_glob`, `file_regex`, `subdir_regex`, and optional `service_name`.
7. **Zero Core/SDK Wire Bloat (`FR-3`)**: `serde`, `serde-saphyr`, and `regex` are added strictly to `otlp-mmap-collector` (never `otlp-mmap-core` or any SDK crate).

---

## 2. Config-First CLI & Embedded Default YAML

### 2.1 Minimal CLI (`main.rs`)

| CLI Flag | Env Var | Behavior |
| :--- | :--- | :--- |
| `-c, --config <PATH>` | `OTEL_CONFIG_FILE` | Load OpenTelemetry Declarative Configuration YAML from `<PATH>`. If omitted, load embedded `default_config.yaml`. |
| `--validate-config` | — | Parse, resolve `${ENV:-default}`, validate schema/policies/ceilings, print redacted effective summary, and exit `0` or non-zero. |
| `--print-default-config` | — | Print the embedded `default_config.yaml` verbatim to `stdout` and exit `0`. |

### 2.2 Precedence & Env Substitution Rules
- **Single Source of Truth**: Configuration comes solely from the selected YAML file (`--config` / `OTEL_CONFIG_FILE`, or embedded `default_config.yaml` when unset).
- **OTel Spec Env Isolation**: Environment variables take effect **only** where interpolated via `${VAR}`, `${env:VAR}`, `${VAR:-default}`, or `${env:VAR:-default}` (where `VAR` matches `^[A-Za-z][A-Za-z0-9_]*$`).
- **Injection-Proof Scalar Substitution**: YAML structure is parsed first under `serde_saphyr::Budget` into a bounded `YamlNode` AST; `${...}` substitution runs strictly on string scalar leaves (single-pass, non-recursive, `<= 64 KiB`/scalar, `<= 2 MiB` total). An env value containing newlines or YAML syntax (`: `, `*alias`) can never alter document structure. Unknown prefixes (`${file:...}`, `${exec:...}`) fail validation immediately.

---

## 3. Complete Schema Mapping (`otlp-mmap-collector`)

### 3.1 `resource` (Entity-Friendly Merge)

| OTel `1.0` Field | Collector Mapping | Semantics |
| :--- | :--- | :--- |
| `resource.attributes` | `Vec<{ name, value, type? }>` | Static/node attributes merged per `resource_merge_mode`. |
| `resource.attributes_list` | Comma-separated `k=v` | Lower precedence than `resource.attributes`. |
| `resource.schema_url` | Fallback/override `schema_url` | Applied to `ResourceMetrics` / `ResourceSpans` / `ResourceLogs`. |
| `resource.entities` *(Entity extension)* | `Vec<{ type, schema_url?, identifying_attributes, descriptive_attributes? }>` | Preserves Entity identity atomicity (`id_keys` + `description_keys` + `EntityRef`). |

**Entity-Aware Merge Rules**:
- **`fill_missing` (default)**:
  - Keep all SDK `EntityRef`s and all attributes belonging to any SDK Entity's `id_keys` untouched.
  - If collector defines an Entity of type `T` absent from SDK Resource: append it **only if** none of its `id_keys` conflict with a different existing SDK attribute value; fill its `id_keys` and `description_keys` attributes.
  - If collector defines an Entity of type `T` already present in SDK Resource: never touch `id_keys`; fill only missing `description_keys` attributes and append newly added keys to that Entity's `description_keys`.
  - Plain collector attributes fill only keys absent from SDK Resource.
- **`override`**:
  - Collector Entity of type `T` atomically replaces any SDK Entity of type `T` (its `id_keys`, `description_keys`, `schema_url`, and attributes), leaving unrelated SDK Entities intact.
  - Plain collector attributes overwrite non-identifying SDK attributes without partially mutating an unreplaced SDK Entity's `id_keys`.
- **`sdk_only`**: Emit SDK Dictionary v2 `Resource` (`attributes` + `entity_refs` + `schema_url`) unmodified.
- **Caching**: Cached per `(file, resource_ref)` in `FileProcessor` (`MergedResourceCache`, capped at `256` entries) — merged once per immutable `Resource` entry.

### 3.2 `attribute_limits`, `tracer_provider`, `logger_provider`

- **`attribute_limits`**: `attribute_value_length_limit` (clamped `<= 65536`, UTF-8 char-boundary truncation) and `attribute_count_limit` (default `128`, clamped `<= 1024`), inherited by `tracer_provider.limits` and `logger_provider.limits` and enforced uniformly across `convert.rs` (OTLP) and `compact.rs` (OTAP).
- **`tracer_provider`**:
  - `limits`: `attribute_value_length_limit`, `attribute_count_limit`, `event_count_limit`, `link_count_limit`, `event_attribute_count_limit`, `link_attribute_count_limit` (all clamped to safety ceilings).
  - `processors`: `batch` (`schedule_delay`, `export_timeout`, `max_export_batch_size`, `max_queue_size`, `exporter`: `otlp_grpc` | `otap_grpc`) or `simple`. Fails fast on unsupported exporters.
  - `sampler`: `always_on` (pass-through), `always_off` (collector drop + warning), head samplers (`parent_based`, `trace_id_ratio_based`) rejected by default unless `shared_sdk_config: true` or `allow_collector_post_sampling: true` (deterministic `trace_id` post-filter).
- **`logger_provider`**:
  - `limits`: `attribute_value_length_limit`, `attribute_count_limit`.
  - `logger_configurator/development` (and `logger_configurator` alias): `default_config` + `loggers[] { name, config }` (`enabled`, `minimum_severity`, `trace_based`), cached once per `scope_ref` in `EventCollector` (`ResolvedLoggerConfig`, 4 bytes `Copy`), short-circuiting before body/attribute decoding on both Codec `0x01` and Codec `0x02`.
  - `processors`: `batch` / `simple` with `otlp_grpc` or `otap_grpc`.

### 3.3 `meter_provider`

- **`readers`**:
  - Strict validation: **0 or 1 reader only**; exporter **MUST be `otlp_grpc` or `otap_grpc`**. Any `readers.len() > 1` or other reader/exporter type fails validation with a clear diagnostic error.
  - Supports `periodic.interval`, `periodic.timeout`, `exporter` (`otlp_grpc` / `otap_grpc`), `temporality_preference` (`cumulative` | `delta` | `low_memory`), `default_histogram_aggregation` (`explicit_bucket_histogram` | `base2_exponential_bucket_histogram`), and `cardinality_limits` (`default` + per-instrument overrides, clamped `<= 50_000`).
  - *Design-only wire note*: `MetricRef` v2.0 maps `Sum + IS_MONOTONIC` to counter family, `Sum + !IS_MONOTONIC` to up_down_counter family, `Gauge` to gauge family, and `Explicit/ExponentialHistogram` to histogram family; a future minor wire revision may assign `agg_flags::IS_ASYNCHRONOUS = 0x04` if strict sync-vs-async View selection is needed.
- **`views`**:
  - `selector`: `instrument_name` (linear-time `*`/`?` glob), `instrument_type`, `unit`, `meter_name`, `meter_version`, `meter_schema_url`.
  - `stream`: `name`, `description`, `aggregation` (`default` | `drop` | `sum` | `last_value` | `explicit_bucket_histogram` | `base2_exponential_bucket_histogram`), `aggregation_cardinality_limit`, `attribute_keys { included, excluded }`.
- **`exemplar_filter`**: `trace_based` (default), `always_on`, `always_off`.

### 3.4 `distribution.otlp_mmap` (Named `policies` & `input.policy_rules`)

```yaml
distribution:
  otlp_mmap:
    shared_sdk_config: false
    resource_merge_mode: fill_missing        # fill_missing | override | sdk_only
    allow_collector_post_sampling: false
    input:
      file: ${OTLP_MMAP_FILE:-}
      dir: ${OTLP_MMAP_DIR:-/otlp/export}
      watch_subdirs: ${OTLP_MMAP_WATCH_SUBDIRS:-false}
      max_files_per_subdir: ${OTLP_MMAP_MAX_FILES_PER_SUBDIR:-4}
      max_active_files: 128
      sigbus_guard: ${OTLP_MMAP_SIGBUS_GUARD:-true}
      max_inflight_spans: 16384
      span_stale_timeout_ms: 60000
      default_policy: default
      policy_rules:
        - file_starts_with: "audit-"
          policy: audit_lossless
          header_priority_precedence: policy_overrides_header
        - subdir_starts_with: "payments-"
          file_glob: "*.otlp"
          policy: high_priority_shed
        - file_regex: "^debug-.*\\.otlp$"
          subdir_regex: "^dev-"
          policy: best_effort_noisy
    export:
      default_protocol: ${OTLP_MMAP_EXPORT_PROTOCOL:-otlp}
      otap_ipc_compression: ${OTLP_MMAP_OTAP_IPC_COMPRESSION:-zstd}
      otap_grpc_compression: ${OTLP_MMAP_OTAP_GRPC_COMPRESSION:-zstd}
      concurrency: ${OTLP_MMAP_EXPORT_CONCURRENCY:-1}
      connections: ${OTLP_MMAP_EXPORT_CONNECTIONS:-0}
      file_priority_scope: ${OTLP_MMAP_FILE_PRIORITY_SCOPE:-pod}
      max_retries: ${OTLP_MMAP_MAX_RETRIES:-3}
    policies:
      default:
        priority: normal
        export_backpressure: ${OTLP_MMAP_EXPORT_BACKPRESSURE:-drop}
        queue_cap: ${OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP:-64}
        priority_signals: ${OTLP_MMAP_PRIORITY_SIGNALS:-}
      audit_lossless:
        priority: critical
        export_backpressure: block
        queue_cap: 128
        priority_signals: [logs, traces]
        lanes:
          logs: { backpressure: block }
          traces: { backpressure: block }
      high_priority_shed:
        priority: high
        export_backpressure: drop
        queue_cap: 64
        priority_signals: [metrics]
        lanes:
          logs:
            backpressure: shed
            shed_watermark_pct: 75
            min_severity: warn
          traces:
            backpressure: shed
            shed_watermark_pct: 75
            trace_sample_rate: 0.1
      best_effort_noisy:
        priority: best_effort
        export_backpressure: drop
        queue_cap: 16
        lanes:
          logs:
            backpressure: shed
            shed_watermark_pct: 60
            min_severity: error
```

---

## 4. Zero-Alloc & Security Architecture

### 4.1 Zero-Alloc Pre-Compiled Views (`metrics.rs`)
- `MetricStorage` maps `metric_ref: u32 -> MetricDispatchPlan::{Drop, Single(Box<MetricTable>), Multi(Vec<MetricTable>)}`, resolved **once** on cold `metric_ref` registration.
- `MetricTable` stores:
  - `view_name_override: Option<Arc<str>>`, `view_description_override: Option<Arc<str>>`
  - `effective_temporality: Temporality`, `effective_aggregation: AggregationConfig`
  - `key_filter: Option<CompiledKeyFilter>` + bounded `key_decision_cache: AHashMap<u32, bool>` (`<= 4096` entries) so warm `key_allowed(key_ref, dict)` performs 0 string lookups, 0 glob evaluations, and **0 heap allocations**.
  - **Post-filter `attr_set_ref` dedup**: On cold `attr_set_ref` miss, filter attributes -> compute seeded hash -> probe `self.buckets` for an existing matching `SeriesEntry` -> reuse `existing_slot` if present (so distinct SDK `attr_set_ref`s collapsing onto the same post-View attribute set merge into one series!) -> cache `attr_set_index.insert(attr_set_ref, slot)` for O(1) zero-alloc warm lookups.
- `exemplar_filter` (`trace_based` | `always_on` | `always_off`) runs in 1 inline branch before table dispatch (`0` allocs).

### 4.2 Rust Module Layout & Dependencies
- New `otlp-mmap-collector`-only dependencies:
  - `serde = { version = "1", features = ["derive"] }`
  - `serde-saphyr = { version = "3.1", default-features = false, features = ["deserialize"] }` (`#![forbid(unsafe_code)]`, compile-time `!include` disabled)
  - `regex = "1"` (already in `Cargo.lock`; guaranteed linear-time engine, `RegexBuilder::size_limit(64 * 1024)`)
- Modules under `rust/crates/otlp-mmap-collector/src/`:
  - `default_config.yaml` (embedded via `include_str!`)
  - `config/mod.rs` — public `load_config_from_path`, `load_default_config`, `parse_config_str`
  - `config/glob.rs` — iterative linear-time OTel glob matcher (`*`, `?`, 0 recursion)
  - `config/loader.rs` — hardened `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC` + `S_ISREG` + `1 MiB` reader, `serde_saphyr::Budget` AST parser, scalar-level single-pass `${VAR:-default}` substitution, `YamlNode` Serde deserializer
  - `config/schema.rs` — OTel `1.0` + `distribution.otlp_mmap` typed Serde structs
  - `config/compiled.rs` — validation, security clamping, `CompiledConfig`, `CompiledViewSet`, `CompiledKeyFilter`, `CompiledLoggerConfigurator`, `EntityResourceMerger`, `CompiledPolicyEngine`, `RedactedHeaders`

---

## 5. Phased Execution & Verification Plan

- **Phase 1 (Executed on this branch)**:
  - Hardened YAML loader + scalar env substitution + `default_config.yaml` + minimal config-first `main.rs` (`--config`, `--validate-config`, `--print-default-config`).
  - Strict single-reader & OTLP/OTAP exporter validation + per-signal headers/endpoints/timeouts.
  - Entity-friendly `Resource` merging (`fill_missing` / `override` / `sdk_only`) + end-to-end `entity_refs` preservation in `convert.rs` & `compact.rs`.
  - Pre-compiled zero-alloc Metric Views + `attr_set_ref` dedup + `temporality_preference` + `cardinality_limits` + `exemplar_filter`.
  - Configurable `attribute_limits` / `tracer_provider.limits` / `logger_provider.limits` (UTF-8-safe truncation + `dropped_*_count`) and scope-cached `logger_configurator`.
  - Named `policies` + `input.policy_rules` (`file_starts_with`, `subdir_starts_with`, `file_glob`, `file_regex`, `subdir_regex`, `service_name`) wired into `FileProcessor` and `FairExportHub` (including per-lane collector shedding under queue pressure).
  - Clean user docs (`docs/deploying-the-collector.md`, `docs/configuration-and-tuning.md`, `docs/kubernetes-deployment.md`).
  - Extended `zero_alloc_audit.rs`, Criterion benchmarks in `collector_bench.rs`, security adversarial YAML test suite, and full workspace verification.
- **Phase 2 (Follow-up PR — Stage 2 / ADR-012)**:
  - Shared `ConfigMap` SDK adapters (`shared_sdk_config: true`) across the 5 language SDKs (head sampling, propagators, `disabled`, `distribution.otlp_mmap.sdk`).
  - Downstream TLS (`otlp_grpc.tls`, aligning with `feat/downstream-tls-auth`).
- **Pending / Future Work (Not Designed Yet)**:
  - Multiple `meter_provider.readers` and non-OTLP/OTAP readers (e.g., `prometheus`, `otlp_http`, `console`).
  - Dynamic runtime hot-reload / OpAMP integration.

---

## 6. Benchmark, Optimization & Zero-Alloc Results

Verified on Rust `1.100.1` (`--release` / `--bench`, thin LTO) after hot-path optimizations:
- **Hot-Path Optimizations Landed**:
  1. Single-probe `MetricStorage::get_or_insert_plan` (`HashMap::entry` + `#[cold] #[inline(never)] build_metric_plan`), shrinking the hot ingest frame in I-cache.
  2. Contiguous `metric_ref` run grouping in `MetricStorage::record_metrics_batch` (eliminating 31/32 table HashMap lookups per 32-row Codec `0x02` batch).
  3. 1-entry inline L0 `last_attr_set_ref` cache inside `MetricTable` (invalidated on `prune_idle_delta`).
  4. 1-entry inline L0 `last_cfg_scope_ref` cache inside `EventCollector::resolve_scope_config` + `#[cold]` miss split.
  5. Single-probe `ActiveSpans::get_or_insert_inflight` (`#[cold]` full-table GC split) and `RecentlyEndedSpans` empty fast-path + single-lookup `insert`.
- **`zero_alloc_audit --release`**: **PASS** — `0` heap allocations / `0 B` across dictionary L1 cache, baseline Codec `0x01`/`0x02` + ring drain, 10 non-matching views, `Drop` view, multi-view 2× fan-out + `attribute_keys` include/exclude + `attr_set_ref` dedup collapse, scope-cached `LoggerConfig` drops, and inline TLV `Array` metric attribute probing (`ProbeVal::ArrayView`).
- **Criterion (`collector_bench`) — Before vs. After Optimizations**:
  - `collector_metrics/agg_0x01_attr_set_ref_o1`: `68.45 ns → 52.06 ns` (**`19.21 Melem/s`**, **`+30.9%`**)
  - `collector_metrics/agg_0x01_4attrs_stack_probe`: `357.60 ns → 336.64 ns` (**`2.97 Melem/s`**, **`+6.0%`**)
  - `collector_metrics/agg_0x02_soa_n32_attr_set_ref`: `1.872 µs → 1.273 µs` (**`25.14 Melem/s`**, **`+46.4%`**)
  - `collector_metrics/e2e_spsc_0x02_n32_write_drain_agg`: `2.106 µs → 1.502 µs` (**`21.31 Melem/s`**, **`+41.5%`**)
  - `declarative_views/10_non_matching_views_attr_set_ref`: `137.99 ns → 53.40 ns` (**`18.73 Melem/s`**, **`+166.9%`**, matches baseline!)
  - `declarative_views/10_non_matching_views_4attrs_inline`: `516.31 ns → 359.49 ns` (**`2.78 Melem/s`**, **`+65.0%`**)
  - `declarative_views/drop_view_hot_path`: `50.92 ns → 39.54 ns` (**`25.29 Melem/s`**, **`+23.6%`**)
  - `declarative_views/attr_filter_view_attr_set_ref_dedup`: `129.98 ns → 125.41 ns` (`62.71 ns/meas`, **`15.95 Melem/s`**)
  - `declarative_views/attr_filter_view_4attrs_inline`: `340.44 ns → 329.34 ns` (**`3.04 Melem/s`**, **`+2.6%`**)
  - `declarative_views/multi_view_2x_fanout_attr_set_ref`: `134.69 ns → 109.13 ns` (**`9.16 Melem/s`**, **`+23.9%`**)
  - `declarative_views/logger_config_scope_cached_filter_drop`: `179.04 ns → 159.79 ns` (**`6.26 Melem/s`**, **`+10.9%`**, `0` allocs)
- **New Regression-Tracking Microbenchmarks Added (`collector_bench`)**:
  - `declarative_views/exp_histogram_dynamic_downscale`: **`80.63 ns`** (**`12.40 Melem/s`**)
  - `declarative_views/cardinality_overflow_hot_path`: **`312.17 ns`** (**`3.20 Melem/s`**)
  - `declarative_views/inline_array_attr_stack_probe`: **`302.37 ns`** (**`3.31 Melem/s`**, `0` allocs)
  - `declarative_views/async_observable_gauge_harvest_prune`: **`824.95 ns`** (**`1.21 Melem/s`** full record + OTLP export + prune)
  - `declarative_traces_logs/span_lifecycle_start_end_limits_and_immutability`: **`1.240 µs`** (**`806 Kelem/s`** Start + End + SpanLimits + immutability guard)
  - `declarative_traces_logs/logger_config_scope_cached_accept_with_limits`: **`1.038 µs`** (**`964 Kelem/s`** LoggerConfig + LogLimits + EntityResourceMerger)
- **Full Rust workspace verification** (`cargo fmt --check`, `cargo clippy --all-targets -D warnings`, `cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked`): **100% PASS, 0 warnings**.
- **Kubernetes manifests**: `kubectl kustomize deploy/k8s/` and `kubectl kustomize deploy/e2e/k8s/` **PASS**.
