# ADR-011: OpenTelemetry Declarative Configuration (`file_format: "1.0"`) for `otlp-mmap-collector`

- **Status**: Accepted & Implemented (Verified on `feat/otel-declarative-config-adr`)
- **Date**: 2026-12-18 (Revised 2026-12-19)
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2.2, 4, 8, 9, 10.4), [OpenTelemetry Declarative Configuration Specification (`1.0`)](https://opentelemetry.io/docs/specs/otel/configuration/sdk/)
- **Related ADRs**: [ADR-004](ADR-004-collector-caching-and-zero-alloc-pipelines.md), [ADR-005](ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md), [ADR-009](ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-03`, `R-06`, `R-07`, `R-11`, `R-12`, `R-16`)
- **Implementation Plan**: [`design/DECLARATIVE_CONFIG_PLAN.md`](../DECLARATIVE_CONFIG_PLAN.md)

---

## Context

`otlp-mmap-collector` acts as an **off-process OpenTelemetry SDK backend** for instrumented applications across five languages (Rust, Java, Go, Python, Node.js): it owns metric aggregation (`MetricStorage`), span assembly (`ActiveSpans`), log batching (`EventCollector`), and downstream OTLP/gRPC or OTAP/Arrow export (`TelemetryExporter`).

A flat CLI flag surface (~20 flags) cannot express structured OpenTelemetry SDK policies that operators rely on in production:

1. **No Metric Views, Cardinality Limits, or Exemplar Filters**: Operators cannot drop noisy metrics, rename streams, switch explicit histograms to base-2 exponential histograms, filter high-cardinality attribute keys (`attribute_keys.included` / `excluded`), override temporality (`cumulative` / `delta` / `low_memory`), configure per-instrument `cardinality_limits`, or set `exemplar_filter` (`trace_based` / `always_on` / `always_off`) without modifying application code across every language SDK.
2. **No Attribute or Signal Limits**: `MAX_ATTRS_PER_SPAN` (`128`), `MAX_EVENTS_PER_SPAN` (`128`), `MAX_LINKS_PER_SPAN` (`128`), `DEFAULT_MAX_SERIES_PER_METRIC` (`2000`), and `attribute_value_length_limit` were hard-coded constants rather than configurable OTel `attribute_limits`, `tracer_provider.limits`, and `logger_provider.limits`.
3. **No Per-Logger Filtering (`logger_configurator`)**: High-volume instrumentation scopes could not be gated by `minimum_severity`, `enabled`, or `trace_based` log correlation at the collector boundary.
4. **No Per-File / Intra-File Named Policies**: Operators running multi-file priority channels (e.g., `audit*.otlp` alongside `app*.otlp` in a node DaemonSet) need declarative policy rules binding files/subdirectories to named priority, backpressure, queue-cap, and per-lane shedding policies.
5. **No Entity-Friendly Resource Merging**: Collector-side resource enrichment (e.g., `k8s.cluster`, `k8s.node`, `cloud.provider`) must compose cleanly with SDK Dictionary v2 `Resource` attributes and OpenTelemetry `EntityRef`s without partially clobbering an Entity's `id_keys`.
6. **No Standard OTel Portability**: OpenTelemetry has stabilized **Declarative Configuration (`file_format: "1.0"`)** (`OTEL_CONFIG_FILE`) as the cross-language YAML configuration standard with `${ENV_VAR:-default}` substitution.

Introducing declarative YAML configuration into `otlp-mmap-collector` MUST preserve three non-negotiable project invariants:
- **Zero Steady-State Heap Allocations (NFR-4 / ADR-004)**: Warm metric ingestion MUST remain `0.00` heap allocations/op even with arbitrary Views, glob selectors, attribute filters, and exemplar filters active.
- **Hard Security & DoS Ceilings (`THREAT_MODEL.md`)**: YAML parsing MUST uphold `#![deny(unsafe_code)]`, reject symlink/FIFO/alias-bomb inputs, prevent YAML injection via env substitution, reject arbitrary file reads, and clamp memory ceilings (`R-06`, `R-07`, `R-11`).
- **Multi-Pod DaemonSet Isolation (ADR-009)**: Node-level collector config MUST NOT silently clobber per-pod `service.name`, `k8s.pod.*`, or SDK Entity identities emitted in each `.otlp` file's Dictionary v2 `Resource`.

---

## Options Considered

| Option | Configuration Model | Standard OTel Portability | Zero-Alloc Hot Path Feasibility | Multi-Pod DaemonSet Safety | Maintenance & Complexity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **A. Expand Flat CLI / Env Vars** | 20+ CLI flags + ad-hoc env vars | None | Trivial | Good | **Unmaintainable** for nested Views, per-logger rules, named file/lane policies, and headers |
| **B. Dual Legacy CLI + Optional YAML** | Keep all 20 legacy flags + YAML overlay | Partial (two competing config surfaces & precedence bugs) | Good | Good | High: ongoing maintenance burden for two divergent configuration paths |
| **C. OpenTelemetry Collector (`otelcol`) Pipeline YAML** | `receivers`/`processors`/`exporters` | Incompatible with OTel SDK Declarative Config (`OTEL_CONFIG_FILE`) | Harder (arbitrary processor DAG) | Good | Over-scoped; `otlp-mmap-collector` is an SDK offload daemon, not a general-purpose `otelcol` |
| **D. Config-First OTel Declarative Config (`file_format: "1.0"`) + Embedded Default YAML + `distribution.otlp_mmap` *(Accepted)*** | Minimal CLI (`--config`, `--validate-config`, `--print-default-config`) + embedded `default_config.yaml` with `${ENV:-default}` + named `policies` | **Full** — drop-in compatible with `OTEL_CONFIG_FILE`, standard Views, Limits, Entity-aware Resource merge, and `${ENV:-default}` | **Exact `0.00` allocs/op** via cold-registration compilation per `MetricRef` & `scope_ref` | **Safe by default** via Entity-aware `fill_missing` + named `policies` / `policy_rules` | Clean, single config code path (`serde-saphyr`, `#![forbid(unsafe_code)]`) |

---

## Decision

Adopt **Option D**: break backwards compatibility with legacy flat CLI flags and make **`otlp-mmap-collector` strictly config-first**, driven by **OpenTelemetry Declarative Configuration (`file_format: "1.0"`)** with a documented embedded `default_config.yaml` that preserves environment-variable workflows via `${ENV_VAR:-default}` substitution.

### 1. Config-First CLI & Embedded Default Configuration

1. **Minimal CLI Surface** (`main.rs`):
   - `--config <PATH>` (`-c`, env: `OTEL_CONFIG_FILE`): Path to an OpenTelemetry Declarative Configuration YAML file. When omitted, `otlp-mmap-collector` loads its embedded `default_config.yaml`.
   - `--validate-config`: Parse, substitute `${ENV:-default}`, validate schema/limits/policies, print a redacted effective summary, and exit `0` (valid) or non-zero (invalid) without opening mmap files or network sockets.
   - `--print-default-config`: Print the exact embedded `default_config.yaml` to `stdout` and exit `0`, giving operators an immediately editable starting template.
   - All 19 legacy flat CLI flags (`--dir`, `--endpoint`, `--export-protocol`, `--watch-subdirs`, etc.) are **removed**.
2. **Embedded Default Config (`rust/crates/otlp-mmap-collector/src/default_config.yaml`)**:
   - Compiled into the binary via `include_str!("default_config.yaml")` and documented in user docs.
   - Interpolates standard environment variables (`${OTLP_MMAP_DIR:-/otlp/export}`, `${OTLP_MMAP_FILE:-}`, `${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4317}`, `${OTLP_MMAP_EXPORT_PROTOCOL:-otlp}`, `${OTEL_EXPORTER_OTLP_COMPRESSION:-none}`, `${OTLP_MMAP_OTAP_IPC_COMPRESSION:-zstd}`, `${OTLP_MMAP_OTAP_GRPC_COMPRESSION:-zstd}`, `${OTLP_MMAP_FLUSH_INTERVAL_MS:-1000}`, `${OTLP_MMAP_METRIC_INTERVAL_MS:-1000}`, `${OTLP_MMAP_MAX_RETRIES:-3}`, `${OTLP_MMAP_WATCH_SUBDIRS:-false}`, `${OTLP_MMAP_MAX_FILES_PER_SUBDIR:-4}`, `${OTLP_MMAP_EXPORT_CONCURRENCY:-1}`, `${OTLP_MMAP_EXPORT_CONNECTIONS:-0}`, `${OTLP_MMAP_EXPORT_BACKPRESSURE:-drop}`, `${OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP:-64}`, `${OTLP_MMAP_PRIORITY_SIGNALS:-}`, `${OTLP_MMAP_FILE_PRIORITY_SCOPE:-pod}`, `${OTLP_MMAP_SIGBUS_GUARD:-true}`).
   - Existing Docker Compose, Kubernetes, and Helm manifests that configure the collector purely through environment variables continue working without needing a custom YAML file, while custom `--config` files follow the strict OTel spec rule: **environment variables only take effect where explicitly referenced via `${VAR:-default}` in the YAML file**.
3. **Schema Version & Environment Substitution**:
   - Require `file_format` with major version `1` (`"1.0"`, `"1.0.0"`, `"1.x"`). Reject unsupported major versions.
   - Support `${VAR}`, `${env:VAR}`, `${VAR:-default}`, and `${env:VAR:-default}` where `VAR` matches `^[A-Za-z][A-Za-z0-9_]*$`.
   - Perform **single-pass, non-recursive substitution on parsed YAML scalar nodes** (never raw-text splicing before YAML parsing), eliminating YAML structural injection from environment values. Reject unknown prefixes (e.g., `${file:...}`, `${exec:...}`).

### 2. Exact Mapping of Standard OTel `1.0` Sections

#### 2.1 Entity-Friendly `resource` Merging (`resource_merge_mode`)
- Supports `resource.attributes`, `resource.attributes_list`, `resource.schema_url`, and optional collector-declared `resource.entities` (`type`, `schema_url`, `identifying_attributes`, `descriptive_attributes`) representing node/cluster-scoped OpenTelemetry Entities (e.g., `k8s.cluster`, `k8s.node`, `cloud.provider`).
- **Entity-Aware Merge Semantics (`distribution.otlp_mmap.resource_merge_mode`)**:
  - Every `ResourceEntry` in Dictionary v2 carries `attributes` and `entity_refs: Vec<EntityRefEntry>` (`type`, `schema_url`, `id_keys`, `description_keys`), which `otlp-mmap-collector` preserves end-to-end into both `CompactResource` (OTAP) and `ProtoResource` (OTLP).
  - **`fill_missing` (Default — Sidecar & DaemonSet safe)**:
    1. All SDK `EntityRef`s and every attribute key referenced by an SDK Entity's `id_keys` are **immutable** (never overwritten or partially mutated).
    2. For a collector Entity whose `type` is **not** present in the SDK Resource (e.g., collector adds `k8s.cluster` or `k8s.node` while SDK provides `service` and `process`), the collector Entity is appended as a whole unit *only if* none of its `id_keys` collide with different values in the SDK Resource; its `id_keys` and `description_keys` attributes are merged as `fill_missing`.
    3. For a collector Entity whose `type` **already exists** in the SDK Resource, its `id_keys` are never modified; only absent `description_keys` attributes are filled in and appended to that Entity's `description_keys`.
    4. Plain (non-entity) YAML `resource.attributes` fill only keys absent from the SDK Resource.
  - **`override`**:
    1. If collector YAML declares an Entity of type `T`, that Entity replaces any SDK Entity of type `T` **atomically** (its `id_keys`, `description_keys`, `schema_url`, and associated attributes are replaced as a complete unit so partial identity corruption cannot occur), while SDK Entities of other types remain intact.
    2. Plain collector `resource.attributes` overwrite non-identifying SDK attributes (never silently mutating a single `id_key` of an unreplaced SDK Entity unless that Entity type itself is overridden).
  - **`sdk_only`**: Pass SDK Dictionary v2 `Resource` (`attributes`, `entity_refs`, `schema_url`) through unmodified.
- **Caching**: Merged `Resource` outputs (`CompactResource` and `ProtoResource`) are cached per `(file, resource_ref)` inside `FileProcessor` (**0 steady-state allocs**).

#### 2.2 `attribute_limits`
- Global defaults `attribute_value_length_limit` (UTF-8 char-boundary-safe truncation) and `attribute_count_limit` (default `128`), inherited by `tracer_provider.limits` and `logger_provider.limits`, enforced uniformly on both OTLP (`convert.rs`) and direct Arrow OTAP (`compact.rs`) paths with accurate `dropped_attributes_count` accounting.
- Clamped against hard collector safety ceilings (`MAX_SAFE_ATTR_COUNT = 1024`, `MAX_SAFE_ATTR_VALUE_BYTES = 65536`, `MAX_SAFE_EVENTS_PER_SPAN = 1024`, `MAX_SAFE_LINKS_PER_SPAN = 1024`).

#### 2.3 `meter_provider`
- **`readers` (Strict Single-Reader Validation)**:
  - **MUST contain at most 1 reader**, and its exporter **MUST be `otlp_grpc` or `otap_grpc`**.
  - Validation fails fast with an explicit error if `readers.len() > 1` or if any non-`otlp_grpc`/`otap_grpc` reader/exporter (e.g., `prometheus`, `console`, `otlp_http`) is configured. *(Pending / Future Work: multi-reader metrics and non-OTLP/OTAP readers are intentionally not designed yet.)*
  - Supports `periodic.interval` (ms), `periodic.timeout` (ms), `exporter` (`otlp_grpc` or `otap_grpc`, with `endpoint`, `compression` / `ipc_compression` / `grpc_compression`, `headers`, `headers_list`, `timeout`), `temporality_preference` (`cumulative` | `delta` | `low_memory`), `default_histogram_aggregation` (`explicit_bucket_histogram` | `base2_exponential_bucket_histogram`), and `cardinality_limits` (`default` + per-instrument overrides, clamped to `<= 50_000`).
  - **Internal Wire Protocol Note (Design-Only)**: Dictionary v2 `MetricRef` (`spec/OTLP_MMAP_SPEC.md` Section 9.3) encodes `agg_kind` + `agg_flags::IS_MONOTONIC`, mapping cleanly to counter (`Sum + monotonic`), up_down_counter (`Sum + !monotonic`), histogram (`Explicit`/`ExponentialHistogram`), and gauge (`Gauge`) families without distinguishing sync vs. async (`counter` vs. `observable_counter`). A future minor wire extension can reserve `MetricRef.agg_flags` bit `2` (`IS_ASYNCHRONOUS = 0x04`) if strict sync-vs-async View selection is later required. *(Design option only — not exposed in user documentation.)*
- **`views`**:
  - `selector`: `instrument_name` (linear-time OTel glob `*` / `?`), `instrument_type`, `unit`, `meter_name`, `meter_version`, `meter_schema_url`.
  - `stream`: `name`, `description`, `aggregation` (`default`, `drop`, `sum`, `last_value`, `explicit_bucket_histogram { boundaries, record_min_max }`, `base2_exponential_bucket_histogram { max_size, max_scale, record_min_max }`), `aggregation_cardinality_limit`, `attribute_keys { included, excluded }`.
- **`exemplar_filter`**: `trace_based` (default: `(flags & 0x01) != 0`), `always_on`, `always_off`.

#### 2.4 `tracer_provider`
- **`limits`**: `attribute_value_length_limit`, `attribute_count_limit`, `event_count_limit`, `link_count_limit`, `event_attribute_count_limit`, `link_attribute_count_limit`.
- **`processors`**: `batch` (`schedule_delay`, `export_timeout`, `max_export_batch_size`, `max_queue_size`, `exporter`: `otlp_grpc` | `otap_grpc`) or `simple`. Fails fast on unsupported exporter types.
- **`sampler`**: `always_on` (pass-through); `always_off` (drop traces at collector + startup warning); `trace_id_ratio_based` / `parent_based` rejected by default unless `distribution.otlp_mmap.shared_sdk_config: true` (acknowledged as SDK-owned per [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)) or `allow_collector_post_sampling: true` (deterministic `trace_id` post-filtering).

#### 2.5 `logger_provider`
- **`limits`**: `attribute_value_length_limit`, `attribute_count_limit`.
- **`logger_configurator/development`** (and `logger_configurator` alias): `default_config { enabled, minimum_severity, trace_based }` + `loggers[] { name, config }`, resolved once per `scope_ref` into a 4-byte `ResolvedLoggerConfig` cache entry so filtered logs skip body and attribute decoding entirely.
- **`processors`**: `batch` / `simple` with `otlp_grpc` or `otap_grpc` exporter.

#### 2.6 Named `policies` and `input.policy_rules` (`distribution.otlp_mmap`)

To support rich multi-file and per-lane operational control in both Sidecar and multi-pod DaemonSet topologies without duplicating settings across every rule, `distribution.otlp_mmap` introduces a reusable **named `policies:`** map bound to discovered files via ordered **`input.policy_rules:`**:

- **Named `policies:<name>`**:
  - **File-level controls**:
    - `priority`: `critical` | `high` | `normal` | `best_effort`
    - `export_backpressure`: `drop` | `block` (per-file queue behavior in `FairExportHub`)
    - `queue_cap`: per-file bounded export queue depth (`1..=4096`)
    - `priority_signals`: optional list of signals (`[metrics, traces, logs]`) granted a dedicated intra-file priority queue slot
  - **Intra-file / per-lane controls** (`lanes.metrics`, `lanes.traces`, `lanes.logs`):
    - `backpressure`: `drop` | `shed` | `block`
    - `shed_watermark_pct`: queue fill threshold (`50..=95`, default `75` when `backpressure: shed`) at which collector-side lane shedding activates
    - `min_severity` (logs lane): minimum severity retained while shedding (e.g., `warn` / `13`)
    - `trace_sample_rate` (traces lane): deterministic `trace_id`-hashed keep fraction (`0.0..=1.0`, preserving `ERROR` spans) while shedding
- **`input.policy_rules`** (first match wins, falling back to `input.default_policy`):
  - Match predicates (all specified predicates on a rule are AND-ed):
    - `file_starts_with`: prefix match on `.otlp` file basename (e.g., `"audit-"`)
    - `subdir_starts_with`: prefix match on immediate pod subdirectory name (e.g., `"payments-"`)
    - `file_glob`: OTel glob (`*`, `?`) on `.otlp` file basename (e.g., `"*-critical.otlp"`)
    - `file_regex`: linear-time Rust `regex` on `.otlp` file basename
    - `subdir_regex`: linear-time Rust `regex` on immediate subdirectory name
    - `service_name`: optional exact/glob match against discovered SDK `Resource` `service.name`
  - `policy`: name referencing an entry in `distribution.otlp_mmap.policies` (validated at startup; dangling references fail validation)
  - `header_priority_precedence`: `policy_overrides_header` (default, giving node operators authoritative control over untrusted pods) or `header_overrides_policy` (allowing SDK `HAS_FILE_PRIORITY` / `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` header flags to elevate within pod fairness).

```yaml
distribution:
  otlp_mmap:
    resource_merge_mode: fill_missing
    input:
      dir: /otlp/pods
      watch_subdirs: true
      max_files_per_subdir: 4
      max_active_files: 128
      sigbus_guard: true
      default_policy: standard
      policy_rules:
        - file_starts_with: "audit-"
          policy: audit_lossless
        - subdir_regex: "^(payments|billing)-"
          file_glob: "*.otlp"
          policy: high_priority_shed
        - file_regex: "^debug-.*\\.otlp$"
          policy: best_effort_noisy
    policies:
      standard:
        priority: normal
        export_backpressure: drop
        queue_cap: 64
        priority_signals: []
      audit_lossless:
        priority: critical
        export_backpressure: block
        queue_cap: 128
        priority_signals: [logs, traces]
        lanes:
          logs:
            backpressure: block
          traces:
            backpressure: block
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

## Zero-Alloc & Security Invariants

### 1. Pre-Compiled Zero-Alloc View Execution (`0.00` Allocs/Op)

1. **Cold Registration Once per `metric_ref`**: On first observation of a `metric_ref`, `MetricStorage` resolves `MetricRefEntry` + `ScopeEntry` from `DictionaryReader` L1 and evaluates `CompiledViewSet` **once**, producing a cached `MetricDispatchPlan`:
   - `MetricDispatchPlan::Drop`: returns in 1 hash lookup (`0` allocs).
   - `MetricDispatchPlan::Single(Box<MetricTable>)`: single-stream fast path (99% case).
   - `MetricDispatchPlan::Multi(Vec<MetricTable>)`: multi-view fan-out.
2. **O(1) Key-Filter Memoization**: Each `MetricTable` with View `attribute_keys` caches `key_ref: u32 -> bool` in a bounded `key_decision_cache` (`<= 4096` entries). Warm inline measurements never touch strings or glob matchers (**0 allocs**).
3. **Post-Filter `attr_set_ref` Deduplication**: On cold `attr_set_ref` miss in `MetricTable::record_by_attr_set_ref`, after applying `attribute_keys` filtering, `MetricTable` hashes the filtered attributes and **probes the open-addressed `buckets` table first** before creating a new `SeriesEntry`. Distinct SDK `attr_set_ref`s that project to the same filtered attributes share one `SeriesEntry` slot, and `attr_set_index.insert(attr_set_ref, existing_slot)` preserves O(1) zero-alloc warm lookups with exact OTel View merging semantics.
4. **Zero-ReDoS Matchers**: OTel glob matching (`*` / `?`) uses a ~35-line iterative two-pointer matcher (zero recursion, zero ReDoS). `policy_rules` regexes use Rust's `regex` crate (guaranteed linear-time DFA/NFA engine, zero catastrophic backtracking) compiled once at startup with bounded size limits (`RegexBuilder::size_limit(64 * 1024)`).

### 2. YAML Parsing & Config Hardening

- **Pure-Rust `#![forbid(unsafe_code)]` YAML Parser (`serde-saphyr`)**: Compiled with `default-features = false, features = ["deserialize"]` (disabling `!include` / `include_fs` at compile time), paired with strict `Budget` (`max_depth: 32`, `max_aliases: 64`, `max_anchors: 64`, `max_events: 50_000`), `DuplicateKeyPolicy::Error`, and `NonFiniteFloatPolicy::RejectAlways`.
- **Hardened File Open**: `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, `fstat` `S_ISREG`, and `<= 1 MiB` byte cap before parsing (`R-03`).
- **Injection-Proof Env Substitution**: Single-pass non-recursive `${VAR:-default}` / `${env:VAR:-default}` evaluated strictly on parsed scalar nodes (`<= 64 KiB` per scalar, `<= 2 MiB` total).
- **Secret Redaction**: Header values in `otlp_grpc` / `otap_grpc` are stored in redacted wrappers and never emitted in logs or `--validate-config` output.
- **Hard Safety Ceilings**: Cardinality, batch, queue, and attribute limits remain clamped to `THREAT_MODEL.md` upper bounds (`R-06`, `R-07`, `R-11`).

---

## Empirical Validation (Prototype Benchmarks & Zero-Alloc Audit)

Measured on Rust `1.100.1` (`--release` / `--bench` with thin LTO) via `cargo test -p otlp-mmap-collector --test zero_alloc_audit --release --locked` and `cargo bench -p otlp-mmap-collector --bench collector_bench`:

| Workload (`collector_bench.rs` + `zero_alloc_audit.rs`) | Mean Latency | Throughput | Delta vs. Baseline | Steady-State Heap Allocs (`CountingAllocator`) |
| :--- | ---: | ---: | :---: | :---: |
| **Baseline: `agg_0x01_attr_set_ref_o1`** *(no views)* | `63.49 ns` | `15.75 Melem/s` | — | **`0.00` (0 B)** |
| **Baseline: `agg_0x01_4attrs_stack_probe`** *(no views)* | `329.77 ns` | `3.03 Melem/s` | — | **`0.00` (0 B)** |
| **Baseline: `agg_0x02_soa_n32_attr_set_ref`** *(32 rows)* | `1.98 µs` (`61.9 ns/row`) | `16.14 Melem/s` | — | **`0.00` (0 B)** |
| **Baseline: `e2e_spsc_0x02_n32_write_drain_agg`** *(32 rows)* | `2.21 µs` (`68.9 ns/row`) | `14.51 Melem/s` | — | **`0.00` (0 B)** |
| **10 non-matching views active (`attr_set_ref`)** | `62.73 ns` | `15.94 Melem/s` | **`-1.2%` (0 hot-path scan overhead)** | **`0.00` (0 B)** |
| **10 non-matching views active (`4 inline attrs`)** | `330.56 ns` | `3.03 Melem/s` | **`+0.24%` (within noise)** | **`0.00` (0 B)** |
| **`Drop` view (`MetricDispatchPlan::Drop`)** | **`47.67 ns`** | **`20.98 Melem/s`** | **`-24.9%` faster than baseline** | **`0.00` (0 B)** |
| **Attr-filter view (`included`/`excluded`, `attr_set_ref` dedup, 2 distinct refs → 1 series)** | `71.60 ns/meas` (`143.20 ns/pair`) | `13.97 Melem/s` (`6.98 M pairs/s`) | `+12.8%` (2 distinct `attr_set_ref`s colliding cleanly) | **`0.00` (0 B)** |
| **Attr-filter view (`included`/`excluded`, `4 inline attrs`)** | **`331.92 ns`** | **`3.01 Melem/s`** | **`+0.65%` (~2.15 ns total)** | **`0.00` (0 B)** |
| **Multi-view 2× fan-out (`attr_set_ref`, Explicit + Base2Exp Hist)** | `106.36 ns` | `9.40 Melem/s` (`18.80M` out/s) | `1.68×` for 2× aggregations | **`0.00` (0 B)** |
| **Multi-view 2× fan-out (`4 inline attrs`, Explicit + Base2Exp Hist)** | `418.20 ns` | `2.39 Melem/s` (`4.78M` out/s) | `1.27×` for 2× aggregations (shared stack probe) | **`0.00` (0 B)** |
| **`LoggerConfig` scope-cached filter drop (`DEBUG` skipped pre-decode)** | **`175.72 ns`** | **`5.69 Melem/s`** | Skips body & attribute allocation completely | **`0.00` (0 B)** |

Key validation takeaways:
1. **Zero steady-state heap allocations (`0.00` allocs, `0 B`)** confirmed in release mode across every View path (10 non-matching views, `Drop`, `attribute_keys` include/exclude on inline attributes and `attr_set_ref` dedup collapse, 2× multi-view fan-out, and scope-cached `LoggerConfig` filtering).
2. **Zero hot-path View-list scanning cost**: 10 active non-matching views perform identically to no-view baseline (`62.73 ns` vs. `63.49 ns` and `330.56 ns` vs. `329.77 ns`).
3. **Near-zero attribute-key filter overhead**: `key_decision_cache` keeps 4-attribute inline View filtering within **`+0.65%` (+2.15 ns)** of the unfiltered baseline.

---

## Consequences

- **Positive**:
  - Single, clean, config-first operational model driven by standard OpenTelemetry Declarative Configuration `1.0` + an inspectable embedded `default_config.yaml` (`--print-default-config`).
  - Zero-SDK-change delivery of Metric Views, Cardinality Limits, Attribute Limits, Exemplar Filters, Logger Configurator, Entity-aware Resource merging, and Named File/Lane Policies across all 5 SDKs.
  - Strictly preserves `0.00` steady-state heap allocations/op on warm metric aggregation and `#![deny(unsafe_code)]` across the collector crate.
- **Negative**:
  - Breaking change for callers that previously passed flat CLI flags (e.g., `--dir`, `--endpoint`, `--export-protocol`); callers migrate to env vars (honored by `default_config.yaml`) or `--config <otel-config.yaml>`.
  - Multiple metric readers and non-OTLP/OTAP readers (e.g., `prometheus`, `otlp_http`) are explicitly rejected until designed in a future ADR.
  - Features requiring in-process execution (head sampling with W3C `TraceFlags::SAMPLED`, propagators, `disabled`, instrumentation library toggles) require SDK cooperation as specified in [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md).
