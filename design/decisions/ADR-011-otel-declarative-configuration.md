# ADR-011: OpenTelemetry Declarative Configuration (`file_format: "1.0"`) for `otlp-mmap-collector`

- **Status**: Proposed
- **Date**: 2026-12-18
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2.2, 4, 8, 9, 10.4), [OpenTelemetry Declarative Configuration Specification (`1.0`)](https://opentelemetry.io/docs/specs/otel/configuration/sdk/)
- **Related ADRs**: [ADR-004](ADR-004-collector-caching-and-zero-alloc-pipelines.md), [ADR-005](ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md), [ADR-009](ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`R-03`, `R-06`, `R-07`, `R-11`, `R-12`, `R-16`)
- **Implementation Plan**: [`design/DECLARATIVE_CONFIG_PLAN.md`](../DECLARATIVE_CONFIG_PLAN.md)

---

## Context

`otlp-mmap-collector` intentionally acts as an **off-process OpenTelemetry SDK backend** for instrumented applications across five languages (Rust, Java, Go, Python, Node.js): it owns metric aggregation (`MetricStorage`), span assembly (`ActiveSpans`), log batching (`EventCollector`), and downstream OTLP/gRPC or OTAP/Arrow export (`TelemetryExporter`).

Today, however, `otlp-mmap-collector` is configured solely via 19 flat CLI flags and environment variables (`rust/crates/otlp-mmap-collector/src/main.rs`). That flat model cannot express structured OpenTelemetry SDK policies that operators rely on in production:

1. **No Metric Views, Cardinality Limits, or Exemplar Filters**: Operators cannot drop noisy metrics, rename streams, switch explicit histograms to base-2 exponential histograms, filter high-cardinality attribute keys (`attribute_keys.included` / `excluded`), override temporality (`cumulative` / `delta` / `low_memory`), configure per-instrument `cardinality_limits`, or set `exemplar_filter` (`trace_based` / `always_on` / `always_off`) without modifying application code across every language SDK.
2. **No Attribute or Signal Limits**: `MAX_ATTRS_PER_SPAN` (`128`), `MAX_EVENTS_PER_SPAN` (`128`), `MAX_LINKS_PER_SPAN` (`128`), `DEFAULT_MAX_SERIES_PER_METRIC` (`2000`), and `attribute_value_length_limit` (currently unimplemented) are hard-coded constants rather than configurable OTel `attribute_limits`, `tracer_provider.limits`, and `logger_provider.limits`.
3. **No Per-Logger Filtering (`logger_configurator`)**: High-volume instrumentation scopes cannot be dynamically gated by `minimum_severity`, `enabled`, or `trace_based` log correlation at the collector boundary.
4. **No Per-Signal Exporters, Headers, or TLS Configuration**: All three signals currently share one `--endpoint` and one `--flush-interval-ms`, with no declarative way to attach authentication headers (`headers` / `headers_list`), per-signal timeouts, separate OTLP/OTAP endpoints per signal, or TLS settings (`R-16`).
5. **No Standard OTel Portability**: OpenTelemetry has stabilized **Declarative Configuration (`file_format: "1.0"`)** (`OTEL_CONFIG_FILE`) as the cross-language standard for configuring SDKs via YAML with `${ENV_VAR:-default}` substitution. Adopting a bespoke `otlp-mmap`-only YAML schema would force platform teams to maintain two incompatible config formats across standard OTel SDKs and `otlp-mmap` deployments.

At the same time, introducing declarative YAML configuration into `otlp-mmap-collector` MUST preserve three non-negotiable project invariants:
- **Zero Steady-State Heap Allocations (NFR-4 / ADR-004)**: Warm metric ingestion MUST remain `0.00` heap allocations/op even with arbitrary Views, glob selectors, attribute filters, and exemplar filters active.
- **Hard Security & DoS Ceilings (`THREAT_MODEL.md`)**: YAML parsing MUST uphold `#![deny(unsafe_code)]`, reject symlink/FIFO/alias-bomb inputs, prevent unbounded env expansion or arbitrary file reads, and keep memory ceilings (`R-06`, `R-07`, `R-11`) bounded.
- **Multi-Pod DaemonSet Isolation (ADR-009)**: Node-level collector config MUST NOT silently clobber per-pod `service.name` or pod resource attributes emitted in each `.otlp` file's Dictionary v2 `Resource`.

---

## Options Considered

| Option | Schema Format | Standard OTel Portability | Zero-Alloc Hot Path Feasibility | Multi-Pod DaemonSet Safety | Maintenance & Complexity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **A. Expand Flat CLI / Env Vars** (`OTLP_MMAP_VIEW_1=...`) | Ad-hoc env/flags | None | Trivial | Good | **Unmaintainable** for nested Views, per-logger rules, per-signal exporters, and headers |
| **B. Custom `otlp-mmap` YAML Schema** | Proprietary YAML | **None** — users must rewrite standard OTel configs | Good | Good | Medium; duplicates OTel config semantics without ecosystem compatibility |
| **C. OpenTelemetry Collector Pipeline YAML** (`receivers`/`processors`/`exporters`) | OTel Collector (`otelcol`) format | Familiar to collector ops, **incompatible** with OTel SDK Declarative Config (`OTEL_CONFIG_FILE`) | Harder (arbitrary processor DAG) | Good | High; over-scoped because `otlp-mmap-collector` is an SDK offload daemon, not a general-purpose `otelcol` replacement |
| **D. OpenTelemetry Declarative Configuration (`file_format: "1.0"`) + `distribution.otlp_mmap` Extension *(Accepted)*** | Official OTel SDK YAML (`1.0`) + standard `distribution:` & custom `otap_grpc` exporter | **Full** — drop-in compatible with `OTEL_CONFIG_FILE`, standard Views, Limits, Readers, Processors, and `${ENV:-default}` substitution | **Exact `0.00` allocs/op** via cold-registration compilation per `MetricRef` & `scope_ref` | **Safe by default** via `resource_merge_mode: fill_missing` + optional scoped `overrides` | Clean, strongly typed Rust schema (`serde_saphyr`, zero `unsafe`) |

---

## Decision

Adopt **Option D**: support **OpenTelemetry Declarative Configuration (`file_format: "1.0"`)** natively in `otlp-mmap-collector` via `--otel-config <PATH>` / `OTEL_CONFIG_FILE`, using the official `distribution.otlp_mmap` section and an `otap_grpc` exporter plugin for mmap- and OTAP-specific controls.

### 1. File Format, Versioning & Environment Substitution

1. **Entry Point**: Add `--otel-config <PATH>` (env: `OTEL_CONFIG_FILE`) and `--validate-config` (dry-run parse, validate, print summary, and exit `0`/`1` for CI and Helm pre-flight checks) to `otlp-mmap-collector`.
2. **Schema Version Compatibility**: Require `file_format` at the document root. Support major version `1` (`"1.0"`, `"1.0.0"`, and forward-compatible `"1.x"` minor versions with structured warning logs for unrecognized minor-version additions), and reject unsupported major versions (e.g., `"0.x"`, `"2.0"`) with a clear startup error.
3. **Environment Substitution**: Implement the OpenTelemetry Declarative Configuration substitution grammar:
   - `${VAR}`, `${env:VAR}`, `${VAR:-default}`, and `${env:VAR:-default}`, where `VAR` strictly matches `[A-Za-z][A-Za-z0-9_]*`.
   - When `VAR` is unset or empty, fall back to `default` (or empty string / YAML `null` if no default is given, per spec).
   - **Single-pass, non-recursive expansion only**: substituted values are never re-scanned for `${...}` (preventing recursive expansion bombs and injection from untrusted env values).
   - **No arbitrary file-read or shell-exec prefixes**: unknown prefixes (e.g., `${file:...}`, `${exec:...}`) are rejected at parse time.
   - Type coercion follows the OTel spec (YAML scalars containing pure substitution expressions parse into the target field's YAML type — integer, float, boolean, or string — while quoted strings remain strings).

### 2. Precedence Rules (OTel Spec Compliance + Backwards Compatibility)

1. **Legacy Mode (`--otel-config` / `OTEL_CONFIG_FILE` unset)**: 100% backwards-compatible behavior with existing CLI flags and `OTLP_MMAP_*` / `OTEL_*` environment variables.
2. **Declarative Mode (`--otel-config` / `OTEL_CONFIG_FILE` set)**:
   - **Standard `OTEL_*` env vars are ignored** (matching the OTel Declarative Config specification), *except* when explicitly referenced via `${OTEL_...}` / `${env:OTEL_...}` inside the YAML file.
   - **Explicit CLI flags** (detected via `clap::ArgMatches::value_source(id) == Some(ValueSource::CommandLine)`) take highest precedence over YAML values, enabling emergency or per-DaemonSet-manifest CLI overrides without editing a mounted `ConfigMap`.
   - **YAML values** override compiled-in collector defaults.
   - **Legacy `OTLP_MMAP_*` env vars** are ignored in declarative mode unless explicitly interpolated in YAML (emitting a single startup warning if conflicting `OTLP_MMAP_*` or `OTEL_*` env vars are detected in the process environment so operators are never surprised).

### 3. Exact Mapping of Standard OTel `1.0` Sections to `otlp-mmap-collector`

#### 3.1 `resource` (Multi-Pod DaemonSet-Safe Merging)
- Supports `resource.attributes` (typed `name` / `value` / optional `type`), `resource.attributes_list` (key=value string), `resource.schema_url`, and bounded collector-side `resource.detection/development` (opt-in host/os/k8s-node metadata only; process-level detectors like `process.pid` or `service.name` are NOT run on the collector process to avoid attributing the collector's PID to workload telemetry).
- **Merge Precedence (`distribution.otlp_mmap.resource_merge_mode`)**:
  - `fill_missing` (**default**): SDK Dictionary v2 `Resource` attributes win on key collision; YAML `resource.attributes` fill only absent keys (e.g., `k8s.cluster.name`, `cloud.region`, `deployment.environment.name`). Safe for both Sidecar and multi-pod DaemonSet modes!
  - `override`: YAML `resource.attributes` overwrite SDK values on collision (useful for single-pod sidecar policy enforcement).
  - `sdk_only`: Ignore YAML `resource` attributes entirely.
- **Caching**: Merged `Resource` outputs (`CompactResource` and `ProtoResource`) are cached per `(file, resource_ref)` in `FileProcessor`, so merging runs once per immutable Dictionary v2 `Resource` entry (**0 steady-state allocs**).

#### 3.2 `attribute_limits`
- Global defaults `attribute_value_length_limit` (optional `usize`, UTF-8 char-boundary-safe truncation) and `attribute_count_limit` (default `128`), inherited by `tracer_provider.limits` and `logger_provider.limits` unless overridden per signal.
- Enforced uniformly across **both** the OTLP/gRPC conversion path (`convert.rs`) and the direct `mmap -> Arrow` OTAP path (`compact.rs`), incrementing `dropped_attributes_count` accurately whenever attributes are dropped.
- **Security Ceiling Clamping (`R-07`, `R-11`)**: Configured limits are clamped against hard collector safety ceilings (`MAX_SAFE_ATTR_COUNT = 1024`, `MAX_SAFE_ATTR_VALUE_BYTES = 65536`, `MAX_SAFE_EVENTS_PER_SPAN = 1024`, `MAX_SAFE_LINKS_PER_SPAN = 1024`) with a startup warning if a YAML value exceeds the hard safety ceiling.

#### 3.3 `meter_provider`
- **`readers`** (list of `periodic` readers):
  - `interval` (ms, default `60000` per OTel spec; collector legacy default `1000` applies only when no YAML is loaded), `timeout` (ms), `exporter` (`otlp_grpc`, `otap_grpc` extension, or `console` debug), `temporality_preference` (`cumulative` | `delta` | `low_memory`), `default_aggregation`, and `cardinality_limits` (`default` plus per-instrument-kind overrides).
  - **Protocol Note on Instrument Kinds**: Dictionary v2 `MetricRef` (`spec/OTLP_MMAP_SPEC.md` Section 9.3) encodes `agg_kind` (`Gauge`, `Sum`, `ExplicitHistogram`, `ExponentialHistogram`, `Summary`) and `agg_flags::IS_MONOTONIC`, which maps cleanly to instrument families (`Sum + monotonic` → counter family, `Sum + non-monotonic` → up_down_counter family, `Gauge` → gauge family, `Explicit/ExponentialHistogram` → histogram family). Sync vs. async (`counter` vs. `observable_counter`) is not currently distinguished in `MetricRef` v2.0; in Phase 1 both map to their shared family (and `low_memory` selects `delta` for monotonic `Sum` and `Histogram`, `cumulative` for non-monotonic `Sum` and `Gauge`). An optional backward-compatible `MetricRef.agg_flags` bit (`IS_ASYNCHRONOUS = 0x04`) is specified in [`DECLARATIVE_CONFIG_PLAN.md`](../DECLARATIVE_CONFIG_PLAN.md) if exact sync/async View discrimination is required later.
  - **Temporality Semantics**: If the SDK registered `MetricRef.temporality == Unspecified` (or if the reader overrides temporality), `MetricStorage` applies the reader's `temporality_preference`. Converting an SDK-declared `Delta` stream to `Cumulative` in the collector is valid (collector accumulates across cycles); converting an SDK-declared `Cumulative` counter to `Delta` is also valid because OTLP-MMAP SDKs emit raw incremental measurements (`add(delta)`) into the mmap ring (except asynchronous cumulative observations where `MetricRef` carries `Gauge`/last-value semantics).
  - **Multi-Reader Support**: Phase 1 supports 1 primary periodic reader (single `MetricStorage` per file) plus optional `console` tap; Phase 4 extends `FileProcessor` to `SmallVec<[MetricReaderState; 1]>` when multiple periodic readers with distinct intervals/temporalities/exporters are configured.
- **`views`** (ordered list of `{ selector, stream }`):
  - **`selector`**: `instrument_name` (OTel glob supporting `*` and `?`), `instrument_type`, `unit`, `meter_name`, `meter_version`, `meter_schema_url`. All specified criteria are AND-ed.
  - **`stream`**: `name`, `description`, `aggregation` (`default`, `drop`, `sum`, `last_value`, `explicit_bucket_histogram { boundaries, record_min_max }`, `base2_exponential_bucket_histogram { max_size, max_scale, record_min_max }`), `aggregation_cardinality_limit`, and `attribute_keys { included, excluded }` (OTel spec semantics: if `included` is non-empty, key must match `included` AND not match `excluded`; if `included` is empty, key is kept unless it matches `excluded`).
  - **Zero-Alloc Compiled Resolution**: See Section 4 below.
- **`exemplar_filter`**: `trace_based` (default — keep exemplar iff `(span_context.flags & 0x01) != 0`), `always_on` (keep all attached `SpanContext`s), `always_off` (discard all exemplars at ingest with zero allocation).

#### 3.4 `tracer_provider`
- **`limits`**: `attribute_value_length_limit`, `attribute_count_limit`, `event_count_limit`, `link_count_limit`, `event_attribute_count_limit`, `link_attribute_count_limit` (inheriting `attribute_limits` defaults, clamped by `THREAT_MODEL.md` ceilings).
- **`processors`**:
  - `batch`: maps `schedule_delay` → trace flush interval, `export_timeout` → gRPC request timeout, `max_export_batch_size` → `ActiveSpans::max_completed`, `max_queue_size` → per-file trace queue cap, `exporter` → `otlp_grpc` / `otap_grpc` / `console`.
  - `simple`: sets immediate flush on completed spans (`max_completed = 1`).
- **`sampler` (Explicit Boundary Analysis — see also [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md))**:
  - True OpenTelemetry **head sampling** MUST execute in-process at `Tracer.start_span()` because the decision sets `TraceFlags::SAMPLED` in the propagated W3C `traceparent` header and governs `span.is_recording()` inside application code.
  - Therefore, `otlp-mmap-collector` handles `tracer_provider.sampler` strictly as follows:
    - `always_on` (or omitted) → accepted (pass-through).
    - `always_off` → drops all trace spans at collector ingest and logs a startup warning noting that in-process SDKs will still propagate `TraceFlags::SAMPLED` unless also configured (ADR-012).
    - `trace_id_ratio_based` / `parent_based` / custom samplers → **rejected at config validation by default** with an actionable error explaining that head sampling requires SDK configuration (ADR-012), *unless* `distribution.otlp_mmap.allow_collector_post_sampling: true` is explicitly set (in which case deterministic `trace_id`-based post-filtering runs at `ActiveSpans` ingest, keeping 100% or 0% of spans per `trace_id` to avoid partial-trace corruption).

#### 3.5 `logger_provider`
- **`limits`**: `attribute_value_length_limit`, `attribute_count_limit`.
- **`logger_configurator/development`** (also accepting stable `logger_configurator` alias):
  - `default_config` (`enabled`, `minimum_severity`, `trace_based`) and `loggers[]` (`name` glob matched against `InstrumentationScope.name` → `config`).
  - Resolved **once per `scope_ref`** into a 4-byte `Copy` struct (`ResolvedLoggerConfig { enabled: bool, min_severity: u8, trace_based: bool }`) cached in `EventCollector`. Filtered logs are discarded before decoding `body` or `attributes`.
  - `trace_based: true` drops records that have a valid `span_context` with `(flags & 0x01) == 0` while retaining uncorrelated logs (`span_context == None`) and sampled-trace logs (`flags & 0x01 != 0`), matching the OTel specification.
- **`processors`**: `batch` (`schedule_delay`, `export_timeout`, `max_queue_size`, `max_export_batch_size`, `exporter`) and `simple`.

#### 3.6 Distribution Extension (`distribution.otlp_mmap`) & `otap_grpc` Exporter Plugin
- **`otap_grpc` Exporter Plugin**: Registered alongside standard `otlp_grpc` inside any `readers[*].periodic.exporter` or `processors[*].batch.exporter` block, accepting `endpoint`, `headers`, `timeout`, `tls`, `ipc_compression` (`zstd` | `lz4` | `none`), and `grpc_compression` (`none` | `gzip` | `zstd`). This enables per-signal protocol choice (e.g., direct `mmap -> Arrow` OTAP for traces/logs and OTLP/gRPC for metrics, or OTAP for all three).
- **`distribution.otlp_mmap`**: Holds mmap-transport and node-daemon controls that have no counterpart in standard in-process OTel SDKs:
  - `input`: `file`, `dir`, `watch_subdirs`, `max_files_per_subdir`, `max_active_files`, `sigbus_guard`, `max_inflight_spans`, `span_stale_timeout_ms`.
  - `export`: `concurrency`, `connections`, `per_file_queue_cap`, `backpressure` (`drop` | `block`), `priority_signals`, `file_priority_scope` (`pod` | `global`), `max_retries`.
  - `resource_merge_mode`: `fill_missing` (default) | `override` | `sdk_only`.
  - `allow_collector_post_sampling`: `false` (default).
  - `overrides`: Optional list of scoped rules matching by `service_name` (from Dictionary v2 `Resource`), `subdir` (pod volume directory), or `file_glob` (e.g., `audit.otlp`) to override `resource`, `export.backpressure`, `views`, or `logger_configurator` in multi-pod DaemonSet deployments.

---

## Zero-Alloc & Security Invariants

### 1. Pre-Compiled Zero-Alloc View Execution (`0.00` Allocs/Op)

Hot-path metric ingestion (`MetricStorage::record_raw`) MUST maintain **`0.00` steady-state heap allocations/op** (verified by `zero_alloc_audit`):

1. **Cold Registration Once per `metric_ref`**: When an unseen `metric_ref` arrives in `MetricStorage`, the collector resolves its `MetricRefEntry` and `ScopeEntry` from `DictionaryReader`'s L1 cache and evaluates the pre-compiled `CompiledViewSet` **once**, producing a `MetricDispatchPlan`:
   - `Drop` (0 streams): cached in `tables` as `MetricPlan::Drop` — every subsequent sample for that `metric_ref` returns in 1 hash lookup (`~5 ns`, `0` allocs).
   - `Single(MetricTable)` (99% case: no matching view, or 1 matching view): stored inline with zero extra heap indirection.
   - `Multi(Vec<MetricTable>)` (multiple views matching one instrument): fans out each sample to each target stream table.
2. **O(1) Key-Filter Memoization (Zero Glob Matching on Hot Path)**: Each `MetricTable` with a View `attribute_keys` filter stores a `CompiledKeyFilter` plus a small per-table `key_decision_cache: AHashMap<u32, bool>` (bounded to `<= 4096` entries). On warm inline measurements, `key_allowed(key_ref)` checks the `u32 -> bool` table directly without touching strings or glob matchers (**0 allocs**). On cold `key_ref` miss, the string is fetched from `DictionaryReader` L1, matched against the linear-time glob matcher, and memoized forever (Dictionary v2 strings are immutable).
3. **Preserving `attr_set_ref` O(1) Fast Path Under Attribute Filtering**: When a View drops attributes via `attribute_keys`, two distinct SDK `attr_set_ref`s (e.g., `{method=GET, user_id=1}` and `{method=GET, user_id=2}`) project to the **same** filtered series (`{method=GET}`). On cold `attr_set_ref` miss in `MetricTable::record_by_attr_set_ref`, the table computes the post-filter hash and **probes the open-addressed `buckets` table first** before creating a new `SeriesEntry`; if a matching filtered series already exists at `existing_slot`, it records into `existing_slot` and caches `attr_set_index.insert(attr_set_ref, existing_slot)`. Subsequent warm samples hit `attr_set_index[attr_set_ref] -> existing_slot` in **O(1) with `0.00` heap allocations** and exact OTel View merging semantics.
4. **Zero-ReDoS Linear-Time Glob Matcher**: OTel Declarative Configuration globs define only `*` (zero or more chars) and `?` (single char). We implement a ~35-line iterative two-pointer matcher (O(N+M) average, O(N×M) worst case, zero recursion, zero regex crate, zero ReDoS).

### 2. YAML Parsing & Config Hardening (`THREAT_MODEL.md` Alignment)

1. **Pure-Rust, Zero-Unsafe YAML Deserializer (`serde_saphyr`)**: Use `serde_saphyr` instead of `serde_yaml` / `serde_yaml_ng` (`unsafe-libyaml`, historically impacted by alias-expansion memory exhaustion CVE-2026-155448). `serde_saphyr` compiles under `#![deny(unsafe_code)]`, keeping `otlp-mmap-collector` 100% free of `unsafe` code (`AGENT.md` Invariant 2).
2. **Strict File & Parser Budgets**:
   - Open config file with `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, verify `fstat` `S_ISREG`, and enforce a hard file size cap (`<= 1 MiB`) before reading into memory (`R-03`).
   - Enforce `serde_saphyr::Budget` limits: `max_depth = 32`, `max_aliases = 64`, bounded node/anchor counts to block YAML billion-laughs and stack-overflow DoS.
   - Bound `${ENV:-default}` expansion output to `<= 2 MiB` total and `<= 64 KiB` per variable value; reject recursive expansion and unknown prefixes.
3. **Secret Redaction**: Startup diagnostics (`tracing::info!`) MUST redact exporter `headers` / `headers_list` values (logging only header names) and MUST NOT dump raw post-substitution YAML.
4. **Hard Memory Ceilings Preserved**: `cardinality_limits`, `max_queue_size`, `max_export_batch_size`, and `attribute_count_limit` cannot exceed collector safety ceilings (`R-06`, `R-07`, `R-11`), preventing misconfigured YAML from turning into a node-wide OOM vector.

---

## Consequences

- **Positive**:
  - Brings full OpenTelemetry Declarative Configuration `1.0` capabilities (Views, Cardinality Limits, Attribute Limits, Exemplar Filters, Logger Configurator, per-signal Exporters/Headers/Timeouts) to **all 5 SDK languages simultaneously** with zero SDK code changes on day one.
  - Preserves `0.00` steady-state heap allocations/op on warm metrics and `#![deny(unsafe_code)]` across the entire collector crate.
  - Protects multi-pod DaemonSet deployments from resource clobbering (`fill_missing` default) and config-induced DoS (`serde_saphyr::Budget` + hard safety ceilings).
  - Keeps 100% backwards compatibility when `--otel-config` / `OTEL_CONFIG_FILE` is omitted.
- **Negative**:
  - Adds two lightweight Rust dependencies (`serde`, `serde_saphyr`) to `otlp-mmap-collector` (strictly isolated to the collector crate — `otlp-mmap-core` and all 5 SDK wire layers remain zero-YAML / zero-serde).
  - Features that inherently require in-process execution (head sampling with W3C `TraceFlags::SAMPLED` propagation, propagators, `disabled: true`, instrumentation library toggles) cannot be satisfied by the collector alone; see [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md) for the SDK bridging architecture.
  - `otlp_http` exporter support (if users pass standard HTTP/protobuf configs instead of `otlp_grpc` / `otap_grpc`) requires an HTTP transport follow-up phase or clear validation guidance pointing to `otlp_grpc` / `otap_grpc`.
