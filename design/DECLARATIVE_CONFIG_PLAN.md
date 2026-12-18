# OpenTelemetry Declarative Configuration (`1.0`) Implementation Plan for `otlp-mmap-collector`

- **Status**: Proposed
- **Date**: 2026-12-18
- **Architectural Decisions**:
  - [ADR-011: OpenTelemetry Declarative Configuration (`file_format: "1.0"`) for `otlp-mmap-collector`](./decisions/ADR-011-otel-declarative-configuration.md)
  - [ADR-012: SDK-Collector Configuration Boundary and Shared Declarative Configuration Topology](./decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Security & Spec References**: [`design/THREAT_MODEL.md`](./THREAT_MODEL.md), [`spec/OTLP_MMAP_SPEC.md`](../spec/OTLP_MMAP_SPEC.md), [`design/decisions/ADR-004`](./decisions/ADR-004-collector-caching-and-zero-alloc-pipelines.md), [`design/decisions/ADR-009`](./decisions/ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [`design/decisions/ADR-010`](./decisions/ADR-010-configurable-overflow-backpressure-and-shedding.md)

---

## 1. Executive Summary & Goals

This plan specifies the end-to-end engineering design, module layout, security hardening, zero-allocation hot-path architecture, phased rollout, and verification gates for bringing **OpenTelemetry Declarative Configuration (`file_format: "1.0"`)** to `otlp-mmap-collector` (and, in Stage 2, bridging SDK-owned settings cleanly across all 5 language SDKs).

### Non-Negotiable Acceptance Invariants
1. **Zero Steady-State Heap Allocations (`NFR-4`)**: Warm metric ingestion (`MetricStorage::record_measurement_view` and `record_metrics_batch`) MUST remain **`0.00` heap allocations/op** in `zero_alloc_audit` even with active Metric Views, glob selectors, attribute key filters, cardinality limits, and exemplar filters.
2. **Zero `unsafe` Code (`AGENT.md` Invariant 2)**: The new YAML config loader, substitution engine, glob matcher, and View/Logger policy engine MUST compile under `#![deny(unsafe_code)]`, including the chosen YAML parser (`serde_saphyr`).
3. **Zero Core/SDK Wire Bloat (`FR-3`)**: `otlp-mmap-core` and the 5 SDK binary wire codecs MUST NOT gain `serde` or YAML dependencies; declarative config parsing lives strictly inside `otlp-mmap-collector` (Stage 1) and optional high-level SDK config adapters (Stage 2).
4. **Hardened Security Boundaries (`THREAT_MODEL.md`)**: Config loading enforces `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, `S_ISREG`, `<= 1 MiB` file cap, `serde_saphyr::Budget` (`max_depth: 32`, `max_aliases: 64`), single-pass bounded `${ENV:-default}` substitution, redacted secret headers in logs, and hard safety ceilings clamping all cardinality/batch/attribute limits.
5. **100% Backwards Compatibility**: When `--otel-config` and `OTEL_CONFIG_FILE` are unset, existing CLI flags and `OTLP_MMAP_*` / `OTEL_*` environment variables behave identically to today.

---

## 2. Target Specification & CLI / Env Precedence

### 2.1 OpenTelemetry Declarative Configuration Target
- **Format**: OpenTelemetry Declarative Configuration `file_format: "1.0"` (accepting `"1.0"`, `"1.0.0"`, and `"1.x"` minor revisions per OpenTelemetry Configuration versioning policy; rejecting unsupported major versions `!= 1`).
- **Discovery**:
  - CLI flag: `--otel-config <PATH>`
  - Standard environment variable: `OTEL_CONFIG_FILE=<PATH>`
  - Pre-flight dry-run flag: `--validate-config` (parses, substitutes env vars, validates schema & security bounds, prints redacted effective summary, exits `0` or non-zero without opening mmap files or network sockets).
- **Environment Variable Substitution (`${...}`)**:
  - Grammar: `${VAR}`, `${env:VAR}`, `${VAR:-default}`, `${env:VAR:-default}` where `VAR` matches `^[A-Za-z][A-Za-z0-9_]*$`.
  - Unset **or empty** env var selects `default` (or empty / YAML `null` if `:-` is omitted).
  - **Single-pass non-recursive**: substituted values are never re-expanded.
  - **Forbidden prefixes**: `${file:...}`, `${exec:...}`, or any prefix other than `env` fails validation.
  - **Type preservation**: Performed on YAML scalar values *after* tokenization (or via a YAML-aware scalar walker before final typed deserialization) so unquoted `${INTERVAL:-5000}` deserializes as `u64(5000)`, unquoted `${ENABLED:-true}` deserializes as `bool(true)`, and quoted `"${PORT:-4317}"` remains `String("4317")`, while preventing env values containing YAML syntax (`\n`, `:`, `*alias`) from injecting arbitrary YAML structure!
    > **Critical Security Note**: Performing `${...}` substitution on **parsed YAML scalar nodes** (using `serde_saphyr` / `saphyr-parser` AST or scalar visitor) rather than raw text pre-processing eliminates **YAML structural injection** from environment variable values (e.g., an env var containing `\n  exporter: ...` can never inject new YAML keys!).

### 2.2 Precedence Matrix

| Mode | Highest Precedence | Middle Precedence | Lowest Precedence | Ignored (With Warning if Set) |
| :--- | :--- | :--- | :--- | :--- |
| **Declarative Mode** (`--otel-config` or `OTEL_CONFIG_FILE` set) | Explicit CLI flags (`ValueSource::CommandLine`) | Resolved YAML (`file_format: "1.0"`) | Compiled-in OTel `1.0` defaults | Flat `OTEL_*` and `OTLP_MMAP_*` env vars (unless interpolated via `${...}` in YAML) |
| **Legacy Mode** (neither set) | Explicit CLI flags | `OTLP_MMAP_*` / `OTEL_*` env vars | Compiled-in legacy collector defaults | N/A |

**Implementation Detail (`clap`)**: Replace direct `Args::parse()` with `let matches = Args::command().get_matches();` + `Args::from_arg_matches(&matches)?`, checking `matches.value_source("<arg_id>") == Some(clap::parser::ValueSource::CommandLine)` before applying each CLI override on top of the parsed YAML config. This guarantees CLI defaults never accidentally clobber YAML values!

---

## 3. Complete Schema Mapping (`otlp-mmap-collector`)

### 3.1 `resource`

| OTel `1.0` Field | Collector Mapping | DaemonSet / Multi-Pod Semantics |
| :--- | :--- | :--- |
| `resource.attributes` | Typed list of `{ name, value, type? }` converted to `CompactAttr` / `KeyValue` | Merged per `distribution.otlp_mmap.resource_merge_mode` (default `fill_missing`: SDK Dictionary v2 `Resource` wins on collision so node config never clobbers per-pod `service.name` or `k8s.pod.name`). |
| `resource.attributes_list` | Comma-separated `k=v` string (`OTEL_RESOURCE_ATTRIBUTES` syntax) | Lower precedence than `resource.attributes` (per OTel spec), merged identically. |
| `resource.schema_url` | Fallback `schema_url` on `ResourceMetrics` / `ResourceSpans` / `ResourceLogs` | Used if SDK `ResourceEntry.schema_url_ref == 0` (or overrides in `override` mode). |
| `resource.detection/development` | Opt-in node/host-only detectors (`host.name`, `os.type`, `k8s.node.name` via env) | Process-local detectors (`process.pid`, `process.executable.name`) are explicitly **disabled** in collector to prevent attributing the collector's PID to application telemetry. |

**Caching Design**: Add `MergedResourceCache` per `FileProcessor` keyed by `resource_ref: u32` (capped at `<= 256` entries), storing `Arc<(CompactResource, CompactStr)>` and lazily `Arc<(ProtoResource, String)>`. Merged once per immutable `Resource` entry; 0 steady-state allocs.

### 3.2 `attribute_limits`

| OTel `1.0` Field | Default | Hard Safety Ceiling (`THREAT_MODEL.md`) | Enforcement Point |
| :--- | :---: | :---: | :--- |
| `attribute_value_length_limit` | `None` (unlimited up to wire frame cap) | `65536` bytes | UTF-8-safe char-boundary truncation (`floor_char_boundary`) applied in `CompactAnyValue::from_tlv_view` / `any_value_view_to_proto` (including string elements inside `Array` and string values inside `KvList`, per OTel spec). |
| `attribute_count_limit` | `128` | `1024` | Inherited by `tracer_provider.limits` and `logger_provider.limits`; excess attributes dropped and counted in `dropped_attributes_count`. |

### 3.3 `meter_provider`

#### A. `meter_provider.readers`
Each entry in `readers` is a `periodic:` object (pull readers such as `prometheus` are rejected with a clear unsupported error in Phase 1):

| OTel `1.0` Field | Collector Mapping | Notes |
| :--- | :--- | :--- |
| `periodic.interval` | `MetricReaderConfig.interval` (ms, min `10`, OTel default `60000`) | Replaces global `--metric-interval-ms`. |
| `periodic.timeout` | `MetricReaderConfig.timeout` (ms, default `30000`) | Applied to gRPC export request timeout on this reader's exporter. |
| `periodic.exporter.otlp_grpc` | `OtlpGrpcExporter` (`endpoint`, `compression`, `headers`, `headers_list`, `timeout`, `tls` / `insecure`) | Per-signal exporter instance; headers attached via `tonic::metadata`. |
| `periodic.exporter.otap_grpc` | `OtapGrpcExporter` (`endpoint`, `ipc_compression`, `grpc_compression`, `headers`, `timeout`) | Standard OTel custom exporter extension key! |
| `periodic.exporter.console` | Structured debug `tracing::info!` / stdout JSON sink | Useful for local debugging & CI verification. |
| `periodic.exporter.otlp_http` | Rejected in Phase 1 with actionable message (or optional `reqwest`/`hyper` feature in Phase 5) | Keeps Phase 1 dependency footprint lean & offline-auditable. |
| `periodic.exporter.temporality_preference` | `cumulative` (default) \| `delta` \| `low_memory` | Overrides `MetricRef.temporality` when `Unspecified` or when explicit reader preference applies (`low_memory` → `delta` for monotonic `Sum` & Histograms, `cumulative` for non-monotonic `Sum` & `Gauge`). |
| `periodic.exporter.default_histogram_aggregation` | `explicit_bucket_histogram` (default) \| `base2_exponential_bucket_histogram` | Applied when no View overrides a histogram instrument's aggregation. |
| `periodic.cardinality_limits` | `default` (`2000`) + per-instrument overrides (`counter`, `up_down_counter`, `histogram`, `gauge`, `observable_counter`, `observable_up_down_counter`, `observable_gauge`) | Mapped to `MetricTable::max_series`, clamped to collector safety ceiling (`MAX_SAFE_SERIES_PER_METRIC = 50_000`, warning if raised above `10_000`). |

> **Wire Protocol Alignment Note (`MetricRef` v2.0)**: `MetricRefEntry` (`spec/OTLP_MMAP_SPEC.md` Section 9.3) carries `agg_kind` + `agg_flags::IS_MONOTONIC`, which uniquely identifies `counter` (`Sum + monotonic`), `up_down_counter` (`Sum + !monotonic`), `histogram` (`ExplicitHistogram`/`ExponentialHistogram`), and `gauge` (`Gauge`), but does not currently distinguish synchronous vs. asynchronous instruments (`counter` vs. `observable_counter`). In Phase 1, selector `instrument_type: counter` matches monotonic `Sum` (and `observable_counter` also matches monotonic `Sum` with a startup note). If strict sync-vs-async discrimination is needed later, a single backward-compatible bit `IS_ASYNCHRONOUS = 0x04` can be assigned in `MetricRef.agg_flags` (`reserved` bits `2..7`).

#### B. `meter_provider.views`

| OTel `1.0` Field | Collector Mapping | Behavior |
| :--- | :--- | :--- |
| `selector.instrument_name` | Linear-time glob (`*`, `?`) against `dict.get_string(meta.name_ref)` | Case-insensitive per OTel spec for exact name? Note: OTel spec specifies case-insensitive match for exact instrument names and wildcard `*`/`?` matching; follow OTel Metrics SDK View spec. |
| `selector.instrument_type` | `counter` \| `up_down_counter` \| `histogram` \| `gauge` \| `observable_counter` \| `observable_up_down_counter` \| `observable_gauge` | Matched against `MetricRefEntry.aggregation` + `IS_MONOTONIC`. |
| `selector.unit` | Exact match against `dict.get_string(meta.unit_ref)` | Case-sensitive UCUM unit. |
| `selector.meter_name` | Exact match against `dict.get_string(scope.name_ref)` | Resolved via `meta.scope_ref`. |
| `selector.meter_version` | Exact match against `dict.get_string(scope.version_ref)` | Resolved via `meta.scope_ref`. |
| `selector.meter_schema_url` | Exact match against `dict.get_string(scope.schema_url_ref)` | Resolved via `meta.scope_ref`. |
| `stream.name` | Output `Metric.name` override (`Option<Arc<str>>`) | Validation rejects renaming when selector uses wildcard `*`/`?` if it would collide streams without intent (warn per OTel spec). |
| `stream.description` | Output `Metric.description` override (`Option<Arc<str>>`) | Replaces `MetricRef.description_ref` on export. |
| `stream.aggregation` | `default` \| `drop` \| `sum` \| `last_value` \| `explicit_bucket_histogram { boundaries, record_min_max }` \| `base2_exponential_bucket_histogram { max_size, max_scale, record_min_max }` | Overrides `MetricTable`'s `AggregationConfig` at cold registration (`boundaries.len() <= 1024`, strictly increasing, non-NaN; `max_size` clamped `2..=1024`, `max_scale` clamped `-10..=20` per `R-06`/`R-13`). |
| `stream.aggregation_cardinality_limit` | Overrides `MetricTable::max_series` for this stream | Clamped to collector safety ceiling. |
| `stream.attribute_keys` | `{ included?: [pattern], excluded?: [pattern] }` | Compiled into `CompiledKeyFilter` and intersected with SDK `MetricRef.allowed_attr_key_refs` (if non-empty). |

#### C. `meter_provider.exemplar_filter`
- `trace_based` (**OTel default**): keep `exemplar` iff `(ctx.flags & 0x01) != 0`.
- `always_on`: keep any attached `SpanContext`.
- `always_off`: drop all exemplars (`None`) before entering `MetricTable`.

### 3.4 `tracer_provider`

| OTel `1.0` Field | Collector Mapping | Notes |
| :--- | :--- | :--- |
| `limits.attribute_value_length_limit` | Overrides global `attribute_limits` for span, event, and link attributes | Clamped to `<= 65536`. |
| `limits.attribute_count_limit` | `ActiveSpans` per-span attribute cap (default `128`) | Clamped to `<= 1024` (`R-07`). |
| `limits.event_count_limit` | `ActiveSpans` per-span event cap (default `128`) | Clamped to `<= 1024` (`R-07`). |
| `limits.link_count_limit` | `ActiveSpans` per-span link cap (default `128`) | Clamped to `<= 1024` (`R-07`). |
| `limits.event_attribute_count_limit` | Per-event attribute cap (default `128`) | Enforced in `AddEvent` (Codec `0x01` & `0x02`) + updates `event.dropped_attributes_count`. |
| `limits.link_attribute_count_limit` | Per-link attribute cap (default `128`) | Enforced in `AddLink` (Codec `0x01` & `0x02`) + updates `link.dropped_attributes_count`. |
| `processors[*].batch` | `schedule_delay` → trace flush interval; `max_export_batch_size` → `ActiveSpans::max_completed`; `max_queue_size` → trace export queue depth; `export_timeout` → gRPC timeout; `exporter` → `otlp_grpc` / `otap_grpc` / `console` | Replaces shared `--flush-interval-ms` for traces. |
| `processors[*].simple` | Immediate per-span flush (`max_completed = 1`) | For debugging / ultra-low-volume audit traces. |
| `sampler` | `always_on` → pass-through; `always_off` → drop traces + warn; `trace_id_ratio_based` / `parent_based` → **reject by default** unless `distribution.otlp_mmap.shared_sdk_config: true` (ignored because SDK owns it) or `allow_collector_post_sampling: true` (deterministic `trace_id` post-filter). | See [ADR-012](./decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md). |

### 3.5 `logger_provider`

| OTel `1.0` Field | Collector Mapping | Notes |
| :--- | :--- | :--- |
| `limits.attribute_value_length_limit` | Overrides global `attribute_limits` for log attributes | Clamped to `<= 65536`. |
| `limits.attribute_count_limit` | Per-log attribute cap (default `128`) | Clamped to `<= 1024`; updates `dropped_attributes_count`. |
| `logger_configurator/development` *(and alias `logger_configurator`)* | `default_config { enabled, minimum_severity, trace_based }` + `loggers[] { name, config }` | Resolved once per immutable `scope_ref` in `EventCollector` into a 4-byte `ResolvedLoggerConfig` cache entry; filtered logs are dropped **before** body/attribute decoding! `minimum_severity` parses OTel severity names (`trace`, `debug`, `info`, `warn`, `error`, `fatal`, plus `2`/`3`/`4` sublevels and numeric `1..=24`). |
| `processors[*].batch` | `schedule_delay` → log flush interval; `max_export_batch_size` → `EventCollector::max_batch_size`; `max_queue_size` → log queue depth; `export_timeout` → gRPC timeout; `exporter` → `otlp_grpc` / `otap_grpc` / `console` | Replaces shared `--flush-interval-ms` for logs. |
| `processors[*].simple` | Immediate per-log flush (`max_batch_size = 1`) | For debugging / immediate audit shipping. |

### 3.6 Distribution Extension (`distribution.otlp_mmap`)

```yaml
distribution:
  otlp_mmap:
    # Set true when this same YAML ConfigMap is also mounted into application pods (ADR-012 Stage 2)
    shared_sdk_config: false
    # How YAML `resource` merges with SDK Dictionary v2 `Resource`: fill_missing (default) | override | sdk_only
    resource_merge_mode: fill_missing
    # Opt-in deterministic trace_id post-filtering if tracer_provider.sampler is set without SDK cooperation
    allow_collector_post_sampling: false

    input:
      # Mutually exclusive: file OR dir
      dir: ${OTLP_MMAP_DIR:-/otlp/pods}
      watch_subdirs: true
      max_files_per_subdir: 4
      max_active_files: 128
      sigbus_guard: true
      max_inflight_spans: 16384
      span_stale_timeout_ms: 60000

    export:
      concurrency: 4
      connections: 0              # 0 = match concurrency
      per_file_queue_cap: 64
      backpressure: drop          # drop | block
      priority_signals: []        # e.g. [metrics]
      file_priority_scope: pod    # pod | global
      max_retries: 3

    # Optional multi-pod DaemonSet scoped overrides (matched on file attachment / resource discovery)
    overrides:
      - match:
          file_glob: "audit*.otlp"
        export:
          backpressure: block
      - match:
          service_name: "payments-api"
        meter_provider:
          exemplar_filter: always_on
      - match:
          subdir: "pod-canary-*"
        logger_provider:
          logger_configurator/development:
            default_config:
              minimum_severity: debug

    # Stage 2 (ADR-012): SDK-owned section ignored by collector, read by SDKs in shared-ConfigMap mode
    sdk:
      preset: standard            # edge | standard | high_throughput | extreme
      overflow_policy: drop       # drop | block_timeout | block | shed
      overflow_timeout_ms: 2
      overflow_dead_collector_ms: 5000
      shed_watermark_pct: 0
      file_priority: normal       # normal | critical | high | best_effort
```

### 3.7 Complete Annotated Example (`otel-config.yaml` — DaemonSet OTAP + Views + Limits)

```yaml
file_format: "1.0"

resource:
  attributes:
    - name: k8s.cluster.name
      value: ${K8S_CLUSTER_NAME:-prod-us-east1}
    - name: deployment.environment.name
      value: ${DEPLOY_ENV:-production}

attribute_limits:
  attribute_value_length_limit: 4096
  attribute_count_limit: 128

meter_provider:
  exemplar_filter: trace_based
  readers:
    - periodic:
        interval: ${METRIC_INTERVAL_MS:-15000}
        timeout: 10000
        cardinality_limits:
          default: 2000
          histogram: 1000
        exporter:
          otap_grpc:
            endpoint: ${OTEL_BACKEND_ENDPOINT:-http://otel-gateway.observability.svc:4317}
            ipc_compression: zstd
            grpc_compression: zstd
            temporality_preference: delta
            headers:
              - name: x-tenant-id
                value: ${TENANT_ID:-default}
  views:
    - selector:
        instrument_name: "http.server.request.duration"
        instrument_type: histogram
      stream:
        aggregation:
          base2_exponential_bucket_histogram:
            max_size: 160
            max_scale: 20
            record_min_max: true
        attribute_keys:
          included:
            - http.request.method
            - http.route
            - http.response.status_code
          excluded:
            - url.full
    - selector:
        instrument_name: "debug.*"
      stream:
        aggregation:
          drop: {}

tracer_provider:
  limits:
    attribute_count_limit: 64
    event_count_limit: 64
    link_count_limit: 32
    event_attribute_count_limit: 32
  processors:
    - batch:
        schedule_delay: 1000
        export_timeout: 10000
        max_export_batch_size: 4096
        exporter:
          otap_grpc:
            endpoint: ${OTEL_BACKEND_ENDPOINT:-http://otel-gateway.observability.svc:4317}
            ipc_compression: zstd
            grpc_compression: zstd

logger_provider:
  limits:
    attribute_count_limit: 64
    attribute_value_length_limit: 8192
  logger_configurator/development:
    default_config:
      enabled: true
      minimum_severity: info
      trace_based: false
    loggers:
      - name: "noisy.thirdparty.*"
        config:
          enabled: true
          minimum_severity: warn
          trace_based: true
  processors:
    - batch:
        schedule_delay: 1000
        export_timeout: 10000
        max_export_batch_size: 2048
        exporter:
          otap_grpc:
            endpoint: ${OTEL_BACKEND_ENDPOINT:-http://otel-gateway.observability.svc:4317}
            ipc_compression: zstd
            grpc_compression: zstd

distribution:
  otlp_mmap:
    resource_merge_mode: fill_missing
    input:
      dir: /otlp/pods
      watch_subdirs: true
      max_files_per_subdir: 4
      sigbus_guard: true
    export:
      concurrency: 4
      connections: 0
      backpressure: drop
      file_priority_scope: pod
```

---

## 4. Zero-Alloc Hot-Path & Security Architecture

### 4.1 Zero-Alloc Pre-Compiled Metric Views (`metrics.rs`)

```text
Cold path (ONCE per unique metric_ref):
  DictionaryReader L1 -> MetricRefEntry + ScopeEntry
                      -> CompiledViewSet::resolve(meta, scope, reader_defaults)
                      -> MetricDispatchPlan:
                           ├─ Drop                        (0 tables; 1 hash hit on hot path)
                           ├─ Single(MetricTable)         (inline; 99% case; 0 extra indirection)
                           └─ Multi(Vec<MetricTable>)     (multi-view fan-out)

Warm path (EVERY Measurement / MetricsBatchView row — 0.00 heap allocs/op):
  1. Exemplar filter (1 branch, 0 allocs):
       effective_exemplar = exemplar_filter.filter(exemplar)
  2. Dispatch lookup:
       tables.get_mut(&metric_ref) -> Drop (return) | Single(table) | Multi(tables)
  3. Fast path 1 (`attr_set_ref`, 0 inline overrides):
       table.attr_set_index.get(&attr_set_ref) -> slot -> series[slot].state.record(...)  [O(1), 0 allocs]
       * Cold miss fix: filter attrs -> hash -> PROBE `table.buckets` FIRST -> reuse existing slot
         if two different `attr_set_ref`s collapse onto the same post-View attribute set!
  4. Fast path 3 (<= 16 inline attrs on stack):
       table.key_allowed(key_ref, dict):
         - checks `sdk_allowed_keys` (sorted Vec<u32> binary search)
         - checks `view_key_filter_cache` (`AHashMap<u32, bool>`, populated on cold key_ref miss)
         -> 0 string lookups, 0 glob runs, 0 heap allocs on warm samples!
```

### 4.2 Zero-Alloc Logger Filtering (`logs.rs`)

```rust
#[derive(Debug, Clone, Copy)]
pub(crate) struct ResolvedLoggerConfig {
    pub enabled: bool,
    pub min_severity: u8,
    pub trace_based: bool,
}
```
- `EventCollector` caches `scope_config_cache: AHashMap<u32, ResolvedLoggerConfig>` (bounded to `<= 4096` entries).
- On `record_log_view` and each row of `record_logs_batch`:
  1. Look up `cfg = resolve_scope_config(scope_ref, dict)` (O(1) cache hit).
  2. If `!cfg.enabled` → return immediately (before decoding `body` or `attributes`!).
  3. If `cfg.min_severity > 0 && severity_number != 0 && severity_number < cfg.min_severity` → return immediately.
  4. If `cfg.trace_based` and `span_context` is `Some(ctx)` with `(ctx.flags & 0x01) == 0` → return immediately.
- Note: For Codec `0x02` (`LogsBatchView`), `severity_number(row)` and `scope_ref(row)` are plain `u8`/`u32` column arrays — rejected rows skip `body(row)` and CSR attribute decoding completely!

### 4.3 Linear-Time, Zero-ReDoS OTel Glob Matcher (`config/glob.rs`)
- OpenTelemetry Declarative Configuration glob patterns define only `*` (0+ arbitrary characters) and `?` (any single Unicode scalar value).
- Implementing an iterative two-pointer algorithm operating on `&[char]` (or UTF-8 byte-safe char cursors) guarantees:
  - **0 recursive calls** (no stack overflow).
  - **O(N × M) worst-case, O(N + M) typical** (zero exponential backtracking / ReDoS).
  - **Zero external crate dependency** (no `regex` / `globset` compile-time or binary-size bloat).
  - Cap pattern length (`<= 256` chars) and rule list count (`<= 256` views / `<= 256` logger rules / `<= 256` attribute patterns per view) during validation.

### 4.4 YAML Parsing & File-Read Hardening (`config/loader.rs`)

| Threat | Mitigation |
| :--- | :--- |
| Symlink / FIFO / device-node open (`R-03`) | Open via `O_NOFOLLOW \| O_NONBLOCK \| O_CLOEXEC`, `fstat` verify `S_ISREG`, read with `Take` bounded to `MAX_CONFIG_FILE_BYTES = 1 MiB` (reject if `len > 1 MiB`). |
| YAML alias bomb / billion laughs / stack overflow | Pure-Rust `serde_saphyr` (`#![deny(unsafe_code)]`, avoids `unsafe-libyaml` & CVE-2026-155448) with explicit `Budget { max_depth: 32, max_aliases: 64, .. }`. |
| YAML structural injection via `${ENV_VAR}` | Substitute `${...}` on parsed scalar nodes **after** YAML structure parsing (never raw string splicing prior to YAML parsing), single-pass non-recursive, output capped (`<= 64 KiB` / scalar, `<= 2 MiB` total). |
| Arbitrary file read / command exec | Reject all `${prefix:...}` except `${env:...}` (and bare `${VAR}`); disable custom YAML tags. |
| Secret leakage in logs (`headers: Authorization`) | `RedactedHeaders` newtype whose `Debug`/`Display` prints header keys with `[REDACTED]` values; never log raw substituted YAML. |
| Config-induced collector OOM (`R-06`, `R-07`, `R-11`) | Clamp all user limits (`cardinality_limits`, `attribute_count_limit`, `attribute_value_length_limit`, `event_count_limit`, `link_count_limit`, `max_queue_size`, `max_active_files`) against collector safety ceilings with explicit warnings. |

---

## 5. Rust Crate Selection & Workspace Impact

| Crate | Target Crate | Purpose | Justification |
| :--- | :--- | :--- | :--- |
| `serde = { version = "1", features = ["derive"] }` | `otlp-mmap-collector` only | Typed deserialization of OTel `1.0` config schema | Industry standard, zero `unsafe` in derive code, zero runtime overhead after startup. |
| `serde_saphyr` | `otlp-mmap-collector` only | YAML 1.2 parsing + `Budget` enforcement | Pure Rust, `#![deny(unsafe_code)]`, actively maintained, native `Budget` (`max_depth`, `max_aliases`), avoids archived `serde_yaml` and `unsafe-libyaml` (CVE-2026-155448). |
| *(None — in-crate)* | `otlp-mmap-collector` | OTel glob matcher (`*`, `?`) & `${ENV:-default}` engine | ~150 LOC total, zero ReDoS, zero extra supply-chain surface. |
| *(Phase 5 optional)* `tonic` `tls-ring` / `tls-webpki-roots` | `otlp-mmap-collector` only | `otlp_grpc.tls` (`ca_file`, `cert_file`, `key_file`) | Closes `THREAT_MODEL.md` `R-16` cleanly alongside declarative TLS fields. |

**Strict Isolation Check**: `otlp-mmap-core`, `otlp-mmap-sdk`, `otlp-mmap-pybindings`, and `otlp-mmap-csi-driver` gain **zero** new dependencies.

---

## 6. Module Layout (`rust/crates/otlp-mmap-collector/src/config/`)

```text
rust/crates/otlp-mmap-collector/src/
├── config/
│   ├── mod.rs          # Public load_config(), ConfigSource, CLI/YAML merge, --validate-config
│   ├── schema.rs       # Serde structs matching OpenTelemetry Declarative Configuration 1.0 + distribution.otlp_mmap
│   ├── loader.rs       # Hardened O_NOFOLLOW/S_ISREG reader, serde_saphyr Budget parser, scalar-level ${ENV:-default} substitution
│   ├── glob.rs         # Iterative linear-time OTel glob matcher (`*` and `?`)
│   ├── validate.rs     # file_format 1.x check, sampler/SDK boundary checks, security ceiling clamping, redacted summary
│   └── compiled.rs     # Runtime policies: CompiledViewSet, CompiledKeyFilter, CompiledLoggerConfigurator, SignalLimits, ResourceMergePolicy, SignalExporterSpec
```

---

## 7. Phased Implementation Roadmap

### Phase 1: Schema, Hardened Loader, Precedence & Basic Pipeline Wiring (~2–3 days)
- **Scope**:
  - Add `serde` and `serde_saphyr` to `rust/Cargo.toml` and `rust/crates/otlp-mmap-collector/Cargo.toml`.
  - Implement `config/{mod,schema,loader,glob,validate,compiled}.rs` covering `file_format: "1.0"`, scalar-level `${ENV:-default}` substitution, `serde_saphyr::Budget`, `O_NOFOLLOW`/`S_ISREG`/`1 MiB` file guard, and secret redaction.
  - Wire `--otel-config` (`OTEL_CONFIG_FILE`) and `--validate-config` in `main.rs`, with exact `clap::ValueSource::CommandLine` precedence and OTel-spec env isolation.
  - Wire per-signal exporter routing (`otlp_grpc`, `otap_grpc`, `console`) with per-signal `endpoint`, `timeout`, `compression`, and `headers` / `headers_list` (in `exporter.rs` and `otap.rs`), plus `distribution.otlp_mmap.{input,export}` fields.
  - Wire `tracer_provider.sampler` validation rules (`always_on`, `always_off`, reject head samplers by default unless `shared_sdk_config: true` or `allow_collector_post_sampling: true`).
- **Exit Gate**: `--validate-config` passes on reference Sidecar & DaemonSet YAML fixtures; legacy CLI/env unit tests 100% green; adversarial YAML tests (symlink, FIFO, >1 MiB, alias bomb, depth > 32, env YAML injection, recursive env, unknown prefix) all rejected cleanly without panic.

### Phase 2: Resource Merging, Attribute/Signal Limits & Logger Configurator (~2 days)
- **Scope**:
  - Implement `MergedResourceCache` per `FileProcessor` supporting `fill_missing` (default), `override`, and `sdk_only`, applied uniformly in `metrics.rs`, `traces.rs`, and `logs.rs` (both OTLP proto and direct Arrow `Compact*` paths).
  - Parameterize `ActiveSpans` (`traces.rs`) and `EventCollector` (`logs.rs`) with `SignalLimits` (replacing hard-coded `MAX_ATTRS_PER_SPAN` / `MAX_EVENTS_PER_SPAN` / `MAX_LINKS_PER_SPAN` constants while clamping to safety ceilings), including UTF-8-safe `attribute_value_length_limit` truncation in `compact.rs` and `convert.rs` and accurate `dropped_attributes_count` increments.
  - Implement `CompiledLoggerConfigurator` + per-`scope_ref` `ResolvedLoggerConfig` cache in `EventCollector` (`enabled`, `minimum_severity`, `trace_based`), short-circuiting before body/attr decoding on both Codec `0x01` and Codec `0x02`.
  - Wire separate trace vs. log `schedule_delay`, `max_export_batch_size`, and `simple` processor mode in `FileProcessor`.
- **Exit Gate**: Unit + integration tests verifying DaemonSet `fill_missing` resource preservation, UTF-8 multibyte truncation accuracy, `dropped_*_count` parity across OTLP and OTAP paths, and `logger_configurator` scope glob / severity / `trace_based` filtering.

### Phase 3: Zero-Alloc Metric Views, Temporality, Cardinality Limits & Exemplar Filter (~3 days)
- **Scope**:
  - Refactor `MetricStorage::tables` to hold `MetricDispatchPlan` (`Drop | Single(MetricTable) | Multi(Vec<MetricTable>)`) compiled once per `metric_ref` against `CompiledViewSet` + reader defaults (`temporality_preference`, `default_histogram_aggregation`, `cardinality_limits`).
  - Implement `CompiledKeyFilter` (`included`/`excluded`) with bounded `u32 -> bool` `key_decision_cache` per `MetricTable`.
  - **Fix `MetricTable::record_by_attr_set_ref` cold-miss deduplication** to probe `self.buckets` after attribute filtering before allocating a new `SeriesEntry`, ensuring distinct `attr_set_ref`s that collapse to identical filtered attributes merge into the same series while preserving O(1) warm lookup.
  - Support stream `name` / `description` overrides and aggregation overrides (`drop`, `sum`, `last_value`, `explicit_bucket_histogram`, `base2_exponential_bucket_histogram`) on export (`export_otlp` and OTAP `ProtoMetricsView`).
  - Implement `exemplar_filter` (`trace_based`, `always_on`, `always_off`) in `MetricStorage::record_raw`.
- **Exit Gate**:
  - `zero_alloc_audit` benchmark updated with active Views (`drop`, rename, `base2_exponential_bucket_histogram`, `attribute_keys` include/exclude, `exemplar_filter: trace_based`) proves **`0.00` steady-state heap allocations/op**!
  - Full OTel Metrics View conformance tests (multi-view fan-out, `attr_set_ref` collapse merging, `delta`/`cumulative`/`low_memory` temporality, per-instrument cardinality overflow).

### Phase 4: DaemonSet Scoped Overrides, Multi-Reader Metrics & Helm/Kustomize Packaging (~2–3 days)
- **Scope**:
  - Implement `distribution.otlp_mmap.overrides` matching by `subdir`, `file_glob`, and discovered `service_name` (from Dictionary v2 `Resource` on first resource resolution).
  - Support multiple `meter_provider.readers` (`SmallVec<[MetricReaderState; 1]>`) with independent export intervals, temporalities, and exporters (e.g., OTLP/OTAP primary + `console` tap, or dual backends).
  - Add Helm `values.yaml` support (`otelConfig: | ...` mounting a read-only `ConfigMap` + `--otel-config /etc/otel/otel-config.yaml`) and Kustomize example in `deploy/helm/otlp-mmap-collector/` and `deploy/k8s/`.
  - Add Docker & Kind E2E test validating a live `otel-config.yaml` with Views + `logger_configurator` + `otap_grpc`.
- **Exit Gate**: `helm lint`, `kubectl kustomize`, and E2E integration tests pass cleanly with zero warnings.

### Phase 5 (Stage 2 / ADR-012): Shared ConfigMap SDK Bridging & TLS / `otlp_http` Follow-ups (~3–5 days, Separate PRs)
- **Scope**:
  - Implement `shared_sdk_config: true` mode in `otlp-mmap-collector` (acknowledging SDK-owned `sampler`, `propagator`, `instrumentation/development`, `distribution.otlp_mmap.sdk`).
  - Wire thin SDK declarative config adapters across the 5 languages (leveraging upstream OTel SDK `OTEL_CONFIG_FILE` loaders in Java/Go/Python/Node.js/Rust where available, plus `distribution.otlp_mmap.sdk` reader for ring presets & ADR-010 overflow policies).
  - Enable `tonic` Rustls TLS features (`R-16`) to wire `otlp_grpc.tls` (`ca_file`, `cert_file`, `key_file`, `insecure`), and evaluate optional `otlp_http` exporter support.

---

## 8. Comprehensive Test & Verification Plan

| Test Layer | Target Suite | Concrete Verification Cases |
| :--- | :--- | :--- |
| **1. Schema & Substitution Unit Tests** | `config/loader.rs`, `config/validate.rs` | `file_format: "1.0"` / `"1.2"` / reject `"2.0"`; `${VAR}`, `${env:VAR}`, `${VAR:-def}` for unset/empty/set; scalar type coercion (int/bool/float vs quoted string); CLI override precedence (`ValueSource::CommandLine`); OTel-spec env var ignore & warning; `--validate-config` exit codes. |
| **2. Security & Adversarial YAML Suite** | `tests/declarative_config_security.rs` | Symlink target rejected (`O_NOFOLLOW`); FIFO rejected (`S_ISREG`); `> 1 MiB` file rejected; YAML alias bomb (`&a [*a, *a, ...]`) rejected by `Budget.max_aliases`; depth > 32 rejected by `Budget.max_depth`; env var containing `\n  endpoint: http://evil` cannot inject YAML keys; recursive `${A}` → `${B}` does not loop; `${file:/etc/passwd}` rejected; `Authorization` header redacted in logs; over-ceiling `cardinality_limits: 99999999` clamped safely. |
| **3. Functional Signal Pipeline Tests** | `metrics.rs`, `traces.rs`, `logs.rs` | Metric Views: `drop`, rename, description override, `explicit_bucket_histogram` custom bounds, `base2_exponential_bucket_histogram`, `sum`, `last_value`, multi-view fan-out, `attribute_keys` include/exclude + `attr_set_ref` series collapse; `temporality_preference` (`cumulative`/`delta`/`low_memory`); `exemplar_filter` (`trace_based`/`always_on`/`always_off`); `ActiveSpans` & `EventCollector` limits + UTF-8 multibyte truncation + `dropped_*_count` parity on OTLP & OTAP; `logger_configurator` glob, `minimum_severity`, `trace_based`, `enabled: false`; `resource_merge_mode` (`fill_missing`/`override`/`sdk_only`). |
| **4. Zero-Alloc & Perf Regression Gate** | `benches/collector_bench.rs` + `zero_alloc_audit` | Prove `0.00` steady-state heap allocs/op on warm Codec `0x01` & `0x02` metric measurements with Views (`attribute_keys` filter + `attr_set_ref` + `base2_exponential_bucket_histogram` + `exemplar_filter: trace_based`), and verify `< 2%` throughput delta vs. no-view baseline. |
| **5. End-to-End & Packaging** | `deploy/e2e/` | Multi-language Docker E2E with mounted `otel-config.yaml` verifying dropped metrics absent, renamed/exponential histograms exported, `DEBUG` logs filtered per scope, cluster resource attributes merged without clobbering `service.name`, and `helm lint` / `kubectl kustomize` clean. |

---

## 9. Open Decisions for Review

Before starting Phase 1 implementation, please confirm these four architectural choices:

1. **Default `meter_provider` Interval in Declarative Mode**: OTel `1.0` specifies `60000 ms` (60 s) as the default for `periodic.interval` when omitted, whereas `otlp-mmap-collector`'s legacy CLI default is `1000 ms`. **Proposed**: follow OTel `1.0` (`60000 ms`) when `--otel-config` is used (and document explicitly), while keeping `1000 ms` in legacy CLI mode.
2. **Exporter Protocol Default (`otlp_grpc` vs. `otap_grpc`)**: Supporting `otap_grpc:` as an OTel custom exporter key alongside standard `otlp_grpc:` lets each signal pick its wire protocol natively inside `processors`/`readers`. Confirm naming (`otap_grpc` vs. `otlp_mmap/otap`).
3. **`otlp_http` Scope**: Deferring `otlp_http` to Phase 5 keeps Phase 1 free of extra HTTP client crates (`reqwest`/`hyper` client stack) and focused on our zero-copy gRPC/OTAP stack. Confirm if `otlp_http` is needed earlier.
4. **Sync vs. Async Instrument Discrimination (`MetricRef.agg_flags` Bit `2`)**: Confirm whether Phase 1's family-level mapping (`Sum + monotonic` → counter family) is sufficient initially, reserving `agg_flags::IS_ASYNCHRONOUS = 0x04` for a minor spec bump only if users need separate Views for `counter` vs. `observable_counter`.
