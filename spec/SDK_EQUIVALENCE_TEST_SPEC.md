# OpenTelemetry SDK vs. OTLP-MMAP Differential Equivalence Test Specification

- **Status**: Active Specification
- **Scope**: End-to-end semantic equivalence testing of all 5 `otlp-mmap` SDKs (**Go, Java, Python, Node.js, Rust**) + `otlp-mmap-collector` (with OpenTelemetry Declarative Configuration `file_format: "1.0"`) against each language's official **Reference OpenTelemetry SDK**
- **Shared Harness & Comparator**: Rust crate [`rust/crates/otlp-mmap-equivalence`](../rust/crates/otlp-mmap-equivalence/)
- **Shared Declarative Configs**: [`tests/equivalence/configs/`](../tests/equivalence/configs/)
- **Reference Language in This Spec**: **Go** (`go.opentelemetry.io/otel` + `go.opentelemetry.io/otel/sdk` + `sdk/go/otel`)
- **Related Design Docs**: [`ADR-011`](../design/decisions/ADR-011-otel-declarative-configuration.md) (Declarative Configuration), [`ADR-012`](../design/decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md) (SDK–Collector Config Boundary)

---

## 1. Motivation & Testing Architecture

Unit tests verify isolated collector or SDK functions, and deployment smoke tests check only a minimal telemetry payload (one counter, one histogram, one span, one log). Neither proves that an application programmed strictly against the standard OpenTelemetry API produces **equivalent OTLP** when switching from an upstream OpenTelemetry SDK to `otlp-mmap` + `otlp-mmap-collector` — especially under Declarative Configuration (`views`, `limits`, `temporality_preference`, `exemplar_filter`, `logger_configurator`, `resource` merge, and `otap_grpc` transport).

### Differential Oracle Architecture

Every language implements **one** scenario workload runner programmed **strictly against the OpenTelemetry API** (`TracerProvider`, `MeterProvider`, `LoggerProvider`) — with **zero `otlp-mmap` imports** inside the scenario functions themselves (outside dedicated collector-extension scenarios).

```mermaid
flowchart LR
    Config["Scenario OTel 1.0 YAML\n+ Env Vars"]

    subgraph ModeA ["Baseline A: Reference OTel SDK"]
        RefSDK["Official Language OTel SDK\n(otel/sdk + otelconf / builders)"]
        RefApp["Scenario Runner\n(OTel API only)"]
        RefApp --> RefSDK
    end

    subgraph ModeB ["Candidate B: OTLP-MMAP Stack"]
        MmapApp["Same Scenario Runner\n(OTel API only)"]
        MmapSDK["otlp-mmap Language SDK"]
        File[(".otlp shared memory")]
        Coll["otlp-mmap-collector\n--config scenario.yaml"]
        MmapApp --> MmapSDK --> File --> Coll
    end

    Config --> RefSDK
    Config --> Coll

    Sink["Local OTLP/gRPC & OTAP/gRPC\nCapture Server (Rust)"]
    RefSDK -->|"OTLP/gRPC"| Sink
    Coll -->|"OTLP/gRPC\n(+ OTAP/gRPC)"| Sink

    Diff["otlp-mmap-equivalence\n(Normalize + Diff + Normative Assertions)"]
    Sink --> Diff
    Diff --> Report["Equivalence Reports\n(Markdown + Self-Contained HTML)"]
```

### Dual Verification Strategy (Oracle + Normative Spec Assertions)

Comparing Baseline A against Candidate B alone could mask a bug if an upstream language SDK itself deviates from the OpenTelemetry specification (for example, an experimental declarative-config feature or an unimplemented limit). Therefore, each scenario asserts **both**:

1. **Differential Equivalence**: `normalize(Candidate B) == normalize(Baseline A)` (modulo the explicit normalization allowlist in §2).
2. **Normative Spec Assertions**: Explicit OpenTelemetry specification invariants checked directly against `Candidate B` (and annotated when `Baseline A` diverges due to upstream SDK limitations).

For collector-extension scenarios that have no Reference SDK counterpart (`A3_*`, `A4`, `B6_*`, `H1_disabled`, `H1_otap`, `H2`), Candidate B is verified directly against normative assertions (or OTLP vs. OTAP parity for `H1_otap`).

---

## 2. Language-Agnostic Runner CLI Contract

The Rust harness (`otlp-mmap-equivalence`) orchestrates any language runner through a single standard CLI contract so all 5 SDKs share the exact same capture server, normalizer, comparator, declarative configs, and report generators:

```text
<runner-binary> \
  --mode <reference|mmap> \
  --scenario <SCENARIO_ID> \
  --endpoint <OTLP_GRPC_URL> \
  --mmap-file <PATH_TO_OTLP_FILE> \
  --mmap-dir <PATH_TO_OTLP_DIR> \
  --config <PATH_TO_SCENARIO_YAML>
```

| Flag | Required When | Description |
| :--- | :--- | :--- |
| `--mode` | Always | `reference` (Baseline A: official language OpenTelemetry SDK) or `mmap` (Candidate B: `otlp-mmap` language SDK). |
| `--scenario` | Always | Canonical scenario ID (e.g., `A1`, `A3_fill_missing`, `B5`, `F1_trace_based`, `H1_otap`, `H2`). |
| `--endpoint` | `--mode reference` | Local OTLP/gRPC capture endpoint URL (e.g., `http://127.0.0.1:43171`). |
| `--mmap-file` | `--mode mmap` (single-file) | Path to the `.otlp` shared-memory file monitored by `otlp-mmap-collector`. |
| `--mmap-dir` | `--mode mmap` (multi-file `H2`) | Directory monitored by `otlp-mmap-collector` where the runner writes policy-matched `.otlp` files (e.g., `audit-app.otlp` and `app.otlp`). |
| `--config` | Always | Path to the shared OTel `1.0` Declarative Configuration YAML file in `tests/equivalence/configs/`. |

### Execution Lifecycle per Scenario

1. **Baseline A (`--mode reference`)** (skipped for collector-extension scenarios):
   - Harness binds a local OTLP/gRPC capture server on `127.0.0.1:0`.
   - Harness spawns `<runner-binary> --mode reference --scenario <ID> --endpoint http://127.0.0.1:<portA> --config <yaml>` with any scenario `extra_env`.
   - Runner executes the scenario workload, flushes/shuts down the Reference SDK cleanly, and exits `0`.
   - Harness drains all captured `Export{Trace,Metrics,Logs}ServiceRequest` batches as `Capture A`.
2. **Candidate B (`--mode mmap`)**:
   - Harness binds a local OTLP/gRPC capture server (or OTAP/gRPC capture server decoding Arrow batches back to OTLP via `OtapDecoder` for `H1_otap`) on `127.0.0.1:0`.
   - Harness creates an isolated temporary directory/file and spawns `otlp-mmap-collector --config <yaml>` with `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:<portB>`, `OTLP_MMAP_FILE=<file>` (or `OTLP_MMAP_DIR=<dir>` for `H2`), and scenario `extra_env`.
   - Harness spawns `<runner-binary> --mode mmap --scenario <ID> --mmap-file <file> --mmap-dir <dir> --config <yaml>` with scenario `extra_env`.
   - After the runner exits cleanly, the harness allows one short periodic flush window, sends `SIGTERM` to `otlp-mmap-collector`, waits for graceful drain exit, and drains `Capture B`.
3. **Comparison & Reporting**:
   - Harness normalizes `Capture A` and `Capture B`, runs structural diffing + normative assertions + per-SDK baseline quirk classification, classifies status (`PASS`, `PASS_WITH_BASELINE_QUIRK`, `FAIL`, `PENDING_FAIL`, `PENDING_PASS`, `SKIPPED`), and writes Markdown + HTML reports.

### Deterministic Multi-Cycle Flushing

For multi-cycle metric scenarios (`C6`, `C7`, `D1`, `D2`, `D3`, `F4`), runners accept a `flush(ctx)` callback:
- In `--mode reference`, `flush` triggers `MeterProvider.ForceFlush(ctx)` (with brief spacing so timestamps remain monotonic).
- In `--mode mmap`, runners disable background async collection timers (e.g., `WithObservableInterval(0)`), and `flush` invokes SDK `Flush(ctx)` followed by a short pause (`~350ms`) so the collector's `150ms` periodic metric reader harvests each cycle into a distinct export batch.

---

## 3. OTLP Semantic Equivalence & Normalization Rules

Before diffing `ExportTraceServiceRequest`, `ExportMetricsServiceRequest`, and `ExportLogsServiceRequest`, the comparator canonicalizes both captures:

| Field / Dimension | Comparison Mode | Exact Rule |
| :--- | :--- | :--- |
| **Envelope batching** | Merge by `(Resource, Scope)` | Except in explicit multi-cycle temporality/reset scenarios (`C6`, `C7`, `D1`–`D3`, `F4`), merge all export batches received before shutdown by `(Resource, Scope)`. Multi-cycle scenarios preserve ordered per-cycle snapshots. |
| **Repeated element order** | Canonical sort | Sort attributes by `key`; sort `Resource*`/`Scope*` by canonical identity; sort `Span`s by `(name, kind, canonical_parent_span_id)`; sort `Metric`s by `name`; sort metric `DataPoint`s by canonical attribute set; sort `LogRecord`s by `(event_name, severity_number, body)`. |
| **`telemetry.sdk.*` resource attrs** | Allowlisted difference | `telemetry.sdk.name`, `telemetry.sdk.version`, and `telemetry.sdk.language` differ legitimately between upstream OTel SDKs and `otlp-mmap`; strip before diffing while asserting non-empty resource identity when expected. |
| **Upstream SDK self-telemetry scopes** | Strip internal scopes | Scopes whose `name` starts with `io.opentelemetry.sdk` (for example, Java OTel SDK internal metric reader telemetry under `io.opentelemetry.sdk.metrics`) are stripped across traces, metrics, and logs, and now-empty resource envelopes are dropped for apples-to-apples comparison. |
| **Span event `exception.stacktrace`** | Header normalization | Non-empty `exception.stacktrace` attributes on span events normalize to `<non-empty stacktrace: first_line>` so runner harness frames (`runReference` vs. `runMmap`) do not cause false diffs while still asserting non-empty stacktrace and matching exception headers. |
| **Random `trace_id` / `span_id`** | Isomorphic relabeling | Preserve explicitly injected deterministic IDs (e.g., `0102030405060708090a0b0c0d0e0f10`, `0102030405060708`, `0909...`, `0808...`) verbatim. Replace randomly generated IDs with deterministic aliases (`T1`, `S1`, `S2`, ...) derived from span topology/names, preserving exact parent–child, link, log-correlation, and exemplar-correlation equality. |
| **Timestamps** | Structural + explicit | When a scenario injects explicit timestamps (e.g., `1_700_000_000_000_000_000`), assert **exact nanosecond equality**. For dynamic wall-clock timestamps, replace raw values with structural tokens while verifying `0 < start_time <= time/end_time`, sticky `start_time` for Cumulative, and advancing `start_time` for Delta. |
| **Floating-point values** | Exact or `1e-9` rel-tol | Exact equality for integer sums/counts/bucket counts; relative/absolute tolerance `1e-9` for floating-point sums/min/max/quantiles. |
| **Exponential histograms** | Semantic bucket match | Verify `count`, `zero_count`, `sum` (omitted when negative values recorded), `min`/`max`, `positive`/`negative` bucket counts, and `bucket_counts.len() <= max_size`. |
| **Exemplar reservoirs (`SimpleFixedSize`)** | Set-membership + cardinality | Because Algorithm R sampling is randomized, assert exact cardinality (`<= N`, and `== N` when offered `>= N`: **`2`** for Sum/Gauge, **`8`** for ExpHistogram, 1 per hit bucket for ExplicitHistogram), verify every exported exemplar's `(value, canonical_trace_id, canonical_span_id, filtered_attributes)` belongs to the offered set, and assert post-collect reset yields `0` exemplars. |
| **Architectural boundaries (`ADR-012`)** | Scoped per scenario | Category II in-process SDK features (`propagator`, head `sampler`, process `resource.detection`, in-process `disabled: true`) are tested in dedicated boundary scenarios (`B6_*`, `H1_disabled`) with explicit expectations. |

---

## 4. Pending Gaps & Per-SDK Baseline Quirks Policy

### 4.1 Per-SDK Baseline Quirks (`PASS_WITH_BASELINE_QUIRK`)

Because each language's official Reference OpenTelemetry SDK may violate a normative OTel `MUST` requirement or choose a different implementation-defined / `SHOULD` behavior than `otlp-mmap`, the comparator maintains a strict, versioned per-language quirk registry (`rust/crates/otlp-mmap-equivalence/src/quirks.rs`) with two classifications:

| `QuirkKind` | Meaning |
| :--- | :--- |
| **`UpstreamSdkSpecViolation`** | The upstream reference SDK violates a normative OTel `MUST` requirement (for example, allowing `NaN` to poison `Sum` values or emitting `Histogram.sum` when negative values are recorded) while `otlp-mmap` satisfies the specification. |
| **`SpecOptionalOrShould`** | The OTel specification leaves a choice implementation-defined (such as event/link limit eviction order) or specifies a `SHOULD` behavior that `otlp-mmap` enforces and the reference SDK does not. |

**Safety Invariant**:
- A registered `BaselineQuirk` may **ONLY** reclassify a baseline-vs-candidate differential `DiffItem`. It **NEVER** masks a `NormativeViolation`, `RuntimeError`, or any unmatched differential discrepancy.
- A scenario is classified as `PASS_WITH_BASELINE_QUIRK` (rendered as `PASS (SDK Quirk)` and counted as passing in CI) **if and only if** Candidate B passes 100% of normative specification assertions AND every baseline-vs-candidate discrepancy matches a registered quirk for that `(language, scenario_id)`.
- Every matched quirk stays prominently visible in both Markdown and HTML reports with exact `Baseline A` vs. `Candidate B` values, `QuirkKind`, `spec_ref`, and explanation.

### 4.2 Pending / Known-Gap Tracking Policy

Remaining P1 specification nuances are tracked explicitly as **pending** scenarios rather than silently ignored:

- **Native language tests**: Runners mark unfixed P1 scenarios with `t.Skip("PENDING(...)")` (Go) or `#[ignore = "PENDING(...)"]` (Rust) during standard CI runs unless `OTLP_MMAP_RUN_PENDING=1` is set.
- **Harness report mode** (default): `otlp-mmap-equivalence run` executes pending scenarios and records them distinctly in reports:
  - `PENDING_FAIL`: Expected known discrepancy still reproduces (does not fail default exit code unless `--fail-on-pending` is set).
  - `PENDING_PASS`: Known discrepancy now passes — signals that the `pending_reason` annotation can be removed to promote the scenario to a hard CI gate.
- **Strict CI mode**: Passing `--exclude-pending` skips pending scenarios cleanly (`SKIPPED`); passing `--fail-on-pending` exits non-zero if any pending scenario fails.

Current tracked P1 pending items (kept strictly minimal as fixes land):
- `P1-utf8-codepoint-truncation`: Collector `attribute_value_length_limit` truncates on UTF-8 byte boundaries rather than Unicode codepoints (`B5`/`G4` when testing multi-byte truncation).
- `P1-otap-entity-refs`: OTAP Arrow encoder does not yet serialize `Resource.entity_refs` (tracked on OTAP entity parity; core `H1_otap` traces/metrics/logs parity runs as an active gate).
- `P1-exp-hist-zero-threshold`: Declarative Config `base2_exponential_bucket_histogram` schema does not yet expose `zero_threshold` (`C5` uses `zero_threshold: 0.0` default in shared YAML until added).

---

## 5. Complete Test Scenario Specification (8 Suites, 38 Cases, 45 Runnable IDs)

### Suite A: Resource, Entities & Instrumentation Scope (5 Cases / 7 Runnable IDs)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **A1** | `default_otlp.yaml` | **All Attribute Value Types** | Resource, Scope, Span, Metric, and Log attributes using `string`, `bool`, `int64`, `float64`, `string[]`, `bool[]`, `int64[]`, `float64[]`, empty string `""`, and multi-byte UTF-8 (`"日本語🚀"`). | Exact typed `AnyValue` round-trip match across all signals. |
| **A2** | `default_otlp.yaml` | **Multi-Scope Identity** | Multiple `Tracer`/`Meter`/`Logger` scopes on one provider: same name with different `version`, same name+version with different `schema_url`, plus scope `attributes`. | Separate `ScopeSpans`/`ScopeMetrics`/`ScopeLogs` with exact `name`, `version`, `schema_url`, `attributes`. |
| **A3_fill_missing** | `A3_fill_missing.yaml` | **Resource Enrichment (`fill_missing`)** | YAML `resource.attributes` + `resource.attributes_list` (with percent-encoding `%20`, `%2C`), `attributes` > `attributes_list` precedence, `resource_merge_mode: fill_missing`. | SDK resource wins on collision; missing YAML attrs added; `attributes` wins over `attributes_list`. |
| **A3_override** | `A3_override.yaml` | **Resource Enrichment (`override`)** | Same YAML resource enrichment with `resource_merge_mode: override`. | Collector YAML resource values win on collision while preserving non-colliding SDK attrs. |
| **A3_sdk_only** | `A3_sdk_only.yaml` | **Resource Enrichment (`sdk_only`)** | Same YAML resource enrichment with `resource_merge_mode: sdk_only`. | Collector YAML resource attributes are ignored; SDK resource passes through unchanged. |
| **A4** | `A4_entities.yaml` | **Resource Entities (`entity_refs`)** | Dictionary v2 / SDK `EntityRef` (`type`, `schema_url`, `id_keys`, `description_keys`) combined with collector YAML resource & entity enrichment (`k8s.cluster`). | Both SDK and collector `entity_refs` preserved on OTLP; identifying attributes are never mutated. |
| **A5** | `A5_env_sub.yaml` | **Config `${ENV:-default}` & Type Coercion** | `${OTLP_EQ_ENV_SVC}`, `${OTLP_EQ_UNSET:-fallback-env}`, `${_OTLP_EQ_LEADING_UNDERSCORE}`, `$$` literal escape, typed vs. untyped scalar coercion (`int`, `bool`, `double`, `string`). | Substituted values match expected typed attributes with no double-substitution on env values containing `${...}`. |

### Suite B: Traces API & SDK Semantics (7 Cases / 9 Runnable IDs)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **B1** | `default_otlp.yaml` | **Hierarchy, Kinds, TraceState & Remote Parent** | Root + nested child spans across all 5 `SpanKind`s (`Internal`, `Server`, `Client`, `Producer`, `Consumer`); inbound remote `SpanContext` with `TraceState` (`vendor1=a,vendor2=b`) and `IsRemote=true`. | Identical parent–child tree, exact `kind`, `trace_state`, and 32-bit `flags` (`HAS_IS_REMOTE \| IS_REMOTE`). |
| **B2** | `default_otlp.yaml` | **Span Lifecycle Mutations** | `SetName`/`UpdateName`, `SetAttributes` key overwrite (last-write-wins), `AddEvent` (explicit timestamp + attributes), `RecordError` (`exception` event with `exception.type`/`exception.message`), `AddLink` (with `TraceState`, flags, attributes). | Final mutated name, overwritten attr value, ordered events & links match Reference SDK. |
| **B3** | `default_otlp.yaml` | **`SetStatus` Precedence & Description Rules** | Sequence: `Unset("ignored")` → `Error("db timeout")` → `Error("retry failed")` → `Unset("nope")` → `Ok("ignored msg")` → `Error("too late")`. | Strict `Ok > Error > Unset` order; `status.message` empty for `Ok` and `Unset`. |
| **B4** | `default_otlp.yaml` | **Post-`End()` Immutability** | Call `End()`, then invoke `SetName`, `SetAttributes`, `AddEvent`, `AddLink`, `SetStatus(Error)`, and a second `End()`. | Exactly 1 span exported with pre-`End()` state; zero mutations, zero phantom resurrected spans. |
| **B5** | `B5_span_limits.yaml` | **Span Limits & `dropped_*_count`** | `attribute_limits.attribute_value_length_limit: 8` + `tracer_provider.limits` (`attribute_count_limit: 3`, `event_count_limit: 2`, `link_count_limit: 2`, `event_attribute_count_limit: 2`, `link_attribute_count_limit: 2`); emit 6 span attrs, 4 events (4 attrs each), 4 links (4 attrs each). | Truncated string values (incl. array elements), capped counts, and exact `dropped_attributes_count`, `dropped_events_count`, `dropped_links_count`, `event.dropped_attributes_count`, `link.dropped_attributes_count`. |
| **B6_shared_sdk** | `B6_shared_sdk.yaml` | **Sampling Boundary (`shared_sdk_config`)** | `shared_sdk_config: true` with `tracer_provider.sampler` accepted cleanly without post-sampling. | Collector starts cleanly and exports all `N` spans unmodified. |
| **B6_post_sample_off** | `B6_post_sample_off.yaml` | **Sampling Boundary (`post_sampling: always_off`)** | `allow_collector_post_sampling: true` with `sampler: { always_off: {} }`. | Collector drops all spans (`0` exported). |
| **B6_post_sample_on** | `B6_post_sample_on.yaml` | **Sampling Boundary (`post_sampling: always_on`)** | `allow_collector_post_sampling: true` with `sampler: { always_on: {} }`. | Collector exports all `N` spans. |
| **B7** | `B7_batch_drain.yaml` | **Batch Processor & Shutdown Drain** | Emit 50 spans with `batch.max_export_batch_size: 16`, `schedule_delay: 5000`, then immediately trigger clean SDK + collector shutdown. | All 50 spans delivered with zero loss upon shutdown drain. |

### Suite C: Metrics Instruments & Aggregations (8 Cases)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **C1** | `default_otlp.yaml` | **Sync `Counter` (Int64 & Float64)** | `Int64Counter`, `Float64Counter` across multiple attribute sets + `NaN` observation. | Monotonic `Sum` (`is_monotonic: true`), exact sums per series, `NaN` ignored. |
| **C2** | `default_otlp.yaml` | **Sync `UpDownCounter` (Int64 & Float64)** | `Int64UpDownCounter`, `Float64UpDownCounter` with positive & negative deltas (`+10, -4, -9` → `-3`) + `NaN`. | Non-monotonic `Sum` (`is_monotonic: false`), exact signed totals, `NaN` ignored. |
| **C3** | `default_otlp.yaml` | **Sync `Gauge` (Int64 & Float64)** | `Int64Gauge`, `Float64Gauge` updated repeatedly (`42`, `99`, `NaN`, `17`) within one collection window. | `Gauge` data point holds last valid value (`17`), `NaN` ignored. |
| **C4** | `default_otlp.yaml` | **Sync `Histogram` (`ExplicitBucketHistogram`)** | `Int64Histogram` & `Float64Histogram` with default boundaries AND instrument advisory `[10, 50, 100]`; boundary values (`0, 5, 10, 50, 100, 10000, 10001`), `NaN`, `+Inf`, `-Inf`; separate negative-value series (`-5.0, 10.0`). | Exact `bucket_counts` proving `(b_{i-1}, b_i]` upper-inclusivity, `count`, `min`, `max`, `NaN`/`±Inf` dropped, `sum` omitted when negative value recorded. |
| **C5** | `C5_exp_histogram.yaml` | **`Base2ExponentialBucketHistogram`** | Histogram configured via View with `base2_exponential_bucket_histogram` (`max_size: 20`, `max_scale: 20`, `record_min_max: true`): wide-range values (`0.0`, `1.0`, `2.0`, `4.0`, `100.0`, `100000.0`) + separate negative-value series (`-2.0`, `-8.0`, `4.0`). | Dynamic scale downscaling fits `<= max_size` buckets; exact powers of 2 placed in `(base^i, base^(i+1)]`; negative series populates `negative` buckets and omits `sum`. |
| **C6** | `default_otlp.yaml` | **Async `ObservableCounter` & `ObservableUpDownCounter`** | Callback returning `{src="proc"}` cumulative totals (`100` → `130` → `130`, `50` → `35` → `45`) alongside a disappearing/reappearing `{src="ephemeral"}` series: Cycle 1 `(10, 5)`, Cycle 2 omitted, Cycle 3 `(25, 2)`. | Exported cumulative values equal `100, 130, 130` and `50, 35, 45` for `proc`; `ephemeral` is emitted in Cycle 1 (`10, 5`), omitted in Cycle 2, and reappears in Cycle 3 with exact `(25, 2)` (zero stale re-emission or double-counting). |
| **C7** | `default_otlp.yaml` | **Async `ObservableGauge`** | Callback emitting dynamic series: Cycle 1 (`{host=a}: 10, {host=b}: 20`), Cycle 2 (`{host=a}: 15`, `host=b` absent, `{host=c}: 30`). | Exact latest values per cycle; series set matches Reference SDK. |
| **C8** | `default_otlp.yaml` | **Metric Attributes Edge Cases** | Empty attribute set `{}` alongside non-empty sets; duplicate keys passed in one recording (`k=1, k=2` → `k=2`); slice attributes (`[]string`, `[]int64`). | Exact attribute-set deduplication and typed equality. |

### Suite D: Metric Temporalities & Multi-Cycle Lifecycle (3 Cases)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **D1** | `D1_cumulative.yaml` | **`Cumulative` Multi-Cycle** | 3 export cycles: Cycle 1 adds `+5`, Cycle 2 adds `0` (idle), Cycle 3 adds `+7`. | `aggregation_temporality == CUMULATIVE`; `start_time_unix_nano` identical across all 3 cycles; values `5 → 5 → 12`. |
| **D2** | `D2_delta.yaml` | **`Delta` Multi-Cycle + Idle Gap + `UpDownCounter`** | `temporality_preference: delta`. Cycle 1: Counter `+5`, UpDownCounter `+10`, ExpHistogram `[1.0, 1000.0]`; Cycle 2: idle; Cycle 3: Counter `+3`, UpDownCounter `-4`, ExpHistogram `[2.0]`. | Counter exports `5` (Cycle 1), absent (Cycle 2), `3` (Cycle 3) with advancing `start_time`; ExpHistogram restores `max_scale` on Cycle 3; `UpDownCounter` remains `CUMULATIVE` (`10 → 10 → 6`). |
| **D3** | `D3_low_memory.yaml` | **`LowMemory` Temporality** | `temporality_preference: low_memory` across all 6 instruments: sync `Counter`, sync `Histogram`, sync `UpDownCounter`, async `ObservableCounter`, async `ObservableUpDownCounter`, and async `ObservableGauge` across 2 cycles. | Sync `Counter` (`4 → 6`) & `Histogram` (`25.0 → 75.0`) export `DELTA` with advancing `start_time`; sync `UpDownCounter` (`10 → 7`) and async `ObservableCounter` (`100 → 130`) / `ObservableUpDownCounter` (`50 → 35`) export `CUMULATIVE` with sticky `start_time`; async `ObservableGauge` exports `10 → 20`. |

### Suite E: Metric Views & Cardinality Protection (5 Cases)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **E1** | `E1_views_selectors.yaml` | **Selectors, Globs, Rename & Description** | Views matching by case-insensitive `instrument_name` (`http.server.*`, `db.?.time`), `instrument_type`, `unit`, `meter_name`, `meter_version`, `meter_schema_url`; rename stream and override description. | Exact renamed metric names & descriptions; non-matching instruments keep originals. |
| **E2** | `E2_views_drop_fanout.yaml` | **`drop` View & Multi-View Fan-Out** | View 1 sets `aggregation: drop` for `internal.debug.*`; Views 2 & 3 both match `rpc.duration` producing `rpc.duration.explicit` (`explicit_bucket_histogram`) and `rpc.duration.exp` (`base2_exponential_bucket_histogram`). | Zero `internal.debug.*` metrics exported; single `rpc.duration` recording fans out into both streams with identical counts/sums. |
| **E3** | `E3_views_attr_keys.yaml` | **`attribute_keys` Filtering & Series Merging** | View with `included: [http.method, http.status_code, tenant]` and `excluded: [tenant]` (`excluded` wins). Emit 3 recordings differing only in `tenant` and `request.id`. | Exported data point has ONLY `{http.method, http.status_code}` and its sum/count is the merged total of all 3 recordings (1 series). |
| **E4** | `E4_views_agg_override.yaml` | **View Aggregation Overrides** | Override Histogram with custom `boundaries: [1.0, 10.0, 100.0]` and `record_min_max: false`; override Counter to `last_value`; override Histogram with `boundaries: []`. | Exact custom boundaries, `min`/`max` unset when `record_min_max: false`, empty bounds when `[]`. |
| **E5** | `E5_cardinality_limits.yaml` | **Cardinality Limits & Overflow Bucket** | Reader `cardinality_limits.default: 5` and per-view `aggregation_cardinality_limit: 3`. Emit 8 distinct `{user_id=0..7}` series (`+1` each). | Retains `limit` regular series (`<= limit` with no overflow if `distinct <= limit`) + 1 overflow series tagged `{otel.metric.overflow: true}`, total sum across all points equals `8` (`metrics/sdk.md:904-928`). |

### Suite F: Exemplars (4 Cases / 6 Runnable IDs)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **F1_trace_based** | `F1_exemplar_trace_based.yaml` | **`ExemplarFilter`: `trace_based`** | Sampled span, unsampled span, and no span context. | Keeps only sampled-span exemplars. |
| **F1_always_off** | `F1_exemplar_always_off.yaml` | **`ExemplarFilter`: `always_off`** | Sampled span, unsampled span, and no span context. | Emits `0` exemplars. |
| **F1_always_on** | `F1_exemplar_always_on.yaml` | **`ExemplarFilter`: `always_on`** | Sampled span, unsampled span, and no span context. | Keeps offered exemplars regardless of sampling bit. |
| **F2** | `F2_exemplar_filtered_attrs.yaml` | **`filtered_attributes` Population** | View retains `http.method` and drops `request.id`, `user.tier`. Record inside sampled span with all 3 attributes. | DataPoint `attributes` = `{http.method}`; `exemplar.filtered_attributes` = `{request.id, user.tier}` with matching `trace_id`/`span_id`. |
| **F3** | `F3_exemplar_reservoirs.yaml` | **Reservoir Sizing per Aggregation** | Emit 30 sampled recordings for `Counter`, `Gauge`, `ExplicitBucketHistogram` (4 hit buckets), and `Base2ExponentialBucketHistogram`. | `Sum` & `Gauge` emit `2` exemplars; `ExponentialHistogram` emits `8` exemplars; `ExplicitHistogram` emits `4` exemplars (1 per hit bucket). |
| **F4** | `F4_exemplar_reset.yaml` | **Unconditional Reset on Export** | `Cumulative` mode: Cycle 1 records 5 sampled observations; Cycle 2 records 0 observations. | Cycle 1 emits exemplars; Cycle 2 exports unchanged cumulative sum/count with `0` exemplars. |

### Suite G: Logs API, SDK & `LoggerConfigurator` (4 Cases)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **G1** | `default_otlp.yaml` | **Full `LogRecord` Data Model & `AnyValue` Bodies** | Explicit `timestamp` + `observed_timestamp`, severities `TRACE`..`FATAL` + `UNSPECIFIED` (`0`), `severity_text`, `event_name`, and bodies of every `AnyValue` kind (`string`, `int64`, `float64`, `bool`, `bytes`, `Slice`, `Map`, `Empty`). | Exact field-by-field equivalence on every log record. |
| **G2** | `default_otlp.yaml` | **Trace-Correlated Logs** | Emit log inside active sampled span, inside active unsampled span, and with empty context. | Exact `trace_id`, `span_id`, and `flags` (`1` vs `0`) when inside span; empty bytes outside. |
| **G3** | `G3_logger_configurator.yaml` | **`LoggerConfigurator` Filtering** | `default_config: { minimum_severity: info }`, plus scoped rules: `noisy.*` → `enabled: false`; `audit.*` → `minimum_severity: debug`; `sampled.*` → `trace_based: true`. | `noisy.*` emits 0; `audit.*` keeps `DEBUG`; default drops `DEBUG`, keeps `INFO`/`WARN` and `UNSPECIFIED (0)`; `sampled.*` keeps sampled & trace-less logs, drops unsampled-span logs. |
| **G4** | `G4_log_limits.yaml` | **Log Attribute Limits (Body Exempt)** | `logger_provider.limits`: `attribute_count_limit: 2`, `attribute_value_length_limit: 8`. Emit log with 200-char `body` and 5 attributes (30-char values). | `body` is untouched (full 200 chars); attributes capped at 2 with 8-char values and `dropped_attributes_count == 3`. |

### Suite H: Collector Config Extensions & Transport Parity (2 Cases / 3 Runnable IDs)

| ID | Config File | Scenario | OTel Spec & Config Features Exercised | Primary Verification |
| :---: | :--- | :--- | :--- | :--- |
| **H1_disabled** | `H1_disabled.yaml` | **Disabled Pipeline (`disabled: true`)** | `disabled: true` YAML with active traces/metrics/logs workload. | Zero OTLP requests exported. |
| **H1_otap** | `H1_otap.yaml` | **OTAP/gRPC Transport Parity** | Core traces/metrics/logs workload exported with `default_protocol: otap` into the harness OTAP/gRPC receiver (decoded back to OTLP via `OtapDecoder`). | Decoded OTAP telemetry matches OTLP/gRPC Reference SDK output identically. |
| **H2** | `H2_policies_multifile.yaml` | **Named Policies & Multi-File Rules** | `distribution.otlp_mmap.policies` (`critical` + `best_effort`) with `input.policy_rules` (`file_starts_with: "audit-"`, `file_glob: "*.otlp"`) and `shutdown_drain_grace_ms: 2000`. | Both `audit-app.otlp` and `app.otlp` discovered and drained cleanly to 0% loss on `SIGTERM`. |

---

## 6. Equivalence Report Format (Markdown + Self-Contained HTML)

Running `otlp-mmap-equivalence run` produces two complementary artifacts:

```bash
otlp-mmap-equivalence run \
  --runner <path-to-language-runner> \
  --collector <path-to-otlp-mmap-collector> \
  --configs-dir tests/equivalence/configs \
  --language go \
  --report-md equivalence-report-go.md \
  --report-html equivalence-report-go.html
```

1. **Markdown Report (`--report-md`)**:
   - Executive scorecard table (Total, Pass, Pass (SDK Quirk), Fail, Pending Fail, Pending Pass, Skipped, Active Pass Rate, Total Duration).
   - Suite-by-suite summary table (`ID | Suite | Scenario | Status | Diffs | Duration | Pending / Quirk Note`).
   - Dedicated **Baseline SDK Quirks & OTel Spec Divergences** table (`Scenario | Kind | OTel Spec Ref | Baseline A | Candidate B | Explanation`) documenting every `PASS_WITH_BASELINE_QUIRK` match.
   - Detailed per-discrepancy sections for every `FAIL` and `PENDING_FAIL` scenario listing exact structural diff items (`path`, `category`, `baseline`, `candidate`, `note`) plus truncated normalized OTLP JSON snapshots.
2. **Self-Contained HTML Report (`--report-html`)**:
   - Single standalone `.html` file with zero external asset dependencies (inline CSS + JS).
   - Interactive filter pills (**All** / **Fail** / **SDK Quirk** / **Pending** / **Pass** / **Skipped**), suite summary cards, and expandable `<details>` panels showing both color-coded `- Baseline` vs. `+ Candidate` diff lines, distinct `Upstream SDK Spec Violation` vs. `Spec SHOULD / Optional` quirk callouts, and side-by-side normalized OTLP JSON.

---

## 7. Reference Language Snippets (Go) & Expected OTLP Output

### 7.1 Workload Interface (Go)

Every scenario is a plain function taking only OpenTelemetry API interfaces (`trace`, `metric`, `log`):

```go
// ScenarioFunc uses ONLY go.opentelemetry.io/otel/* API packages — zero otlp-mmap imports.
type ScenarioFunc func(
    ctx context.Context,
    tp trace.TracerProvider,
    mp metric.MeterProvider,
    lp log.LoggerProvider,
    flush func(context.Context) error, // triggers one export cycle in multi-cycle tests
) error
```

### 7.2 Traces: Status Precedence, Immutability & Span Limits (`B2`–`B5`)

```go
func ScenarioTraceCompliance(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, _ log.LoggerProvider, _ func(context.Context) error) error {
    tracer := tp.Tracer("conformance.traces",
        trace.WithInstrumentationVersion("1.2.3"),
        trace.WithSchemaURL("https://opentelemetry.io/schemas/1.28.0"),
    )

    ts, _ := trace.ParseTraceState("rojo=00f067aa0ba902b7")
    remoteParent := trace.NewSpanContext(trace.SpanContextConfig{
        TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
        SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
        TraceFlags: trace.FlagsSampled,
        TraceState: ts,
        Remote:     true,
    })
    ctx = trace.ContextWithRemoteSpanContext(ctx, remoteParent)

    _, span := tracer.Start(ctx, "initial.name",
        trace.WithSpanKind(trace.SpanKindServer),
        trace.WithAttributes(
            attribute.String("a.long", "0123456789ABCDEF"), // truncated to "01234567"
            attribute.Int("b.keep", 42),
            attribute.String("c.drop", "over-limit"),       // dropped under limit
        ),
    )
    span.SetName("final.name")
    span.SetStatus(codes.Error, "transient failure")
    span.SetStatus(codes.Ok, "must be ignored")
    span.SetStatus(codes.Error, "must not overwrite Ok")
    span.SetStatus(codes.Unset, "must not reset Ok")
    span.End()

    // Post-End immutability: all mutations & duplicate End() MUST be no-ops
    span.SetName("mutated.after.end")
    span.SetAttributes(attribute.String("late", "bad"))
    span.SetStatus(codes.Error, "late error")
    span.End()
    return nil
}
```

### 7.3 Metrics: Views, Exponential Histograms, Cardinality Overflow & Exemplars (`C4`–`C6`, `E2`–`E5`, `F2`–`F4`)

```go
func ScenarioMetricsViewsAndExemplars(ctx context.Context, tp trace.TracerProvider, mp metric.MeterProvider, _ log.LoggerProvider, flush func(context.Context) error) error {
    tracer := tp.Tracer("conformance.metrics")
    meter := mp.Meter("conformance.metrics")

    dropped, _ := meter.Int64Counter("internal.debug.noise")
    reqs, _ := meter.Int64Counter("http.requests")
    lat, _ := meter.Float64Histogram("rpc.latency")

    spanCtx, span := tracer.Start(ctx, "req-1")
    dropped.Add(spanCtx, 99) // dropped by View

    reqs.Add(spanCtx, 1, metric.WithAttributes(
        attribute.String("http.method", "GET"),
        attribute.String("tenant", "acme"),
        attribute.String("request.id", "req-001"),
    ))
    reqs.Add(spanCtx, 2, metric.WithAttributes(
        attribute.String("http.method", "GET"),
        attribute.String("tenant", "beta"),
        attribute.String("request.id", "req-002"),
    ))
    for _, v := range []float64{0.0, 1.0, 2.0, 4.0, 100.0, 100000.0, math.NaN()} {
        lat.Record(spanCtx, v)
    }
    span.End()
    if err := flush(ctx); err != nil {
        return err
    }
    return flush(ctx) // Cycle 2: zero new sampled observations -> exemplars reset to []
}
```

### 7.4 Logs: Rich `AnyValue` Bodies, `LoggerConfigurator` & Limits (`G1`–`G4`)

```go
func ScenarioLogsCompliance(ctx context.Context, tp trace.TracerProvider, _ metric.MeterProvider, lp log.LoggerProvider, _ func(context.Context) error) error {
    tracer := tp.Tracer("conformance.logs")
    defLog := lp.Logger("app.default")
    noisyLog := lp.Logger("noisy.worker")
    sampledLog := lp.Logger("sampled.api")

    var rDrop log.Record
    rDrop.SetSeverity(log.SeverityError)
    rDrop.SetBody(log.StringValue("must be dropped"))
    noisyLog.Emit(ctx, rDrop)

    var rUnspec log.Record
    rUnspec.SetSeverity(log.SeverityUndefined) // Severity 0 bypasses minimum_severity
    rUnspec.SetEventName("custom.unspec")
    rUnspec.SetBody(log.StringValue("unspecified passes"))
    defLog.Emit(ctx, rUnspec)

    spanCtx, span := tracer.Start(ctx, "log-parent")
    var rRich log.Record
    rRich.SetTimestamp(time.Unix(0, 1_700_000_000_000_000_000))
    rRich.SetObservedTimestamp(time.Unix(0, 1_700_000_000_000_500_000))
    rRich.SetSeverity(log.SeverityWarn)
    rRich.SetSeverityText("WARN")
    rRich.SetEventName("order.checkout")
    rRich.SetBody(log.MapValue(
        log.String("long_msg", "this body exceeds eight chars and must NOT be truncated"),
        log.Slice("tags", log.StringValue("vip"), log.IntValue(7)),
        log.Bytes("raw", []byte{0xDE, 0xAD}),
    ))
    rRich.AddAttributes(
        log.String("k1", "1234567890"), // truncated to "12345678"
        log.Bool("k2", true),
        log.String("k3.drop", "dropped"),
    )
    sampledLog.Emit(spanCtx, rRich)
    span.End()
    return nil
}
```

---

## 8. Multi-Language Repository Layout & Phased Rollout

To keep maintenance minimal across all 5 SDKs, the **scenario YAMLs**, **OTLP/OTAP capture server**, **semantic comparator**, and **report generator** live once in a shared Rust harness, and each SDK contributes a concise OTel-API scenario runner:

```text
spec/
└── SDK_EQUIVALENCE_TEST_SPEC.md          # This specification
rust/crates/
└── otlp-mmap-equivalence/                # Shared Rust OTLP/OTAP capture + normalizer + comparator + reports
tests/equivalence/
├── configs/                              # Shared OTel 1.0 YAML configs validated by otlp-mmap-collector
└── runners/
    ├── go/                               # Phase 1: Reference Go SDK vs. otlp-mmap Go SDK
    ├── java/                             # Phase 2: Reference Java SDK vs. otlp-mmap Java SDK
    ├── rust/                             # Phase 2: Reference opentelemetry_sdk vs. otlp-mmap-sdk
    ├── python/                           # Phase 3: Reference opentelemetry-sdk vs. otlp-mmap Python SDK
    └── nodejs/                           # Phase 3: Reference @opentelemetry/sdk-* vs. otlp-mmap Node.js SDK
```

| Phase | Deliverable | Value |
| :---: | :--- | :--- |
| **Phase 1** | Shared Rust harness/comparator + shared OTel 1.0 YAMLs + **Go runner** (all 38 cases / 45 runnable IDs) | Validates the entire collector declarative config engine end-to-end against upstream OTel Go SDK immediately. |
| **Phase 2** | **Java** & **Rust** runners | Catches FFM / Codec `0x02` SoA / async collector divergences on JVM and Rust. |
| **Phase 3** | **Python** & **Node.js** runners + GitHub Actions CI job | Achieves 5-language full-spec parity regression protection on every PR. |
