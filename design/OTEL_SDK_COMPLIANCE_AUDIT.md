# OpenTelemetry Specification `MUST`-Only Compliance Audit (`otlp-mmap` 5 SDKs + Collector)

> [!IMPORTANT]
> **Strict RFC 2119 `MUST`-Only Standard**: Under RFC 2119, **only `MUST`, `MUST NOT`, `REQUIRED`, `SHALL`, and `SHALL NOT` requirements determine OpenTelemetry specification compliance** (distinguishing **Unconditional `MUST`** from **Conditional `MUST`** gated on an explicit trigger).
>
> All `SHOULD`, `SHOULD NOT`, `RECOMMENDED`, `MAY`, `OPTIONAL`, and unspecified specification behaviors are cataloged separately in **[Section 4: Optional Behavioral Differences](#4-optional-behavioral-differences-should--may--unspecified)** and are **never** classified as spec compliance failures.
>
> For **live 5-language differential conformance** across Go, Java, Python, Node.js, and Rust, consult the auto-published [GitHub Pages Conformance Dashboard](https://jsuereth.github.io/otlp-mmap/conformance/), [`tests/equivalence/conformance.yaml`](../tests/equivalence/conformance.yaml), or run `./tests/equivalence/run_all.sh` and `python3 scripts/audit_otel_spec_compliance.py --spec-dir <otel-spec-checkout>`.

- **Audit Snapshot Commit**: `origin/main` (`d89b95c`, post-PRs `#150`, `#152`–`#158`, `#160`–`#165`, `#182`–`#198`, `#203`–`#206`)
- **Upstream Specification Baseline**: `open-telemetry/opentelemetry-specification` (654 applicable `MUST` / conditional-`MUST` clauses across Common, Resource, Entities, Error Handling, Trace API/SDK, Metrics API/SDK, Logs API/SDK, Declarative Configuration `1.0`, and OTLP Exporter), `open-telemetry/opentelemetry-proto`, `open-telemetry/opentelemetry-configuration`, and `open-telemetry/semantic-conventions`
- **Automated Verification Tooling**: [`scripts/audit_otel_spec_compliance.py`](../scripts/audit_otel_spec_compliance.py) + [`scripts/test_audit_otel_spec_compliance.py`](../scripts/test_audit_otel_spec_compliance.py)
- **Live 5-Language Equivalence Suite**: [`spec/SDK_EQUIVALENCE_TEST_SPEC.md`](../spec/SDK_EQUIVALENCE_TEST_SPEC.md) (`rust/crates/otlp-mmap-equivalence`, 45 scenarios `A1`–`H2` across Go, Java, Python, Node.js, and Rust)
- **Internal Architecture References**: [`spec/OTLP_MMAP_SPEC.md`](../spec/OTLP_MMAP_SPEC.md), [ADR-011](decisions/ADR-011-otel-declarative-configuration.md), [ADR-012](decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md), [`design/THREAT_MODEL.md`](THREAT_MODEL.md)

---

## 1. Executive Summary & `MUST`-Only Compliance Scorecard (`origin/main` @ `d89b95c`)

Because OTLP-MMAP splits the OpenTelemetry SDK across an untrusted shared-memory boundary (`App SDK → .otlp mmap → otlp-mmap-collector`), specification compliance spans both the **5 in-process language SDKs** (`Rust`, `Go`, `Java`, `Python`, `Node.js`) and the **off-process collector backend** (`otlp-mmap-collector`).

All P0 compliance blockers from the earlier `a896ac2` snapshot have **landed on `main`**:
- **PR #156** (`6304c2f`) & **PR #184** (`058877c`): Exemplar `filtered_attributes`, `SimpleFixedSize` / `AlignedHistogramBucket` reservoirs, `AlwaysOn` traceless & unsampled exemplars, and unconditional export reset.
- **PR #165** (`57c62ec`): OTLP/gRPC retryable status codes, jittered exponential backoff, `google.rpc.RetryInfo`, and `PartialSuccess` diagnostic logging.
- **PR #162** (`65eddce`): Downstream TLS / mTLS (`tonic` TLS + `ca_file`/`cert_file`/`key_file`) and redacted auth headers.
- **PR #182** (`856f6de`), **#183** (`68c32d5`), **#185** (`6993a14`), **#186** (`2fa746a`), **#188** (`ba42205`), **#190** (`efcf04c`), **#196** (`5f1c1bf`), **#203** (`c8e93ef`): Default SDK resource attributes (`telemetry.sdk.*`, `service.name`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SERVICE_NAME`), `attributes_list` percent-decoding, `IS_ASYNCHRONOUS` propagation across all 5 SDKs + collector (`LowMemory`, Views, `cardinality_limits`), exact cardinality limit (`limit` regular + 1 overflow), consistent log timestamps, ambient Python exemplar context, W3C `TraceFlags` propagation, and gauge timestamp ordering.

### Verdict Legend (`MUST`-Only)

- **Compliant (`MUST`)**: Satisfies all applicable unconditional and triggered conditional RFC 2119 `MUST` / `MUST NOT` / `REQUIRED` / `SHALL` requirements in this specification area. (`SHOULD`/`MAY` choices do not reduce this verdict.)
- **Partial (`MUST` gaps tracked)**: Core `MUST` requirements satisfied; remaining specific `MUST` / triggered conditional `MUST` edge cases are enumerated explicitly with exact spec file:line citations and tracking issues.
- **Architectural Boundary (ADR-012)**: Structurally requires in-process SDK execution or violates Trust Boundary `B1` (`THREAT_MODEL.md`); intentionally delegated rather than implemented inside the shared node collector.

### Compliance Scorecard by Specification Area (`origin/main` @ `d89b95c`)

| Specification Area | `MUST`-Only Verdict | Verified `MUST` Compliance | Remaining True `MUST` / Conditional `MUST` Gaps (`d89b95c`) |
| :--- | :---: | :--- | :--- |
| **Common & Attributes** | **Partial** | Case-sensitive keys, meaningful empty/zero values, homogeneous arrays, `LogRecord.body` exempt from attr limits, model-specific > general limit precedence. | **#172**: Duplicate attribute keys on Span Events, Span Links, and LogRecords (`common/README.md:252`); `truncate_utf8` counts UTF-8 bytes vs. Unicode chars (`common/README.md:321`) and `AnyValue::Bytes` un-truncated (`common/README.md:324`). **New (SDKs)**: Rust, Go, Python, and Node.js SDKs do not drop empty attribute keys `""` (`common/README.md:196`; Java complies). |
| **Resource & Entities** | **Compliant** *(with OTAP/Entity nuance)* | Default `telemetry.sdk.*` & `service.name`, `OTEL_RESOURCE_ATTRIBUTES` percent-decoding & `OTEL_SERVICE_NAME` precedence across all 5 SDKs (`#188`); `attributes_list` percent-decoding (`#186`); `Merge` `schema_url` conflict clears URL (`#154`); OTLP `entity_refs` preserved. | **#172**: `compile_attr_entry` strict `bool`/array/unknown `type` validation. **#175**: OTAP `ResourceView` drops `entity_refs` (upstream `otel-arrow-dfe-pdata-views`); `FillMissing` / `Override` entity merge edge cases (`resource/sdk.md:160-173`, `entities/data-model.md:158`). |
| **Traces API & SDK** | **Compliant** *(collector + 5 SDKs)* | `SpanContext` validation, `TraceId`/`SpanId` random gen, `TraceState` inheritance, `Description` ignored on `Ok`/`Unset` (`trace/api.md:576,599`), post-`End()` immutability (`trace/api.md:366`), non-blocking `End()`, `RecordException` event name `"exception"` (`trace/exceptions.md:20`), `Sampled=true && IsRecording=false` prevented (`trace/sdk.md:360`), `SpanLimits` + `dropped_*_count`. | **#172**: Event/Link duplicate attribute keys (`common/README.md:252`), opt-in post-sampler `TraceIdRatioBased` 56-bit determinism (`trace/sdk.md:505`). **#175**: Single processor limit (`processors.len() > 1` rejected). *(Note: `OnEnding`/custom `SpanProcessor`/`IdGenerator` are in-process ADR-012 boundaries.)* |
| **Metrics API & SDK** | **Partial** | All 7 sync/async instruments, `Sum` monotonicity table, `Gauge`, `ExplicitBucketHistogram`, `Base2ExponentialBucketHistogram` normal IEEE-754 range (`metrics/sdk.md:848`), `LowMemory`/`Delta`/`Cumulative` with `is_async` (`#190`), Views (6 selectors, `attribute_keys` precedence over advisory, fan-out), exact `cardinality_limit` + `otel.metric.overflow: true` (`#196`), Exemplars (`AlwaysOn`/`AlwaysOff`/`TraceBased`, `filtered_attributes`, `SimpleFixedSize` & `AlignedHistogramBucket`, `#156`, `#184`), async unobserved pruning (`metrics/sdk.md:1510`). | **#171**: Duplicate instrument registration & case-insensitive name conflict merging (`metrics/sdk.md:1062,1069`). **#175**: Multiple `MetricReader`s (`metrics/sdk.md:1532`) and `maxExportBatchSize` splitting (`metrics/sdk.md:1628`). *(In-process custom `ExemplarReservoir` is an ADR-012 boundary.)* |
| **Logs API & SDK** | **Compliant** *(except attr dedup)* | Full `AnyValue` body (`logs/data-model.md:396`), trace context population (`logs/sdk.md:292`), `observed_time_unix_nano` backfill (`#185`), `LogRecord.flags` 8-bit mask, `LoggerConfigurator` (`enabled`, `minimum_severity` bypassing `0`, `trace_based` checking valid unsampled span), `LogRecord` limits (body exempt). | **#172**: Duplicate attribute keys on `LogRecord` (`common/README.md:252`); dual `logger_configurator` + `logger_configurator/development` validation. **#175**: Single processor limit (`processors.len() > 1` rejected). |
| **Declarative Config (`1.0`)** | **Partial** | `file_format` major `1`, `disabled: true`, `log_level`, scalar-only env substitution, no YAML/env injection (`configuration/data-model.md:120,161,164`), unset→null (`123`), leading `_` env names, `tls:` schema, `headers`/`headers_list` percent-decoding & validation. | **#172**: Post-substitution YAML scalar typing on untyped values (`configuration/data-model.md:157`) & `$$` escape scanning (`128`). **New (SDKs)**: In-process SDKs read `OTEL_RESOURCE_ATTRIBUTES`/`OTEL_SERVICE_NAME` even if `OTEL_CONFIG_FILE` is set (`sdk-environment-variables.md:314`, since SDKs do not parse `OTEL_CONFIG_FILE` per ADR-012). |
| **OTLP Exporter Spec** | **Partial** | Supports OTLP/gRPC (`protocol/exporter.md:181`: *"MUST support at least one of `grpc` or `http/protobuf`"* — **COMPLIANT**); `http`/`https` schemes + TLS/mTLS (`#162`); exponential backoff **with jitter** (`protocol/exporter.md:196`, `#165`); non-retry on `PartialSuccess` & non-retryable gRPC codes (`opentelemetry-proto/docs/specification.md:252,265`); incoming response message limit (`tonic` 4 MiB default). | **New (Collector)**: `OtlpGrpcExporter::build_request` (`exporter.rs:413`) and `OtapGrpcExporter` (`otap.rs:541`) reset `timeout` per retry attempt and do not bound total batch export + retry waits by a single batch deadline (`protocol/exporter.md:66, 198-203` `MUST NOT` reset per attempt). |
| **Error Handling & Lifecycle** | **Compliant** *(except `ErrorHandler` & on-demand `ForceFlush`)* | No-throw runtime guarantee across all 5 SDKs + collector (`error-handling.md:13,15,19`); async callback error/panic isolation across all 5 SDKs (`error-handling.md:24`); graceful `Shutdown` including `ForceFlush` (`trace/sdk.md:1105`, `metrics/sdk.md:1685`, `logs/sdk.md:478`). | **#175**: No external collector on-demand `ForceFlush` trigger (SDKs support `ForceFlush` into mmap; collector flushes periodically and on shutdown). Custom global `ErrorHandler` hook (`error-handling.md:60`) not yet exposed across all 5 SDKs. |

---

## 2. Normative `MUST` / `MUST NOT` Requirement Audit Matrix (`d89b95c`)

Every entry below cites an explicit RFC 2119 **`MUST`**, **`MUST NOT`**, **`REQUIRED`**, or **`SHALL`** clause verified verbatim against `opentelemetry-specification` and `opentelemetry-proto`. Entries marked `(Conditional MUST)` note the trigger condition and whether `otlp-mmap` triggers it.

### 2.1 Common, Attributes, Resource & Entities (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **A-01** | `common/README.md:196` (`MUST`): *"The attribute key MUST be a non-`null` and non-empty string."* | 5 SDKs + Collector | **Partial** *(New Gap)* | **Java** drops empty keys (`OtelConverters.java:185`, `MmapTracerProvider.java:276-308`, `MmapLoggerProvider.java:302`). **Rust** (`convert.rs:124,147`, `logger.rs:181`), **Go** (`convert.go:154`, `logger.go:118`), **Python** (`pybindings/convert.rs:231,255`), and **Node.js** (`client.ts:261`, `trace.ts:227`) do not filter `key == ""`. |
| **A-02** | `common/README.md:61` (`MUST`): Meaningful empty strings, zero numbers, empty arrays, and empty `AnyValue` MUST be stored and passed on. | 5 SDKs + Collector | **Compliant** | Verified by Suite `A1` across all 5 SDKs. |
| **A-03** | `common/README.md:82,252` (`MUST`): Case sensitivity preserved; exported attribute collections MUST enforce unique keys by default. | 5 SDKs + Collector | **Partial** *(Tracked #172)* | Metric `AttributeSet`s & Span attributes deduplicated; **Gap (#172)**: collector `traces.rs:784-802,959-1005` (Events/Links) and `logs.rs:277-286,366-374` (LogRecords) do not deduplicate duplicate keys when sent by Rust/Go SDKs. |
| **A-04** | `common/README.md:321-326,333` (`Conditional MUST`, **TRIGGERED** — collector provides `attribute_value_length_limit`): Truncate strings counting each **character** as 1 and byte arrays counting each byte as 1; otherwise MUST NOT truncate. | Collector (`compact.rs`, `compiled.rs`) | **Partial** *(Tracked #172)* | `compiled.rs:261` (`truncate_utf8`) counts UTF-8 **bytes** instead of Unicode characters (over-truncating multi-byte strings), and `compact.rs:197` leaves `AnyValueView::Bytes` un-truncated. |
| **A-05** | `common/README.md:335-341,355-364` (`Conditional MUST`, **TRIGGERED**): Count limit discards excess attributes; model-specific limit takes precedence over general limit. | Collector (`compiled.rs`, `traces.rs`, `logs.rs`) | **Compliant** | Verified by `B5`, `G4`; `0` allowed (`#154`); `LogRecord.body` exempt (`common/README.md:366-369`). |
| **A-06** | `resource/sdk.md:81,306-311` (`MUST`): Default SDK Resource (`telemetry.sdk.*`, `service.name`); `OTEL_RESOURCE_ATTRIBUTES` percent-decoded, string values, secondary to user Resource; `OTEL_SERVICE_NAME` precedence. | 5 SDKs + Collector | **Compliant** | Landed across all 5 SDKs in **PR #188** (`ba42205`) and collector `attributes_list` percent-decoding in **PR #186** (`2fa746a`). |
| **A-07** | `resource/sdk.md:160-173`, `entities/data-model.md:158` (`Conditional MUST` when entities present): Resource `Merge` `schema_url` conflict clears URL; entity merge requires matching `type`, `id_keys`, and `schema_url`. | Collector (`compiled.rs`, `otap_views.rs`) | **Partial** *(Tracked #175)* | `schema_url` conflict fixed (`#154`). OTLP preserves `entity_refs`; **Gaps (#175)**: OTAP `ResourceView` drops `entity_refs` (upstream `otel-arrow-dfe-pdata-views`); `FillMissing`/`Override` entity merge edge cases (`compiled.rs:993-1128`). |

### 2.2 Traces API & SDK (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **T-01** | `trace/api.md:119,252-291,415` (`MUST`): Working fallback `Tracer` on empty name; valid random `TraceId`/`SpanId`; child inherits `TraceId` & `TraceState`; `IsValid`/`IsRemote`. | 5 SDKs | **Compliant** | Verified across all 5 SDKs (`A2`, `B1`, `B2`, PR `#182`). |
| **T-02** | `trace/api.md:576,599` (`MUST`): `Status.Description` MUST ONLY be used with `Error` and MUST be IGNORED for `Ok` & `Unset`. | 5 SDKs + Collector | **Compliant** | Fixed in **PR #153** (`traces.rs:201-221`) and enforced in all 5 SDKs (`B3`). *(Note: `Ok` finality and `Unset` ignore are `SHOULD` — see §4.)* |
| **T-03** | `trace/api.md:366,665-678` (`MUST`): Post-`End()` immutability; `End()` MUST NOT affect children or deactivate `Context`; default end time = now; non-blocking I/O. | 5 SDKs + Collector | **Compliant** | All 5 SDKs guard mutations with `ended`/`recording` flags; collector `RecentlyEndedSpans` (`traces.rs:36-74`, `#153`) enforces cross-event immutability (`B4`). |
| **T-04** | `trace/exceptions.md:20,44`, `trace/api.md:694,700` (`MUST`): `RecordException` MUST emit event named `"exception"` and accept optional extra attributes. | 5 SDKs | **Compliant** | Verified across all 5 SDKs (`B2`). |
| **T-05** | `trace/sdk.md:343-362,412-413` (`MUST`): `Sampled=true && IsRecording=false` MUST NOT occur; `RECORD_AND_SAMPLE` sets `Sampled`; `RECORD_ONLY` MUST NOT set `Sampled`. | 5 SDKs + Collector | **Compliant** | Guarded across all 5 SDKs (e.g., `rust/crates/otlp-mmap-sdk/src/otel/tracer.rs:109-115`). |
| **T-06** | `trace/sdk.md:505-510` (`Conditional MUST` for opt-in collector `TraceIdRatioBased`): Deterministic, language-independent monotonic ratio threshold. | Collector (`compiled.rs:804`) | **Partial** *(Tracked #172)* | Opt-in post-sampler `deterministic_trace_keep` currently uses LE `% 10_000` instead of OTel BE 56-bit threshold (`#172` sub-item 5). |
| **T-07** | `trace/sdk.md:999,1140-1163` (`MUST`): Built-in batch/simple processors, synchronized `Export` calls, per-pipeline exporters. | Collector (`compiled.rs`, `pipeline.rs`) | **Partial** *(Tracked #175)* | Single batch/simple processor works with synchronized export (`B7`); `processors.len() > 1` rejected (`#175`). |

### 2.3 Metrics API & SDK (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **M-01** | `metrics/sdk.md:671-679,715-725` (`MUST`): Built-in `Drop`, `Default`, `Sum` (monotonicity table: `Counter`/`Histogram`/`AsyncCounter` → Monotonic; `UpDownCounter`/`Gauge`/`AsyncGauge`/`AsyncUpDownCounter` → Non-Monotonic), `LastValue`, `ExplicitBucketHistogram`. | Collector (`compiled.rs`, `metrics.rs`) | **Compliant** | Verified across `C1`–`C8`, `E4`. `Base2ExponentialBucketHistogram` (a `SHOULD` aggregation) also satisfies `metrics/sdk.md:848,860` (`REQUIRED` full normal IEEE-754 range + min/max scale, `#157`). |
| **M-02** | `metrics/sdk.md:755,2048-2051` (`MUST`): Numerical limits (`NaN`, `±Inf`, overflow) MUST be handled gracefully and MUST NOT throw unhandled exceptions. | 5 SDKs + Collector | **Compliant** | Verified across `C1`–`C5` (zero crashes/exceptions; discarding `NaN`/`±Inf` is an optional `SHOULD`/`MAY` choice — see §4). |
| **M-03** | `metrics/sdk.md:280-548` (`MUST`): Views accept all 6 selectors (`*` matches all), optional stream fields, `attribute_keys` precedence over advisory `Attributes`, `ExplicitBucketBoundaries` advisory. | 5 SDKs + Collector | **Compliant** | Verified across `E1`–`E4` (`#154`, `#190` wired `is_async` into View `instrument_type`). |
| **M-04** | `metrics/sdk.md:959-983` (`MUST`): Cardinality limit guarantees no overflow for `distinct <= limit`; cumulative sync keeps all `limit` pre-overflow series; every measurement in exactly 1 aggregator (never dropped or double-counted). | Collector (`metrics.rs`, `compiled.rs`) | **Compliant** | Fixed in **PR #196** (`5f1c1bf`); verified by `E5` and `normative_e5_enforces_exact_regular_limit_plus_overflow`. |
| **M-05** | `metrics/sdk.md:1062,1069` (`MUST`): Aggregate identical instruments together; case-insensitive name conflict MUST return first-seen name & log error. | 5 SDKs + Collector | **Non-Compliant** *(Tracked #171)* | Collector `MetricStorage.tables` is keyed by `metric_ref: u32`; duplicate or case-variant instrument registrations emit duplicate `Metric` entries in `ScopeMetrics.metrics`. |
| **M-06** | `metrics/sdk.md:1266,1283-1297,1314-1414` (`MUST`, Status: Stable): Built-in `AlwaysOn`, `AlwaysOff`, `TraceBased` filters; `Exemplar.filtered_attributes` MUST retain dropped attrs; `SimpleFixedSize` uniformly-weighted sampling & `AlignedHistogramBucket` at most 1 per bucket. | 5 SDKs + Collector | **Compliant** | Fixed in **PR #156** (`6304c2f`), **PR #183** (`68c32d5`), and **PR #184** (`058877c`); verified by `F1`–`F4`. |
| **M-07** | `metrics/sdk.md:1488-1529` (`MUST`): Output in configured temporality (`Cumulative`/`Delta`/`LowMemory` w/ `is_async`); async unobserved series omitted; sticky Cumulative `start_time` & advancing Delta `start_time`. | 5 SDKs + Collector | **Compliant** | Verified across `C6`, `C7`, `D1`–`D3` (`#150`, `#157`, `#190`, `#203`). |
| **M-08** | `metrics/sdk.md:1532,1628` (`MUST`): Support multiple `MetricReader`s on one `MeterProvider`; split batches when `maxExportBatchSize` is configured. | Collector (`compiled.rs`) | **Partial** *(Tracked #175)* | Single periodic reader works cleanly; `readers.len() > 1` rejected (`#175`). |

### 2.4 Logs API & SDK (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **L-01** | `logs/data-model.md:396`, `logs/sdk.md:80,292` (`MUST`): `Body` supports full `AnyValue`; fallback `Logger` on empty name; trace context populated from resolved `Context`. | 5 SDKs + Collector | **Compliant** | Verified by `G1`, `G2`, `#185`. |
| **L-02** | `logs/sdk.md:197-258` (`MUST`, Development): `LoggerConfigurator` (`enabled`, `minimum_severity` default `0` & bypass `0`, `trace_based` default `false` & drop valid unsampled span logs). | Collector (`compiled.rs`, `logs.rs`) | **Compliant** | Verified by `G3` (`#154`). *(Dual `logger_configurator` + `logger_configurator/development` rejection tracked in `#172`.)* |
| **L-03** | `logs/sdk.md:330-357` (`MUST`): `LogRecord` attributes adhere to common attribute limits (body exempt; at most 1 limit-drop log per record). | Collector (`logs.rs`, `compact.rs`) | **Partial** *(Tracked #172)* | Body exempt and `0` limit compliant (`G4`); inherits `#172` UTF-8 char vs. byte truncation, `Bytes` handling, and duplicate-key dedup. |
| **L-04** | `logs/sdk.md:370,516-546` (`MUST`): Built-in batch/simple processors with synchronized `Export`. | Collector (`compiled.rs`, `pipeline.rs`) | **Partial** *(Tracked #175)* | Single processor works cleanly; `processors.len() > 1` rejected (`#175`). |

### 2.5 Declarative Configuration (`1.0`) & OTLP Exporter (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **C-01** | `configuration/data-model.md:120-164` (`MUST`): Scalar-only env substitution; unset/no-default → null; `$$` escape not re-evaluated; **post-substitution scalar typing (`157`)**; no YAML/env injection (`161,164`). | Collector (`config/loader.rs`) | **Partial** *(Tracked #172)* | Scalar-only, unset→null, and injection safety verified (`A5`). **Gap (#172)**: `loader.rs:406` keeps substituted scalars as `YamlNode::Str` on untyped `AttributeEntrySchema.value`, and nested `$$` escape ordering needs left-to-right pass (`#172` sub-item 2). |
| **C-02** | `configuration/sdk-environment-variables.md:314` (`Conditional MUST`): When `OTEL_CONFIG_FILE` is set, ignore all other `OTEL_*` env vars not referenced in the config file. | Collector + 5 SDKs | **Partial** *(New SDK Nuance)* | Collector honors `--config` cleanly. In-process SDKs read `OTEL_RESOURCE_ATTRIBUTES`/`OTEL_SERVICE_NAME` unconditionally because they do not parse `OTEL_CONFIG_FILE` (ADR-012). |
| **E-01** | `protocol/exporter.md:31,181` (`MUST`): Accept `http`/`https` schemes (`https` overrides `insecure`); support **at least one** of `grpc` or `http/protobuf`. | Collector (`compiled.rs`, `transport.rs`, `exporter.rs`) | **Compliant** | OTLP/gRPC + TLS/mTLS (`#162`) satisfies `MUST support at least one`. *(Omitting `otlp_http` is a `SHOULD` behavioral difference — see §4!)* |
| **E-02** | `protocol/exporter.md:196`, `opentelemetry-proto/docs/specification.md:252,265` (`MUST`): Exponential backoff **with jitter** on transient errors; MUST NOT retry `PartialSuccess` or non-retryable errors. | Collector (`exporter.rs`, `otap.rs`) | **Compliant** | Fixed in **PR #165** (`57c62ec`). |
| **E-03** | `protocol/exporter.md:66,198-203` (`MUST` / `MUST NOT`): *"The timeout starts when the batch export begins and MUST NOT be reset for each request attempt. Each request attempt and wait between retries MUST be bounded by the remaining time allowed by the exporter timeout."* | Collector (`exporter.rs:413,470-530`, `otap.rs:541,773`) | **Non-Compliant** *(New Gap)* | `OtlpGrpcExporter::build_request` resets `req.set_timeout(self.timeout)` on every retry attempt and does not cap retry backoff sleeps by an overall batch deadline. Same per-attempt `ack_timeout` pattern in `OtapGrpcExporter`. |
| **E-04** | `opentelemetry-proto/docs/specification.md:186` (`MUST`): Client MUST enforce incoming response message size limit (4 MiB default acceptable) and treat exceeded limit as non-retryable. | Collector (`exporter.rs`, `otap.rs`) | **Compliant** | `tonic` enforces 4 MiB default incoming decoding limit and returns non-retryable `ResourceExhausted` (without `RetryInfo`). |

### 2.6 Error Handling & Lifecycle (`MUST` Only)

| # | Spec Citation & RFC 2119 Clause | Scope | Status (`d89b95c`) | Evidence & Concrete Gap (if any) |
| :--- | :--- | :--- | :---: | :--- |
| **S-01** | `error-handling.md:13,15,19,24` (`MUST`): Implementations MUST NOT throw unhandled exceptions at runtime; external callbacks MUST handle all errors. | 5 SDKs + Collector | **Compliant** | Verified across all 5 SDKs (Rust `catch_unwind`, Go `recover()`, Java `try/catch`, Python `except Exception`, Node.js `try/catch`) and collector `#![deny(unsafe_code)]` + `SIGBUS` quarantine. |
| **S-02** | `error-handling.md:60` (`MUST`): SDK implementations MUST allow end users to change default error handling behavior for relevant errors. | 5 SDKs | **Partial** *(New Gap)* | SDKs expose drop counters/diagnostics rather than a user-configurable `ErrorHandler` callback hook. |
| **S-03** | `trace/sdk.md:1105`, `metrics/sdk.md:1685`, `logs/sdk.md:478` (`MUST`): `Shutdown` MUST include the effects of `ForceFlush`. | 5 SDKs + Collector | **Compliant** | All 5 SDKs flush rings/callbacks on `Shutdown`; collector executes `shutdown_drain_grace_ms` (`#152`) + final flush across all signals (`B7`). |

---

## 3. Upstream Reference SDK Conformance Quirks (`tests/equivalence/conformance.yaml`)

Every divergence between the 5 official upstream OpenTelemetry SDKs and `otlp-mmap` in [`tests/equivalence/conformance.yaml`](../tests/equivalence/conformance.yaml) is audited automatically by [`scripts/audit_otel_spec_compliance.py`](../scripts/audit_otel_spec_compliance.py) against live RFC 2119 spec text:

- **7 verified `upstream_sdk_spec_violation` entries** (true RFC 2119 `MUST` / triggered conditional `MUST` violations by upstream reference SDKs):
  - **Go (`v1.48.0`)**: `go-b5-event-attr-len-limit`, `go-b5-link-attr-len-limit` (triggered conditional `MUST`: `common/README.md:317-323` + `trace/sdk.md:905`).
  - **Node.js (`@opentelemetry/sdk-metrics v2.12.1`)**: `nodejs-c7-stale-async-gauge` (unconditional `MUST`: `metrics/sdk.md:1510-1515`).
  - **Python (`opentelemetry-sdk 1.46.1`)**: `python-b2-link-tracestate` (unconditional `MUST`: `trace/api.md:854-863`), `python-e4-hist-as-sum-monotonic` (unconditional `MUST`: `metrics/sdk.md:671-679,715-725`).
  - **Rust (`opentelemetry_sdk 0.33.1`)**: `rust-c8-duplicate-key-split` (unconditional `MUST`: `common/README.md:252`), `rust-f1-always-on-no-exemplars` (unconditional `MUST`: `metrics/sdk.md:1266,1292`).
- **68 verified `spec_optional_or_should` entries** (optional behavioral differences where the spec uses `SHOULD`, `MAY`, `[Optional]`, or leaves behavior unspecified — **NOT** spec compliance failures).

---

## 4. Optional Behavioral Differences (`SHOULD` / `MAY` / Unspecified)

> [!NOTE]
> **None of the items in this section are OpenTelemetry specification compliance issues.** Under RFC 2119, an implementation may deviate from `SHOULD`, `MAY`, `[Optional]`, or unspecified behaviors and remain 100% compliant with the OpenTelemetry specification.

| Spec Area | Topic | RFC 2119 Level & Exact Spec Citation | OTLP-MMAP Behavior vs. Alternatives |
| :--- | :--- | :--- | :--- |
| **OTLP Exporter** | OTLP/HTTP (`otlp_http`) support | **`SHOULD`** (`protocol/exporter.md:181`: *"SHOULD support both `grpc` and `http/protobuf` ... and MUST support at least one"*) | `otlp-mmap-collector` supports OTLP/gRPC (and OTAP/gRPC) and rejects `otlp_http` cleanly at config load. Satisfies `MUST`. |
| **OTLP Exporter** | `PartialSuccess` diagnostic logging | **`SHOULD`** (`opentelemetry-proto/docs/specification.md:241,261`) | `otlp-mmap-collector` logs `rejected_*` counts and `error_message` (`#165`). (Only non-retry is `MUST`.) |
| **OTLP Exporter** | Honoring `google.rpc.RetryInfo` & gRPC retry code table | **`SHOULD`** (`opentelemetry-proto/docs/specification.md:313,339,346`) | `otlp-mmap-collector` parses `RetryInfo` and aligns with the OTLP gRPC retry table (`#165`). |
| **Metrics SDK** | `NaN` / `±Inf` handling in Sum, Gauge, and Histograms | **`MAY` / Unspecified** (`metrics/sdk.md:2056-2060`) & **`SHOULD` discard** (`metrics/sdk.md:755`) | `otlp-mmap-collector` discards non-finite values; Go/Node.js/Java reference SDKs propagate `NaN`/`+Inf` in some aggregations. Both are compliant (only no-throw is `MUST`). |
| **Metrics SDK** | Negative Histogram / ExponentialHistogram `sum` omission | **`SHOULD NOT`** (`metrics/sdk.md:750-751`, `metrics.proto:469,554`) | `otlp-mmap-collector` omits `sum` when negative values are recorded; Go/Rust reference SDKs emit `sum`. Both are compliant. |
| **Metrics SDK** | Default ExemplarFilter (`TraceBased`) & enabled by default | **`SHOULD`** (`metrics/sdk.md:1269,1289`) | `otlp-mmap-collector` enables `trace_based` by default; Node.js disables exemplars by default. Both are compliant. |
| **Metrics SDK** | Default ExemplarReservoir types & sizes (`SimpleFixedSize`, `AlignedHistogramBucket`, `min(20, max_buckets)`) | **`SHOULD` / `MAY`** (`metrics/sdk.md:1368-1381,1406-1409`) | `otlp-mmap-collector` uses bounded capacities (`2` Sum/Gauge, `8` ExpHist, aligned ExplicitHist); Go/Java use `NumCPU`; Python uses `1`/`20`. All are compliant. |
| **Metrics SDK** | Exemplar reservoir reset on Cumulative collection | **`SHOULD`** (`metrics/sdk.md:1347,1402`) | `otlp-mmap-collector` resets reservoirs every export cycle; Go retains prior exemplars on idle Cumulative cycles. Both are compliant. |
| **Metrics SDK** | Wildcard View `instrument_name` globbing & case sensitivity | **`MAY`** (`metrics/sdk.md:307-314`) | `otlp-mmap-collector` supports ASCII case-insensitive `*`/`?` globbing; Java SDK 1.67.0 matches wildcards case-sensitively. Both are compliant. |
| **Traces API** | `Span.SetStatus` `Ok` finality & `Unset` ignore | **`SHOULD`** (`trace/api.md:607,622-623`) | `otlp-mmap` enforces `Ok > Error > Unset`. (Only ignoring `Description` for `Ok`/`Unset` is `MUST`.) |
| **Traces API** | Repeated `SetStatus(Error, desc)` overwrite | **Unspecified** (`trace/api.md#set-status`) | `otlp-mmap` uses last-write-wins; Python OTel SDK keeps first `Error` description. Both are compliant. |
| **Traces SDK** | W3C Level 2 `RANDOM` trace flag (`0x02`) | **`SHOULD`** (`trace/sdk.md:862`) | All 5 `otlp-mmap` SDKs set `RANDOM` (`#182`); Go/Node.js/Rust reference SDKs omit it. Both are compliant. |
| **Traces Proto** | OTLP `Span.flags` field bits 0–7 | **`[Optional]`** (`trace.proto:135`) | `otlp-mmap` populates W3C trace flags in bits 0–7; Python OTLP exporter omits bits 0–7 while setting bits 8–9. |
| **Traces SDK** | Span Event / Link eviction order beyond `SpanLimits` | **`MAY` / Unspecified** (`trace/sdk.md:907`) | `otlp-mmap-collector` keeps earliest events/links; Go/Python/Node.js keep newest. Both are compliant. |
| **Common** | Duplicate attribute key overwrite direction (last-write-wins vs. first-write-wins) | **`SHOULD`** (`common/README.md:260`) | `otlp-mmap` applies last-write-wins; Rust `opentelemetry_sdk` `Vec::dedup_by` keeps first. (Only key uniqueness on export is `MUST`.) |
| **Logs SDK** | `BatchLogRecordProcessor` default `max_export_batch_size` (`2048` vs. `512`) | **Default guidance (no `MUST`)** (`logs/sdk.md:558`) | `otlp-mmap-collector` defaults to `2048` for high-throughput DaemonSet batching and honors explicit YAML `max_export_batch_size`. |
| **SemConv** | `exception.type` when `exception.message` is present | **`Recommended` (`SHOULD`)** (`exceptions-spans.md#exception-event`) | `otlp-mmap` emits both `exception.type` and `exception.message`; Rust `opentelemetry` 0.33.1 omits `exception.type`. Both are compliant. |

---

## 5. Inherent Architectural Boundaries (ADR-012 / Trust Boundary B1)

Per [ADR-012](decisions/ADR-012-sdk-collector-config-boundary-and-bridging.md) and [`design/THREAT_MODEL.md`](THREAT_MODEL.md) Trust Boundary `B1`, the following OpenTelemetry SDK mechanisms structurally belong in-process rather than in the shared node collector:

1. **Head-Based Trace Sampling (`tracer_provider.sampler`)**: Synchronous `DROP` / `RECORD_ONLY` / `RECORD_AND_SAMPLE` before outbound `traceparent` propagation and `span.is_recording()`.
2. **Context Propagation (`propagator`)**: W3C `tracecontext`, `baggage`, etc. on application network traffic.
3. **Process-Local Resource Detection (`resource.detection/development`)**: PID, executable, runtime/VM, and process-local environment inspection.
4. **Synchronous Custom Extension Hooks**: User-supplied `SpanProcessor.OnStart`/`OnEnding`/`OnEnd`, `LogRecordProcessor.OnEmit`, custom `IdGenerator`, custom `ExemplarReservoir`, and `instrumentation/development`.
5. **In-Process `disabled: true` Short-Circuit**: Suppressing producer `.otlp` writes requires the application SDK itself to read shared `otel-config.yaml`.
6. **Unidirectional Trust Boundary (`App → Collector`)**: Applications must never control collector export endpoints, TLS/mTLS credentials, auth headers, or unbounded cardinality ceilings across shared memory (`TA-1`, `R-06`, `R-12`).
