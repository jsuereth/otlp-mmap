# ADR-012: SDK-Collector Configuration Boundary and Shared Declarative Configuration Topology

- **Status**: Proposed
- **Date**: 2026-12-18
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) (Sections 2, 4, 9, 10.3, 10.4), [OpenTelemetry Declarative Configuration Specification (`1.0`)](https://opentelemetry.io/docs/specs/otel/configuration/sdk/)
- **Related ADRs**: [ADR-006](ADR-006-multi-language-sdk-architecture.md), [ADR-009](ADR-009-per-node-daemonset-csi-and-sigbus-isolation.md), [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md), [ADR-011](ADR-011-otel-declarative-configuration.md)
- **Security Reference**: [`design/THREAT_MODEL.md`](../THREAT_MODEL.md) (`B1`, `TA-1`, `TA-2`, `R-06`, `R-12`)
- **Implementation Plan**: [`design/DECLARATIVE_CONFIG_PLAN.md`](../DECLARATIVE_CONFIG_PLAN.md)

---

## Context

[ADR-011](ADR-011-otel-declarative-configuration.md) adopts OpenTelemetry Declarative Configuration (`file_format: "1.0"`) in `otlp-mmap-collector`. Because OTLP-MMAP splits the traditional OpenTelemetry SDK across **two OS processes** separated by an untrusted shared-memory boundary (`THREAT_MODEL.md` Trust Boundary `B1`), a critical architectural question arises:

> **Which OpenTelemetry `1.0` configuration sections can `otlp-mmap-collector` enforce transparently with zero SDK changes, which inherently require in-process SDK execution, and how should SDK-relevant configuration be bridged across all 5 languages (Rust, Java, Go, Python, Node.js)?**

If this boundary is blurred:
1. **Broken Distributed Tracing Semantics**: Attempting to emulate OTel head sampling (`parent_based` / `trace_id_ratio_based`) solely in the collector breaks W3C `traceparent` propagation (`TraceFlags::SAMPLED` was already sent downstream by the app before the collector ever saw `StartSpan`).
2. **Trust-Boundary Inversion (`TA-1`)**: Allowing untrusted application processes to push collector-side policies (export endpoints, auth headers, disabled safety limits) across the `.otlp` shared-memory file would turn a compromised pod (`TA-1`) into an SSRF / telemetry-exfiltration / OOM vector against a shared node DaemonSet collector.
3. **5-Language Maintenance Explosion**: Duplicating the entire OTel `1.0` YAML schema, View engine, and exporter stack inside all five language SDKs would defeat OTLP-MMAP's core mission of keeping language SDKs thin, fast, and zero-alloc ([ADR-006](ADR-006-multi-language-sdk-architecture.md)).

---

## Architectural Capability Split

Every OpenTelemetry Declarative Configuration `1.0` section falls cleanly into one of three categories:

### Category I — Collector-Only Enforcement (Zero SDK Changes Required)

These features operate entirely after frames land in the `.otlp` ring buffer and work identically for **all 5 SDK languages on day one**:

| OTel `1.0` Section / Feature | Why Collector-Only Is Exact & Complete |
| :--- | :--- |
| **`meter_provider.views`** (selector matching, rename, description, `drop`, `sum`, `last_value`, `explicit_bucket_histogram`, `base2_exponential_bucket_histogram`, `attribute_keys`, `aggregation_cardinality_limit`) | All metric aggregation happens in `otlp-mmap-collector`'s `MetricStorage`; SDKs emit raw observations (`Measurement`). |
| **`meter_provider.readers`** (`periodic` interval, timeout, `exporter`, `temporality_preference`, `default_aggregation`, `cardinality_limits`) | Collector owns periodic export scheduling, temporality accumulation/reset, and downstream OTLP/OTAP transport. |
| **`meter_provider.exemplar_filter`** (`trace_based`, `always_on`, `always_off`) | Wire `Measurement` already carries `SpanContext.flags` (`0x01 = SAMPLED`); collector filters exemplars in 1 branch with `0` allocs. |
| **`tracer_provider.processors`** (`batch` / `simple`, `schedule_delay`, `export_timeout`, `max_export_batch_size`, `max_queue_size`, `exporter`) | Collector assembles spans (`ActiveSpans`) and drives downstream batching/export. |
| **`logger_provider.processors`** (`batch` / `simple`, `schedule_delay`, `export_timeout`, `max_export_batch_size`, `max_queue_size`, `exporter`) | Collector batches logs (`EventCollector`) and drives downstream export. |
| **`resource` enrichment** (Entity-aware `fill_missing` / `override` / `sdk_only` merge of attributes & `entity_refs`, plus `schema_url`) | Collector merges static/node attributes and Entities (`k8s.cluster`, `k8s.node`, etc.) onto cached Dictionary v2 `Resource` entries per file without clobbering SDK Entity identities. |
| **`attribute_limits`, `tracer_provider.limits`, `logger_provider.limits`** (correctness enforcement) | Collector enforces count & UTF-8-safe length limits uniformly on OTLP (`convert.rs`) and OTAP (`compact.rs`) paths. |
| **`logger_provider.logger_configurator`** (`enabled`, `minimum_severity`, `trace_based` — correctness enforcement) | Collector caches resolved per-`scope_ref` rules and drops filtered logs before `CompactLogRecord` materialization. |
| **`distribution.otlp_mmap`** (`input`, `export`, `policies`, `policy_rules`, `otap_grpc`) | Inherently collector-daemon runtime configuration. |

### Category II — In-Process SDK Cooperation Mandatory (Cannot Run Collector-Side)

These features affect **in-process control flow, wire headers sent to remote peers, or process-local instrumentation** before telemetry ever reaches shared memory:

| OTel `1.0` Section / Feature | Why In-Process SDK Execution Is Structurally Mandatory |
| :--- | :--- |
| **`tracer_provider.sampler`** (`parent_based`, `trace_id_ratio_based`, custom head samplers) | Must decide `DROP` / `RECORD_ONLY` / `RECORD_AND_SAMPLE` synchronously inside `Tracer.start_span()` to set W3C `TraceFlags::SAMPLED` on outbound `traceparent` headers and `span.is_recording()` in app code. |
| **`propagator`** (`composite`: `tracecontext`, `baggage`, `b3`, `b3multi`, `jaeger`) | Controls HTTP/RPC header injection/extraction inside the application process; collector never sees app network traffic. |
| **`disabled: true`** | Must short-circuit SDK instrumentation to no-op in-process to avoid app CPU overhead and creating `.otlp` files at all. |
| **`instrumentation/development`** (library-specific toggles, e.g., HTTP header capture, DB statement sanitization) | Configures in-process instrumentation libraries (auto-instrumentation / middleware) that produce telemetry before calling the OTel API. |
| **`resource.detection/development`** (process-local detectors: `process.*`, `service.*`, `host`, language runtime `telemetry.sdk.*`) | Must inspect the application's own PID, executable, runtime version, and container environment — not the collector's process. |
| **`distribution.otlp_mmap.sdk`** (`preset`, `overflow_policy`, per-lane policies, `shed_watermark_pct`, `file_priority`, `codec`) | Governs ring sizing, SPSC/MPSC allocation, and producer backpressure/shedding ([ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md)) inside the producer process. |

### Category III — Dual-Enforceable (Correct Collector-Side, Optional SDK Bandwidth Optimization)

These features are **100% semantically accurate when enforced by `otlp-mmap-collector` alone**, but optionally mirroring them in the SDK reduces shared-memory ring traffic and dictionary growth under heavy noise:

| Feature | Collector-Only Behavior | Optional SDK Mirroring Benefit |
| :--- | :--- | :--- |
| **`logger_configurator` (`minimum_severity`, `enabled`, `trace_based`)** | Drops filtered logs at collector decode (`0` export cost). | Avoids encoding noisy `DEBUG`/`TRACE` logs into the Logs mmap lane at all. |
| **`attribute_limits` (`attribute_value_length_limit`, `attribute_count_limit`)** | Truncates/caps attributes during assembly/export. | Prevents giant attribute strings from hitting `max_frame_size` drops in the mmap ring. |
| **`meter_provider.views` (`drop` & `attribute_keys.included`)** | Drops/filters at `MetricStorage` (`0` allocs warm). | Populates `MetricRef.allowed_attr_key_refs` or suppresses dropped instruments before writing to the Metrics lane. |

---

## Options Considered for Bridging SDK-Relevant Configuration

| Option | Mechanism | Zero SDK Changes on Day 1? | Solves Head Sampling / Propagators? | Multi-Pod DaemonSet Compatibility | Security Posture (`THREAT_MODEL.md`) | Multi-Language Effort |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- |
| **A. Shared YAML / ConfigMap Read by Both SDK & Collector** | Same `otel-config.yaml` (`ConfigMap`) mounted into app pods and collector. Collector enforces Categories I & III; SDK reads only Category II (or delegates to upstream OTel SDK declarative config loader with `otlp_mmap` exporter/provider). | No (needs SDK config hook) | **Yes (100% OTel compliant)** | **High** (Sidecar shares 1 ConfigMap; DaemonSet uses node ConfigMap for collector + per-workload ConfigMap or shared cluster defaults for SDKs) | **Strong** — preserves unidirectional dataflow across `B1` (`App → Collector`); apps cannot alter collector config | Low–Medium (each SDK parses only ~6 Category II keys, or reuses upstream OTel SDK's `OTEL_CONFIG_FILE` loader!) |
| **B. Collector-Only YAML + Minimal SDK (Env / Code)** | Only `otlp-mmap-collector` reads `OTEL_CONFIG_FILE`. SDKs stay minimal and configure sampling/propagators/mmap overflow via existing env vars (`OTEL_TRACES_SAMPLER`, `OTEL_PROPAGATORS`, `OTLP_MMAP_*`) or code. | **Yes** | Partial (via legacy env/code, not unified YAML) | **Highest** (zero coordination with workload pods) | **Strongest** — zero YAML parser surface in app SDKs; strict `B1` separation | **Zero** SDK work |
| **C. Embed SDK Config Metadata in `.otlp` Dictionary v2 / Header** | SDK reads YAML and serializes config (or collector policies) into a new Dictionary v2 entry kind (`kind = 6`) or Header CL3. | No (wire + all 5 SDKs) | No (only pushes App→Collector; still needs SDK to parse YAML first) | Poor (immutable file header; per-pod config conflicts with node ops) | **Dangerous (`TA-1`)** — violates `B1` trust boundary if compromised app can dictate collector endpoints, headers, or disable limits! | High (5 SDKs + wire spec bump) |
| **D. Reverse Control Channel (OpAMP / Collector→SDK Config Push)** | Collector (or OpAMP server) pushes live config updates back to SDKs over UDS/gRPC or a reverse mmap control page. | No (major protocol + all 5 SDKs) | Yes (including live dynamic reload) | High for dynamic fleets | **Complex** — introduces reverse trust boundary (`Collector → App`) and mutable runtime state inside host app processes | Very High (OpAMP agent/client across 5 languages) |

---

## Decision

Adopt a **Two-Stage Hybrid Architecture: Option B First (Immediate Value), Evolving Cleanly into Option A (Shared Declarative Config)**, while **explicitly rejecting Option C** and **deferring Option D (OpAMP)** to a separate future ADR.

### Stage 1 (Immediate — Zero SDK Changes): Option B (Collector-Side OTel `1.0` YAML)
- Ship full [ADR-011](ADR-011-otel-declarative-configuration.md) declarative configuration in `otlp-mmap-collector` first.
- All 5 existing SDKs immediately gain OTel `1.0` Views, Cardinality Limits, Attribute Limits, Exemplar Filters, Logger Configurator, Resource Enrichment, and per-signal OTLP/OTAP Exporters with **zero wire changes and zero SDK updates**.
- Workloads continue configuring in-process Category II settings (`OTEL_TRACES_SAMPLER`, `OTEL_PROPAGATORS`, `OTLP_MMAP_OVERFLOW_POLICY`, etc.) via existing SDK APIs or env vars.
- If a user puts an unsupported head sampler (`trace_id_ratio_based` / `parent_based`) in collector YAML without opt-in post-sampling, `otlp-mmap-collector` fails fast with a clear message pointing to Stage 2 / SDK sampler configuration rather than silently breaking W3C `traceparent` semantics.

### Stage 2 (Unified Config UX): Option A (Shared `otel-config.yaml` / ConfigMap)
- Enable the **same** `file_format: "1.0"` YAML file (e.g., a Kubernetes `ConfigMap` mounted read-only at `/etc/otel/otel-config.yaml` with `OTEL_CONFIG_FILE=/etc/otel/otel-config.yaml`) to configure both the application SDK and `otlp-mmap-collector` cleanly without duplication:
  1. **Strict Ownership Partitioning**:
     - **SDK reads ONLY Category II + optional Category III fast-paths**: `disabled`, `resource` (app identity + local detectors), `propagator`, `tracer_provider.sampler`, `instrumentation/development`, `distribution.otlp_mmap.sdk` (mmap file path, preset, overflow/shedding policies, priority), plus optional pre-mmap optimization hints (`logger_configurator` min severity, `attribute_limits`, `views` `drop` / `attribute_keys`). The SDK **ignores** `readers[*].periodic.exporter` / `processors[*].batch.exporter` (always writing to mmap) and does **not** need a metric aggregation or View engine.
     - **Collector reads Category I + Category III**: `resource` (with `resource_merge_mode`), `attribute_limits`, `meter_provider` (`readers`, `views`, `exemplar_filter`), `tracer_provider` (`limits`, `processors`), `logger_provider` (`limits`, `logger_configurator`, `processors`), and `distribution.otlp_mmap` (input, export, otap, overrides). When running in shared-config mode (`distribution.otlp_mmap.shared_sdk_config: true`), the collector **acknowledges and ignores** SDK-owned `tracer_provider.sampler`, `propagator`, `instrumentation/development`, and `distribution.otlp_mmap.sdk` instead of rejecting them as unsupported!
  2. **Leverage Upstream OTel SDK Declarative Loaders Where Available**:
     - In Java (`opentelemetry-sdk-extension-incubator` / `1.x` declarative config), Go (`otelconf`), Python, Node.js, and Rust, register `otlp-mmap` as a **custom `TracerProvider` / `MeterProvider` / `LoggerProvider` or `Exporter` distribution plugin** so the upstream language SDK handles `file_format: "1.0"` parsing, `${ENV:-default}` substitution, `propagator`, `sampler`, and `instrumentation/development` natively — avoiding maintaining 5 custom YAML parsers!
  3. **DaemonSet vs. Sidecar Topology**:
     - **Native Sidecar (ADR-008)**: Both the app container and `otlp-mmap-collector` sidecar mount the **exact same `ConfigMap`** at `/etc/otel/otel-config.yaml` with `shared_sdk_config: true`. One YAML file configures the entire pod.
     - **Per-Node DaemonSet (ADR-009)**: The node collector mounts a **node-level `ConfigMap`** (with `resource_merge_mode: fill_missing` and optional `distribution.otlp_mmap.overrides` keyed by `service_name` or `subdir`), while each workload Deployment optionally mounts its own **workload `ConfigMap`** (or sets env vars) for app-specific `service.name`, `sampler`, `propagator`, and `distribution.otlp_mmap.sdk` overflow policies.

### Why Option C Is Explicitly Rejected
- **Security Violation (`TA-1` / Boundary `B1`)**: Shared memory is an untrusted boundary (`THREAT_MODEL.md`). Letting an application embed collector export endpoints, headers, or limit overrides inside `.otlp` would let a compromised app exfiltrate data to attacker endpoints (SSRF) or disable cardinality limits (collector OOM).
- **Wrong Control Plane Direction**: Observability platform teams manage export routing, Views, and cardinality ceilings centrally on the collector — they should not have to redeploy or trust application binaries to enforce telemetry governance.
- **Protocol Bloat**: Adding arbitrary nested YAML/config trees to immutable Dictionary v2 would bloat all 5 zero-protobuf SDK wire layers and violate the minimalist binary design of [ADR-005](ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md).
- *(Note: Tiny, fixed, security-bounded per-file **hints** that describe the producer's own ring semantics — like `HAS_FILE_PRIORITY` / `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` in [ADR-010](ADR-010-configurable-overflow-backpressure-and-shedding.md) and `MetricRef.allowed_attr_key_refs` in [ADR-005](ADR-005-dictionary-v2-binary-format-and-memoized-start-time.md) — remain valid strictly because the collector enforces hard caps and pod-level fairness around them.)*

### Why Option D (OpAMP / Dynamic Reload) Is Deferred
- Dynamic runtime reconfiguration (e.g., flipping a pod from `INFO` to `DEBUG` or changing sampling rates without restart) is valuable, especially via **OpenTelemetry OpAMP**.
- However, dynamic reload requires solving two orthogonal problems cleanly: (1) collector-side live hot-reload of `CompiledCollectorConfig` without stalling hot drain loops, and (2) an authenticated, out-of-band OpAMP control plane for SDKs that does **not** weaken the unidirectional `B1` mmap trust boundary.
- Keeping Option A's YAML model identical to OpAMP's `EffectiveConfig` / `RemoteConfig` payload ensures a seamless future ADR-013 for OpAMP hot-reload on top of ADR-011/012.

---

## Consequences

- **Positive**:
  - **Zero-wait delivery (Stage 1 / Option B)**: Collector-side OTel `1.0` config delivers Views, Cardinality Limits, Attribute Limits, Exemplar Filters, Logger Configurator, and per-signal OTLP/OTAP export immediately across all 5 languages with zero SDK or wire changes.
  - **Single-YAML Sidecar UX (Stage 2 / Option A)**: Sidecar pods mount one standard `otel-config.yaml` `ConfigMap` shared by both app and collector (`shared_sdk_config: true`), with zero duplicated config and 100% accurate W3C head sampling and context propagation.
  - **Trust Boundary `B1` Preserved**: Untrusted producer applications can never redirect collector exporters, inject headers, or bypass collector memory ceilings (`TA-1`, `R-06`, `R-07`, `R-12`).
  - **Future OpAMP Compatible**: Using the standard OTel `1.0` schema aligns directly with OpAMP remote configuration payloads for future hot-reload support.
- **Negative**:
  - Until Stage 2 SDK declarative config plugins land, operators using Stage 1 must configure head sampling (`OTEL_TRACES_SAMPLER`), propagators (`OTEL_PROPAGATORS`), and mmap overflow (`OTLP_MMAP_*`) in app env/code alongside the collector's `OTEL_CONFIG_FILE`.
  - In Stage 1 (without SDK mirroring), logs filtered by `logger_configurator` or metrics dropped by a `drop` View still traverse the local mmap ring before being discarded cheaply in `otlp-mmap-collector`. Stage 2 optional SDK mirroring eliminates that ring overhead for extreme-volume workloads.
