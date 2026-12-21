# ADR-013: Automated OpenTelemetry Declarative Configuration Schema Codegen

- **Status**: Accepted & Implemented
- **Date**: 2026-12-20 (Revised 2026-12-21)
- **Related ADRs**: [ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-012](ADR-012-sdk-collector-config-boundary-and-bridging.md)
- **Upstream Schema**: [`open-telemetry/opentelemetry-configuration`](https://github.com/open-telemetry/opentelemetry-configuration) (pinned in [`spec/upstream/opentelemetry-configuration/UPSTREAM_VERSION`](../../spec/upstream/opentelemetry-configuration/UPSTREAM_VERSION))
- **Extension Schema**: [`spec/otlp-mmap-configuration.json`](../../spec/otlp-mmap-configuration.json)

---

## Context

[ADR-011](ADR-011-otel-declarative-configuration.md) adopted **OpenTelemetry Declarative Configuration (`file_format: "1.0"`)** as the primary configuration model for `otlp-mmap-collector`. In the initial implementation, all OpenTelemetry configuration Serde structs (`OtelConfigSchema`, `MeterProviderSchema`, `TracerProviderSchema`, `LoggerProviderSchema`, `ViewSchema`, `SamplerUnionSchema`, etc.) and `otlp-mmap` extension structs (`OtlpMmapDistributionSchema`, `OtapGrpcExporterSchema`, `EntitySchema`, policies) were hand-written in `rust/crates/otlp-mmap-collector/src/config/schema.rs`.

Maintaining configuration schemas by hand in Rust creates recurring engineering risks:

1. **Silent Schema Drift**: Upstream `open-telemetry/opentelemetry-configuration` evolves across `1.x` minor releases (`v1.0.0`, `v1.1.0`, `v1.2.0`, ...) adding new samplers (`AlwaysRecordSampler`), exporter options (`max_request_size`, `max_response_size`), and stable fields (`logger_configurator`). Hand-coded structs quietly lag behind the official JSON Schema.
2. **Incomplete Coverage for Shared SDK Configs (`ADR-012`)**: When operators share a single OTel YAML file between an in-process SDK and `otlp-mmap-collector` (`distribution.otlp_mmap.shared_sdk_config: true`), hand-written structs omit valid upstream sections (such as `propagator`, `instrumentation/development`, `meter_configurator/development`, `tracer_configurator/development`, `composite/development` samplers, or `otlp_http` exporters), requiring ad-hoc `YamlNode` catch-alls or causing false schema rejections.
3. **Divergent Extension Authoring Format**: Hand-maintaining `otlp-mmap`-specific extensions (`otap_grpc`, `resource.entities`, `distribution.otlp_mmap`) in Rust instead of the exact same Draft 2020-12 JSON Schema syntax as upstream makes it harder to validate configs with standard JSON Schema tools or contribute extensions (such as `otap_grpc` or `Entity`) back to the upstream `open-telemetry/opentelemetry-configuration` specification in the future.
4. **Weak Enum Typing**: Hand-written `Option<String>` fields for closed OTel enums (`ExemplarFilter`, `ExporterTemporalityPreference`, `ExporterDefaultHistogramAggregation`, `InstrumentType`, `AttributeType`) defer validation to runtime string matching instead of compile-time exhaustive Rust `match` arms.
5. **Build Reproducibility & Supply-Chain Integrity**: Any codegen solution must preserve **100% offline, deterministic `cargo build --locked`** builds (zero network access during compilation or Docker builds), `#![deny(unsafe_code)]`, and cryptographic provenance for vendored upstream artifacts.

---

## Options Considered

| Option | Upstream Fidelity | Offline & Deterministic Builds | Build / Dependency Footprint | Extension Authoring & Upstreaming (`otap_grpc`, `Entity`, `distribution.otlp_mmap`) | Drift Prevention |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **A. Hand-Maintained `schema.rs`** | Low (manual sync, partial coverage) | Yes | Zero | Rust-only structs; cannot be contributed upstream directly | None |
| **B. `build.rs` Online Fetch + Codegen** | High | **No** (breaks air-gapped / `--locked` / Docker builds; supply-chain risk) | High (HTTP client + codegen in build script) | Harder to inspect generated types in PR diffs | Implicit |
| **C. External Third-Party Codegen Crate (`typify` / `schemafy` / `quicktype`)** | Medium–High (often struggles with Draft 2020-12 `additionalProperties` unions, `YamlNode` scalars, or `minItems: 0` semantics) | Yes (if vendored) | Heavy (dozens of extra crates or Node.js runtime) | Requires post-processing patches for `YamlNode` & `#[serde(flatten)]` | Manual |
| **D. Vendored Upstream JSON Schema + Upstream-Syntax `spec/otlp-mmap-configuration.json` + Lightweight Checked-In Rust Generator (`otlp-config-gen`) + CI Drift Check *(Accepted)*** | **Full** (100% of upstream `opentelemetry_configuration.json` `$defs` + root) | **100% offline & deterministic** (checked-in generated code + SHA-256 checksums) | **Zero new third-party crates** (reuses workspace `anyhow`, `clap`, `serde_json`) | **Unified Draft 2020-12 JSON Schema**: zero hand-written schema structs; extensions ready to contribute upstream | **Automated** (`cargo test` integration test + CI `--check`) |

---

## Decision

Adopt **Option D**: vendor the pinned upstream `open-telemetry/opentelemetry-configuration` JSON Schema alongside cryptographic provenance metadata, author all `otlp-mmap` extensions in [`spec/otlp-mmap-configuration.json`](../../spec/otlp-mmap-configuration.json) using the **exact same JSON Schema Draft 2020-12 syntax as upstream**, generate all Rust configuration schema types into `generated_schema.rs` using a minimal `#![forbid(unsafe_code)]` workspace crate (`otlp-config-gen`), and enforce byte-for-byte sync in both `cargo test` and GitHub Actions CI.

### 1. Vendored Upstream Schema & Provenance (`spec/upstream/opentelemetry-configuration/`)

Every upstream sync stores four files under `spec/upstream/opentelemetry-configuration/`:

- `opentelemetry_configuration.json` — verbatim compiled Draft 2020-12 JSON Schema from the pinned `open-telemetry/opentelemetry-configuration` release tag (initially `v1.0.0`, commit `4351ebd2805746d047a23588f8d3abe89f40f79f`).
- `LICENSE` — verbatim upstream Apache-2.0 license.
- `UPSTREAM_VERSION` — machine-readable `TAG`, `COMMIT`, and `REPO` pin with a `# renovate: datasource=github-tags depName=open-telemetry/opentelemetry-configuration` annotation wired into `.github/renovate.json` so Renovate tracks new upstream tags automatically.
- `SHA256SUMS` — `sha256sum` manifest covering `LICENSE` and `opentelemetry_configuration.json`, verified offline during CI checks.

`cargo build` and `cargo test` **never access the network**.

### 2. Upstream-Compatible Extension Schema (`spec/otlp-mmap-configuration.json`)

All `otlp-mmap`-specific configuration types are authored in [`spec/otlp-mmap-configuration.json`](../../spec/otlp-mmap-configuration.json) using the exact same JSON Schema Draft 2020-12 conventions as upstream (`$defs`, `type`, `properties`, `required`, `minimum`, `maximum`, `additionalProperties`, `oneOf`, and standard relative-URI `$ref` pointers into `upstream/opentelemetry-configuration/opentelemetry_configuration.json#/$defs/...`):

- **New `$defs` ready for future upstream contribution**:
  - `Entity` (collector-declared OpenTelemetry Entities reusing upstream `AttributeNameValue`)
  - `OtapGrpcExporter` and `OtapGrpcMetricExporter` (mirroring upstream `OtlpGrpcExporter` / `OtlpGrpcMetricExporter` and reusing `GrpcTls`, `NameStringValuePair`, `ExporterTemporalityPreference`, and `ExporterDefaultHistogramAggregation`)
  - `OtlpMmapDistribution`, `OtlpMmapInput`, `OtlpMmapExport`, `OtlpMmapPolicy`, `OtlpMmapPolicyLanes`, `OtlpMmapLanePolicy` (reusing upstream `SeverityNumber`), `OtlpMmapPolicyRule`, and `StringOrStringList`
- **Declarative extension-point overlays**:
  - `Distribution.otlp_mmap` -> `#/$defs/OtlpMmapDistribution`
  - `PushMetricExporter.otap_grpc` -> `#/$defs/OtapGrpcMetricExporter`
  - `SpanExporter.otap_grpc` and `LogRecordExporter.otap_grpc` -> `#/$defs/OtapGrpcExporter`
  - `Resource.entities` -> `array` of `#/$defs/Entity`
  - `OtlpGrpcExporter.insecure` and `OtlpGrpcMetricExporter.insecure` -> compatibility alias alongside `tls.insecure` (validated for conflicts in `compiled.rs`)

When `otlp-config-gen` merges `spec/otlp-mmap-configuration.json` onto the vendored upstream schema, it rejects any duplicate property redeclaration — ensuring that if an extension (such as `Entity` or `OtapGrpcExporter`) is later adopted upstream, regenerating immediately flags the redundant local overlay for clean removal.

### 3. Deterministic Rust Generator (`rust/crates/otlp-config-gen`)

`otlp-config-gen` is a `#![forbid(unsafe_code)]`, `publish = false` workspace crate depending solely on existing workspace crates (`anyhow`, `clap`, `serde_json` — zero new third-party dependencies). It merges the upstream and extension Draft 2020-12 JSON Schemas and emits `rustfmt`-native Rust code into `rust/crates/otlp-mmap-collector/src/config/generated_schema.rs` (with `schema.rs` as a thin re-export facade and **zero hand-maintained schema structs**):

1. **Deterministic Ordering**: All `$defs` and struct properties are sorted alphabetically (`BTreeMap`), producing byte-for-byte reproducible output across platforms without requiring an external formatter pass during `--check`.
2. **Strict Unknown-Field Rejection vs. Open Extension Maps**:
   - Closed objects (`"additionalProperties": false`) emit `#[serde(deny_unknown_fields)]`.
   - Open objects and extensible unions (`"additionalProperties": true` or a schema object — including `Distribution`, `PushMetricExporter`, `SpanExporter`, `LogRecordExporter`, `SpanProcessor`, `LogRecordProcessor`, `Sampler`, and root `OpenTelemetryConfiguration`) emit `#[serde(flatten)] pub additional_properties: BTreeMap<String, YamlNode>`.
   - Object properties with a typed `additionalProperties` schema (e.g., `OtlpMmapDistribution.policies`) emit `BTreeMap<String, T>` with `deserialize_map_or_null`.
3. **Single-Key Union Null Tolerance (`minProperties: 1, maxProperties: 1`)**: Nullable union members (e.g., `always_on:`, `drop:`, `batch:`, `otap_grpc:`) use `deserialize_present_or_default` so both `always_on: {}` and YAML null-valued `always_on:` deserialize to `Some(Default::default())` while omitted keys remain `None`.
4. **Automatic `$ref` Cycle Detection**: A DFS over direct (non-`Vec`, non-`BTreeMap`) `$ref` edges detects cycles (e.g., `Sampler <-> ParentBasedSampler`, `ExperimentalComposableSampler <-> ExperimentalComposableParentThresholdSampler`) and automatically boxes cyclic fields (`Box<T>`).
5. **Typed String Enums, Untagged `oneOf` Enums & `YamlNode` Untyped Values**:
   - Closed string enums (`ExemplarFilter`, `ExporterTemporalityPreference`, `ExporterDefaultHistogramAggregation`, `InstrumentType`, `AttributeType`, `OtlpHttpEncoding`, `SpanKind`, etc.) generate typed Rust `enum`s with `#[serde(rename = "...")]` and `const fn as_str(self) -> &'static str`, enabling compile-time exhaustive matching in `compiled.rs`.
   - Top-level `oneOf` `$defs` (e.g., `StringOrStringList`) generate `#[serde(untagged)]` Rust enums.
   - Inline `oneOf` fields (`AttributeNameValue.value`) map to `YamlNode`.
   - Arrays with `"minItems": 0` (e.g., `ExplicitBucketHistogramAggregation.boundaries`) emit `Option<Vec<T>>` to distinguish omitted (use OTel default boundaries) from an explicit empty array `[]`; all other arrays emit `Vec<T>` with `deserialize_vec_or_null`.
   - Non-negative integers (`minimum >= 0` or `exclusiveMinimum >= 0`) map to `u64`; signed integers (e.g., `max_scale` with `minimum: -10`) map to `i64`; numbers map to `f64`.
6. **Minimal Serde Compatibility Rules**:
   - `#[serde(alias = "logger_configurator")]` on `LoggerProvider.logger_configurator/development` (applied only when upstream does not already define a stable `logger_configurator` property).
   - `SeverityNumber` aliased to `YamlNode` so `log_level`, `minimum_severity`, and `min_severity` accept case-insensitive strings, `off` (YAML 1.1 `false`), empty env substitutions, and numeric `0..=24` severities.
   - Fallback-optional `$ref` fields (`exporter` on readers/processors, `stream` on `View`) emitted as `Option<T>` so `default_config.yaml` and partial configs inherit `distribution.otlp_mmap.export.default_*`.

### 4. One-Command Upgrade & Drift Enforcement

- **Upgrade / Sync**: `./scripts/sync_otel_config_schema.sh --tag v1.x.y` clones the pinned upstream tag into a temporary directory, updates `opentelemetry_configuration.json`, `LICENSE`, `UPSTREAM_VERSION`, and `SHA256SUMS`, regenerates `generated_schema.rs` from both upstream and `spec/otlp-mmap-configuration.json`, and verifies `cargo fmt --all -- --check`. Running `./scripts/sync_otel_config_schema.sh` with no flags regenerates locally after editing `spec/otlp-mmap-configuration.json`.
- **Offline Drift Check**:
  1. `./scripts/sync_otel_config_schema.sh --check` verifies `SHA256SUMS`, checks `spec/otlp-mmap-configuration.json`, and runs `otlp-config-gen --check` in CI (`.github/workflows/ci.yml`).
  2. `rust/crates/otlp-config-gen/tests/schema_drift.rs` runs automatically on every `cargo test --workspace` invocation and fails if `generated_schema.rs` differs by a single byte from the vendored upstream + extension JSON Schemas.

---

## Consequences

- **Positive**:
  - **Single JSON Schema authoring format**: both upstream OTel configuration (`spec/upstream/opentelemetry-configuration/opentelemetry_configuration.json`) and `otlp-mmap` extensions (`spec/otlp-mmap-configuration.json`) use standard Draft 2020-12 JSON Schema, eliminating all hand-written Rust schema structs and making future upstream contributions (`otap_grpc`, `Entity`) straightforward.
  - Upgrading to `open-telemetry/opentelemetry-configuration` `v1.1.0`, `v1.2.0`, or future `1.x` releases is a single command followed by reviewing a clean git diff, removing any now-upstreamed local overlays flagged by `otlp-config-gen`, and updating any exhaustive `match` arms flagged by `rustc`.
  - Zero network calls at build time, zero new third-party dependencies in `Cargo.lock`, `#![forbid(unsafe_code)]` in the generator, and `#![deny(unsafe_code)]` in `generated_schema.rs`.
- **Negative**:
  - `generated_schema.rs` covers all 109 upstream `$defs` plus all `otlp-mmap` extension `$defs` (~2,600 lines), including upstream SDK types not executed by `otlp-mmap-collector` (e.g., `ExperimentalInstrumentation`, `PullMetricReader`), requiring `#![allow(dead_code)]` at the top of the generated module.
  - Contributors modifying either `spec/otlp-mmap-configuration.json` or the pinned upstream tag must run `./scripts/sync_otel_config_schema.sh` (enforced automatically by `schema_drift` tests and CI).
