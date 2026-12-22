# ADR-014: OpenTelemetry Weaver v2 Schema-Driven Collector Self-Observability

- **Status**: Accepted & Implemented
- **Date**: 2026-12-22
- **Related ADRs**: [ADR-011](ADR-011-otel-declarative-configuration.md), [ADR-013](ADR-013-otel-config-schema-codegen.md)
- **Registry**: [`spec/telemetry/registry/`](../../spec/telemetry/registry/)
- **Templates**: [`spec/telemetry/templates/registry/`](../../spec/telemetry/templates/registry/)
- **Upstream Policy & Doc Packages**: [`open-telemetry/opentelemetry-weaver-packages`](https://github.com/open-telemetry/opentelemetry-weaver-packages) (pinned commit `2e7e817c916170854a6ff3239bc2aa60b70b5dc2`, Weaver `v0.29.0`)

---

## Context

`otlp-mmap-collector` exposes self-observability metrics (`/metrics`) and Kubernetes health probes (`/healthz`, `/readyz`) via an opt-in lightweight HTTP/1.1 admin listener configured under `distribution.otlp_mmap.admin`.

Hand-coding Prometheus metric names, `# HELP` strings, `# TYPE` declarations, label keys/values, and Markdown reference tables directly in Rust and prose creates three recurring problems:

1. **Specification & Doc Drift**: Metric descriptions, enum values, units, and labels in `docs/` silently diverge from what `render_prometheus()` actually emits at runtime.
2. **Ad-Hoc Naming**: Without automated OpenTelemetry semantic convention policy enforcement, metric names, attribute namespaces, UCUM units, and stability annotations drift away from OTel conventions.
3. **Code Duplication & Hot-Path Risk**: Manually wiring lock-free `AtomicU64` arrays and Prometheus `0.0.4` serialization is repetitive and error-prone, while pulling in a heavy runtime metrics SDK would bloat `Cargo.lock` or jeopardize `otlp-mmap-collector`'s `0.00` steady-state heap allocation guarantee (`zero_alloc_audit`).

---

## Decision

Adopt **OpenTelemetry Weaver (v2 schema)** as the single source of truth for all `otlp-mmap-collector` self-observability telemetry, following the same checked-in, offline-build, drift-enforced philosophy established by [ADR-013](ADR-013-otel-config-schema-codegen.md).

### 1. Weaver v2 Semantic Convention Registry (`spec/telemetry/`)

- `spec/telemetry/.weaver.toml` configures acronyms (`OTLP`, `OTAP`, `MMAP`, `SIGBUS`, `HTTP`, `gRPC`) and `namespace_mapping` (`otlp_mmap = "OTLP-MMAP"`) for documentation titles.
- `spec/telemetry/registry/manifest.yaml` (`file_format: definition_manifest/2.0`) declares the `otlp_mmap` registry and schema URL (`https://jsuereth.github.io/otlp-mmap/schemas/0.2.0`).
- `spec/telemetry/registry/attributes.yaml` (`file_format: definition/2`) defines all closed-enum collector attributes (`otlp_mmap.signal`, `otlp_mmap.export.protocol`, `otlp_mmap.export.status`, `otlp_mmap.quarantine.reason`).
- `spec/telemetry/registry/metrics.yaml` (`file_format: definition/2`) defines all 10 collector metrics (`otlp_mmap.collector.*`) with OTel dotted names, UCUM units (`{file}`, `{frame}`, `{wait}`, `{batch}`, `{retry}`, `s`), instrument types (`gauge`, `counter`, `histogram`), `stability: development`, `requirement_level: recommended`, required attribute references, operator-focused `note` guidance, and histogram bucket annotations (`annotations.prometheus.buckets`).
- Every check validates the registry against pinned upstream Rego policies from `open-telemetry/opentelemetry-weaver-packages`:
  - `policies/check/naming_conventions`
  - `policies/check/stability`

### 2. Deterministic OTel-to-Prometheus Mapping

Following the OpenTelemetry Prometheus & OpenMetrics Compatibility Specification, both Rust codegen and HTML documentation derive Prometheus `0.0.4` names and labels deterministically from the Weaver v2 registry:

- Metric names replace `.` with `_`, append `_seconds` when `unit == "s"`, and append `_total` when `instrument == "counter"` (e.g., `otlp_mmap.collector.export.duration` -> `otlp_mmap_collector_export_duration_seconds`; `otlp_mmap.collector.export.batches` -> `otlp_mmap_collector_export_batches_total`).
- Attribute keys replace `.` with `_` (e.g., `otlp_mmap.signal` -> `otlp_mmap_signal`, `otlp_mmap.export.protocol` -> `otlp_mmap_export_protocol`, `otlp_mmap.export.status` -> `otlp_mmap_export_status`, `otlp_mmap.quarantine.reason` -> `otlp_mmap_quarantine_reason`).
- Zero hardcoded metric names, `# HELP` strings, `# TYPE` declarations, or label values exist in hand-written Rust.

### 3. Zero-Allocation Rust Codegen (`observability_generated.rs`)

`spec/telemetry/templates/registry/rust/` (`weaver.yaml` + `observability_generated.rs.j2`) generates `rust/crates/otlp-mmap-collector/src/observability_generated.rs`:

- `#![deny(unsafe_code)]` and natively `rustfmt --edition 2024`-clean output.
- Generated `attribute_keys`, `metric_names`, `prometheus_names`, and `ALL_METRICS: &[MetricDescriptor]` constants.
- Generated `#[repr(usize)]` typed enums (`OtlpMmapSignal`, `OtlpMmapExportProtocol`, `OtlpMmapExportStatus`, `OtlpMmapQuarantineReason`) with `ALL`, `COUNT`, `index()`, and `as_str()`.
- Generated `#[repr(transparent)]` zero-overhead storage primitives (`AtomicGaugeSeries<N>`, `AtomicCounterSeries<N>`, `DurationHistogramSeries<N, B>`) and per-metric named wrapper structs (`ActiveFilesGauge`, `ExportBatchesCounter`, `ExportDurationHistogram`, etc.) whose flat backing arrays are pre-sized at compile time via `const CARDINALITY: usize` computed directly from each metric's required enum attributes (`pub const fn new()`, `Ordering::Relaxed`) — preserving **0.00 steady-state heap allocations** verified by `cargo test --release --test zero_alloc_audit --locked`.
- Generated `CollectorMetrics` struct with single-line typed fields (`pub active_files: ActiveFilesGauge`, `pub export_batches: ExportBatchesCounter`, etc.) and `CollectorMetrics::render_prometheus(&self) -> String` delegating cleanly to each generated metric wrapper's `write_prometheus(&mut out)`.
- `rust/crates/otlp-mmap-collector/src/observability.rs` remains a thin module owning only the bounded HTTP/1.1 admin server (`/healthz`, `/readyz`, `/metrics`), `HealthState`, `CollectorObservability`, and small wire/protocol enum conversions (`From<ExportProtocol>`, `from_signal_kind`, `from_ok`).

### 4. Generated Documentation & Drift Enforcement

- **Checked-in Markdown docs (`docs/telemetry/`)**: Generated via pinned `open-telemetry/opentelemetry-weaver-packages` (`templates/docs` `markdown` target with `--param registry_base_url=/docs/telemetry`), producing `docs/telemetry/README.md`, `docs/telemetry/otlp-mmap/README.md`, and `docs/telemetry/otlp-mmap/metrics.md`. Linked from `docs/deploying-the-collector.md` and `docs/README.md`.
- **One-command sync & drift check (`scripts/sync_telemetry_schema.sh`)**:
  - Uses native `weaver` when installed on `PATH` (e.g., in GitHub Actions via pinned `open-telemetry/weaver/.github/actions/setup-weaver@b53b64a67a6e6f452046471ccfc117d8f6db416b # v0.29.0`) and falls back automatically to `docker run otel/weaver:v0.29.0` for local contributor ergonomics.
  - `./scripts/sync_telemetry_schema.sh` checks policies and regenerates `observability_generated.rs` and `docs/telemetry/`.
  - `./scripts/sync_telemetry_schema.sh --check` runs in `.github/workflows/ci.yml` (`telemetry-schema` job) and fails if generated Rust code OR generated Markdown docs diverge by a single byte from committed files.
  - `./scripts/sync_telemetry_schema.sh --html-out <dir>` renders the self-contained static HTML reference site (`index.html`) directly from `spec/telemetry/templates/registry/html/`.

### 5. GitHub Pages Publishing Architecture (`/telemetry/`)

GitHub Pages deploys a single `_site/` artifact per repository (`github-pages` environment), assembled by `.github/scripts/build_gh_pages_index.py` across `/`, `/maven/`, `/pypi/`, `/conformance/`, and `/telemetry/`.

To keep all subpaths intact across independent workflow deploys without clobbering each other:

1. **Weaver HTML reference generation**: `spec/telemetry/templates/registry/html/` renders a self-contained, zero-external-dependency HTML reference page (`index.html`) with live metric filtering, OTel-to-Prometheus name mapping, histogram bucket tables, and attribute enum references.
2. **Unified GitHub Pages builder (`.github/scripts/build_gh_pages_index.py`)**:
   - Supports `--telemetry-dir` (copies rendered `/telemetry/` files into `_site/telemetry/` and renders a **Collector Self-Observability Telemetry** navigation link and section on `/index.html`) and `--preserve-live-telemetry` (best-effort downloads existing live `/telemetry/index.html` when another workflow deploys Pages).
3. **Coordinated cross-workflow publishing**:
   - `.github/workflows/telemetry-docs.yml` runs on pushes to `main` touching `spec/telemetry/**`, `docs/telemetry/**`, `observability_generated.rs`, `scripts/sync_telemetry_schema.sh`, or Pages build scripts (plus `workflow_dispatch`): validates policies & zero drift, renders `_telemetry_site/index.html`, runs `build_gh_pages_index.py --telemetry-dir ... --preserve-live-conformance`, and deploys `_site/` to GitHub Pages.
   - `.github/workflows/conformance.yml` and `.github/workflows/release.yml` both pass `--preserve-live-telemetry` to `build_gh_pages_index.py` so conformance and release deploys never clobber `/telemetry/`.
   - `.github/workflows/ci.yml` (`telemetry-schema` job) validates policies, asserts zero Rust/Markdown drift, builds `_telemetry_site/index.html`, and uploads the `telemetry-docs-html` preview artifact on every PR.

---

## Consequences

- **Positive**:
  - Single Weaver v2 source of truth eliminates drift between collector implementation, Prometheus exposition, Markdown docs, and HTML reference pages.
  - Upstream OpenTelemetry Rego policies (`naming_conventions`, `stability`) enforce OTel compliance automatically on every PR.
  - Preserves 100% offline `cargo build --locked` builds, zero new Rust dependencies, `#![deny(unsafe_code)]`, and `0.00` steady-state heap allocations.
- **Negative**:
  - Contributors modifying `spec/telemetry/registry/` must run `./scripts/sync_telemetry_schema.sh` (requiring either `weaver` or Docker locally; enforced automatically by CI).
  - Prometheus labels follow the OTel specification (`otlp_mmap_signal`, `otlp_mmap_export_protocol`, `otlp_mmap_export_status`, `otlp_mmap_quarantine_reason`) rather than unprefixed short labels.
