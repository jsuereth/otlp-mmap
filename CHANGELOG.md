# Changelog

All notable user-facing changes to OTLP-MMAP are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Breaking Changes & Upgrade Notes (`v0.2.0` → `v0.3.0`)

- **Kubernetes & Helm default to declarative YAML ConfigMap**: `deploy/k8s/` (Kustomize) and `deploy/helm/otlp-mmap-collector/` (Helm) now mount an OpenTelemetry `1.0` Declarative Configuration `ConfigMap` read-only at `/etc/otlp-mmap/config.yaml` and launch `otlp-mmap-collector` with `--config /etc/otlp-mmap/config.yaml` (with `${ENV:-default}` substitution and automatic rolling restarts on config updates). Migrate custom env-var overrides into `deploy/helm/otlp-mmap-collector/values.yaml` (`collector.views`, `collector.loggerConfigurator`, `collector.config`, or `collector.configYaml`) or a Kustomize overlay for `deploy/k8s/otlp-mmap-collector-config.yaml`.
- **Default SDK Resource attributes & `OTEL_*` env vars across all 5 SDKs**: Rust, Go, Java, Python, and Node.js SDKs now populate `telemetry.sdk.name="otlp-mmap"`, `telemetry.sdk.language`, `telemetry.sdk.version`, and a default `service.name` (`unknown_service:<executable>` or `unknown_service`), and honor `OTEL_RESOURCE_ATTRIBUTES` (with RFC 3986 percent-decoding) and `OTEL_SERVICE_NAME` using standard OpenTelemetry precedence (`SDK defaults < OTEL_RESOURCE_ATTRIBUTES < OTEL_SERVICE_NAME < programmatic attributes`).
- **Rust SDK official OpenTelemetry `0.33.1` traits API**: `otlp-mmap-sdk` now provides `otlp_mmap_sdk::otel::OtlpMmapProvider` (plus `OtlpMmapTracerProvider`, `OtlpMmapMeterProvider`, and `OtlpMmapLoggerProvider`) implementing the official `opentelemetry 0.33.1` traits. The direct `OtlpMmapSdk` API remains available for pre-interned hot-path metric recording, and `SizingPreset` is re-exported directly from `otlp_mmap_sdk`.
- **Asynchronous metric & telemetry semantics**: All five SDKs now propagate the `IS_ASYNCHRONOUS` (`0x04`) flag on observable instruments so `otlp-mmap-collector` omits unobserved async series per cycle, maps async sums to Cumulative under `LowMemory` temporality, and distinguishes sync vs. async instruments in View matching and cardinality limits. Log timestamps, W3C Trace Context Level 2 `TraceFlags` (`RANDOM` bit `0x02` + parent propagation), and `ExemplarFilter::AlwaysOn` traceless/unsampled exemplars now behave consistently across all five SDKs.

### Added

- **OpenTelemetry `1.0` Declarative Configuration**: Added `--config` YAML configuration (`file_format: "1.0"`) for `otlp-mmap-collector` with schema-generated types from the upstream OpenTelemetry Configuration JSON Schema plus `otlp-mmap` extensions, `${ENV:-default}` substitution, pre-compiled zero-allocation Metric Views, Entity-aware resource merging, span/log/metric limits, `LoggerConfigurator` per-scope filtering, and named multi-tenant routing policies.
- **Official OpenTelemetry Rust API (`opentelemetry 0.33.1`)**: Added `otlp_mmap_sdk::otel` (`OtlpMmapProvider`, `OtlpMmapTracerProvider`, `OtlpMmapMeterProvider`, `OtlpMmapLoggerProvider`) supporting full span lifecycles, all sync and async metric instruments, and structured logs.
- **Downstream TLS, mTLS, and Auth for OTLP/gRPC & OTAP**: Added TLS/mTLS (`ca_file`, `cert_file`, `key_file`), redacted static headers, reloadable `bearer_token_file`, and OAuth 2.0 / RFC 8693 STS token exchange authentication to downstream exporters (see [docs/collector-authentication.md](docs/collector-authentication.md)).
- **Collector Self-Observability & Health Probes**: Added a Weaver v2 semantic convention registry generating zero-allocation `otlp_mmap.collector.*` Prometheus metrics, generated telemetry docs ([docs/telemetry/otlp-mmap/metrics.md](docs/telemetry/otlp-mmap/metrics.md)), and an HTTP admin endpoint (`/healthz`, `/readyz`, `/metrics`) integrated with Kubernetes and Helm probes.
- **Python Gunicorn Multi-Worker & Fork Safety**: Added `otlp_mmap_sdk.gunicorn.bind_gunicorn_hooks`, `fork_strategy` (`"noop"` default / `"reopen_per_pid"`), `{pid}` path templating, and automatic stale-worker file cleanup for prefork Python servers.
- **Native `SIGTERM` Drain Grace & `FROM scratch` Runtime Images**: Added `--shutdown-drain-grace-ms` / `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` for clean two-phase collector shutdown without shell `preStop` hooks, and migrated `otlp-mmap-collector`, `otlp-mmap-csi-driver`, `otlp-mmap-demo-rust`, and `otlp-mmap-demo-go` to static `FROM scratch` container images.
- **5-SDK Conformance Suite & Versioned GitHub Pages Docs**: Added the 5-language differential OpenTelemetry SDK equivalence suite (`tests/equivalence/run_all.sh`) with declarative `conformance.yaml` quirk tracking, and serialized GitHub Pages publishing of versioned `/conformance/vX.Y.Z/` and `/telemetry/vX.Y.Z/` snapshots alongside `latest/`.
- **Repeatable Benchmarks & Runtime Metrics Demos**: Added `./demos/run_all_benchmarks.sh` for repeatable single-service, multi-pod node-daemon, and microbenchmark runs with deterministic SVG chart generation, plus standard JVM and Python runtime metrics in comparison demos.

### Changed

- Switched Kubernetes Kustomize (`deploy/k8s/`), Helm (`deploy/helm/otlp-mmap-collector/`), and Kubernetes E2E manifests (`deploy/e2e/k8s/`) to configure `otlp-mmap-collector` via a mounted OpenTelemetry `1.0` Declarative Configuration `ConfigMap` by default.
- Standardized default Resource attributes (`telemetry.sdk.*`, `service.name`) and `OTEL_RESOURCE_ATTRIBUTES` / `OTEL_SERVICE_NAME` resolution across Rust, Go, Java, Python, and Node.js SDKs.
- Overhauled user documentation (`README.md`, `docs/`, architecture SVG) for user-first adoption and expanded `scripts/bump_version.py` parity enforcement across all equivalence runners, lockfiles, `SECURITY.md`, and Weaver telemetry schemas.

### Fixed

- **Collector trace, metric, and export compliance**:
  - Enforced `Span.SetStatus` precedence (`Ok > Error > Unset`) and post-`EndSpan` immutability.
  - Fixed Base2 exponential histogram scaling/boundaries, `NaN`/`±Inf` filtering, negative-value sum suppression, and Delta idle timestamp drift.
  - Fixed asynchronous Sum cumulative-to-delta tracking and wired `IS_ASYNCHRONOUS` (`0x04`) into async series omission, `LowMemory` temporality, View matching, and cardinality limits.
  - Reset exemplars on every export cycle, populated `filtered_attributes`, added `SimpleFixedSize` reservoir support, and enabled traceless/unsampled exemplars under `ExemplarFilter::AlwaysOn`.
  - Guarded gauge timestamp ordering against out-of-order SPSC/MPSC samples and prevented Java `MetricsBatcher` daemon flush tearing during async callback collection.
  - Fixed metric cardinality limit off-by-one overflow and RFC 3986 percent-decoding for `resource.attributes_list`.
  - Enforced OTLP/gRPC retryable status codes, `RetryInfo` jittered backoff, and `PartialSuccess` logging.
- **Cross-SDK parity**:
  - Propagated parent `TraceFlags` verbatim and emitted the W3C Trace Context Level 2 `RANDOM` bit (`0x02`) on newly generated root spans across all five SDKs.
  - Populated unspecified log `Timestamp` and `ObservedTimestamp` consistently across all five SDKs.
  - Captured ambient active `SpanContext` for metric exemplars in the Python SDK.

### Security

- **Rust core & Node.js native memory safety**: Eliminated ABA and torn-read races in `sigbus_guard` (61-bit generation-pinned slot state, `Once` initialization, 4096-slot guard table), tightened page-alignment and relaxed-atomic shared-memory invariants in `otlp-mmap-core`, fixed multi-byte UTF-8 stack-buffer truncation and ring alignment/bounds validation in the Node.js C++20 N-API addon, and added an ASan/UBSan/TSan native sanitizer test suite.
- **Container hardening**: Migrated `otlp-mmap-collector` and `otlp-mmap-csi-driver` to static zero-shell `FROM scratch` images running non-root by default (`USER 10001:10001`).
- **Dependency vulnerability updates**: Upgraded `golang.org/x/net` to `v0.65.0` in the Go equivalence runner (`CVE-2026-97044`), upgraded `yaml` to `2.8.3` in the Node.js equivalence runner (`CVE-2026-33532`), and resolved Trivy security findings.

## [0.2.0] - 2026-12-12

Initial release of the OTLP-MMAP v2 shared-memory wire protocol, collector, Kubernetes CSI driver, and five language SDKs:

- **Wire format & core (`otlp-mmap-core`)**: Lock-free hybrid SPSC + MPSC shared-memory ring buffers, binary Dictionary v2, crash-immediate Codec `0x01` traces/logs, columnar SoA Codec `0x02` metrics, `SIGBUS` fault isolation, and configurable per-lane overflow/shedding policies.
- **Collector (`otlp-mmap-collector`)**: Multi-file shared-memory Rust collector with zero-allocation steady-state metric aggregation and both **OTAP (OpenTelemetry with Apache Arrow)** and **OTLP/gRPC** downstream export.
- **Kubernetes deployment**: Per-node DaemonSet + `otlp-mmap-csi-driver` (`mmap-collector.otlp.io`) ephemeral shared-memory CSI plugin (Helm chart and Kustomize manifests) alongside native-sidecar deployment support.
- **Polyglot SDKs**: Producer SDKs for **Rust**, **Go** (pure Go, zero `cgo`), **Java 25** (FFM `MemorySegment`), **Python** (PyO3 wheels), and **Node.js 24** (C++20 N-API + TypeScript).
- **GitHub-only distribution**: Automated release workflow publishing GHCR container images, GitHub Release archives + `SHA256SUMS.txt`, GitHub Pages static Maven and PEP 503 Python indexes, and Go module tags (`sdk/go/v0.2.0`).

[Unreleased]: https://github.com/jsuereth/otlp-mmap/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/jsuereth/otlp-mmap/releases/tag/v0.2.0
