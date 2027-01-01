# OpenTelemetry SDK Conformance

OTLP-MMAP verifies end-to-end [OpenTelemetry Specification](https://github.com/open-telemetry/opentelemetry-specification) compliance across all five language SDKs (**Go, Java, Python, Node.js, and Rust**) using differential conformance testing.

Each test runs an identical workload across **45 scenarios in 8 test suites (Suites A–H)** against both the language's official OpenTelemetry SDK and the OTLP-MMAP SDK paired with `otlp-mmap-collector`. Both runs use standard OpenTelemetry APIs (`TracerProvider`, `MeterProvider`, `LoggerProvider`) and OpenTelemetry Declarative Configuration (`file_format: "1.0"`), then compare normalized OTLP output alongside normative OpenTelemetry specification assertions.

## Live Conformance Dashboard & Reports

The conformance matrix, side-by-side normalized OTLP JSON diffs, upstream reference SDK quirks, and tracked pending features are regenerated on every push to `main` (`/conformance/latest/`) and archived for each release (`/conformance/vX.Y.Z/`):

[![OTLP-MMAP OpenTelemetry SDK Conformance Matrix](https://jsuereth.github.io/otlp-mmap/conformance/latest/sdk-conformance-matrix.svg)](https://jsuereth.github.io/otlp-mmap/conformance/)

- **All Versions (latest & releases)**: [OTLP-MMAP Conformance Portal](https://jsuereth.github.io/otlp-mmap/conformance/)
- **Combined 5-SDK Dashboard (`main`)**: [Latest Combined Conformance Dashboard](https://jsuereth.github.io/otlp-mmap/conformance/latest/)
- **Per-Language Interactive Diff Reports (`main`)**:
  [Go](https://jsuereth.github.io/otlp-mmap/conformance/latest/go.html) ·
  [Java](https://jsuereth.github.io/otlp-mmap/conformance/latest/java.html) ·
  [Python](https://jsuereth.github.io/otlp-mmap/conformance/latest/python.html) ·
  [Node.js](https://jsuereth.github.io/otlp-mmap/conformance/latest/nodejs.html) ·
  [Rust](https://jsuereth.github.io/otlp-mmap/conformance/latest/rust.html)

## Test Suites (Suites A–H)

Each suite below links directly to its scenario definitions in [`spec/SDK_EQUIVALENCE_TEST_SPEC.md`](../spec/SDK_EQUIVALENCE_TEST_SPEC.md):

| Suite | Scenarios | What It Verifies |
| :---: | :---: | :--- |
| [**A**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-a-resource-entities--instrumentation-scope-5-cases--7-runnable-ids) | 7 | Resource attributes, Entities (`entity_refs`), multi-scope identity, and declarative config environment variable substitution |
| [**B**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-b-traces-api--sdk-semantics-7-cases--9-runnable-ids) | 9 | Traces API and SDK semantics: span hierarchy, kinds, `TraceState`, remote parents, events/links/exceptions, `SetStatus` precedence, post-`End()` immutability, span limits, sampling boundaries, and batch drain |
| [**C**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-c-metrics-instruments--aggregations-8-cases) | 8 | All 7 sync and async metric instruments (`Counter`, `UpDownCounter`, `Gauge`, `Histogram`, `Base2ExponentialBucketHistogram`, and observables), non-finite inputs, and attribute edge cases |
| [**D**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-d-metric-temporalities--multi-cycle-lifecycle-3-cases) | 3 | Metric temporalities (`Cumulative`, `Delta`, and `LowMemory`) and `start_time` / state lifecycles across multiple collection cycles |
| [**E**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-e-metric-views--cardinality-protection-5-cases) | 5 | Metric Views (selectors, wildcards, renaming, dropping, fan-out, attribute filtering, aggregation overrides) and cardinality overflow protection |
| [**F**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-f-exemplars-4-cases--6-runnable-ids) | 6 | Exemplar filters (`trace_based`, `always_off`, `always_on`), `filtered_attributes` preservation, per-aggregation reservoir sizing, and reset on export |
| [**G**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-g-logs-api-sdk--loggerconfigurator-4-cases) | 4 | Logs API, rich `AnyValue` log bodies, trace-correlated logs, `LoggerConfigurator` filtering, and log attribute limits |
| [**H**](../spec/SDK_EQUIVALENCE_TEST_SPEC.md#suite-h-collector-config-extensions--transport-parity-2-cases--3-runnable-ids) | 3 | Collector configuration extensions: `disabled: true`, OpenTelemetry Arrow Protocol (OTAP/gRPC) transport parity, and named multi-file policies |

## Understanding Result Categories

Under [RFC 2119](https://datatracker.ietf.org/doc/html/rfc2119), **only `MUST`, `MUST NOT`, `REQUIRED`, and `SHALL` requirements determine OpenTelemetry specification compliance**. `SHOULD`, `MAY`, `[Optional]`, and unspecified behaviors are optional behavioral differences and are never treated as compliance failures.

| Result | Meaning |
| :--- | :--- |
| **Pass** | OTLP-MMAP output matches the language's official OpenTelemetry SDK after canonical normalization and satisfies all normative OpenTelemetry `MUST` assertions. |
| **Pass (SDK Quirk)** | OTLP-MMAP satisfies 100% of normative OpenTelemetry `MUST` assertions, and every remaining diff against the official reference SDK is verified in [`conformance.yaml`](../tests/equivalence/conformance.yaml) as one of two categories:<br>• **Upstream SDK Spec Violation**: the official reference SDK violates an OpenTelemetry `MUST` requirement that OTLP-MMAP obeys.<br>• **Spec `SHOULD` / Optional**: a legitimate non-compliance behavioral choice where the spec uses `SHOULD`, `MAY`, `[Optional]`, or leaves behavior unspecified (such as event eviction order, default exemplar reservoir size, negative histogram `sum`, `NaN`/`±Inf` handling, optional `Span.flags` bits, or case-sensitive wildcard View globbing).<br>Quirks never mask normative violations or runtime errors. |
| **Pending** | A tracked OpenTelemetry `MUST` feature not yet implemented in OTLP-MMAP, linked to an open GitHub issue until completed. |
| **Fail** | An unexpected semantic divergence, normative `MUST` violation, or runtime error. Active scenarios must have zero failures. |

All tracked pending features and verified upstream SDK quirks are maintained declaratively in [`tests/equivalence/conformance.yaml`](../tests/equivalence/conformance.yaml), which drives both test evaluation and the GitHub Pages reports.

## Running Conformance Tests Locally

Run the multi-language equivalence suite locally and generate the interactive HTML dashboard and SVG matrix with one command:

```bash
# Run all 5 languages (Go, Java, Python, Node.js, Rust)
./tests/equivalence/run_all.sh

# Run a subset of languages
./tests/equivalence/run_all.sh --languages go,rust
```

Generated reports and `sdk-conformance-matrix.svg` are written to `target/equivalence-reports/site/index.html` by default (override with `--out-dir <path>`). Open `index.html` in a browser to inspect side-by-side normalized OTLP JSON diffs and filter scenarios or upstream SDK quirks.
