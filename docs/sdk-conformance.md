# OpenTelemetry SDK Conformance

OTLP-MMAP verifies end-to-end OpenTelemetry specification compliance across all five SDKs (**Go, Java, Python, Node.js, and Rust**) by running an identical suite of **45 scenarios across 8 test suites (Suites A–H)** against both each language's official OpenTelemetry SDK and the corresponding OTLP-MMAP SDK paired with `otlp-mmap-collector`.

Each scenario exercises the standard OpenTelemetry APIs (`TracerProvider`, `MeterProvider`, and `LoggerProvider`) along with OpenTelemetry Declarative Configuration (`file_format: "1.0"`), then compares normalized OTLP output alongside normative OpenTelemetry specification assertions.

## Live Conformance Dashboard & Reports

Conformance results, the visual matrix, upstream reference SDK quirks, pending features, and side-by-side normalized OTLP JSON diff reports are automatically regenerated on every push to `main` (published under `/conformance/latest/`) and snapshotted on every release tag (`/conformance/vX.Y.Z/`):

[![OTLP-MMAP OpenTelemetry SDK Conformance Matrix](https://jsuereth.github.io/otlp-mmap/conformance/latest/sdk-conformance-matrix.svg)](https://jsuereth.github.io/otlp-mmap/conformance/)

- **All Versions (latest & releases)**: [https://jsuereth.github.io/otlp-mmap/conformance/](https://jsuereth.github.io/otlp-mmap/conformance/)
- **Combined 5-SDK Conformance Dashboard (`main`)**: [https://jsuereth.github.io/otlp-mmap/conformance/latest/](https://jsuereth.github.io/otlp-mmap/conformance/latest/)
- **Per-Language Interactive Diff Reports (`main`)**:
  - [Go Report](https://jsuereth.github.io/otlp-mmap/conformance/latest/go.html)
  - [Java Report](https://jsuereth.github.io/otlp-mmap/conformance/latest/java.html)
  - [Python Report](https://jsuereth.github.io/otlp-mmap/conformance/latest/python.html)
  - [Node.js Report](https://jsuereth.github.io/otlp-mmap/conformance/latest/nodejs.html)
  - [Rust Report](https://jsuereth.github.io/otlp-mmap/conformance/latest/rust.html)

## Test Suites (Suites A–H)

| Suite | Coverage Area |
| :---: | :--- |
| **A** | Resource attributes, Entities (`entity_refs`), multi-scope identity, and config environment substitution |
| **B** | Traces API & SDK semantics: span hierarchy, kinds, `TraceState`, remote parents, mutations, `SetStatus` precedence, post-`End()` immutability, span limits, sampling boundaries, and batch drain |
| **C** | Metrics instruments & aggregations: sync `Counter`, `UpDownCounter`, `Gauge`, `ExplicitBucketHistogram`, `Base2ExponentialBucketHistogram`, async observables, and attribute edge cases |
| **D** | Metric temporalities & multi-cycle lifecycle (`Cumulative`, `Delta`, `LowMemory`) |
| **E** | Metric Views & cardinality protection: selectors, globs, renaming, drop/fan-out, attribute filtering, aggregation overrides, and cardinality overflow |
| **F** | Exemplars: `trace_based` / `always_off` / `always_on` filters, `filtered_attributes`, per-aggregation reservoir sizing, and unconditional reset on export |
| **G** | Logs API, `AnyValue` bodies, trace-correlated logs, `LoggerConfigurator` filtering, and log attribute limits |
| **H** | Collector configuration extensions: `disabled: true`, OTAP/gRPC transport parity, and named multi-file policies |

## Understanding Result Categories

Under RFC 2119, **only `MUST` / `MUST NOT` / `REQUIRED` / `SHALL` requirements determine OpenTelemetry specification compliance**; `SHOULD`, `MAY`, and unspecified behaviors are optional behavioral differences and are never treated as compliance failures.

- **Pass**: OTLP-MMAP output matches the language's official OpenTelemetry SDK after canonical normalization and satisfies all normative OpenTelemetry `MUST` specification assertions.
- **Pass (SDK Quirk)**: OTLP-MMAP satisfies 100% of normative OpenTelemetry `MUST` specification assertions, and every difference against the official reference SDK is verified as either an **Upstream SDK Spec Violation** (the reference SDK violates an unconditional or triggered conditional OpenTelemetry `MUST` / `MUST NOT` requirement that OTLP-MMAP obeys) or a **Spec SHOULD / Optional** behavioral difference (a non-compliance divergence where the specification uses `SHOULD`, `MAY`, `[Optional]`, or leaves behavior unspecified — such as event eviction order, default exemplar reservoir sizing, negative histogram `sum`, `NaN`/`±Inf` handling, optional `Span.flags` bits, or case-sensitive wildcard View globbing). Quirks never mask normative violations or runtime errors.
- **Pending**: Tracked OpenTelemetry `MUST` features that are not yet implemented in `otlp-mmap-collector`, each linked to a GitHub issue until completed.
- **Fail**: An unexpected semantic divergence, normative specification violation, or runtime error. Active scenarios must have zero failures.

All tracked pending features and verified upstream reference SDK quirks are maintained declaratively in [`tests/equivalence/conformance.yaml`](../tests/equivalence/conformance.yaml), which drives both test evaluation and the tables published on GitHub Pages.

## Running Conformance Tests Locally

Run the multi-language equivalence suite locally and generate the full interactive HTML dashboard and SVG matrix with a single command:

```bash
# Run all 5 languages (Go, Java, Python, Node.js, Rust)
./tests/equivalence/run_all.sh

# Run a subset of languages
./tests/equivalence/run_all.sh --languages go,rust
```

Generated interactive HTML reports and `sdk-conformance-matrix.svg` are written to `target/equivalence-reports/site/index.html` by default (override with `--out-dir <path>`). Open `index.html` in any browser to inspect side-by-side normalized OTLP JSON diffs and filter scenarios or upstream SDK quirks.
