# Contributing to OTLP-MMAP

Contributions, bug reports, protocol reviews, and benchmarks are welcome via GitHub Issues and Pull Requests.

## Before You Start

- **Protocol changes**: [`spec/OTLP_MMAP_SPEC.md`](spec/OTLP_MMAP_SPEC.md) and [`spec/CONFORMANCE_VECTORS.md`](spec/CONFORMANCE_VECTORS.md) are the source of truth for the binary wire format. Update the specification and conformance vectors before changing any encoding or memory layout, and keep all five language SDKs in parity.
- **Documentation**: User-facing guides live in `README.md` and `docs/`. Engineering specifications, ADRs, and threat models live in `spec/` and `design/`.
- **Contributors**: See the [GitHub Contributors graph](https://github.com/jsuereth/otlp-mmap/graphs/contributors) for everyone who has contributed to OTLP-MMAP.

## Local Build & Verification Commands

Before opening a pull request, run the checks for the components you modified:

### Rust (`otlp-mmap-core`, `otlp-mmap-collector`, `otlp-mmap-csi-driver`, `otlp-mmap-sdk`)

```bash
cd rust \
  && cargo fmt --all -- --check \
  && CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings \
  && CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked
```

### Java SDK (Maven, JDK 25)

```bash
cd sdk/java && mvn -B test
```

### Go SDK (Go 1.26+, race detector enabled)

```bash
cd sdk/go && test -z "$(gofmt -l .)" && go vet ./... && go test -race -count=1 ./...
```

### Python SDK (containerized pytest)

```bash
docker build --target test -f sdk/python/Dockerfile -t otlp-mmap-demo-python:test . \
  && docker run --rm --entrypoint python otlp-mmap-demo-python:test -m pytest -v /app/sdk/python/tests
```

### Node.js SDK (Node.js 24, C++20 N-API + TypeScript)

```bash
cd sdk/nodejs && npm ci --ignore-scripts && npm run build && npm test
```

To run the standalone C++20 AddressSanitizer + UndefinedBehaviorSanitizer and ThreadSanitizer suite against the native ring/codec headers:

```bash
cd sdk/nodejs && npm run test:sanitizers
```

### Rust Memory Sanitizers (Nightly)

To run `otlp-mmap-core` tests under Rust nightly AddressSanitizer (Linux x86_64):

```bash
cd rust && RUSTFLAGS="-Zsanitizer=address" ASAN_OPTIONS="detect_leaks=0:handle_sigbus=0" \
  cargo +nightly test --target x86_64-unknown-linux-gnu -p otlp-mmap-core --locked
```

(`handle_sigbus=0` allows `otlp-mmap-core`'s own `SIGBUS` quarantine guard tests to receive `SIGBUS` directly.) Pure-logic protocol tests (TLV, codecs, layout) can also be run under Miri once installed (`rustup +nightly component add miri`), while tests using Linux `mmap`, `futex`, or `sigaction` syscalls require OS-level sanitizers (`-Zsanitizer=address`, or `-Zsanitizer=thread` with `-Zbuild-std` + `rust-src`).

### Kubernetes Manifests, OTel Schema Sync & Version Parity

```bash
kubectl kustomize deploy/k8s/ >/dev/null
kubectl kustomize deploy/e2e/k8s/ >/dev/null
python3 scripts/bump_version.py --check
./scripts/sync_otel_config_schema.sh --check
./scripts/sync_telemetry_schema.sh --check
```

To upgrade the pinned upstream `open-telemetry/opentelemetry-configuration` JSON Schema or regenerate `rust/crates/otlp-mmap-collector/src/config/generated_schema.rs` after editing `spec/otlp-mmap-configuration.json`:

```bash
# Regenerate from vendored upstream schema + spec/otlp-mmap-configuration.json
./scripts/sync_otel_config_schema.sh

# Sync a new pinned upstream tag and regenerate
./scripts/sync_otel_config_schema.sh --tag v1.0.0
```

To update collector self-observability metrics or attributes in `spec/telemetry/registry/` (OpenTelemetry Weaver v2 schema), regenerate `rust/crates/otlp-mmap-collector/src/observability_generated.rs` and `docs/telemetry/`, or preview the HTML reference page:

```bash
# Validate Weaver v2 policies and regenerate Rust code + Markdown docs
./scripts/sync_telemetry_schema.sh

# Verify zero drift (uses local `weaver` or falls back to `otel/weaver` Docker image)
./scripts/sync_telemetry_schema.sh --check

# Render the static HTML telemetry reference site locally
./scripts/sync_telemetry_schema.sh --html-out /tmp/otlp-mmap-telemetry-html
```

### End-to-End Verification Suites

```bash
# Automated Docker chaos E2E (5-language interop, SIGKILL survival, collector restart, futex wakeup)
./deploy/e2e/test_docker_e2e.sh

# Automated Kubernetes native-sidecar E2E (kind or ephemeral k3s)
./deploy/e2e/test_k8s_e2e.sh
```

### Reproducing & Refreshing Performance Benchmarks

Use `./demos/run_all_benchmarks.sh` to run the Docker and microbenchmark suites and deterministically regenerate all SVG charts under `demos/vs-pure-sdk/charts/` and `demos/node-daemon/charts/`:

```bash
# Run all suites (vs-pure-sdk + node-daemon + Rust collector Criterion microbenchmarks) and refresh all SVGs:
./demos/run_all_benchmarks.sh

# Run a single suite (all | vs-pure-sdk | node-daemon | micro):
./demos/run_all_benchmarks.sh --suite vs-pure-sdk
./demos/run_all_benchmarks.sh --suite node-daemon --skip-build
./demos/run_all_benchmarks.sh --suite micro

# Deterministically regenerate all SVG charts from existing results.json files without running Docker load tests:
./demos/run_all_benchmarks.sh --charts-only
```

Run benchmarks on an otherwise idle host so CPU measurements reflect steady-state behavior. After running the `micro` suite, you can reclaim local disk space with `rm -rf rust/target`.

## Security, Releasing & License

- **Security**: See [`SECURITY.md`](SECURITY.md) for supported versions and private vulnerability reporting.
- **Releasing**: See [`RELEASING.md`](RELEASING.md) for version bumps (`scripts/bump_version.py`) and cutting or verifying releases.
- **License**: All contributions are licensed under the **Apache License, Version 2.0** — see [`LICENSE.md`](LICENSE.md).
