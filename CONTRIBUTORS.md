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

### Kubernetes Manifests & Version Parity

```bash
kubectl kustomize deploy/k8s/ >/dev/null
kubectl kustomize deploy/e2e/k8s/ >/dev/null
python3 scripts/bump_version.py --check
```

### End-to-End Verification Suites

```bash
# Automated Docker chaos E2E (5-language interop, SIGKILL survival, collector restart, futex wakeup)
./deploy/e2e/test_docker_e2e.sh

# Automated Kubernetes native-sidecar E2E (kind or ephemeral k3s)
./deploy/e2e/test_k8s_e2e.sh
```

## Security, Releasing & License

- **Security**: See [`SECURITY.md`](SECURITY.md) for supported versions and private vulnerability reporting.
- **Releasing**: See [`RELEASING.md`](RELEASING.md) for version bumps (`scripts/bump_version.py`) and cutting or verifying releases.
- **License**: All contributions are licensed under the **Apache License, Version 2.0** — see [`LICENSE.md`](LICENSE.md).
