# Releasing OTLP-MMAP

OTLP-MMAP publishes all release artifacts through GitHub alone (GitHub Releases, GitHub Container Registry, GitHub Pages, and git tags) so consumers can install every SDK and container image without external registry accounts or authentication tokens.

See [`design/PUBLISHING_PLAN.md`](design/PUBLISHING_PLAN.md) for the packaging layout and design rationale.

## Single-Source-of-Truth Version Bump

The canonical release version lives in the root [`VERSION`](VERSION) file and is enforced in CI (`python3 scripts/bump_version.py --check`) and before every release (`.github/scripts/verify_release_version.py`) across all tracked manifests, equivalence runners, telemetry schema files, Helm charts, Kustomize manifests, and documentation files.

### Option 1: One-Click Release Prep PR (Recommended)

1. Open **Actions → Bump Version & Open Release Prep PR → Run workflow**.
2. Choose `patch`, `minor`, or `major` (or enter an exact `version`, e.g., `0.3.0`).
3. Review and merge the auto-opened `release/vX.Y.Z` pull request once CI passes.

### Option 2: Local One-Command Bump

```bash
# Preview every file that will be updated
python3 scripts/bump_version.py --bump patch --dry-run

# Atomically update VERSION + all 5 SDKs, Helm chart/values, Kustomize, and docs
python3 scripts/bump_version.py --set 0.3.0

# Refresh Rust workspace & equivalence runner lockfiles & verify zero drift
(cd rust && cargo update --workspace)
(cd tests/equivalence/runners/rust && cargo update --workspace)
python3 scripts/bump_version.py --check
```

Files kept in sync automatically by [`scripts/bump_version.py`](scripts/bump_version.py):
- Root [`VERSION`](VERSION)
- Rust: [`rust/Cargo.toml`](rust/Cargo.toml), [`tests/equivalence/runners/rust/Cargo.toml`](tests/equivalence/runners/rust/Cargo.toml), [`rust/crates/otlp-mmap-pybindings/pyproject.toml`](rust/crates/otlp-mmap-pybindings/pyproject.toml)
- Python: [`sdk/python/src/otlp_mmap_sdk/_version.py`](sdk/python/src/otlp_mmap_sdk/_version.py) (single-source-of-truth `__version__` read dynamically by `setuptools`) and [`sdk/python/pyproject.toml`](sdk/python/pyproject.toml) (`otlp-mmap-pybindings>=X.Y.Z`)
- Go: [`sdk/go/otel/resource.go`](sdk/go/otel/resource.go) (`Version` fallback when `runtime/debug.ReadBuildInfo()` reports `(devel)`)
- Node.js: [`sdk/nodejs/package.json`](sdk/nodejs/package.json), [`sdk/nodejs/package-lock.json`](sdk/nodejs/package-lock.json), [`demos/vs-pure-sdk/nodejs-server/package.json`](demos/vs-pure-sdk/nodejs-server/package.json), [`demos/vs-pure-sdk/nodejs-server/package-lock.json`](demos/vs-pure-sdk/nodejs-server/package-lock.json), [`tests/equivalence/runners/nodejs/package.json`](tests/equivalence/runners/nodejs/package.json), [`tests/equivalence/runners/nodejs/package-lock.json`](tests/equivalence/runners/nodejs/package-lock.json)
- Java: [`sdk/java/pom.xml`](sdk/java/pom.xml), [`demos/vs-pure-sdk/java-server/pom.xml`](demos/vs-pure-sdk/java-server/pom.xml), and [`tests/equivalence/runners/java/pom.xml`](tests/equivalence/runners/java/pom.xml) (`X.Y.Z-SNAPSHOT`; release workflow strips `-SNAPSHOT`)
- Kubernetes: [`deploy/helm/otlp-mmap-collector/Chart.yaml`](deploy/helm/otlp-mmap-collector/Chart.yaml), [`deploy/helm/otlp-mmap-collector/values.yaml`](deploy/helm/otlp-mmap-collector/values.yaml), [`deploy/k8s/daemonset.yaml`](deploy/k8s/daemonset.yaml)
- Telemetry schema: [`spec/telemetry/registry/manifest.yaml`](spec/telemetry/registry/manifest.yaml) and [`rust/crates/otlp-mmap-collector/src/observability_generated.rs`](rust/crates/otlp-mmap-collector/src/observability_generated.rs) (`schema_url` / `TELEMETRY_SCHEMA_URL`)
- Docs & policy: [`SECURITY.md`](SECURITY.md) (`<major>.<minor>.x`), [`README.md`](README.md), [`docs/deploying-the-collector.md`](docs/deploying-the-collector.md), [`docs/kubernetes-deployment.md`](docs/kubernetes-deployment.md), [`docs/sdks/`](docs/sdks/) (`go.md`, `rust.md`, `java.md`, `python.md`, `nodejs.md`), and `RELEASING.md`

## Cutting a Release (GitHub Actions)

Releases are driven by [`.github/workflows/release.yml`](.github/workflows/release.yml).

1. Open **Actions → Release Packages (GitHub Releases & Pages) → Run workflow**.
2. Select the branch to release from (typically `main`).
3. Fill in the workflow inputs:
   - `tag` *(required)*: Semver release tag starting with `v` (for example `v0.2.0`).
   - `dry_run` *(default: `false`)*: When enabled, validates the version and builds/tests all release packages without creating git tags, pushing GHCR images, publishing a GitHub Release, or deploying GitHub Pages.
   - `prerelease` *(default: `false`)*: When enabled, marks the GitHub Release as a pre-release.
4. Click **Run workflow**.

> **Tip**: Run once with `dry_run: true` if you want to verify all package builds before publishing tags and artifacts.

### What the Workflow Does

When run with `dry_run: false`, the workflow executes these stages automatically:

1. **Validate version (`resolve-version`)**: Checks that `tag` matches `vX.Y.Z` (with optional pre-release suffix) and verifies that `rust/Cargo.toml` `[workspace.package] version` equals `X.Y.Z`.
2. **Create git tags (`tag-release`)**: Creates and pushes both the root release tag (`vX.Y.Z`) and the Go submodule tag (`sdk/go/vX.Y.Z`) at the selected commit SHA.
3. **Build and push container images (`publish-docker`)**: Invokes [`.github/workflows/docker-build.yml`](.github/workflows/docker-build.yml) to build and push `ghcr.io/jsuereth/otlp-mmap-collector`, `ghcr.io/jsuereth/otlp-mmap-csi-driver`, and the 5 language demo images (`otlp-mmap-demo-{rust,java,go,python,nodejs}`), tagged with `:vX.Y.Z` (alongside branch and short-SHA tags) with SBOM and provenance attestations.
4. **Build language release packages & versioned docs** (in parallel):
   - **Java (`build-java`)**: Sets the Maven version to `X.Y.Z`, runs tests, deploys to a staged static Maven repository, and collects the JAR and POM.
   - **Python native wheels (`build-python-native`)**: Builds `otlp-mmap-pybindings` wheels via `maturin` for Linux `x86_64` and `aarch64` (`manylinux_2_28` and `musllinux_1_2`, Python 3.13 & 3.14).
   - **Python SDK (`build-python-sdk`)**: Builds the pure-Python `otlp-mmap-sdk` wheel.
   - **Node.js (`build-nodejs`)**: Builds, tests, and packs `jsuereth-otlp-mmap-X.Y.Z.tgz` for Linux `x86_64` (Node.js 24).
   - **Telemetry reference (`build-telemetry-docs`)**: Validates the Weaver v2 registry and renders the static HTML telemetry reference for `/telemetry/vX.Y.Z/`.
   - **SDK conformance (`build-conformance`)**: Runs the 5-language differential equivalence suite at the release commit to produce `/conformance/vX.Y.Z/`.
5. **Publish GitHub Release (`publish-release`)**: Generates `SHA256SUMS.txt` over all `.jar`, `.pom`, `.whl`, and `.tgz` assets and creates (or updates) GitHub Release `OTLP-MMAP vX.Y.Z` with auto-generated release notes.
6. **Deploy GitHub Pages (`publish-pages`)**: Serialized via the shared `github-pages-deploy` concurrency group across `release.yml`, `conformance.yml`, and `telemetry-docs.yml`. Merges the newly staged Maven repository with historical GitHub Releases, regenerates `maven-metadata.xml` and the PEP 503 Simple Index (`pypi/simple/`), publishes `/conformance/vX.Y.Z/` and `/telemetry/vX.Y.Z/` while preserving `latest/` and all prior released versions, updates `/conformance/`, `/telemetry/`, `/versions.json`, and the root index, and deploys to GitHub Pages.

*(Fallback: pushing a `v*` tag directly also triggers `release.yml` and `docker-build.yml`, but `workflow_dispatch` is preferred because it handles both `vX.Y.Z` and `sdk/go/vX.Y.Z` plus container publishing in a single run.)*

## Post-Release Verification

After the workflow succeeds, verify each distribution channel using the released version (replace `0.2.0` / `v0.2.0` with your release):

### Collector & CSI Driver Containers (GHCR)

```bash
docker pull ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
docker run --rm ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0 --help

docker pull ghcr.io/jsuereth/otlp-mmap-csi-driver:v0.2.0
docker run --rm ghcr.io/jsuereth/otlp-mmap-csi-driver:v0.2.0 --help
```

### Go SDK

```bash
TMPDIR=$(mktemp -d) && (
  cd "$TMPDIR"
  go mod init verify-otlp-mmap
  go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0
) && rm -rf "$TMPDIR"
```

### Rust SDK

Verify Cargo resolves the git tag in a scratch crate (or check `Cargo.toml` resolution):

```toml
[dependencies]
otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
```

### Java SDK (GitHub Pages Maven Repo)

```bash
curl -fsSI https://jsuereth.github.io/otlp-mmap/maven/com/github/jsuereth/otlp-mmap-sdk/maven-metadata.xml
curl -fsSI https://jsuereth.github.io/otlp-mmap/maven/com/github/jsuereth/otlp-mmap-sdk/0.2.0/otlp-mmap-sdk-0.2.0.jar
```

### Python SDK (GitHub Pages PEP 503 Index)

```bash
TMPDIR=$(mktemp -d) && (
  python3 -m venv "$TMPDIR/venv"
  "$TMPDIR/venv/bin/pip" install --no-cache-dir \
    --extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/ \
    otlp-mmap-sdk==0.2.0
  "$TMPDIR/venv/bin/python" -c "import otlp_mmap_sdk, otlp_mmap_pybindings; print(otlp_mmap_sdk.__file__)"
) && rm -rf "$TMPDIR"
```

### Node.js SDK (GitHub Releases Tarball)

```bash
TMPDIR=$(mktemp -d) && (
  cd "$TMPDIR"
  npm init -y
  npm install https://github.com/jsuereth/otlp-mmap/releases/download/v0.2.0/jsuereth-otlp-mmap-0.2.0.tgz
  node -e "import('@jsuereth/otlp-mmap').then(m => console.log(Object.keys(m)))"
) && rm -rf "$TMPDIR"
```

### Versioned Conformance & Telemetry Docs (GitHub Pages)

Verify that the versions manifest, version picker landing pages, immutable release snapshots, and preserved `latest/` snapshots are all live (replace `vX.Y.Z` with your release tag):

```bash
# Confirm versions.json lists both "latest" and "vX.Y.Z"
curl -fsS https://jsuereth.github.io/otlp-mmap/versions.json

# Confirm version picker landing pages
curl -fsSI https://jsuereth.github.io/otlp-mmap/conformance/
curl -fsSI https://jsuereth.github.io/otlp-mmap/telemetry/

# Confirm immutable release snapshots
curl -fsSI https://jsuereth.github.io/otlp-mmap/conformance/vX.Y.Z/
curl -fsSI https://jsuereth.github.io/otlp-mmap/telemetry/vX.Y.Z/

# Confirm rolling latest/ snapshots were preserved alongside vX.Y.Z/
curl -fsSI https://jsuereth.github.io/otlp-mmap/conformance/latest/
curl -fsSI https://jsuereth.github.io/otlp-mmap/telemetry/latest/
```

### Release Checksums

Check that `SHA256SUMS.txt` is attached to `https://github.com/jsuereth/otlp-mmap/releases/tag/v0.2.0` and covers all uploaded `.jar`, `.pom`, `.whl`, and `.tgz` assets.

## Recovering a Failed Release

The release workflow is designed to be safely re-runnable via **Run workflow** (`workflow_dispatch`) against the **same commit** with the **same `tag`**:

- **Git tags (`tag-release`)**: Idempotent when `vX.Y.Z` and `sdk/go/vX.Y.Z` already point to the same commit SHA (existing matching tags are skipped). If a tag already exists on a *different* commit SHA, the job fails rather than force-overwriting.
- **GitHub Release (`publish-release`)**: If the release already exists, assets are re-uploaded with `--clobber` instead of failing on duplicate creation.
- **GitHub Pages (`publish-pages`)**: Rebuilds the static Maven and PEP 503 indexes from the staged artifacts plus all existing GitHub Releases, then redeploys cleanly.
- **GHCR images (`publish-docker`)**: Rebuilds and pushes the `:vX.Y.Z` tag cleanly.

If a fix requires a **new commit** after tags have already been pushed publicly, bump to the next patch version (for example `v0.2.1`) and cut a fresh release rather than moving published tags—Go's module proxy and downstream lockfiles cache published tags immutably.
