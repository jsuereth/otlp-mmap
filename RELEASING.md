# Releasing OTLP-MMAP

OTLP-MMAP publishes all release artifacts through GitHub alone (GitHub Releases, GitHub Container Registry, GitHub Pages, and git tags) so consumers can install every SDK and container image without external registry accounts or authentication tokens.

See [`design/PUBLISHING_PLAN.md`](design/PUBLISHING_PLAN.md) for the packaging layout and design rationale.

## One-Time Repository Setup

Before cutting the first release, confirm these GitHub repository settings are configured:

1. **Enable GitHub Pages**: Under **Settings → Pages → Build and deployment**, set **Source** to **GitHub Actions**. This hosts:
   - Landing page: `https://jsuereth.github.io/otlp-mmap/`
   - Static Maven repository: `https://jsuereth.github.io/otlp-mmap/maven`
   - PEP 503 Python package index: `https://jsuereth.github.io/otlp-mmap/pypi/simple/`
2. **Set GHCR packages to Public**: Under `https://github.com/users/jsuereth/packages`, set visibility to **Public** for `ghcr.io/jsuereth/otlp-mmap-collector` (and the demo images: `otlp-mmap-demo-rust`, `otlp-mmap-demo-java`, `otlp-mmap-demo-go`, `otlp-mmap-demo-python`, and `otlp-mmap-demo-nodejs`) so `docker pull` works without login.

## Pre-Release Version Checklist

Before running the release workflow for `vX.Y.Z`, make sure the target version is updated, tested, and merged to `main` (with CI and Security Audit green):

- [ ] [`rust/Cargo.toml`](rust/Cargo.toml) — set `[workspace.package] version = "X.Y.Z"` and refresh `rust/Cargo.lock` (validated automatically by `resolve-version`; inherited by all workspace crates including `otlp-mmap-pybindings`)
- [ ] [`rust/crates/otlp-mmap-pybindings/pyproject.toml`](rust/crates/otlp-mmap-pybindings/pyproject.toml) — set `version = "X.Y.Z"` to match `rust/Cargo.toml`
- [ ] [`sdk/python/pyproject.toml`](sdk/python/pyproject.toml) — set `version = "X.Y.Z"` and update the `otlp-mmap-pybindings>=X.Y.Z` dependency bound
- [ ] [`sdk/nodejs/package.json`](sdk/nodejs/package.json) and [`sdk/nodejs/package-lock.json`](sdk/nodejs/package-lock.json) — set `"version": "X.Y.Z"`
- [ ] [`sdk/java/pom.xml`](sdk/java/pom.xml) — set `<version>X.Y.Z-SNAPSHOT</version>` (and keep [`demos/vs-pure-sdk/java-server/pom.xml`](demos/vs-pure-sdk/java-server/pom.xml) aligned; the release workflow strips `-SNAPSHOT` to `X.Y.Z` when packaging)
- [ ] Documentation version examples in [`docs/deploying-the-collector.md`](docs/deploying-the-collector.md) and [`docs/sdks/`](docs/sdks/) (`go.md`, `rust.md`, `java.md`, `python.md`, `nodejs.md`)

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
3. **Build and push container images (`publish-docker`)**: Invokes [`.github/workflows/docker-build.yml`](.github/workflows/docker-build.yml) to build and push `ghcr.io/jsuereth/otlp-mmap-collector` and the 5 language demo images (`otlp-mmap-demo-{rust,java,go,python,nodejs}`), tagged with `:vX.Y.Z` (alongside branch and short-SHA tags) with SBOM and provenance attestations.
4. **Build language release packages** (in parallel):
   - **Java (`build-java`)**: Sets the Maven version to `X.Y.Z`, runs tests, deploys to a staged static Maven repository, and collects the JAR and POM.
   - **Python native wheels (`build-python-native`)**: Builds `otlp-mmap-pybindings` wheels via `maturin` for Linux `x86_64` and `aarch64` (`manylinux_2_28` and `musllinux_1_2`, Python 3.13 & 3.14).
   - **Python SDK (`build-python-sdk`)**: Builds the pure-Python `otlp-mmap-sdk` wheel.
   - **Node.js (`build-nodejs`)**: Builds, tests, and packs `jsuereth-otlp-mmap-X.Y.Z.tgz` for Linux `x86_64` (Node.js 24).
5. **Publish GitHub Release (`publish-release`)**: Generates `SHA256SUMS.txt` over all `.jar`, `.pom`, `.whl`, and `.tgz` assets and creates (or updates) GitHub Release `OTLP-MMAP vX.Y.Z` with auto-generated release notes.
6. **Deploy GitHub Pages (`publish-pages`)**: Merges the newly staged Maven repository with historical GitHub Releases, regenerates `maven-metadata.xml` and the PEP 503 Simple Index (`pypi/simple/`), and deploys to GitHub Pages.

*(Fallback: pushing a `v*` tag directly also triggers `release.yml` and `docker-build.yml`, but `workflow_dispatch` is preferred because it handles both `vX.Y.Z` and `sdk/go/vX.Y.Z` plus container publishing in a single run.)*

## Post-Release Verification

After the workflow succeeds, verify each distribution channel using the released version (replace `0.2.0` / `v0.2.0` with your release):

### Collector Container (GHCR)

```bash
docker pull ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
docker run --rm ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0 --help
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
otlp-mmap-core = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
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

### Release Checksums

Check that `SHA256SUMS.txt` is attached to `https://github.com/jsuereth/otlp-mmap/releases/tag/v0.2.0` and covers all uploaded `.jar`, `.pom`, `.whl`, and `.tgz` assets.

## Recovering a Failed Release

The release workflow is designed to be safely re-runnable via **Run workflow** (`workflow_dispatch`) against the **same commit** with the **same `tag`**:

- **Git tags (`tag-release`)**: Idempotent when `vX.Y.Z` and `sdk/go/vX.Y.Z` already point to the same commit SHA (existing matching tags are skipped). If a tag already exists on a *different* commit SHA, the job fails rather than force-overwriting.
- **GitHub Release (`publish-release`)**: If the release already exists, assets are re-uploaded with `--clobber` instead of failing on duplicate creation.
- **GitHub Pages (`publish-pages`)**: Rebuilds the static Maven and PEP 503 indexes from the staged artifacts plus all existing GitHub Releases, then redeploys cleanly.
- **GHCR images (`publish-docker`)**: Rebuilds and pushes the `:vX.Y.Z` tag cleanly.

If a fix requires a **new commit** after tags have already been pushed publicly, bump to the next patch version (for example `v0.2.1`) and cut a fresh release rather than moving published tags—Go's module proxy and downstream lockfiles cache published tags immutably.
