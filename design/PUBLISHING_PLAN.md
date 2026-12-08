# GitHub-Only Package & Container Publishing Plan

This plan defines how to publish **`otlp-mmap-collector`** and all 5 language SDKs using **GitHub alone** (`github.com/jsuereth/otlp-mmap`, GitHub Actions, GitHub Releases, GitHub Container Registry, and GitHub Pages)—requiring **zero external registry accounts** (no Maven Central, PyPI, npmjs.org, or crates.io accounts needed until the project is ready for wider upstream adoption).

---

## 1. Coordinates & Naming Convention

Until/unless donated to an upstream organization, packages that require a domain/owner namespace use `jsuereth` / `com.github.jsuereth`:

| Deliverable | Package / Coordinate | Distribution Channel (100% GitHub) | Consumer Auth Needed? |
| :--- | :--- | :--- | :--- |
| **Collector (Docker)** | `ghcr.io/jsuereth/otlp-mmap-collector` | GitHub Container Registry (GHCR) | **None** (once package set to Public) |
| **Go SDK** | `github.com/jsuereth/otlp-mmap/sdk/go` | Direct GitHub git tags (`sdk/go/v0.2.0`) | **None** |
| **Rust SDK / Core** | `otlp-mmap-sdk`, `otlp-mmap-core` | Direct GitHub git dependency (`tag = "v0.2.0"`) | **None** |
| **Java SDK (Maven)** | `com.github.jsuereth:otlp-mmap-sdk` | **GitHub Pages static Maven repo** (`https://jsuereth.github.io/otlp-mmap/maven`) *(optional dual-publish to GitHub Packages)* | **None** (Pages) / PAT required (GH Packages) |
| **Python SDK + PyO3** | `otlp-mmap-sdk`, `otlp-mmap-pybindings` | **GitHub Releases** (`.whl`) + **GitHub Pages PEP 503 Simple Index** (`https://jsuereth.github.io/otlp-mmap/pypi/simple/`) | **None** |
| **Node.js SDK (npm)** | `@jsuereth/otlp-mmap` | **GitHub Releases** prebuilt `.tgz` tarball *(optional dual-publish to GitHub Packages)* | **None** (Releases `.tgz`) / PAT required (GH Packages) |

### Why GitHub Releases + GitHub Pages instead of GitHub Packages alone?

> **Important GitHub Packages limitation**: Even for **public** repositories, **GitHub Packages for Maven (`maven.pkg.github.com`) and npm (`npm.pkg.github.com`) require a GitHub Personal Access Token (`read:packages`) just to download dependencies**, and GitHub Packages **does not support Python/PyPI at all**.
>
> By contrast, **GHCR** (when set to Public), **GitHub Releases**, and **GitHub Pages** are **100% GitHub-hosted, free, and anonymous-pull for public repos**—meaning any user can try `otlp-mmap` with zero tokens or `~/.m2/settings.xml` / `~/.npmrc` auth friction.

---

## 2. Per-Ecosystem Publishing & Consumer UX

### 2.1 Collector Container (`ghcr.io/jsuereth/otlp-mmap-collector`)
- **Publish**: Already automated in [`.github/workflows/docker-build.yml`](../.github/workflows/docker-build.yml) using `GITHUB_TOKEN` (`packages: write`) with SBOM and BuildKit provenance. Add `tags: ['v*']` to the workflow trigger so release tags publish `ghcr.io/jsuereth/otlp-mmap-collector:0.2.0` + `:latest`.
- **One-time GitHub UI setup**: Under `https://github.com/users/jsuereth/packages`, set `otlp-mmap-collector` visibility to **Public**.
- **How users consume it**:
  ```bash
  docker pull ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
  ```

### 2.2 Go (`github.com/jsuereth/otlp-mmap/sdk/go`)
- **Publish**: Zero workflow needed—Go's module proxy fetches directly from GitHub tags. Because `go.mod` lives in the `sdk/go/` subdirectory, cut a module-prefixed tag (`git tag sdk/go/v0.2.0 && git push origin sdk/go/v0.2.0`) alongside the repo release tag `v0.2.0`.
- **How users consume it**:
  ```bash
  go get github.com/jsuereth/otlp-mmap/sdk/go@v0.2.0
  ```

### 2.3 Rust (`otlp-mmap-sdk`, `otlp-mmap-core`)
- **Publish**: Zero workflow needed—Cargo resolves workspace crates directly from GitHub tags.
- **How users consume it** (`Cargo.toml`):
  ```toml
  [dependencies]
  otlp-mmap-core = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
  otlp-mmap-sdk  = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
  ```

### 2.4 Java / Maven (`com.github.jsuereth:otlp-mmap-sdk`)
- **Recommended (Zero-Auth): Static Maven Repository on GitHub Pages**
  - On `v*` release tags, a GitHub Actions release job sets `<version>` from the tag (stripping `-SNAPSHOT`), runs `mvn -B deploy -DaltDeploymentRepository=gh-pages::file:./gh-pages-site/maven` (generating standard JAR, `-sources.jar`, `-javadoc.jar`, `.pom`, `.sha256`/`.sha1`, and `maven-metadata.xml`), and deploys the static tree to GitHub Pages via `actions/deploy-pages`.
  - **How users consume it** (`pom.xml` — zero tokens required):
    ```xml
    <repositories>
      <repository>
        <id>jsuereth-otlp-mmap</id>
        <url>https://jsuereth.github.io/otlp-mmap/maven</url>
      </repository>
    </repositories>

    <dependencies>
      <dependency>
        <groupId>com.github.jsuereth</groupId>
        <artifactId>otlp-mmap-sdk</artifactId>
        <version>0.2.0</version>
      </dependency>
    </dependencies>
    ```
  - **Note on Java class package name**: Currently the Maven `<groupId>` is `com.github.jsuereth` while Java classes remain under `io.opentelemetry.mmap.*`. Before cutting the first public release, decide whether to keep `io.opentelemetry.mmap.*` or also move Java source packages to `com.github.jsuereth.otlp.mmap.*` to avoid any namespace collision with official OpenTelemetry artifacts.
- **Optional Dual-Publish (GitHub Packages)**: The same workflow can also run `mvn deploy` to `https://maven.pkg.github.com/jsuereth/otlp-mmap` using `GITHUB_TOKEN`, for teams that already authenticate to GitHub Packages.

### 2.5 Python (`otlp-mmap-sdk` + `otlp-mmap-pybindings`)
- **Recommended (Zero-Auth, Prebuilt Binary Wheels): GitHub Releases + PEP 503 Index on GitHub Pages**
  - Because `otlp-mmap-pybindings` is a compiled Rust PyO3 extension, consumers should not need `rustc`/`maturin` installed.
  - On `v*` release tags, a GitHub Actions matrix builds:
    1. `otlp-mmap-pybindings` wheels via `maturin build --release` for Linux `x86_64` and `aarch64` (`manylinux` + `musllinux`, Python 3.13 & 3.14).
    2. Pure-Python `otlp-mmap-sdk` wheel (`py3-none-any.whl`) + `sdist`.
  - Upload all `.whl` files + `SHA256SUMS.txt` to the **GitHub Release** (`v0.2.0`).
  - Generate a minimal static **PEP 503 Simple Index** (`pypi/simple/index.html`, `pypi/simple/otlp-mmap-sdk/index.html`, `pypi/simple/otlp-mmap-pybindings/index.html`) linking directly to the GitHub Release asset URLs with `#sha256=<digest>` fragments, and publish it alongside the Maven repo on **GitHub Pages**.
  - **How users consume it** (zero tokens, zero Rust compiler):
    ```bash
    pip install --extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/ otlp-mmap-sdk==0.2.0
    ```
    *(Or in `requirements.txt`: `--extra-index-url https://jsuereth.github.io/otlp-mmap/pypi/simple/` followed by `otlp-mmap-sdk==0.2.0`.)*

### 2.6 Node.js (`@jsuereth/otlp-mmap`)
- **Recommended (Zero-Auth): GitHub Releases Tarball (`.tgz`)**
  - Because `sdk/nodejs` lives in a monorepo subdirectory and contains a native C++20 N-API addon (`build/Release/otlp_mmap_native.node`), plain `npm install github:jsuereth/otlp-mmap` will not resolve the subdirectory cleanly.
  - On `v*` release tags, GitHub Actions builds the native addon + TypeScript (`npm ci --ignore-scripts && npm run build`), runs `npm pack` to produce `jsuereth-otlp-mmap-0.2.0.tgz` (optionally shipping prebuilt Linux `x64`/`arm64` `.node` binaries or triggering `postinstall` fallback if missing), and attaches the `.tgz` + `.sha256` to the **GitHub Release**.
  - **How users consume it** (zero tokens):
    ```bash
    npm install https://github.com/jsuereth/otlp-mmap/releases/download/v0.2.0/jsuereth-otlp-mmap-0.2.0.tgz
    ```
  - **Optional Dual-Publish (GitHub Packages)**: Also run `npm publish --registry=https://npm.pkg.github.com` for `@jsuereth/otlp-mmap` using `GITHUB_TOKEN` so teams with `.npmrc` auth can install `@jsuereth/otlp-mmap@0.2.0` by version range.

---

## 3. Implementation Roadmap (Single `.github/workflows/release.yml`)

1. **Enable GitHub Pages** (Source: *GitHub Actions*) and set GHCR `otlp-mmap-collector` visibility to **Public** in repository settings.
2. **Add `.github/workflows/release.yml`** triggered on `push: tags: ['v*']` (all actions pinned to 40-char SHAs, `persist-credentials: false`, least-privilege job-level `permissions:`):
   - `build-java`: Builds & deploys `com.github.jsuereth:otlp-mmap-sdk` into a static Maven repo artifact (`maven/`).
   - `build-python`: Builds `manylinux`/`musllinux` wheels for `otlp-mmap-pybindings` (`x86_64`, `aarch64`) + `otlp-mmap-sdk` wheel.
   - `build-nodejs`: Builds `@jsuereth/otlp-mmap` and packs `jsuereth-otlp-mmap-<ver>.tgz`.
   - `publish-release`: Creates the GitHub Release with all wheels, npm tarball, Maven JAR/POM, and `SHA256SUMS.txt`.
   - `publish-pages`: Merges the static Maven repo (`maven/`) + generated PEP 503 index (`pypi/simple/`) onto GitHub Pages (`https://jsuereth.github.io/otlp-mmap/`), preserving prior release versions in the index.
   - `docker-build.yml`: Also trigger on `v*` tags to publish `ghcr.io/jsuereth/otlp-mmap-collector:<ver>`.
3. **Update `docs/sdks/*.md`** once `v0.2.0` is cut to replace the "not published yet" notes with the exact one-line install snippets above.
