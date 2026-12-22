#!/usr/bin/env bash
# Validates the OpenTelemetry Weaver v2 self-observability registry
# (`spec/telemetry/registry/`) against pinned upstream `opentelemetry-weaver-packages`
# policies (`naming_conventions`, `stability`) and generates or drift-checks:
#   1. `rust/crates/otlp-mmap-collector/src/observability_generated.rs` (zero-alloc Rust)
#   2. `docs/telemetry/` (Markdown docs via `opentelemetry-weaver-packages`)
#   3. Optional static HTML reference site (`--html-out <dir>`) for GitHub Pages (`/telemetry/`)
#
# Usage:
#   ./scripts/sync_telemetry_schema.sh                   # Check policies & regenerate Rust + Markdown docs
#   ./scripts/sync_telemetry_schema.sh --check           # CI mode: check policies & assert zero byte-for-byte drift
#   ./scripts/sync_telemetry_schema.sh --html-out <dir>  # Also render static HTML site for GitHub Pages

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TELEMETRY_DIR="${REPO_ROOT}/spec/telemetry"
RUST_OUT_FILE="${REPO_ROOT}/rust/crates/otlp-mmap-collector/src/observability_generated.rs"
DOCS_OUT_DIR="${REPO_ROOT}/docs/telemetry"

# Pinned OpenTelemetry Weaver CLI / container version and opentelemetry-weaver-packages commit.
WEAVER_VERSION="${WEAVER_VERSION:-v0.29.0}"
WEAVER_IMAGE="${WEAVER_IMAGE:-otel/weaver:${WEAVER_VERSION}}"
WEAVER_PACKAGES_REPO="https://github.com/open-telemetry/opentelemetry-weaver-packages.git"
WEAVER_PACKAGES_REF="2e7e817c916170854a6ff3239bc2aa60b70b5dc2"

POLICY_NAMING="${WEAVER_PACKAGES_REPO}@${WEAVER_PACKAGES_REF}[policies/check/naming_conventions]"
POLICY_STABILITY="${WEAVER_PACKAGES_REPO}@${WEAVER_PACKAGES_REF}[policies/check/stability]"
DOCS_TEMPLATES="${WEAVER_PACKAGES_REPO}@${WEAVER_PACKAGES_REF}[templates/docs]"

MODE="generate"
HTML_OUT_DIR=""

usage() {
  cat <<'EOF'
Usage: scripts/sync_telemetry_schema.sh [--check] [--html-out <dir>]

Options:
  --check           Validate policies and verify generated Rust code and Markdown docs match committed files byte-for-byte.
  --html-out <dir>  Render static HTML telemetry documentation (index.html) into <dir> for GitHub Pages.
  -h, --help        Show this help message.

Environment:
  WEAVER_BIN        Path to a local `weaver` binary (auto-detected on PATH; falls back to Docker `otel/weaver`).
  WEAVER_VERSION    Container tag fallback (default: v0.29.0).
  WEAVER_IMAGE      Full Docker image fallback (default: otel/weaver:${WEAVER_VERSION}).
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      MODE="check"
      shift
      ;;
    --html-out)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --html-out requires a directory path" >&2
        exit 2
      fi
      HTML_OUT_DIR="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$1'" >&2
      usage >&2
      exit 2
      ;;
  esac
done

# Run weaver with working directory set to `spec/telemetry` so `.weaver.toml` is discovered.
# Mounts an optional output directory at `/out` when running via Docker.
run_weaver() {
  local host_out="${1:-}"
  shift || true

  if [[ -n "${WEAVER_BIN:-}" ]] || command -v weaver >/dev/null 2>&1; then
    local bin="${WEAVER_BIN:-weaver}"
    (
      cd "${TELEMETRY_DIR}"
      "${bin}" "$@"
    )
    return
  fi

  if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: neither 'weaver' nor 'docker' is available on PATH." >&2
    echo "Install OpenTelemetry Weaver ${WEAVER_VERSION} or Docker to run telemetry schema sync." >&2
    exit 1
  fi

  local docker_args=(
    run --rm
    -u "$(id -u):$(id -g)"
    -e HOME=/tmp
    -v "${REPO_ROOT}:/work"
    -w /work/spec/telemetry
  )
  if [[ -n "${host_out}" ]]; then
    mkdir -p "${host_out}"
    docker_args+=(-v "${host_out}:/out")
  fi

  # Rewrite any argument equal to host_out to /out inside the container.
  local container_cmd=()
  for arg in "$@"; do
    if [[ -n "${host_out}" && "${arg}" == "${host_out}" ]]; then
      container_cmd+=("/out")
    else
      container_cmd+=("${arg}")
    fi
  done

  docker "${docker_args[@]}" "${WEAVER_IMAGE}" "${container_cmd[@]}"
}

echo "==> [1/3] Checking Weaver v2 registry & upstream policies (naming_conventions, stability)..."
run_weaver "" registry check \
  -r registry \
  --v2 \
  -p "${POLICY_NAMING}" \
  -p "${POLICY_STABILITY}"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

RUST_TMP="${TMP_DIR}/rust"
DOCS_TMP="${TMP_DIR}/docs"
mkdir -p "${RUST_TMP}" "${DOCS_TMP}"

echo "==> [2/3] Generating zero-allocation Rust metrics via Weaver Forge..."
run_weaver "${RUST_TMP}" registry generate \
  -r registry \
  --v2 \
  -t templates/registry \
  rust "${RUST_TMP}"

echo "==> [3/3] Generating Markdown docs via opentelemetry-weaver-packages (${WEAVER_PACKAGES_REF:0:7})..."
run_weaver "${DOCS_TMP}" registry generate \
  -r registry \
  --v2 \
  -t "${DOCS_TEMPLATES}" \
  --param registry_base_url=/docs/telemetry \
  markdown "${DOCS_TMP}"

if [[ -n "${HTML_OUT_DIR}" ]]; then
  mkdir -p "${HTML_OUT_DIR}"
  HTML_OUT_ABS="$(cd "${HTML_OUT_DIR}" && pwd)"
  echo "==> Generating static HTML reference site into ${HTML_OUT_ABS}..."
  run_weaver "${HTML_OUT_ABS}" registry generate \
    -r registry \
    --v2 \
    -t templates/registry \
    html "${HTML_OUT_ABS}"
fi

if [[ "${MODE}" == "check" ]]; then
  DRIFT=0
  if [[ ! -f "${RUST_OUT_FILE}" ]]; then
    echo "ERROR: missing generated Rust file ${RUST_OUT_FILE}" >&2
    DRIFT=1
  elif ! diff -u "${RUST_OUT_FILE}" "${RUST_TMP}/observability_generated.rs"; then
    echo "ERROR: Rust codegen drift detected in ${RUST_OUT_FILE}!" >&2
    DRIFT=1
  fi

  if [[ ! -d "${DOCS_OUT_DIR}" ]]; then
    echo "ERROR: missing generated docs directory ${DOCS_OUT_DIR}" >&2
    DRIFT=1
  elif ! diff -ru "${DOCS_OUT_DIR}" "${DOCS_TMP}"; then
    echo "ERROR: Markdown telemetry docs drift detected in ${DOCS_OUT_DIR}!" >&2
    DRIFT=1
  fi

  if [[ "${DRIFT}" -ne 0 ]]; then
    echo "Regenerate with: ./scripts/sync_telemetry_schema.sh" >&2
    exit 1
  fi

  echo "OK: Weaver registry policies, generated Rust metrics, and Markdown telemetry docs are in sync."
  exit 0
fi

cp "${RUST_TMP}/observability_generated.rs" "${RUST_OUT_FILE}"
rm -rf "${DOCS_OUT_DIR}"
mkdir -p "${DOCS_OUT_DIR}"
cp -R "${DOCS_TMP}/." "${DOCS_OUT_DIR}/"

echo "OK: Generated ${RUST_OUT_FILE} and ${DOCS_OUT_DIR}/."
