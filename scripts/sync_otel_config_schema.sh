#!/usr/bin/env bash
# Syncs or verifies the vendored OpenTelemetry Declarative Configuration JSON Schema
# (`open-telemetry/opentelemetry-configuration`) and regenerates
# `rust/crates/otlp-mmap-collector/src/config/generated_schema.rs`.
#
# Usage:
#   ./scripts/sync_otel_config_schema.sh                 # Regenerate from vendored schema
#   ./scripts/sync_otel_config_schema.sh --check         # Offline CI check: SHA256SUMS + drift check
#   ./scripts/sync_otel_config_schema.sh --tag v1.0.0    # Fetch upstream tag, update checksums & regenerate

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UPSTREAM_REPO="https://github.com/open-telemetry/opentelemetry-configuration.git"
UPSTREAM_REPO_URL="https://github.com/open-telemetry/opentelemetry-configuration"
VENDOR_DIR="${REPO_ROOT}/spec/upstream/opentelemetry-configuration"
SCHEMA_PATH="${VENDOR_DIR}/opentelemetry_configuration.json"
EXTENSIONS_PATH="${REPO_ROOT}/spec/otlp-mmap-configuration.json"
VERSION_FILE="${VENDOR_DIR}/UPSTREAM_VERSION"
SUMS_FILE="${VENDOR_DIR}/SHA256SUMS"
OUTPUT_PATH="${REPO_ROOT}/rust/crates/otlp-mmap-collector/src/config/generated_schema.rs"

MODE="generate"
TAG=""

usage() {
  cat <<'EOF'
Usage: scripts/sync_otel_config_schema.sh [--check | --tag <tag>]

Options:
  --check        Offline verification: verify SHA256SUMS and check generated_schema.rs for drift.
  --tag <tag>    Fetch pinned tag (e.g. v1.0.0) from open-telemetry/opentelemetry-configuration,
                 update vendored schema, LICENSE, UPSTREAM_VERSION, SHA256SUMS, and regenerate Rust types.
  -h, --help     Show this help message.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      MODE="check"
      shift
      ;;
    --tag)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --tag requires a tag argument (e.g. v1.0.0)" >&2
        exit 2
      fi
      MODE="sync"
      TAG="$2"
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

verify_checksums() {
  if [[ ! -f "${SUMS_FILE}" ]]; then
    echo "ERROR: missing ${SUMS_FILE}" >&2
    exit 1
  fi
  (cd "${VENDOR_DIR}" && sha256sum -c SHA256SUMS)
}

if [[ "${MODE}" == "check" ]]; then
  verify_checksums
  if [[ ! -f "${EXTENSIONS_PATH}" ]]; then
    echo "ERROR: missing ${EXTENSIONS_PATH}" >&2
    exit 1
  fi
  cargo run --manifest-path "${REPO_ROOT}/rust/Cargo.toml" --locked -p otlp-config-gen -- \
    --schema "${SCHEMA_PATH}" \
    --extensions "${EXTENSIONS_PATH}" \
    --version-file "${VERSION_FILE}" \
    --output "${OUTPUT_PATH}" \
    --check
  exit 0
fi

if [[ "${MODE}" == "sync" ]]; then
  if [[ ! "${TAG}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$ ]]; then
    echo "ERROR: invalid tag '${TAG}' (expected semver tag like v1.0.0)" >&2
    exit 2
  fi

  TMP_DIR="$(mktemp -d)"
  trap 'rm -rf "${TMP_DIR}"' EXIT

  echo "Fetching ${UPSTREAM_REPO} at tag ${TAG}..."
  git clone --quiet --depth 1 --branch "${TAG}" "${UPSTREAM_REPO}" "${TMP_DIR}/upstream"
  COMMIT_SHA="$(git -C "${TMP_DIR}/upstream" rev-parse HEAD)"

  if [[ ! -f "${TMP_DIR}/upstream/opentelemetry_configuration.json" ]]; then
    echo "ERROR: upstream tag ${TAG} missing opentelemetry_configuration.json" >&2
    exit 1
  fi
  if [[ ! -f "${TMP_DIR}/upstream/LICENSE" ]]; then
    echo "ERROR: upstream tag ${TAG} missing LICENSE" >&2
    exit 1
  fi

  mkdir -p "${VENDOR_DIR}"
  cp "${TMP_DIR}/upstream/opentelemetry_configuration.json" "${SCHEMA_PATH}"
  cp "${TMP_DIR}/upstream/LICENSE" "${VENDOR_DIR}/LICENSE"

  cat > "${VERSION_FILE}" <<EOF
# Pinned upstream OpenTelemetry Declarative Configuration JSON Schema.
# Sync with: ./scripts/sync_otel_config_schema.sh --tag <tag>
# renovate: datasource=github-tags depName=open-telemetry/opentelemetry-configuration
TAG=${TAG}
COMMIT=${COMMIT_SHA}
REPO=${UPSTREAM_REPO_URL}
EOF

  (cd "${VENDOR_DIR}" && sha256sum LICENSE opentelemetry_configuration.json > SHA256SUMS)
  verify_checksums
  echo "Vendored opentelemetry-configuration ${TAG} (${COMMIT_SHA})."
fi

cargo run --manifest-path "${REPO_ROOT}/rust/Cargo.toml" --locked -p otlp-config-gen -- \
  --schema "${SCHEMA_PATH}" \
  --extensions "${EXTENSIONS_PATH}" \
  --version-file "${VERSION_FILE}" \
  --output "${OUTPUT_PATH}"

cargo fmt --manifest-path "${REPO_ROOT}/rust/Cargo.toml" --all -- --check
echo "Schema sync complete and verified clean."
