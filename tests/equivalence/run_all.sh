#!/usr/bin/env bash
set -euo pipefail

# One-command multi-language OpenTelemetry SDK differential equivalence runner.
#
# Builds otlp-mmap-collector, otlp-mmap-equivalence, and selected language runners,
# executes the full equivalence suite per language (emitting Markdown, HTML, and JSON),
# and aggregates results into an interactive HTML dashboard and SVG matrix.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"

LANGUAGES_CSV="go,java,python,nodejs,rust"
OUT_DIR="${REPO_ROOT}/target/equivalence-reports"
PROFILE="release"
SKIP_BUILD=0
EXCLUDE_PENDING=0
FAIL_ON_PENDING=0
SUITE_ARGS=()
SCENARIO_ARGS=()

usage() {
    cat <<'EOF'
Usage: tests/equivalence/run_all.sh [OPTIONS]

Options:
  --languages <csv>     Comma-separated list of languages to run (default: go,java,python,nodejs,rust)
  --out-dir <dir>       Output directory for reports & HTML site (default: target/equivalence-reports)
  --profile <p>         Cargo build profile: release or debug (default: release)
  --skip-build          Skip rebuilding Rust binaries and language runners if already present
  --suite <A..H>        Filter to a specific suite (repeatable)
  --scenario <ID>       Filter to a specific scenario ID (repeatable)
  --exclude-pending     Skip scenarios marked pending
  --fail-on-pending     Exit non-zero if any pending scenario fails
  -h, --help            Show this help message

Examples:
  ./tests/equivalence/run_all.sh
  ./tests/equivalence/run_all.sh --languages go,rust
  ./tests/equivalence/run_all.sh --profile debug --out-dir /tmp/conformance-site
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --languages)
            LANGUAGES_CSV="${2:?--languages requires a value}"
            shift 2
            ;;
        --out-dir)
            OUT_DIR="${2:?--out-dir requires a value}"
            shift 2
            ;;
        --profile)
            PROFILE="${2:?--profile requires a value}"
            if [[ "${PROFILE}" != "release" && "${PROFILE}" != "debug" ]]; then
                echo "error: --profile must be 'release' or 'debug'" >&2
                exit 2
            fi
            shift 2
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --suite)
            SUITE_ARGS+=(--suite "${2:?--suite requires a value}")
            shift 2
            ;;
        --scenario)
            SCENARIO_ARGS+=(--scenario "${2:?--scenario requires a value}")
            shift 2
            ;;
        --exclude-pending)
            EXCLUDE_PENDING=1
            shift
            ;;
        --fail-on-pending)
            FAIL_ON_PENDING=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown option '$1'" >&2
            usage >&2
            exit 2
            ;;
    esac
done

IFS=',' read -r -a LANGUAGES <<< "${LANGUAGES_CSV}"
if [[ ${#LANGUAGES[@]} -eq 0 ]]; then
    echo "error: no languages selected" >&2
    exit 2
fi

for lang in "${LANGUAGES[@]}"; do
    case "${lang}" in
        go|java|python|nodejs|rust) ;;
        *)
            echo "error: unsupported language '${lang}' (expected: go, java, python, nodejs, rust)" >&2
            exit 2
            ;;
    esac
done

REPORTS_DIR="${OUT_DIR}/reports"
SITE_DIR="${OUT_DIR}/site"
BIN_DIR="${OUT_DIR}/bin"
mkdir -p "${REPORTS_DIR}" "${SITE_DIR}" "${BIN_DIR}"

CARGO_TARGET="${CARGO_TARGET_DIR:-${REPO_ROOT}/rust/target}"
COLLECTOR_BIN="${CARGO_TARGET}/${PROFILE}/otlp-mmap-collector"
EQUIV_BIN="${CARGO_TARGET}/${PROFILE}/otlp-mmap-equivalence"
CONFIGS_DIR="${REPO_ROOT}/tests/equivalence/configs"

if [[ "${SKIP_BUILD}" -eq 0 || ! -x "${COLLECTOR_BIN}" || ! -x "${EQUIV_BIN}" ]]; then
    echo "==> Building otlp-mmap-collector and otlp-mmap-equivalence (${PROFILE})..."
    if [[ "${PROFILE}" == "release" ]]; then
        (cd "${REPO_ROOT}/rust" && cargo build --release --locked -p otlp-mmap-collector -p otlp-mmap-equivalence)
    else
        (cd "${REPO_ROOT}/rust" && cargo build --locked -p otlp-mmap-collector -p otlp-mmap-equivalence)
    fi
fi

build_and_resolve_runner() {
    local lang="$1"
    case "${lang}" in
        go)
            local go_bin="${BIN_DIR}/go-equiv-runner"
            if [[ "${SKIP_BUILD}" -eq 0 || ! -x "${go_bin}" ]]; then
                echo "==> Building Go equivalence runner..." >&2
                (cd "${REPO_ROOT}/tests/equivalence/runners/go" && go build -o "${go_bin}" ./cmd/runner)
            fi
            echo "${go_bin}"
            ;;
        java)
            local java_runner_dir="${REPO_ROOT}/tests/equivalence/runners/java"
            local jar="${java_runner_dir}/target/equivalence-java-runner.jar"
            local lib_dir="${java_runner_dir}/target/lib"
            if [[ "${SKIP_BUILD}" -eq 0 || ! -f "${jar}" || ! -d "${lib_dir}" ]]; then
                echo "==> Building Java SDK and equivalence runner..." >&2
                if command -v mvn >/dev/null 2>&1; then
                    (cd "${REPO_ROOT}/sdk/java" && (mvn -B -q -o install -DskipTests || mvn -B -q install -DskipTests))
                    (cd "${java_runner_dir}" && (mvn -B -q -o package -DskipTests || mvn -B -q package -DskipTests))
                elif command -v docker >/dev/null 2>&1; then
                    docker run --rm \
                        -v "${HOME}/.m2:/root/.m2" \
                        -v "${REPO_ROOT}:/workspace" \
                        -w /workspace/sdk/java \
                        maven:3.9-eclipse-temurin-25 \
                        bash -c 'mvn -B -q -o install -DskipTests || mvn -B -q install -DskipTests'
                    docker run --rm \
                        -v "${HOME}/.m2:/root/.m2" \
                        -v "${REPO_ROOT}:/workspace" \
                        -w /workspace/tests/equivalence/runners/java \
                        maven:3.9-eclipse-temurin-25 \
                        bash -c 'mvn -B -q -o package -DskipTests || mvn -B -q package -DskipTests'
                else
                    echo "error: mvn not found and docker not available to build Java runner" >&2
                    return 1
                fi
            fi
            echo "${java_runner_dir}/run-java-runner.sh"
            ;;
        nodejs)
            local sdk_node="${REPO_ROOT}/sdk/nodejs"
            local runner_node="${REPO_ROOT}/tests/equivalence/runners/nodejs"
            if [[ "${SKIP_BUILD}" -eq 0 || ! -d "${sdk_node}/dist" || ! -d "${runner_node}/node_modules" ]]; then
                echo "==> Building Node.js SDK and equivalence runner dependencies..." >&2
                (cd "${sdk_node}" && npm ci --ignore-scripts --no-audit --no-fund >/dev/null && npm run build >/dev/null)
                (cd "${runner_node}" && npm ci --ignore-scripts --no-audit --no-fund >/dev/null)
            fi
            echo "${runner_node}/run-nodejs-runner.sh"
            ;;
        python)
            local runner_py="${REPO_ROOT}/tests/equivalence/runners/python"
            if [[ -z "${OTLP_MMAP_PYTHON:-}" ]]; then
                local venv_dir="${runner_py}/.venv"
                if [[ ! -x "${venv_dir}/bin/python" ]]; then
                    echo "==> Creating Python equivalence virtual environment..." >&2
                    python3 -m venv "${venv_dir}"
                fi
                if [[ "${SKIP_BUILD}" -eq 0 ]] || ! "${venv_dir}/bin/python" -c "import otlp_mmap_pybindings, opentelemetry.sdk" >/dev/null 2>&1; then
                    echo "==> Installing Python runner dependencies and building PyO3 extension..." >&2
                    "${venv_dir}/bin/pip" install -q -r "${runner_py}/requirements.txt"
                    VIRTUAL_ENV="${venv_dir}" "${venv_dir}/bin/maturin" develop --release \
                        --manifest-path "${REPO_ROOT}/rust/crates/otlp-mmap-pybindings/Cargo.toml" >&2
                fi
            fi
            echo "${runner_py}/run-python-runner.sh"
            ;;
        rust)
            local rust_runner_dir="${REPO_ROOT}/tests/equivalence/runners/rust"
            local rust_target="${CARGO_TARGET_DIR:-${rust_runner_dir}/target}"
            local rust_bin="${rust_target}/${PROFILE}/rust-equivalence-runner"
            if [[ "${SKIP_BUILD}" -eq 0 || ! -x "${rust_bin}" ]]; then
                echo "==> Building Rust equivalence runner (${PROFILE})..." >&2
                if [[ "${PROFILE}" == "release" ]]; then
                    cargo build --release --locked --manifest-path "${rust_runner_dir}/Cargo.toml" >&2
                else
                    cargo build --locked --manifest-path "${rust_runner_dir}/Cargo.toml" >&2
                fi
            fi
            echo "${rust_bin}"
            ;;
    esac
}

OVERALL_STATUS=0
COMPLETED_LANGS=()

for lang in "${LANGUAGES[@]}"; do
    RUNNER_BIN="$(build_and_resolve_runner "${lang}")"
    echo "==> Running equivalence suite for '${lang}'..."

    RUN_CMD=(
        "${EQUIV_BIN}" run
        --runner "${RUNNER_BIN}"
        --collector "${COLLECTOR_BIN}"
        --configs-dir "${CONFIGS_DIR}"
        --language "${lang}"
        --report-md "${REPORTS_DIR}/${lang}.md"
        --report-html "${REPORTS_DIR}/${lang}.html"
        --report-json "${REPORTS_DIR}/${lang}.json"
    )
    if [[ ${#SUITE_ARGS[@]} -gt 0 ]]; then
        RUN_CMD+=("${SUITE_ARGS[@]}")
    fi
    if [[ ${#SCENARIO_ARGS[@]} -gt 0 ]]; then
        RUN_CMD+=("${SCENARIO_ARGS[@]}")
    fi
    if [[ "${EXCLUDE_PENDING}" -eq 1 ]]; then
        RUN_CMD+=(--exclude-pending)
    fi
    if [[ "${FAIL_ON_PENDING}" -eq 1 ]]; then
        RUN_CMD+=(--fail-on-pending)
    fi

    if "${RUN_CMD[@]}"; then
        COMPLETED_LANGS+=("${lang}")
    else
        echo "warning: equivalence suite for '${lang}' reported failures" >&2
        OVERALL_STATUS=1
        if [[ -f "${REPORTS_DIR}/${lang}.json" ]]; then
            COMPLETED_LANGS+=("${lang}")
        fi
    fi
done

if [[ ${#COMPLETED_LANGS[@]} -eq 0 ]]; then
    echo "error: no language reports were produced" >&2
    exit 1
fi

echo "==> Aggregating reports across: ${COMPLETED_LANGS[*]}..."
"${EQUIV_BIN}" aggregate \
    --inputs "${REPORTS_DIR}" \
    --out-html "${SITE_DIR}/index.html" \
    --out-summary-md "${OUT_DIR}/summary.md"

echo ""
echo "Interactive HTML dashboard: ${SITE_DIR}/index.html"
echo "Visual SVG matrix:          ${SITE_DIR}/sdk-conformance-matrix.svg"
echo "CI step summary Markdown:   ${OUT_DIR}/summary.md"

exit "${OVERALL_STATUS}"
