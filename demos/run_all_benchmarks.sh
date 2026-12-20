#!/usr/bin/env bash
# Repeatable one-command benchmark & SVG chart refresh workflow for OTLP-MMAP.
#
# Runs any or all benchmark suites and deterministically regenerates all SVG charts:
#   - vs-pure-sdk : Single-service 4-language comparison + concurrency sweep + compression matrix
#   - node-daemon : 4-pod simultaneous flood, isolation & SIGBUS chaos suite
#   - micro       : Rust Criterion collector microbenchmarks (`collector_bench`)
#
# Usage:
#   ./demos/run_all_benchmarks.sh
#   ./demos/run_all_benchmarks.sh --suite vs-pure-sdk
#   ./demos/run_all_benchmarks.sh --suite node-daemon --skip-build
#   ./demos/run_all_benchmarks.sh --suite micro
#   ./demos/run_all_benchmarks.sh --charts-only

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SUITE="all"
CHARTS_ONLY=0
SKIP_BUILD=0
COMPRESSION_ISOLATION="${RUN_COMPRESSION_ISOLATION:-1}"

usage() {
  cat <<'EOF'
Usage: ./demos/run_all_benchmarks.sh [OPTIONS]

Run OTLP-MMAP benchmark suites and regenerate all SVG charts deterministically.

Options:
  --suite <name>   Suite to run: all | vs-pure-sdk | node-daemon | micro (default: all)
  --charts-only    Regenerate SVG charts from existing results.json without running Docker load tests
  --skip-build     Reuse already-built Docker images (passed through to Docker suites)
  -h, --help       Show this help text

Environment overrides:
  RUN_COMPRESSION_ISOLATION=0   Skip the 10-trial Go compression isolation matrix in vs-pure-sdk
  WARMUP_SECS / DURATION_SECS   Forwarded to the invoked benchmark suite scripts
  PYTHON_BIN                    Python 3 interpreter (default: python3)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --suite requires a value (all|vs-pure-sdk|node-daemon|micro)" >&2
        exit 1
      fi
      SUITE="$2"
      shift 2
      ;;
    --suite=*)
      SUITE="${1#--suite=}"
      shift
      ;;
    --charts-only)
      CHARTS_ONLY=1
      shift
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument '$1'" >&2
      usage >&2
      exit 1
      ;;
  esac
done

case "${SUITE}" in
  all|vs-pure-sdk|node-daemon|micro) ;;
  *)
    echo "ERROR: invalid --suite '${SUITE}' (expected: all, vs-pure-sdk, node-daemon, micro)" >&2
    exit 1
    ;;
esac

PYTHON_BIN="${PYTHON_BIN:-python3}"
if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  PYTHON_BIN="python"
fi

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

UPDATED_FILES=()
MICRO_SUMMARY=""

validate_svgs() {
  local dir="$1"
  "${PYTHON_BIN}" - "${dir}" <<'PYEOF'
import glob, os, sys, xml.etree.ElementTree as ET
chart_dir = sys.argv[1]
svgs = sorted(glob.glob(os.path.join(chart_dir, "*.svg")))
if not svgs:
    sys.exit(f"ERROR: no SVG files found in {chart_dir}")
for path in svgs:
    ET.parse(path)
print(f"Validated {len(svgs)} SVG XML files in {chart_dir}")
PYEOF
}

run_vs_pure_sdk() {
  local results_file="${REPO_ROOT}/demos/vs-pure-sdk/results.json"
  local charts_dir="${REPO_ROOT}/demos/vs-pure-sdk/charts"

  if [[ "${CHARTS_ONLY}" == "1" ]]; then
    if [[ ! -f "${results_file}" ]]; then
      echo "ERROR: ${results_file} does not exist; run without --charts-only first" >&2
      exit 1
    fi
    log "[vs-pure-sdk] --charts-only: regenerating SVGs from existing demos/vs-pure-sdk/results.json"
  else
    log "[vs-pure-sdk] Running single-service comparison + concurrency sweep..."
    local args=(--sweep --json-out "${results_file}")
    if [[ "${COMPRESSION_ISOLATION}" == "1" ]]; then
      args+=(--compression-isolation)
    fi
    if [[ "${SKIP_BUILD}" == "1" ]]; then
      args+=(--skip-build)
    fi
    "${REPO_ROOT}/demos/vs-pure-sdk/run_comparison.sh" "${args[@]}"
    UPDATED_FILES+=("demos/vs-pure-sdk/results.json")
  fi

  log "[vs-pure-sdk] Generating SVG charts..."
  "${PYTHON_BIN}" "${REPO_ROOT}/demos/vs-pure-sdk/generate_charts.py"
  validate_svgs "${charts_dir}"
  UPDATED_FILES+=(
    "demos/vs-pure-sdk/charts/throughput-comparison.svg"
    "demos/vs-pure-sdk/charts/delivery-comparison.svg"
    "demos/vs-pure-sdk/charts/cpu-comparison.svg"
    "demos/vs-pure-sdk/charts/memory-comparison.svg"
    "demos/vs-pure-sdk/charts/network-comparison.svg"
  )
}

run_node_daemon() {
  local results_file="${REPO_ROOT}/demos/node-daemon/results.json"
  local charts_dir="${REPO_ROOT}/demos/node-daemon/charts"

  if [[ "${CHARTS_ONLY}" == "1" ]]; then
    if [[ ! -f "${results_file}" ]]; then
      echo "ERROR: ${results_file} does not exist; run without --charts-only first" >&2
      exit 1
    fi
    log "[node-daemon] --charts-only: regenerating SVGs from existing demos/node-daemon/results.json"
  else
    log "[node-daemon] Running 4-pod flood, isolation & SIGBUS chaos suite..."
    local args=(--json-out "${results_file}")
    if [[ "${SKIP_BUILD}" == "1" ]]; then
      args+=(--skip-build)
    fi
    "${REPO_ROOT}/demos/node-daemon/run_flood_comparison.sh" "${args[@]}"
    UPDATED_FILES+=("demos/node-daemon/results.json")
  fi

  log "[node-daemon] Generating SVG charts..."
  "${PYTHON_BIN}" "${REPO_ROOT}/demos/node-daemon/generate_charts.py" "${results_file}"
  validate_svgs "${charts_dir}"
  UPDATED_FILES+=(
    "demos/node-daemon/charts/throughput-comparison.svg"
    "demos/node-daemon/charts/delivery-comparison.svg"
    "demos/node-daemon/charts/cpu-comparison.svg"
    "demos/node-daemon/charts/memory-comparison.svg"
  )
}

run_micro() {
  if [[ "${CHARTS_ONLY}" == "1" ]]; then
    log "[micro] --charts-only: skipping Criterion microbenchmarks (no SVG charts)."
    return
  fi
  log "[micro] Running Rust Criterion microbenchmarks (otlp-mmap-collector :: collector_bench)..."
  local log_file
  log_file="$(mktemp "/tmp/otlp-mmap-micro.XXXXXX.log")"
  (
    cd "${REPO_ROOT}/rust"
    cargo bench -p otlp-mmap-collector --bench collector_bench
  ) | tee "${log_file}"

  MICRO_SUMMARY="$("${PYTHON_BIN}" - "${log_file}" <<'PYEOF'
import re, sys
lines = open(sys.argv[1], encoding="utf-8", errors="ignore").read().splitlines()
cur = None
rows = []
for line in lines:
    s = line.strip()
    if s and not s.startswith(("time:", "thrpt:", "change:", "Found ", "Benchmarking ", "Gnuplot ", "Warning:")):
        if "/" in s or s.startswith("bench_"):
            cur = s.split()[0]
    elif "thrpt:" in s and cur:
        m = re.search(r"thrpt:\s+\[[^\]]+\s+([0-9.]+\s+\S+/s)\s+[^\]]+\]", s)
        if m:
            rows.append(f"  - {cur}: {m.group(1)}")
    elif "time:" in s and cur and not any(r.startswith(f"  - {cur}:") for r in rows):
        m = re.search(r"time:\s+\[[^\]]+\s+([0-9.]+\s+\S+)\s+[^\]]+\]", s)
        if m:
            rows.append(f"  - {cur}: {m.group(1)}")
print("\n".join(rows))
PYEOF
)"
  rm -f "${log_file}"
}

main() {
  case "${SUITE}" in
    all)
      run_vs_pure_sdk
      run_node_daemon
      run_micro
      ;;
    vs-pure-sdk)
      run_vs_pure_sdk
      ;;
    node-daemon)
      run_node_daemon
      ;;
    micro)
      run_micro
      ;;
  esac

  echo ""
  echo "======================================================================"
  echo "Benchmark Refresh Complete (suite=${SUITE}, charts_only=${CHARTS_ONLY})"
  echo "======================================================================"
  if [[ ${#UPDATED_FILES[@]} -gt 0 ]]; then
    echo "Updated artifacts:"
    for f in "${UPDATED_FILES[@]}"; do
      echo "  - ${f}"
    done
  fi
  if [[ -n "${MICRO_SUMMARY}" ]]; then
    echo ""
    echo "Criterion microbenchmark summary (otlp-mmap-collector :: collector_bench):"
    echo "${MICRO_SUMMARY}"
  fi
  if [[ "${CHARTS_ONLY}" == "0" ]]; then
    echo ""
    echo "Next steps:"
    echo "  1. Review git diff on results.json and charts/*.svg."
    echo "  2. Update summary tables in README.md, demos/vs-pure-sdk/RESULTS.md, and demos/node-daemon/README.md to match the measured numbers."
    echo "  3. Optionally reclaim disk space after Criterion runs: rm -rf rust/target"
  fi
}

main "$@"
