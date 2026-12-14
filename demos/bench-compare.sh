#!/usr/bin/env bash
# Cross-language OTLP-MMAP v2 throughput comparison harness.
#
# Usage:
#   ./demos/bench-compare.sh [--docker | --native]
#
# Environment variables:
#   LANGUAGES      Space-separated subset of: rust java go python nodejs (default: all 5)
#   BENCH_SPANS    Spans emitted per container in --docker mode (default: 5000)
#   BENCH_METRICS  Metric observations per container in --docker mode (default: 50000)
#   BENCH_LOGS     Log records per container in --docker mode (default: 5000)
#   SKIP_BUILD     Set to 1 to reuse prebuilt Docker images in --docker mode

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
# renovate: datasource=docker depName=alpine
HELPER_IMAGE="alpine:3.24"

MODE="${1:---docker}"
LANGUAGES="${LANGUAGES:-rust java go python nodejs}"
BENCH_SPANS="${BENCH_SPANS:-5000}"
BENCH_METRICS="${BENCH_METRICS:-50000}"
BENCH_LOGS="${BENCH_LOGS:-5000}"
SKIP_BUILD="${SKIP_BUILD:-0}"

# Total logical telemetry operations per run:
#   SPANS + (2 * METRICS [counter + histogram]) + LOGS
TOTAL_OPS=$((BENCH_SPANS + 2 * BENCH_METRICS + BENCH_LOGS))

build_image_for_lang() {
  local lang="$1"
  case "${lang}" in
    rust)
      docker build -q -f "${REPO_ROOT}/rust/sdk-demo.Dockerfile" -t "otlp-mmap-demo-rust:v2" "${REPO_ROOT}/rust" >/dev/null
      ;;
    java)
      docker build -q -f "${REPO_ROOT}/sdk/java/Dockerfile" -t "otlp-mmap-demo-java:v2" "${REPO_ROOT}/sdk/java" >/dev/null
      ;;
    go)
      docker build -q -f "${REPO_ROOT}/sdk/go/Dockerfile" -t "otlp-mmap-demo-go:v2" "${REPO_ROOT}/sdk/go" >/dev/null
      ;;
    python)
      docker build -q -f "${REPO_ROOT}/sdk/python/Dockerfile" -t "otlp-mmap-demo-python:v2" "${REPO_ROOT}" >/dev/null
      ;;
    nodejs)
      docker build -q -f "${REPO_ROOT}/sdk/nodejs/Dockerfile" -t "otlp-mmap-demo-nodejs:v2" "${REPO_ROOT}/sdk/nodejs" >/dev/null
      ;;
    *)
      echo "ERROR: unknown language '${lang}'" >&2
      return 1
      ;;
  esac
}

run_docker_compare() {
  local vol_name="otlp-mmap-bench-$$"
  local col_name="otlp-mmap-bench-collector-$$"
  local net_name="otlp-mmap-bench-net-$$"

  cleanup() {
    docker rm -f "${col_name}" >/dev/null 2>&1 || true
    docker volume rm -f "${vol_name}" >/dev/null 2>&1 || true
    docker network rm "${net_name}" >/dev/null 2>&1 || true
  }
  trap cleanup EXIT

  if [[ "${SKIP_BUILD}" != "1" ]]; then
    echo "Building collector and language demo images (${LANGUAGES})..."
    docker build -q -f "${REPO_ROOT}/rust/collector.Dockerfile" -t "otlp-mmap-collector:v2" "${REPO_ROOT}/rust" >/dev/null
    for lang in ${LANGUAGES}; do
      echo "  building ${lang}..."
      build_image_for_lang "${lang}"
    done
  fi

  docker network create "${net_name}" >/dev/null
  docker volume create \
    --driver local \
    --opt type=tmpfs \
    --opt device=tmpfs \
    --opt o=size=256m,uid=10001,gid=10001,mode=0770 \
    "${vol_name}" >/dev/null

  # Start collector draining the shared tmpfs volume (no downstream needed to measure ring drain,
  # or export to localhost unreachable; collector drains rings non-blocking).
  docker run -d --name "${col_name}" --network "${net_name}" \
    --user 10001:10001 \
    -e OTLP_MMAP_DIR=/otlp/export \
    -e OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
    -e OTLP_MMAP_FLUSH_INTERVAL_MS=5000 \
    -e OTLP_MMAP_METRIC_INTERVAL_MS=5000 \
    -v "${vol_name}:/otlp/export" \
    "otlp-mmap-collector:v2" >/dev/null

  echo ""
  echo "=== OTLP-MMAP v2 Cross-Language Container Benchmark ==="
  echo "Workload per container: ${BENCH_SPANS} spans + ${BENCH_METRICS}x2 metrics + ${BENCH_LOGS} logs = ${TOTAL_OPS} ops"
  echo ""
  printf "| %-10s | %12s | %15s | %14s | %22s | %9s |\n" "Language" "Wall Time" "Throughput" "Dropped Frames" "Per-Lane (M / T / L)" "Loss %"
  printf "| %-10s | %12s | %15s | %14s | %22s | %9s |\n" "----------" "------------" "---------------" "--------------" "----------------------" "---------"

  for lang in ${LANGUAGES}; do
    local t0 t1 elapsed_ns elapsed_ms ops_sec drop_stats dropped d_m d_t d_l loss_pct
    t0="$(date +%s%N)"
    docker run --rm --network "${net_name}" \
      --user 10001:10001 \
      -e "OTLP_MMAP_FILE=/otlp/export/${lang}.otlp" \
      -e "OTLP_MMAP_DEMO_SERVICE=bench-${lang}" \
      -e "OTLP_MMAP_DEMO_SPANS=${BENCH_SPANS}" \
      -e "OTLP_MMAP_DEMO_METRICS=${BENCH_METRICS}" \
      -e "OTLP_MMAP_DEMO_LOGS=${BENCH_LOGS}" \
      -e "OTLP_MMAP_DEMO_MODE=normal" \
      -v "${vol_name}:/otlp/export" \
      "otlp-mmap-demo-${lang}:v2" >/dev/null
    t1="$(date +%s%N)"

    elapsed_ns=$((t1 - t0))
    elapsed_ms="$(python3 -c "print(f'{${elapsed_ns}/1e6:.1f} ms')")"
    ops_sec="$(python3 -c "print(f'{${TOTAL_OPS}/(${elapsed_ns}/1e9):,.0f} ops/s')")"

    # Read File Header CL1 dropped_frames (offset 88) and per-lane lane_dropped_frames
    # (Metrics=312, Traces=376, Logs=440, LE u64, spec Section 4)
    drop_stats="$(docker run --rm --user 10001:10001 -v "${vol_name}:/otlp/export:ro" \
      "${HELPER_IMAGE}" sh -c "
        tot=\$(od -An -tu8 -j88 -N8 /otlp/export/${lang}.otlp 2>/dev/null | tr -d ' ')
        lm=\$(od -An -tu8 -j312 -N8 /otlp/export/${lang}.otlp 2>/dev/null | tr -d ' ')
        lt=\$(od -An -tu8 -j376 -N8 /otlp/export/${lang}.otlp 2>/dev/null | tr -d ' ')
        ll=\$(od -An -tu8 -j440 -N8 /otlp/export/${lang}.otlp 2>/dev/null | tr -d ' ')
        printf '%s %s %s %s' \"\${tot:-0}\" \"\${lm:-0}\" \"\${lt:-0}\" \"\${ll:-0}\"
      " || echo "0 0 0 0")"
    read -r dropped d_m d_t d_l <<< "${drop_stats}"
    loss_pct="$(python3 -c "print(f'{(${dropped:-0}/${TOTAL_OPS})*100:.2f}%' if ${TOTAL_OPS}>0 else '0.00%')")"

    printf "| %-10s | %12s | %15s | %14s | %22s | %9s |\n" \
      "${lang}" "${elapsed_ms}" "${ops_sec}" "${dropped:-0}" "${d_m:-0} / ${d_t:-0} / ${d_l:-0}" "${loss_pct}"
  done
  echo ""
  echo "Note: --docker timings include container startup + JVM/VM initialization."
  echo "Use './demos/bench-compare.sh --native' for steady-state in-process micro-benchmarks."
}

run_native_compare() {
  echo "=== OTLP-MMAP v2 Native Micro-Benchmark Suite ==="
  for lang in ${LANGUAGES}; do
    echo ""
    echo "--- [${lang}] ---"
    case "${lang}" in
      rust)
        if [[ -d "${REPO_ROOT}/rust" ]]; then
          (cd "${REPO_ROOT}/rust" && cargo bench --workspace --exclude otlp-mmap-pybindings -- --quick)
        else
          echo "  skipped (rust/ not present)"
        fi
        ;;
      go)
        if [[ -d "${REPO_ROOT}/sdk/go" ]]; then
          (cd "${REPO_ROOT}/sdk/go" && go test -run=^$ -bench=. -benchmem -benchtime=200ms ./...)
        else
          echo "  skipped (sdk/go/ not present)"
        fi
        ;;
      java)
        if [[ -d "${REPO_ROOT}/sdk/java" ]]; then
          if command -v mvn >/dev/null 2>&1; then
            (cd "${REPO_ROOT}/sdk/java" && mvn -B -q test-compile exec:java -Dexec.mainClass="com.github.jsuereth.otlp.mmap.benchmark.MmapBenchmark" 2>/dev/null || echo "  run Java benchmark via maven:3.9-eclipse-temurin-25 container")
          else
            echo "  mvn not on host; run Java benchmark inside maven:3.9-eclipse-temurin-25 container"
          fi
        else
          echo "  skipped (sdk/java/ not present)"
        fi
        ;;
      python)
        if [[ -d "${REPO_ROOT}/sdk/python" ]]; then
          (cd "${REPO_ROOT}/sdk/python" && python3 -m pytest -q --benchmark-only 2>/dev/null || echo "  skipped (install otlp-mmap-pybindings + pytest-benchmark)")
        else
          echo "  skipped (sdk/python/ not present)"
        fi
        ;;
      nodejs)
        if [[ -d "${REPO_ROOT}/sdk/nodejs" ]]; then
          (cd "${REPO_ROOT}/sdk/nodejs" && npm run bench 2>/dev/null || node bench/*.mjs 2>/dev/null || echo "  build sdk/nodejs first with 'npm run build'")
        else
          echo "  skipped (sdk/nodejs/ not present)"
        fi
        ;;
      *)
        echo "ERROR: unknown language '${lang}'" >&2
        return 1
        ;;
    esac
  done
}

case "${MODE}" in
  --docker)
    run_docker_compare
    ;;
  --native)
    run_native_compare
    ;;
  -h|--help)
    sed -n '2,12p' "$0"
    ;;
  *)
    echo "Usage: $0 [--docker | --native]" >&2
    exit 2
    ;;
esac
