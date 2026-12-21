#!/usr/bin/env bash
# Controlled, sequential head-to-head Docker benchmark comparing:
#   - Traditional OpenTelemetry SDK (OTLP/gRPC with BatchSpanProcessor +
#     PeriodicExportingMetricReader/PeriodicMetricReader + BatchLogRecordProcessor)
#   - OTLP-MMAP v2 SDK + otlp-mmap-collector sidecar
#
# Runs Java 25, Go 1.26, Python 3.14, and Node.js 24 HTTP servers (/hello + /fib?n=15
# emitting Span + Counter + Histogram + Log on every request), one stack at a time
# so pure and mmap NEVER contend for CPU, under identical container limits.
#
# Measures:
#   1. fixed-rate        : Apples-to-apples sustained fixed-RPS workload (5s warmup + 20s measured)
#   2. saturation        : Max-RPS closed-loop concurrency benchmark (5s warmup + 20s measured)
#   3. concurrency-sweep : Optional (--sweep / RUN_CONCURRENCY_SWEEP=1) closed-loop sweep across
#                          c = 1, 4, 16, 32 for all languages (3s warmup + 10s measured per point)
#
# Collects:
#   - HTTP Throughput (req/s), request/error counts, and Latency (mean, p50, p95, p99 ms)
#   - Exact CPU core-seconds, Avg CPU%, and CPU-ms per 1,000 requests from Linux cgroup v2 cpu.stat
#   - Working-set RAM (memory.current avg & memory.peak MiB) + private anonymous RSS (memory.stat anon)
#   - Separate accounting for: pure App, mmap App only, otlp-mmap-collector Sidecar, and mmap Total (App + Sidecar)
#   - Downstream OTel Collector accepted telemetry counts (spans, metric points, log records),
#     exact expected counts (warmup + measured), computed span/log drop %, and mmap dropped_frames
#
# Usage:
#   ./demos/vs-pure-sdk/run_comparison.sh
#   ./demos/vs-pure-sdk/run_comparison.sh --sweep
#   SKIP_BUILD=1 JSON_OUT=demos/vs-pure-sdk/results.json ./demos/vs-pure-sdk/run_comparison.sh --sweep
#   ./demos/vs-pure-sdk/run_comparison.sh --sweep-only --skip-build

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# renovate: datasource=docker depName=curlimages/curl
CURL_IMAGE="curlimages/curl:8.21.0"
# renovate: datasource=docker depName=otel/opentelemetry-collector-contrib
OTEL_IMAGE="otel/opentelemetry-collector-contrib:0.161.0"
# renovate: datasource=docker depName=alpine
HELPER_IMAGE="alpine:3.24"

SKIP_BUILD="${SKIP_BUILD:-0}"
WARMUP_SECS="${WARMUP_SECS:-5}"
DURATION_SECS="${DURATION_SECS:-20}"
APP_CPUS="${APP_CPUS:-2}"
APP_MEM="${APP_MEM:-1g}"
COLLECTOR_CPUS="${COLLECTOR_CPUS:-1}"
COLLECTOR_MEM="${COLLECTOR_MEM:-256m}"
MMAP_PRESET="${MMAP_PRESET:-standard}"

JAVA_THREADS="${JAVA_THREADS:-16}"
JAVA_CONCURRENCY="${JAVA_CONCURRENCY:-32}"
JAVA_FIXED_RPS="${JAVA_FIXED_RPS:-4000}"

GO_CONCURRENCY="${GO_CONCURRENCY:-32}"
GO_FIXED_RPS="${GO_FIXED_RPS:-8000}"

PYTHON_THREADS="${PYTHON_THREADS:-8}"
PYTHON_CONCURRENCY="${PYTHON_CONCURRENCY:-16}"
PYTHON_FIXED_RPS="${PYTHON_FIXED_RPS:-350}"

NODEJS_CONCURRENCY="${NODEJS_CONCURRENCY:-32}"
NODEJS_FIXED_RPS="${NODEJS_FIXED_RPS:-2000}"

LANGUAGES="${LANGUAGES:-java go python nodejs}"
MODES="${MODES:-pure mmap mmap-otap}"
OTLP_COMPRESSION="${OTLP_COMPRESSION:-gzip}"
OTAP_IPC_COMPRESSION="${OTAP_IPC_COMPRESSION:-none}"
OTAP_GRPC_COMPRESSION="${OTAP_GRPC_COMPRESSION:-zstd}"
CASES="${CASES:-fixed-rate saturation}"
RUN_CONCURRENCY_SWEEP="${RUN_CONCURRENCY_SWEEP:-0}"
RUN_COMPRESSION_ISOLATION="${RUN_COMPRESSION_ISOLATION:-0}"
SWEEP_CONCURRENCIES="${SWEEP_CONCURRENCIES:-1 4 16 32}"
SWEEP_WARMUP_SECS="${SWEEP_WARMUP_SECS:-3}"
SWEEP_DURATION_SECS="${SWEEP_DURATION_SECS:-10}"
ISO_WARMUP_SECS="${ISO_WARMUP_SECS:-3}"
ISO_DURATION_SECS="${ISO_DURATION_SECS:-10}"
JSON_OUT="${JSON_OUT:-}"
MERGE_JSON="${MERGE_JSON:-0}"

usage() {
  cat <<'EOF'
Usage: ./demos/vs-pure-sdk/run_comparison.sh [OPTIONS]

Options:
  --sweep                  Also run 4-language concurrency scaling sweep (c = 1, 4, 16, 32)
  --sweep-only             Run only the concurrency scaling sweep (skip fixed-rate & saturation)
  --compression-isolation  Also run 10-trial Go compressor-matched isolation matrix (none/gzip/zstd)
  --skip-build             Reuse already-built Docker images (same as SKIP_BUILD=1)
  --modes "<list>"         Space-separated modes to run (default: "pure mmap mmap-otap")
  --json-out <path>        Write structured benchmark JSON report to <path>
  --merge-into <path>      Merge newly run trials into an existing <path> JSON (replaces only
                           matching (case, lang, concurrency, mode) entries & recomputes deltas)
  -h, --help               Show this help text

Environment overrides:
  LANGUAGES="java go python nodejs"
  MODES="pure mmap mmap-otap"
  OTLP_COMPRESSION="gzip"       # gzip | zstd (collector only) | none
  OTAP_IPC_COMPRESSION="none"   # zstd | lz4 | none
  OTAP_GRPC_COMPRESSION="zstd"  # zstd | gzip | none
  CASES="fixed-rate saturation"
  RUN_CONCURRENCY_SWEEP=1
  RUN_COMPRESSION_ISOLATION=1
  SWEEP_CONCURRENCIES="1 4 16 32"
  SWEEP_WARMUP_SECS=3 SWEEP_DURATION_SECS=10
  WARMUP_SECS=5 DURATION_SECS=20
  APP_CPUS=2 APP_MEM=1g COLLECTOR_CPUS=1 COLLECTOR_MEM=256m MMAP_PRESET=standard
  JSON_OUT=demos/vs-pure-sdk/results.json
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --sweep)
      RUN_CONCURRENCY_SWEEP=1
      shift
      ;;
    --sweep-only)
      RUN_CONCURRENCY_SWEEP=1
      CASES=""
      shift
      ;;
    --compression-isolation)
      RUN_COMPRESSION_ISOLATION=1
      shift
      ;;
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --modes)
      MODES="$2"
      shift 2
      ;;
    --json-out)
      JSON_OUT="$2"
      shift 2
      ;;
    --merge-into)
      JSON_OUT="$2"
      MERGE_JSON=1
      shift 2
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

RUN_ID="vsbench-$$"
TMP_DIR="$(mktemp -d "/tmp/${RUN_ID}.XXXXXX")"
RESULTS_JSONL="${TMP_DIR}/runs.jsonl"
ISO_JSONL="${TMP_DIR}/iso.jsonl"
: > "${RESULTS_JSONL}"
: > "${ISO_JSONL}"

cleanup() {
  docker rm -f \
    "${RUN_ID}-otelcol" \
    "${RUN_ID}-mmapcol" \
    "${RUN_ID}-app" \
    "${RUN_ID}-loadgen" >/dev/null 2>&1 || true
  docker volume rm -f "${RUN_ID}-mmap" >/dev/null 2>&1 || true
  docker network rm "${RUN_ID}-net" >/dev/null 2>&1 || true
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2
}

build_images() {
  if [[ "${SKIP_BUILD}" == "1" ]]; then
    log "SKIP_BUILD=1: reusing existing Docker images"
    return
  fi
  log "Building benchmark Docker images..."
  docker build -q -f "${REPO_ROOT}/rust/collector.Dockerfile" -t "otlp-mmap-collector:v2" "${REPO_ROOT}/rust" >/dev/null
  docker build -q -f "${SCRIPT_DIR}/loadgen/Dockerfile" -t "otlp-mmap-bench-loadgen:v2" "${SCRIPT_DIR}/loadgen" >/dev/null
  for lang in ${LANGUAGES}; do
    case "${lang}" in
      java)
        log "  building otlp-mmap-vs-pure-java:v2..."
        local m2_args=()
        local m2_dir="${M2_REPO:-${HOME}/.m2/repository}"
        if [[ -d "${m2_dir}" ]]; then
          m2_args=(--build-context "m2=${m2_dir}")
        fi
        docker build -q "${m2_args[@]}" -f "${SCRIPT_DIR}/java-server/Dockerfile" -t "otlp-mmap-vs-pure-java:v2" "${REPO_ROOT}" >/dev/null
        ;;
      python)
        log "  building otlp-mmap-vs-pure-python:v2..."
        docker build -q -f "${SCRIPT_DIR}/python-server/Dockerfile" -t "otlp-mmap-vs-pure-python:v2" "${REPO_ROOT}" >/dev/null
        ;;
      go)
        log "  building otlp-mmap-vs-pure-go:v2..."
        docker build -q -f "${SCRIPT_DIR}/go-server/Dockerfile" -t "otlp-mmap-vs-pure-go:v2" "${REPO_ROOT}" >/dev/null
        ;;
      nodejs)
        log "  building otlp-mmap-vs-pure-nodejs:v2..."
        docker build -q -f "${SCRIPT_DIR}/nodejs-server/Dockerfile" -t "otlp-mmap-vs-pure-nodejs:v2" "${REPO_ROOT}" >/dev/null
        ;;
      *)
        echo "ERROR: unsupported language '${lang}'" >&2
        exit 1
        ;;
    esac
  done
  log "All images built cleanly."
}

# Locate host cgroup v2 directory for a container (zero observer effect when readable).
find_cgroup_dir() {
  local cname="$1"
  local cid
  cid="$(docker inspect -f '{{.Id}}' "${cname}" 2>/dev/null || true)"
  if [[ -z "${cid}" ]]; then
    echo ""
    return
  fi
  for candidate in \
    "/sys/fs/cgroup/system.slice/docker-${cid}.scope" \
    "/sys/fs/cgroup/docker/${cid}"; do
    if [[ -r "${candidate}/cpu.stat" && -r "${candidate}/memory.current" ]]; then
      echo "${candidate}"
      return
    fi
  done
  echo ""
}

read_docker_stats_field() {
  local cname="$1"
  local field="$2"
  if [[ -S /var/run/docker.sock ]]; then
    curl -sf --unix-socket /var/run/docker.sock \
      "http://localhost/containers/${cname}/stats?stream=false&one-shot=true" 2>/dev/null \
      | python3 -c '
import json, sys
field = sys.argv[1]
try:
    d = json.load(sys.stdin)
    if field == "cpu_usec":
        print(int(d.get("cpu_stats", {}).get("cpu_usage", {}).get("total_usage", 0)) // 1000)
    elif field == "mem_current":
        print(int(d.get("memory_stats", {}).get("usage", 0)))
    elif field == "mem_peak":
        ms = d.get("memory_stats", {})
        print(int(ms.get("max_usage") or ms.get("usage", 0)))
    elif field == "mem_anon":
        st = d.get("memory_stats", {}).get("stats") or {}
        print(int(st.get("anon", st.get("rss", 0))))
    else:
        print(0)
except Exception:
    print(0)
' "${field}"
  else
    echo "0"
  fi
}

read_cpu_usec() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/cpu.stat" ]]; then
    awk '/^usage_usec /{print $2}' "${cgdir}/cpu.stat"
  else
    local v
    v="$(read_docker_stats_field "${cname}" cpu_usec)"
    if [[ -n "${v}" && "${v}" != "0" ]]; then
      echo "${v}"
    else
      docker exec "${cname}" sh -c 'while read k v; do [ "$k" = "usage_usec" ] && echo "$v"; done < /sys/fs/cgroup/cpu.stat'
    fi
  fi
}

read_mem_current_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.current" ]]; then
    cat "${cgdir}/memory.current"
  else
    local v
    v="$(read_docker_stats_field "${cname}" mem_current)"
    if [[ -n "${v}" && "${v}" != "0" ]]; then
      echo "${v}"
    else
      docker exec "${cname}" cat /sys/fs/cgroup/memory.current
    fi
  fi
}

read_mem_peak_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.peak" ]]; then
    cat "${cgdir}/memory.peak"
  else
    local v
    v="$(read_docker_stats_field "${cname}" mem_peak)"
    if [[ -n "${v}" && "${v}" != "0" ]]; then
      echo "${v}"
    else
      docker exec "${cname}" cat /sys/fs/cgroup/memory.peak 2>/dev/null || read_mem_current_bytes "${cname}" "${cgdir}"
    fi
  fi
}

read_mem_anon_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.stat" ]]; then
    awk '/^anon /{print $2}' "${cgdir}/memory.stat"
  else
    local v
    v="$(read_docker_stats_field "${cname}" mem_anon)"
    if [[ -n "${v}" && "${v}" != "0" ]]; then
      echo "${v}"
    else
      docker exec "${cname}" sh -c 'while read k v; do [ "$k" = "anon" ] && echo "$v"; done < /sys/fs/cgroup/memory.stat'
    fi
  fi
}

is_mmap_mode() {
  [[ "$1" == "mmap" || "$1" == "mmap-otap" ]]
}

# Read exact integer rx_bytes and tx_bytes summed across all container NICs via Docker Engine API
# (zero observer effect; works on distroless/scratch images like otel-collector-contrib).
read_net_rx_tx_bytes() {
  local cname="$1"
  curl -sf --unix-socket /var/run/docker.sock \
    "http://localhost/containers/${cname}/stats?stream=false&one-shot=true" 2>/dev/null \
    | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
    nets = d.get("networks") or {}
    rx = sum(int(v.get("rx_bytes", 0)) for v in nets.values())
    tx = sum(int(v.get("tx_bytes", 0)) for v in nets.values())
    print(f"{rx} {tx}")
except Exception:
    print("0 0")
'
}

wait_http_ready() {
  local net="$1"
  local url="$2"
  local max_tries="${3:-60}"
  for ((i=0; i<max_tries; i++)); do
    if docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

scrape_otelcol_counts() {
  local net="$1"
  local metrics_8888 metrics_8889
  metrics_8888="$(docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-otelcol:8888/metrics" 2>/dev/null || true)"
  metrics_8889="$(docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-otelcol:8889/metrics" 2>/dev/null || true)"
  python3 - "${metrics_8888}" "${metrics_8889}" <<'PYEOF'
import json, re, sys
txt8888, txt8889 = sys.argv[1], sys.argv[2]
def sum_metric(txt, prefix):
    total = 0.0
    for line in txt.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if line.startswith(prefix):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    total += float(parts[-1])
                except ValueError:
                    pass
    return int(round(total))

counter_obs = 0
hist_obs = 0
for line in txt8889.splitlines():
    if line.startswith("#") or not line.strip():
        continue
    sline = line.strip()
    mc = re.match(r"^http_server_requests[a-z_]*_total\{[^}]*\}\s+([0-9eE.+-]+)$", sline)
    if mc:
        counter_obs += int(round(float(mc.group(1))))
        continue
    mh = re.match(r"^http_server_duration_ms[a-z_]*_count\{[^}]*\}\s+([0-9eE.+-]+)$", sline)
    if mh:
        hist_obs += int(round(float(mh.group(1))))

print(json.dumps({
    "spans": sum_metric(txt8888, "otelcol_receiver_accepted_spans"),
    "metric_points": sum_metric(txt8888, "otelcol_receiver_accepted_metric_points"),
    "logs": sum_metric(txt8888, "otelcol_receiver_accepted_log_records"),
    "metric_counter_obs": counter_obs,
    "metric_hist_obs": hist_obs,
    "metric_observations": counter_obs + hist_obs,
}))
PYEOF
}

run_single_trial() {
  local lang="$1"
  local mode="$2"        # pure | mmap
  local case_name="$3"   # saturation | fixed-rate | concurrency-sweep
  local override_conc="${4:-}"
  local override_warmup="${5:-}"
  local override_dur="${6:-}"

  local image threads concurrency target_rps
  case "${lang}" in
    java)
      image="otlp-mmap-vs-pure-java:v2"
      threads="${JAVA_THREADS}"
      concurrency="${JAVA_CONCURRENCY}"
      target_rps="${JAVA_FIXED_RPS}"
      ;;
    python)
      image="otlp-mmap-vs-pure-python:v2"
      threads="${PYTHON_THREADS}"
      concurrency="${PYTHON_CONCURRENCY}"
      target_rps="${PYTHON_FIXED_RPS}"
      ;;
    go)
      image="otlp-mmap-vs-pure-go:v2"
      threads="0"
      concurrency="${GO_CONCURRENCY}"
      target_rps="${GO_FIXED_RPS}"
      ;;
    nodejs)
      image="otlp-mmap-vs-pure-nodejs:v2"
      threads="0"
      concurrency="${NODEJS_CONCURRENCY}"
      target_rps="${NODEJS_FIXED_RPS}"
      ;;
    *)
      echo "ERROR: unsupported language '${lang}'" >&2
      exit 1
      ;;
  esac

  if [[ -n "${override_conc}" ]]; then
    concurrency="${override_conc}"
  fi
  local warmup_s="${override_warmup:-${WARMUP_SECS}}"
  local dur_s="${override_dur:-${DURATION_SECS}}"

  local loadgen_mode="${case_name}"
  if [[ "${case_name}" == "concurrency-sweep" ]]; then
    loadgen_mode="saturation"
  fi

  local trial_tag="${lang}_${mode}_${case_name}_c${concurrency}"
  local net="${RUN_ID}-net"
  local vol="${RUN_ID}-mmap"
  local otelcol="${RUN_ID}-otelcol"
  local mmapcol="${RUN_ID}-mmapcol"
  local app="${RUN_ID}-app"

  # Fresh isolated network + tmpfs volume + fresh OTel Collector per trial
  docker rm -f "${app}" "${mmapcol}" "${otelcol}" >/dev/null 2>&1 || true
  docker volume rm -f "${vol}" >/dev/null 2>&1 || true
  docker network rm "${net}" >/dev/null 2>&1 || true

  docker network create "${net}" >/dev/null
  docker volume create \
    --driver local \
    --opt type=tmpfs \
    --opt device=tmpfs \
    --opt o=size=256m,uid=10001,gid=10001,mode=0770 \
    "${vol}" >/dev/null

  local otelcol_cfg="${SCRIPT_DIR}/otel-collector-config.yaml"
  if [[ "${mode}" == "mmap-otap" ]]; then
    otelcol_cfg="${SCRIPT_DIR}/otel-collector-otap-config.yaml"
  fi

  log "=== [${lang} | ${mode} | ${case_name} | c=${concurrency}] Starting downstream OTel Collector ==="
  docker run -d --name "${otelcol}" --network "${net}" \
    --user 10001:10001 \
    --cpus=2 --memory=1g \
    -v "${otelcol_cfg}:/etc/otelcol-contrib/config.yaml:ro" \
    "${OTEL_IMAGE}" \
    --config=/etc/otelcol-contrib/config.yaml >/dev/null

  if ! wait_http_ready "${net}" "http://${otelcol}:13133/" 40; then
    echo "ERROR: otel-collector failed to become healthy" >&2
    docker logs "${otelcol}" >&2 || true
    exit 1
  fi

  local col_cg=""
  local export_proto="otlp"
  if [[ "${mode}" == "mmap-otap" ]]; then
    export_proto="otap"
  fi
  if is_mmap_mode "${mode}"; then
    docker run -d --name "${mmapcol}" --network "${net}" \
      --user 10001:10001 \
      --cpus="${COLLECTOR_CPUS}" --memory="${COLLECTOR_MEM}" \
      -e OTLP_MMAP_DIR=/otlp/export \
      -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${otelcol}:4317" \
      -e "OTEL_EXPORTER_OTLP_COMPRESSION=${OTLP_COMPRESSION}" \
      -e "OTLP_MMAP_EXPORT_PROTOCOL=${export_proto}" \
      -e "OTLP_MMAP_OTAP_IPC_COMPRESSION=${OTAP_IPC_COMPRESSION}" \
      -e "OTLP_MMAP_OTAP_GRPC_COMPRESSION=${OTAP_GRPC_COMPRESSION}" \
      -e OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
      -e OTLP_MMAP_METRIC_INTERVAL_MS=1000 \
      -v "${vol}:/otlp/export" \
      otlp-mmap-collector:v2 >/dev/null
    sleep 0.5
    col_cg="$(find_cgroup_dir "${mmapcol}")"
  fi

  local mmap_file="/otlp/export/${lang}.otlp"
  local app_otel_mode="pure"
  local extra_args=()
  if is_mmap_mode "${mode}"; then
    app_otel_mode="mmap"
    extra_args+=(-v "${vol}:/otlp/export" -e "OTLP_MMAP_FILE=${mmap_file}" -e "OTLP_MMAP_PRESET=${MMAP_PRESET}")
  elif [[ "${OTLP_COMPRESSION}" != "none" ]]; then
    extra_args+=(-e "OTEL_EXPORTER_OTLP_COMPRESSION=${OTLP_COMPRESSION}")
  fi

  docker run -d --name "${app}" --network "${net}" \
    --user 10001:10001 \
    --cpus="${APP_CPUS}" --memory="${APP_MEM}" \
    -e "OTEL_MODE=${app_otel_mode}" \
    -e "OTEL_SERVICE_NAME=bench-${lang}-${mode}" \
    -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${otelcol}:4317" \
    -e "HTTP_PORT=8080" \
    -e "HTTP_THREADS=${threads}" \
    "${extra_args[@]}" \
    "${image}" >/dev/null

  if ! wait_http_ready "${net}" "http://${app}:8080/health" 60; then
    echo "ERROR: app ${lang}/${mode} failed to become healthy" >&2
    docker logs "${app}" >&2 || true
    exit 1
  fi

  local app_cg
  app_cg="$(find_cgroup_dir "${app}")"

  local loadgen_args=(-target "http://${app}:8080" -mode "${loadgen_mode}" -concurrency "${concurrency}" -fib-n 15)
  if [[ "${loadgen_mode}" == "fixed-rate" ]]; then
    loadgen_args+=(-rps "${target_rps}")
  fi

  # 1. Warmup phase (JIT compile, connection pool, dictionary interning, steady state)
  #    Capture warmup JSON so we know exact expected_spans / expected_logs across warmup + measured!
  log "  warmup (${warmup_s}s)..."
  local warmup_json_file="${TMP_DIR}/warmup_${trial_tag}.json"
  docker run --rm --user 10001:10001 --network "${net}" --cpus=2 --memory=512m \
    otlp-mmap-bench-loadgen:v2 \
    "${loadgen_args[@]}" -warmup 0s -duration "${warmup_s}s" \
    >"${warmup_json_file}" 2>/dev/null

  # Let the final 1s warmup export batch flush cleanly before snapshotting CPU & network counters
  sleep 1.5

  # 2. Snapshot cgroup CPU counters & downstream OTel Collector network byte counters right before measured window
  local t0_ns app_cpu0 col_cpu0 otel_rx0 otel_tx0
  read -r otel_rx0 otel_tx0 <<< "$(read_net_rx_tx_bytes "${otelcol}")"
  t0_ns="$(date +%s%N)"
  app_cpu0="$(read_cpu_usec "${app}" "${app_cg}")"
  col_cpu0=0
  if is_mmap_mode "${mode}"; then
    col_cpu0="$(read_cpu_usec "${mmapcol}" "${col_cg}")"
  fi

  # 3. Background RAM sampler (host cgroupfs, zero observer effect on container CPU)
  local mem_log="${TMP_DIR}/mem_${trial_tag}.csv"
  : > "${mem_log}"
  (
    while true; do
      local a_cur a_anon c_cur c_anon
      a_cur="$(read_mem_current_bytes "${app}" "${app_cg}" 2>/dev/null || echo 0)"
      a_anon="$(read_mem_anon_bytes "${app}" "${app_cg}" 2>/dev/null || echo 0)"
      if is_mmap_mode "${mode}"; then
        c_cur="$(read_mem_current_bytes "${mmapcol}" "${col_cg}" 2>/dev/null || echo 0)"
        c_anon="$(read_mem_anon_bytes "${mmapcol}" "${col_cg}" 2>/dev/null || echo 0)"
      else
        c_cur=0
        c_anon=0
      fi
      echo "${a_cur},${a_anon},${c_cur},${c_anon}" >> "${mem_log}"
      sleep 0.5
    done
  ) &
  local sampler_pid=$!

  # 4. Run measured load window
  if [[ "${loadgen_mode}" == "fixed-rate" ]]; then
    log "  measuring (${dur_s}s, mode=${case_name}, concurrency=${concurrency}, target_rps=${target_rps})..."
  else
    log "  measuring (${dur_s}s, mode=${case_name}, concurrency=${concurrency})..."
  fi
  local load_json_file="${TMP_DIR}/load_${trial_tag}.json"
  docker run --rm --user 10001:10001 --network "${net}" --cpus=2 --memory=512m \
    otlp-mmap-bench-loadgen:v2 \
    "${loadgen_args[@]}" -warmup 0s -duration "${dur_s}s" \
    >"${load_json_file}" 2>/dev/null

  # 5. Snapshot cgroup CPU + peak RAM immediately at end of measured window
  local t1_ns app_cpu1 col_cpu1 app_peak col_peak
  app_cpu1="$(read_cpu_usec "${app}" "${app_cg}")"
  app_peak="$(read_mem_peak_bytes "${app}" "${app_cg}")"
  col_cpu1=0
  col_peak=0
  if is_mmap_mode "${mode}"; then
    col_cpu1="$(read_cpu_usec "${mmapcol}" "${col_cg}")"
    col_peak="$(read_mem_peak_bytes "${mmapcol}" "${col_cg}")"
  fi
  t1_ns="$(date +%s%N)"

  kill "${sampler_pid}" >/dev/null 2>&1 || true
  wait "${sampler_pid}" 2>/dev/null || true

  # 6. Flush & drain all remaining telemetry from the measured window, then snapshot
  #    downstream OTel Collector rx_bytes BEFORE scraping :8888/metrics so network bytes
  #    reflect strictly telemetry wire traffic for the measured window.
  docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${app}:8080/flush" >/dev/null 2>&1 || true
  sleep 2.5
  local otel_rx1 otel_tx1
  read -r otel_rx1 otel_tx1 <<< "$(read_net_rx_tx_bytes "${otelcol}")"
  local otelcol_counts
  otelcol_counts="$(scrape_otelcol_counts "${net}")"

  local dropped_frames=0
  local dropped_lanes_json='{"metrics":0,"traces":0,"logs":0}'
  if is_mmap_mode "${mode}"; then
    dropped_lanes_json="$(docker run --rm --user 10001:10001 -v "${vol}:/otlp/export:ro" \
      "${HELPER_IMAGE}" sh -c "
        tot=\$(od -An -tu8 -j88 -N8 ${mmap_file} 2>/dev/null | tr -d ' ')
        lm=\$(od -An -tu8 -j312 -N8 ${mmap_file} 2>/dev/null | tr -d ' ')
        lt=\$(od -An -tu8 -j376 -N8 ${mmap_file} 2>/dev/null | tr -d ' ')
        ll=\$(od -An -tu8 -j440 -N8 ${mmap_file} 2>/dev/null | tr -d ' ')
        printf '{\"total\":%s,\"metrics\":%s,\"traces\":%s,\"logs\":%s}' \"\${tot:-0}\" \"\${lm:-0}\" \"\${lt:-0}\" \"\${ll:-0}\"
      " || echo '{"total":0,"metrics":0,"traces":0,"logs":0}')"
    dropped_frames="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get("total",0))' "${dropped_lanes_json}" 2>/dev/null || echo 0)"
  fi

  # 7. Record complete trial result as one JSON line
  python3 - "${lang}" "${mode}" "${case_name}" "${concurrency}" \
    "${warmup_s}" "${dur_s}" \
    "${t0_ns}" "${t1_ns}" \
    "${app_cpu0}" "${app_cpu1}" "${app_peak}" \
    "${col_cpu0}" "${col_cpu1}" "${col_peak}" \
    "${otel_rx0}" "${otel_rx1}" "${otel_tx0}" "${otel_tx1}" \
    "${dropped_frames}" "${dropped_lanes_json}" "${warmup_json_file}" "${load_json_file}" "${mem_log}" "${otelcol_counts}" >> "${RESULTS_JSONL}" <<'PYEOF'
import json, sys

(
    lang, mode, case_name, concurrency_str,
    warmup_s_str, dur_s_str,
    t0_ns, t1_ns,
    app_cpu0, app_cpu1, app_peak,
    col_cpu0, col_cpu1, col_peak,
    otel_rx0, otel_rx1, otel_tx0, otel_tx1,
    dropped_frames, dropped_lanes_str, warmup_json_file, load_json_file, mem_log, otelcol_counts_str,
) = sys.argv[1:25]

with open(warmup_json_file, "r", encoding="utf-8") as fh:
    warmup_load = json.load(fh)
with open(load_json_file, "r", encoding="utf-8") as fh:
    load = json.load(fh)

a_curs, a_anons, c_curs, c_anons = [], [], [], []
with open(mem_log, "r", encoding="utf-8") as fh:
    for line in fh:
        parts = line.strip().split(",")
        if len(parts) == 4:
            a_curs.append(int(parts[0]))
            a_anons.append(int(parts[1]))
            c_curs.append(int(parts[2]))
            c_anons.append(int(parts[3]))

def mean_mib(vals):
    return (sum(vals) / len(vals)) / (1024.0 * 1024.0) if vals else 0.0

wall_secs = (int(t1_ns) - int(t0_ns)) / 1e9
app_cpu_usec = max(0, int(app_cpu1) - int(app_cpu0))
col_cpu_usec = max(0, int(col_cpu1) - int(col_cpu0))
tot_cpu_usec = app_cpu_usec + col_cpu_usec

net_rx_bytes = max(0, int(otel_rx1) - int(otel_rx0))
net_tx_bytes = max(0, int(otel_tx1) - int(otel_tx0))

ok_reqs = max(1, int(load["success_requests"]))
warmup_ok_reqs = int(warmup_load.get("success_requests", 0))
expected_events = warmup_ok_reqs + int(load["success_requests"])
otelcol = json.loads(otelcol_counts_str)

def drop_pct(received, expected):
    if expected <= 0:
        return 0.0
    return round(max(0.0, (expected - received) / expected * 100.0), 2)

def delivery_pct(received, expected):
    if expected <= 0:
        return 100.0
    return round(min(100.0, (received / expected) * 100.0), 2)

span_drop = drop_pct(otelcol["spans"], expected_events)
log_drop = drop_pct(otelcol["logs"], expected_events)
expected_metric_obs = 2 * expected_events
received_metric_obs = int(otelcol.get("metric_observations", 0))
metric_drop = drop_pct(received_metric_obs, expected_metric_obs)
dropped_lanes = json.loads(dropped_lanes_str)
dropped_lanes_clean = {
    "metrics": int(dropped_lanes.get("metrics", 0)),
    "traces": int(dropped_lanes.get("traces", 0)),
    "logs": int(dropped_lanes.get("logs", 0)),
}
has_drops = (
    span_drop > 0.1
    or log_drop > 0.1
    or metric_drop > 0.1
    or int(dropped_frames) > 0
)

record = {
    "lang": lang,
    "mode": mode,
    "case": case_name,
    "concurrency": int(concurrency_str),
    "window": {
        "warmup_secs": int(warmup_s_str),
        "measured_secs": int(dur_s_str),
    },
    "wall_secs": round(wall_secs, 4),
    "warmup_requests": warmup_ok_reqs,
    "load": load,
    "app": {
        "cpu_core_secs": round(app_cpu_usec / 1e6, 4),
        "cpu_pct": round((app_cpu_usec / (wall_secs * 1e6)) * 100.0, 2),
        "cpu_ms_per_1k_req": round((app_cpu_usec / 1000.0) / (ok_reqs / 1000.0), 3),
        "ram_avg_mib": round(mean_mib(a_curs), 2),
        "ram_peak_mib": round(int(app_peak) / (1024.0 * 1024.0), 2),
        "anon_avg_mib": round(mean_mib(a_anons), 2),
    },
    "collector": {
        "cpu_core_secs": round(col_cpu_usec / 1e6, 4),
        "cpu_pct": round((col_cpu_usec / (wall_secs * 1e6)) * 100.0, 2),
        "cpu_ms_per_1k_req": round((col_cpu_usec / 1000.0) / (ok_reqs / 1000.0), 3),
        "ram_avg_mib": round(mean_mib(c_curs), 2),
        "ram_peak_mib": round(int(col_peak) / (1024.0 * 1024.0), 2),
        "anon_avg_mib": round(mean_mib(c_anons), 2),
    },
    "total": {
        "cpu_core_secs": round(tot_cpu_usec / 1e6, 4),
        "cpu_pct": round((tot_cpu_usec / (wall_secs * 1e6)) * 100.0, 2),
        "cpu_ms_per_1k_req": round((tot_cpu_usec / 1000.0) / (ok_reqs / 1000.0), 3),
        "ram_avg_mib": round(mean_mib(a_curs) + mean_mib(c_curs), 2),
        "ram_peak_mib": round((int(app_peak) + int(col_peak)) / (1024.0 * 1024.0), 2),
        "anon_avg_mib": round(mean_mib(a_anons) + mean_mib(c_anons), 2),
    },
    "network": {
        "otelcol_rx_bytes": net_rx_bytes,
        "otelcol_tx_bytes": net_tx_bytes,
        "rx_mib": round(net_rx_bytes / (1024.0 * 1024.0), 3),
        "rx_mb_per_sec": round((net_rx_bytes / (1024.0 * 1024.0)) / max(wall_secs, 0.001), 3),
        "rx_bytes_per_req": round(net_rx_bytes / ok_reqs, 2),
        "rx_kib_per_1k_req": round((net_rx_bytes / 1024.0) / (ok_reqs / 1000.0), 2),
    },
    "otelcol_received": otelcol,
    "expected_spans": expected_events,
    "expected_logs": expected_events,
    "expected_metric_observations": expected_metric_obs,
    "span_drop_pct": span_drop,
    "log_drop_pct": log_drop,
    "metric_drop_pct": metric_drop,
    "span_delivery_pct": delivery_pct(otelcol["spans"], expected_events),
    "log_delivery_pct": delivery_pct(otelcol["logs"], expected_events),
    "metric_delivery_pct": delivery_pct(received_metric_obs, expected_metric_obs),
    "mmap_dropped_frames": int(dropped_frames),
    "mmap_dropped_lanes": dropped_lanes_clean,
    "has_drops": has_drops,
}

print(json.dumps(record))
PYEOF

  # Verify downstream OTel Collector actually received all 3 signals & log drop %
  python3 - "${lang}" "${mode}" "${case_name}" "${concurrency}" "${RESULTS_JSONL}" <<'PYEOF'
import json, sys
lang, mode, case_name, conc, jsonl_path = sys.argv[1:6]
with open(jsonl_path, "r", encoding="utf-8") as fh:
    last = json.loads(fh.readlines()[-1])
c = last["otelcol_received"]
l = last["load"]
a = last["app"]
t = last["total"]
n = last["network"]
lanes = last.get("mmap_dropped_lanes", {})
flag = " [DROP ALERT]" if last.get("has_drops") else ""
print(
    f"  verified [{lang}/{mode}/{case_name}/c={conc}] "
    f"rps={l['throughput_rps']:,.1f}, p99={l['latency_p99_ms']:.2f}ms, "
    f"app_cpu={a['cpu_pct']:.1f}%, tot_cpu={t['cpu_pct']:.1f}%, "
    f"app_ram={a['ram_avg_mib']:.1f}MiB, tot_ram={t['ram_avg_mib']:.1f}MiB, "
    f"net={n['rx_mib']:.2f}MiB ({n['rx_bytes_per_req']:.1f}B/req) | "
    f"spans={c['spans']:,}/{last['expected_spans']:,} (drop {last['span_drop_pct']:.2f}%), "
    f"logs={c['logs']:,}/{last['expected_logs']:,} (drop {last['log_drop_pct']:.2f}%), "
    f"metrics_obs={c.get('metric_observations',0):,}/{last.get('expected_metric_observations',0):,} (drop {last.get('metric_drop_pct',0.0):.2f}%, pts={c['metric_points']:,})"
    + (
        f", mmap_drops={last['mmap_dropped_frames']:,} (M={lanes.get('metrics',0)}/T={lanes.get('traces',0)}/L={lanes.get('logs',0)})"
        if mode in ("mmap", "mmap-otap")
        else ""
    )
    + flag,
    file=sys.stderr,
)
if c["spans"] <= 0 or c["metric_points"] <= 0 or c["logs"] <= 0:
    print(f"ERROR: missing telemetry in downstream otel-collector for {lang}/{mode}/{case_name}: {c}", file=sys.stderr)
    sys.exit(1)
PYEOF

  docker rm -f "${app}" "${mmapcol}" "${otelcol}" >/dev/null 2>&1 || true
  docker volume rm -f "${vol}" >/dev/null 2>&1 || true
  docker network rm "${net}" >/dev/null 2>&1 || true
}

print_summary() {
  local host_info docker_ver
  host_info="Linux $(uname -r | cut -d- -f1) $(uname -m) (cgroup v2), $(nproc) vCPU ($(awk -F': ' '/model name/{print $2; exit}' /proc/cpuinfo || echo unknown)), $(awk '/MemTotal/{printf "%.0f GiB RAM", $2/1048576}' /proc/meminfo)"
  docker_ver="$(docker version --format 'Docker {{.Server.Version}}' 2>/dev/null || echo Docker)"

  python3 - "${RESULTS_JSONL}" "${ISO_JSONL}" "${JSON_OUT}" "${MERGE_JSON}" \
    "${host_info}" "${docker_ver}" \
    "${APP_CPUS}" "${APP_MEM}" "${COLLECTOR_CPUS}" "${COLLECTOR_MEM}" \
    "${WARMUP_SECS}" "${DURATION_SECS}" "${SWEEP_WARMUP_SECS}" "${SWEEP_DURATION_SECS}" \
    "${ISO_WARMUP_SECS}" "${ISO_DURATION_SECS}" \
    "${MMAP_PRESET}" "${OTLP_COMPRESSION}" "${OTAP_IPC_COMPRESSION}" "${OTAP_GRPC_COMPRESSION}" \
    "${JAVA_FIXED_RPS}" "${JAVA_CONCURRENCY}" \
    "${GO_FIXED_RPS}" "${GO_CONCURRENCY}" \
    "${PYTHON_FIXED_RPS}" "${PYTHON_CONCURRENCY}" \
    "${NODEJS_FIXED_RPS}" "${NODEJS_CONCURRENCY}" <<'PYEOF'
import json, os, sys

(
    jsonl_path, iso_jsonl_path, json_out, merge_json_flag,
    host_info, docker_ver,
    app_cpus, app_mem, col_cpus, col_mem,
    warmup_s, dur_s, sweep_warmup_s, sweep_dur_s,
    iso_warmup_s, iso_dur_s,
    mmap_preset, otlp_compression, otap_ipc_compression, otap_grpc_compression,
    java_rps, java_conc,
    go_rps, go_conc,
    py_rps, py_conc,
    node_rps, node_conc,
) = sys.argv[1:29]

new_rows = []
with open(jsonl_path, "r", encoding="utf-8") as fh:
    for line in fh:
        if line.strip():
            new_rows.append(json.loads(line))

existing_doc = None
if merge_json_flag == "1" and json_out and os.path.exists(json_out):
    with open(json_out, "r", encoding="utf-8") as fh:
        existing_doc = json.load(fh)
    existing_rows = list(existing_doc.get("trials", [])) + list(existing_doc.get("concurrency_sweep", []))
    key_fn = lambda r: (r["case"], r["lang"], int(r["concurrency"]), r["mode"])
    merged = {key_fn(r): r for r in existing_rows}
    for r in new_rows:
        merged[key_fn(r)] = r
    case_order = {"fixed-rate": 0, "saturation": 1, "concurrency-sweep": 2}
    lang_order = {"java": 0, "go": 1, "python": 2, "nodejs": 3}
    mode_order = {"pure": 0, "mmap": 1, "mmap-otap": 2}
    rows = sorted(
        merged.values(),
        key=lambda r: (
            case_order.get(r["case"], 9),
            lang_order.get(r["lang"], 9),
            int(r["concurrency"]),
            mode_order.get(r["mode"], 9),
        ),
    )
else:
    rows = new_rows

std_rows = [r for r in rows if r["case"] != "concurrency-sweep"]
sweep_rows = [r for r in rows if r["case"] == "concurrency-sweep"]

by_key = {(r["case"], r["lang"], r["mode"]): r for r in std_rows}
cases = []
for r in std_rows:
    if r["case"] not in cases:
        cases.append(r["case"])
langs = []
for r in rows:
    if r["lang"] not in langs:
        langs.append(r["lang"])
modes_present = []
for r in rows:
    if r["mode"] not in modes_present:
        modes_present.append(r["mode"])

def pct(new, old):
    if old == 0:
        return 0.0
    return ((new - old) / old) * 100.0

def fmt_pct(val):
    return f"{val:+.1f}%"

metrics_spec = [
    ("throughput_rps", "Throughput (req/s)", lambda m, p: pct(m["load"]["throughput_rps"], p["load"]["throughput_rps"])),
    ("latency_p50_ms", "Latency p50 (ms)", lambda m, p: pct(m["load"]["latency_p50_ms"], p["load"]["latency_p50_ms"])),
    ("latency_p99_ms", "Latency p99 (ms)", lambda m, p: pct(m["load"]["latency_p99_ms"], p["load"]["latency_p99_ms"])),
    ("app_cpu_pct", "App CPU (%)", lambda m, p: pct(m["app"]["cpu_pct"], p["app"]["cpu_pct"])),
    ("total_cpu_pct", "Total CPU (App + Sidecar %)", lambda m, p: pct(m["total"]["cpu_pct"], p["total"]["cpu_pct"] if p["mode"] != "pure" else p["app"]["cpu_pct"])),
    ("app_cpu_ms_per_1k", "App CPU ms / 1k req", lambda m, p: pct(m["app"]["cpu_ms_per_1k_req"], p["app"]["cpu_ms_per_1k_req"])),
    ("total_cpu_ms_per_1k", "Total CPU ms / 1k req (App + Sidecar)", lambda m, p: pct(m["total"]["cpu_ms_per_1k_req"], p["total"]["cpu_ms_per_1k_req"] if p["mode"] != "pure" else p["app"]["cpu_ms_per_1k_req"])),
    ("app_ram_avg_mib", "App RAM Avg (MiB)", lambda m, p: pct(m["app"]["ram_avg_mib"], p["app"]["ram_avg_mib"])),
    ("total_ram_avg_mib", "Total RAM Avg (App + Sidecar MiB)", lambda m, p: pct(m["total"]["ram_avg_mib"], p["total"]["ram_avg_mib"] if p["mode"] != "pure" else p["app"]["ram_avg_mib"])),
    ("app_ram_peak_mib", "App RAM Peak (MiB)", lambda m, p: pct(m["app"]["ram_peak_mib"], p["app"]["ram_peak_mib"])),
    ("total_ram_peak_mib", "Total RAM Peak (App + Sidecar MiB)", lambda m, p: pct(m["total"]["ram_peak_mib"], p["total"]["ram_peak_mib"] if p["mode"] != "pure" else p["app"]["ram_peak_mib"])),
    ("app_anon_rss_mib", "App Private Anon RSS (MiB)", lambda m, p: pct(m["app"]["anon_avg_mib"], p["app"]["anon_avg_mib"])),
    ("total_anon_rss_mib", "Total Private Anon RSS (MiB)", lambda m, p: pct(m["total"]["anon_avg_mib"], p["total"]["anon_avg_mib"] if p["mode"] != "pure" else p["app"]["anon_avg_mib"])),
    ("net_rx_mib", "Network Bytes Sent (MiB)", lambda m, p: pct(m["network"]["rx_mib"], p["network"]["rx_mib"])),
    ("net_rx_bytes_per_req", "Network Bytes / Request", lambda m, p: pct(m["network"]["rx_bytes_per_req"], p["network"]["rx_bytes_per_req"])),
]

def compute_deltas(new_mode, base_mode):
    out = {}
    for case_name in cases:
        case_deltas = {}
        for key, _label, fn in metrics_spec:
            per_lang = {}
            vals = []
            for lang in langs:
                base = by_key.get((case_name, lang, base_mode))
                new = by_key.get((case_name, lang, new_mode))
                if base and new:
                    v = round(fn(new, base), 1)
                    per_lang[lang] = v
                    vals.append(v)
            if vals:
                per_lang["overall_avg"] = round(sum(vals) / len(vals), 1)
            case_deltas[key] = per_lang
        out[case_name] = case_deltas
    return out

deltas_pct = compute_deltas("mmap", "pure")
deltas_otap_vs_pure_pct = compute_deltas("mmap-otap", "pure")
deltas_otap_vs_mmap_pct = compute_deltas("mmap-otap", "mmap")

if json_out:
    doc = {
        "schema_version": "2.1",
        "environment": {
            "host": host_info,
            "docker": docker_ver,
            "limits": {
                "app": {"cpus": int(app_cpus), "memory": app_mem},
                "sidecar": {"cpus": int(col_cpus), "memory": col_mem},
                "otel_collector": {"cpus": 2, "memory": "1g"},
                "loadgen": {"cpus": 2, "memory": "512m"},
            },
            "window": {
                "warmup_secs": int(warmup_s),
                "measured_secs": int(dur_s),
            },
            "sweep_window": {
                "warmup_secs": int(sweep_warmup_s),
                "measured_secs": int(sweep_dur_s),
            },
            "mmap_preset": mmap_preset,
            "otlp_compression": otlp_compression,
            "otap_ipc_compression": otap_ipc_compression,
            "otap_grpc_compression": otap_grpc_compression,
            "export_cadence_ms": 1000,
            "modes": modes_present,
        },
        "languages": {
            "java": {
                "display_name": "Java 25",
                "runtime": "Eclipse Temurin 25 JRE",
                "pure_sdk": "opentelemetry-sdk 1.67.0",
                "mmap_sdk": "OTLP-MMAP Java",
                "fixed_rps": int(java_rps),
                "saturation_concurrency": int(java_conc),
            },
            "go": {
                "display_name": "Go 1.26",
                "runtime": "Go 1.26 (net/http)",
                "pure_sdk": "go.opentelemetry.io/otel v1.48.0",
                "mmap_sdk": "OTLP-MMAP Go",
                "fixed_rps": int(go_rps),
                "saturation_concurrency": int(go_conc),
            },
            "python": {
                "display_name": "Python 3.14",
                "runtime": "CPython 3.14 (Flask + Waitress)",
                "pure_sdk": "opentelemetry-sdk 1.46.1",
                "mmap_sdk": "OTLP-MMAP Python",
                "fixed_rps": int(py_rps),
                "saturation_concurrency": int(py_conc),
            },
            "nodejs": {
                "display_name": "Node.js 24",
                "runtime": "Node.js 24 (node:http)",
                "pure_sdk": "@opentelemetry/sdk-* 2.12.1 / 0.223.2",
                "mmap_sdk": "OTLP-MMAP Node.js",
                "fixed_rps": int(node_rps),
                "saturation_concurrency": int(node_conc),
            },
        },
        "trials": std_rows,
        "deltas_pct": deltas_pct,
        "deltas_otap_vs_pure_pct": deltas_otap_vs_pure_pct,
        "deltas_otap_vs_mmap_pct": deltas_otap_vs_mmap_pct,
        "concurrency_sweep": sweep_rows,
    }
    iso_entries = []
    if iso_jsonl_path and os.path.exists(iso_jsonl_path):
        with open(iso_jsonl_path, "r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    iso_entries.append(json.loads(line))
    if iso_entries:
        doc["compression_isolation"] = {
            "workload": f"Go 1.26 fixed-rate {int(go_rps):,} req/s ({iso_warmup_s}s warmup + {iso_dur_s}s measured, 0% drops)",
            "entries": iso_entries,
        }
    elif existing_doc and "compression_isolation" in existing_doc:
        doc["compression_isolation"] = existing_doc["compression_isolation"]
    with open(json_out, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=2)
        fh.write("\n")

otap_comp_lbl = otap_grpc_compression if otap_ipc_compression == "none" else (
    otap_ipc_compression if otap_grpc_compression == "none" else f"{otap_ipc_compression}+{otap_grpc_compression}"
)
mode_titles = {
    "pure": f"OTel SDK (OTLP+{otlp_compression})",
    "mmap": f"OTLP-MMAP + OTLP ({otlp_compression})",
    "mmap-otap": f"OTLP-MMAP + OTAP ({otap_comp_lbl})",
}

for case_name in cases:
    print("")
    print("======================================================================")
    print(f"CASE: {case_name.upper()}")
    print("======================================================================")
    print("")
    print("### Raw Measured Metrics (OTel SDK OTLP vs OTLP-MMAP OTLP vs OTLP-MMAP OTAP)")
    print("")
    print("| Language | Component | Throughput (req/s) | p50 (ms) | p99 (ms) | Avg CPU% | CPU ms/1k | RAM Avg (MiB) | Anon RSS (MiB) | Net MiB | Net B/req | Spans / Metrics / Logs | Span / Log / Metric Drop % | MMap Drops (M/T/L) |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|")
    for lang in langs:
        for mode in ("pure", "mmap", "mmap-otap"):
            rec = by_key.get((case_name, lang, mode))
            if not rec:
                continue
            l = rec["load"]
            a = rec["app"]
            c = rec["collector"]
            t = rec["total"]
            n = rec["network"]
            oc = rec["otelcol_received"]
            d = rec["mmap_dropped_frames"]
            dl = rec.get("mmap_dropped_lanes", {})
            d_str = f"{d:,} ({dl.get('metrics',0)}/{dl.get('traces',0)}/{dl.get('logs',0)})" if dl else f"{d:,}"
            md_pct = rec.get("metric_drop_pct", 0.0)
            if mode == "pure":
                print(
                    f"| {lang} | {mode_titles[mode]} | {l['throughput_rps']:,.1f} | {l['latency_p50_ms']:.2f} | {l['latency_p99_ms']:.2f} "
                    f"| {a['cpu_pct']:.1f}% | {a['cpu_ms_per_1k_req']:.2f} | {a['ram_avg_mib']:.1f} | {a['anon_avg_mib']:.1f} "
                    f"| {n['rx_mib']:.2f} | {n['rx_bytes_per_req']:.1f} "
                    f"| {oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,} | {rec['span_drop_pct']:.2f}% / {rec['log_drop_pct']:.2f}% / {md_pct:.2f}% | - |"
                )
            else:
                tag = "OTLP" if mode == "mmap" else "OTAP"
                print(
                    f"| {lang} | MMAP ({tag}) App only | {l['throughput_rps']:,.1f} | {l['latency_p50_ms']:.2f} | {l['latency_p99_ms']:.2f} "
                    f"| {a['cpu_pct']:.1f}% | {a['cpu_ms_per_1k_req']:.2f} | {a['ram_avg_mib']:.1f} | {a['anon_avg_mib']:.1f} "
                    f"| *(via sidecar)* | *(via sidecar)* | *(via sidecar)* | *(via sidecar)* | {d_str} |"
                )
                print(
                    f"| {lang} | MMAP ({tag}) Sidecar | - | - | - "
                    f"| {c['cpu_pct']:.1f}% | {c['cpu_ms_per_1k_req']:.2f} | {c['ram_avg_mib']:.1f} | {c['anon_avg_mib']:.1f} "
                    f"| {n['rx_mib']:.2f} | {n['rx_bytes_per_req']:.1f} "
                    f"| {oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,} | {rec['span_drop_pct']:.2f}% / {rec['log_drop_pct']:.2f}% / {md_pct:.2f}% | - |"
                )
                print(
                    f"| {lang} | **{mode_titles[mode]} Total** | **{l['throughput_rps']:,.1f}** | **{l['latency_p50_ms']:.2f}** | **{l['latency_p99_ms']:.2f}** "
                    f"| **{t['cpu_pct']:.1f}%** | **{t['cpu_ms_per_1k_req']:.2f}** | **{t['ram_avg_mib']:.1f}** | **{t['anon_avg_mib']:.1f}** "
                    f"| **{n['rx_mib']:.2f}** | **{n['rx_bytes_per_req']:.1f}** "
                    f"| **{oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,}** | **{rec['span_drop_pct']:.2f}% / {rec['log_drop_pct']:.2f}% / {md_pct:.2f}%** | **{d_str}** |"
                )

    lang_labels = {"java": "Java", "python": "Python", "go": "Go", "nodejs": "Node.js"}
    for title_lbl, delta_map in (
        ("OTLP-MMAP (OTLP) vs OTel SDK (OTLP)", deltas_pct),
        ("OTLP-MMAP (OTAP) vs OTel SDK (OTLP)", deltas_otap_vs_pure_pct),
        ("OTLP-MMAP (OTAP) vs OTLP-MMAP (OTLP)", deltas_otap_vs_mmap_pct),
    ):
        if not any(delta_map.get(case_name, {}).get(k) for k, _, _ in metrics_spec):
            continue
        print("")
        print(f"### Exact % Change: {title_lbl}")
        print("")
        print("| Metric | " + " | ".join(f"{lang_labels.get(l, l.capitalize())} % Change" for l in langs) + " | Overall Avg % Change |")
        print("|---|" + "---:|" * (len(langs) + 1))
        for key, label, _fn in metrics_spec:
            cells = []
            per_lang = delta_map[case_name][key]
            for lang in langs:
                cells.append(fmt_pct(per_lang[lang]) if lang in per_lang else "n/a")
            avg_str = fmt_pct(per_lang["overall_avg"]) if "overall_avg" in per_lang else "n/a"
            print(f"| {label} | " + " | ".join(cells) + f" | **{avg_str}** |")

if sweep_rows:
    print("")
    print("======================================================================")
    print("CASE: CONCURRENCY SCALING SWEEP (4 LANGUAGES)")
    print("======================================================================")
    sweep_by = {(r["lang"], int(r["concurrency"]), r["mode"]): r for r in sweep_rows}
    concs = sorted({int(r["concurrency"]) for r in sweep_rows})
    for lang in langs:
        print(f"\n### {lang.upper()} Concurrency Scaling")
        print("| c | Mode | Throughput (req/s) | p99 (ms) | App CPU% | Sidecar CPU% | Total CPU% | Total CPU ms/1k | Total RAM | Net MiB | Net B/req | Span/Log/Metric Drop % | MMap Drops |")
        print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for c in concs:
            for mode in ("pure", "mmap", "mmap-otap"):
                r = sweep_by.get((lang, c, mode))
                if not r:
                    continue
                n = r["network"]
                print(
                    f"| {c} | {mode} | {r['load']['throughput_rps']:,.1f} | {r['load']['latency_p99_ms']:.2f} "
                    f"| {r['app']['cpu_pct']:.1f}% | {r['collector']['cpu_pct']:.1f}% | {r['total']['cpu_pct']:.1f}% "
                    f"| {r['total']['cpu_ms_per_1k_req']:.1f} | {r['total']['ram_avg_mib']:.1f} "
                    f"| {n['rx_mib']:.2f} | {n['rx_bytes_per_req']:.1f} "
                    f"| {r['span_drop_pct']:.1f}% / {r['log_drop_pct']:.1f}% / {r.get('metric_drop_pct', 0.0):.1f}% | {r['mmap_dropped_frames']:,} |"
                )

drop_alerts = []
for r in rows:
    sd = float(r.get("span_drop_pct", 0.0))
    ld = float(r.get("log_drop_pct", 0.0))
    md = float(r.get("metric_drop_pct", 0.0))
    mm = int(r.get("mmap_dropped_frames", 0))
    if sd > 0.1 or ld > 0.1 or md > 0.1 or mm > 0:
        dl = r.get("mmap_dropped_lanes", {})
        drop_alerts.append(
            f"  [DROP ALERT] {r['case']}/{r['lang']}/{r['mode']}/c={r['concurrency']}: "
            f"span_drop={sd:.2f}%, log_drop={ld:.2f}%, metric_drop={md:.2f}%, "
            f"mmap_drops={mm:,} (M={dl.get('metrics',0)}/T={dl.get('traces',0)}/L={dl.get('logs',0)})"
        )
if drop_alerts:
    print("\n### Telemetry Drop Alerts")
    for a in drop_alerts:
        print(a)
PYEOF
}

run_compression_isolation_trial() {
  local iso_id="$1"
  local iso_label="$2"
  local proto="$3"
  local mode="$4"
  local otlp_c="$5"
  local ipc_c="$6"
  local grpc_c="$7"

  local saved_results="${RESULTS_JSONL}"
  local saved_otlp="${OTLP_COMPRESSION}"
  local saved_ipc="${OTAP_IPC_COMPRESSION}"
  local saved_grpc="${OTAP_GRPC_COMPRESSION}"
  local tmp_iso_run="${TMP_DIR}/iso_single_${iso_id}.jsonl"
  : > "${tmp_iso_run}"

  RESULTS_JSONL="${tmp_iso_run}"
  OTLP_COMPRESSION="${otlp_c}"
  OTAP_IPC_COMPRESSION="${ipc_c}"
  OTAP_GRPC_COMPRESSION="${grpc_c}"

  run_single_trial "go" "${mode}" "fixed-rate" "${GO_CONCURRENCY}" "${ISO_WARMUP_SECS}" "${ISO_DURATION_SECS}"

  RESULTS_JSONL="${saved_results}"
  OTLP_COMPRESSION="${saved_otlp}"
  OTAP_IPC_COMPRESSION="${saved_ipc}"
  OTAP_GRPC_COMPRESSION="${saved_grpc}"

  python3 - "${iso_id}" "${iso_label}" "${proto}" "${grpc_c}" "${ipc_c}" "${tmp_iso_run}" >> "${ISO_JSONL}" <<'PYEOF'
import json, sys
iso_id, iso_label, proto, grpc_c, ipc_c, run_path = sys.argv[1:7]
with open(run_path, "r", encoding="utf-8") as fh:
    rec = json.loads(fh.readlines()[-1])
entry = {
    "id": iso_id,
    "label": iso_label,
    "protocol": proto,
    "grpc_compression": grpc_c,
    "ipc_compression": ipc_c,
    "lang": rec["lang"],
    "mode": rec["mode"],
    "throughput_rps": rec["load"]["throughput_rps"],
    "collector_cpu_pct": rec["collector"]["cpu_pct"],
    "collector_ram_avg_mib": rec["collector"]["ram_avg_mib"],
    "network": rec["network"],
    "span_drop_pct": rec["span_drop_pct"],
    "log_drop_pct": rec["log_drop_pct"],
    "metric_drop_pct": rec.get("metric_drop_pct", 0.0),
}
print(json.dumps(entry))
PYEOF
}

run_compression_isolation_matrix() {
  log "=== Running 10-trial Compressor-Matched Isolation Matrix (Go ${GO_FIXED_RPS} req/s) ==="
  run_compression_isolation_trial "otlp-none-pure"  "OTel SDK (OTLP none)"            "otlp" "pure"      "none" "none" "none"
  run_compression_isolation_trial "otlp-none-mmap"  "OTLP-MMAP (OTLP none)"           "otlp" "mmap"      "none" "none" "none"
  run_compression_isolation_trial "otap-none"       "OTLP-MMAP (OTAP none)"           "otap" "mmap-otap" "none" "none" "none"
  run_compression_isolation_trial "otlp-gzip-pure"  "OTel SDK (OTLP gzip)"            "otlp" "pure"      "gzip" "none" "gzip"
  run_compression_isolation_trial "otlp-gzip-mmap"  "OTLP-MMAP (OTLP gzip)"           "otlp" "mmap"      "gzip" "none" "gzip"
  run_compression_isolation_trial "otap-gzip"       "OTLP-MMAP (OTAP grpc=gzip)"      "otap" "mmap-otap" "gzip" "none" "gzip"
  run_compression_isolation_trial "otlp-zstd-mmap"  "OTLP-MMAP (OTLP zstd)"           "otlp" "mmap"      "zstd" "none" "zstd"
  run_compression_isolation_trial "otap-zstd-grpc"  "OTLP-MMAP (OTAP grpc=zstd)"      "otap" "mmap-otap" "zstd" "none" "zstd"
  run_compression_isolation_trial "otap-zstd-both"  "OTLP-MMAP (OTAP ipc+grpc=zstd)"  "otap" "mmap-otap" "zstd" "zstd" "zstd"
  run_compression_isolation_trial "otap-zstd-ipc"   "OTLP-MMAP (OTAP ipc=zstd only)"  "otap" "mmap-otap" "zstd" "zstd" "none"
}

main() {
  build_images
  for case_name in ${CASES}; do
    for lang in ${LANGUAGES}; do
      for mode in ${MODES}; do
        run_single_trial "${lang}" "${mode}" "${case_name}"
      done
    done
  done
  if [[ "${RUN_CONCURRENCY_SWEEP}" == "1" ]]; then
    for lang in ${LANGUAGES}; do
      for conc in ${SWEEP_CONCURRENCIES}; do
        for mode in ${MODES}; do
          run_single_trial "${lang}" "${mode}" "concurrency-sweep" "${conc}" "${SWEEP_WARMUP_SECS}" "${SWEEP_DURATION_SECS}"
        done
      done
    done
  fi
  if [[ "${RUN_COMPRESSION_ISOLATION}" == "1" ]]; then
    run_compression_isolation_matrix
  fi
  print_summary
}

main "$@"
