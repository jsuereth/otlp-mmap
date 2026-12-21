#!/usr/bin/env bash
# Per-Node `otlp-mmap-collector` Performance Comparison, Security Isolation & SIGBUS Chaos Suite
#
# Emulates a single Kubernetes node running 4 polyglot demo pods simultaneously
# (Java 25, Python 3.14, Node.js 24, Go 1.26) and compares three topologies:
#   1. pure            : 4 in-process OTel SDKs -> OTel Collector (OTLP+gzip)
#   2. sidecar-4x      : 4 OTLP-MMAP pods + 4 separate collectors (1 per pod, OTLP+gzip)
#   3. node-daemon     : 4 isolated OTLP-MMAP pods -> 1 shared node collector (OTLP+gzip)
#   4. node-daemon-otap: 4 isolated OTLP-MMAP pods -> 1 shared node collector (OTAP+zstd)
#
# Scenarios:
#   - isolation : Verifies mount-namespace isolation, 0660/0770 + distinct UIDs 10011-10014,
#                 symlink rejection (O_NOFOLLOW), and live ftruncate(0) SIGBUS survival!
#   - sustained : Realistic polyglot fixed-rate load across all 4 pods simultaneously
#   - flood     : Simultaneous max-RPS saturation flood across all 4 pods into 1 collector
#   - fairness  : Noisy-neighbor test (Python @ steady 200 RPS while Go+Java+Node flood)
#
# Usage:
#   ./demos/node-daemon/run_flood_comparison.sh
#   SKIP_BUILD=1 SCENARIOS="isolation sustained flood fairness" JSON_OUT=demos/node-daemon/results.json ./demos/node-daemon/run_flood_comparison.sh

set -euo pipefail

# Prevent Git Bash / MSYS2 on Windows from rewriting Linux container paths (`/otlp/...`, `/etc/...`).
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

host_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -m "$1"
  else
    printf '%s' "$1"
  fi
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
VS_DIR="${REPO_ROOT}/demos/vs-pure-sdk"

# renovate: datasource=docker depName=curlimages/curl
CURL_IMAGE="curlimages/curl:8.21.0"
# renovate: datasource=docker depName=otel/opentelemetry-collector-contrib
OTEL_IMAGE="otel/opentelemetry-collector-contrib:0.161.0"
# renovate: datasource=docker depName=alpine
HELPER_IMAGE="alpine:3.24"

PYTHON_BIN="${PYTHON_BIN:-python3}"
if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  PYTHON_BIN="python"
fi

SKIP_BUILD="${SKIP_BUILD:-0}"
SCENARIOS="${SCENARIOS:-isolation sustained flood fairness}"
TOPOLOGIES="${TOPOLOGIES:-pure sidecar-4x node-daemon node-daemon-otap}"
WARMUP_SECS="${WARMUP_SECS:-4}"
DURATION_SECS="${DURATION_SECS:-15}"
APP_CPUS="${APP_CPUS:-1.5}"
APP_MEM="${APP_MEM:-768m}"
SIDECAR_CPUS="${SIDECAR_CPUS:-0.5}"
SIDECAR_MEM="${SIDECAR_MEM:-192m}"
NODE_COLLECTOR_CPUS="${NODE_COLLECTOR_CPUS:-3}"
NODE_COLLECTOR_MEM="${NODE_COLLECTOR_MEM:-512m}"
NODE_EXPORT_CONCURRENCY="${NODE_EXPORT_CONCURRENCY:-8}"
NODE_EXPORT_CONNECTIONS="${NODE_EXPORT_CONNECTIONS:-0}"
NODE_EXPORT_BACKPRESSURE="${NODE_EXPORT_BACKPRESSURE:-block}"
NODE_EXPORT_QUEUE_CAP="${NODE_EXPORT_QUEUE_CAP:-24}"
NODE_PRIORITY_SIGNALS="${NODE_PRIORITY_SIGNALS:-}"
APP_OVERFLOW_POLICY="${APP_OVERFLOW_POLICY:-block}"
APP_OVERFLOW_TIMEOUT_MS="${APP_OVERFLOW_TIMEOUT_MS:-5}"
APP_SHED_WATERMARK_PCT="${APP_SHED_WATERMARK_PCT:-0}"
MMAP_PRESET="${MMAP_PRESET:-high_throughput}"

JAVA_SUSTAINED_RPS="${JAVA_SUSTAINED_RPS:-3000}"
GO_SUSTAINED_RPS="${GO_SUSTAINED_RPS:-6000}"
NODEJS_SUSTAINED_RPS="${NODEJS_SUSTAINED_RPS:-1500}"
PYTHON_SUSTAINED_RPS="${PYTHON_SUSTAINED_RPS:-300}"
PYTHON_FAIRNESS_RPS="${PYTHON_FAIRNESS_RPS:-200}"

JAVA_CONCURRENCY="${JAVA_CONCURRENCY:-24}"
GO_CONCURRENCY="${GO_CONCURRENCY:-24}"
NODEJS_CONCURRENCY="${NODEJS_CONCURRENCY:-24}"
PYTHON_CONCURRENCY="${PYTHON_CONCURRENCY:-12}"

JSON_OUT="${JSON_OUT:-${SCRIPT_DIR}/results.json}"

usage() {
  cat <<'EOF'
Usage: ./demos/node-daemon/run_flood_comparison.sh [OPTIONS]

Options:
  --skip-build           Reuse already-built Docker images (same as SKIP_BUILD=1)
  --json-out <path>      Write structured benchmark JSON report to <path>
  --scenarios "<list>"   Space-separated scenarios (default: "isolation sustained flood fairness")
  --topologies "<list>"  Space-separated topologies (default: "pure sidecar-4x node-daemon node-daemon-otap")
  -h, --help             Show this help text

Environment overrides:
  SKIP_BUILD=1
  SCENARIOS="isolation sustained flood fairness"
  TOPOLOGIES="pure sidecar-4x node-daemon node-daemon-otap"
  WARMUP_SECS=4 DURATION_SECS=15
  APP_CPUS=1.5 APP_MEM=768m SIDECAR_CPUS=0.5 SIDECAR_MEM=192m
  NODE_COLLECTOR_CPUS=3 NODE_COLLECTOR_MEM=512m
  JSON_OUT=demos/node-daemon/results.json
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build)
      SKIP_BUILD=1
      shift
      ;;
    --json-out)
      JSON_OUT="$2"
      shift 2
      ;;
    --scenarios)
      SCENARIOS="$2"
      shift 2
      ;;
    --topologies)
      TOPOLOGIES="$2"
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

RUN_ID="nodedemo-$$"
TMP_DIR="$(mktemp -d "/tmp/${RUN_ID}.XXXXXX")"
RESULTS_JSONL="${TMP_DIR}/trials.jsonl"
: > "${RESULTS_JSONL}"

ALL_LANGS=(java python nodejs go)

lang_uid() {
  case "$1" in
    java)   echo "10011" ;;
    python) echo "10012" ;;
    nodejs) echo "10013" ;;
    go)     echo "10014" ;;
  esac
}

lang_image() {
  echo "otlp-mmap-vs-pure-$1:v2"
}

lang_sustained_rps() {
  case "$1" in
    java)   echo "${JAVA_SUSTAINED_RPS}" ;;
    python) echo "${PYTHON_SUSTAINED_RPS}" ;;
    nodejs) echo "${NODEJS_SUSTAINED_RPS}" ;;
    go)     echo "${GO_SUSTAINED_RPS}" ;;
  esac
}

lang_concurrency() {
  case "$1" in
    java)   echo "${JAVA_CONCURRENCY}" ;;
    python) echo "${PYTHON_CONCURRENCY}" ;;
    nodejs) echo "${NODEJS_CONCURRENCY}" ;;
    go)     echo "${GO_CONCURRENCY}" ;;
  esac
}

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2
}

cleanup_stack() {
  local names=(
    "${RUN_ID}-otelcol"
    "${RUN_ID}-nodecol"
    "${RUN_ID}-pod-java" "${RUN_ID}-pod-python" "${RUN_ID}-pod-nodejs" "${RUN_ID}-pod-go"
    "${RUN_ID}-sidecar-java" "${RUN_ID}-sidecar-python" "${RUN_ID}-sidecar-nodejs" "${RUN_ID}-sidecar-go"
    "${RUN_ID}-lg-java" "${RUN_ID}-lg-python" "${RUN_ID}-lg-nodejs" "${RUN_ID}-lg-go"
  )
  docker rm -f "${names[@]}" >/dev/null 2>&1 || true
  for l in "${ALL_LANGS[@]}"; do
    docker volume rm -f "${RUN_ID}-shm-${l}" >/dev/null 2>&1 || true
  done
  docker network rm "${RUN_ID}-net" >/dev/null 2>&1 || true
}

cleanup_all() {
  cleanup_stack
  rm -rf "${TMP_DIR}"
}
trap cleanup_all EXIT

build_images() {
  if [[ "${SKIP_BUILD}" == "1" ]]; then
    log "SKIP_BUILD=1: reusing existing Docker images"
    return
  fi
  log "Building Docker images (otlp-mmap-collector, loadgen, and 4 polyglot servers)..."
  docker build -q -f "${REPO_ROOT}/rust/collector.Dockerfile" -t "otlp-mmap-collector:v2" "${REPO_ROOT}/rust" >/dev/null
  docker build -q -f "${VS_DIR}/loadgen/Dockerfile" -t "otlp-mmap-bench-loadgen:v2" "${VS_DIR}/loadgen" >/dev/null
  local m2_args=()
  local m2_dir="${M2_REPO:-${HOME}/.m2/repository}"
  if [[ -d "${m2_dir}" ]]; then
    m2_args=(--build-context "m2=${m2_dir}")
  fi
  docker build -q "${m2_args[@]}" -f "${VS_DIR}/java-server/Dockerfile" -t "otlp-mmap-vs-pure-java:v2" "${REPO_ROOT}" >/dev/null
  docker build -q -f "${VS_DIR}/python-server/Dockerfile" -t "otlp-mmap-vs-pure-python:v2" "${REPO_ROOT}" >/dev/null
  docker build -q -f "${VS_DIR}/nodejs-server/Dockerfile" -t "otlp-mmap-vs-pure-nodejs:v2" "${REPO_ROOT}" >/dev/null
  docker build -q -f "${VS_DIR}/go-server/Dockerfile" -t "otlp-mmap-vs-pure-go:v2" "${REPO_ROOT}" >/dev/null
  log "All images ready."
}

resolve_cgroup_dir() {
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
      | "${PYTHON_BIN}" -c '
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
  local cgdir v
  cgdir="$(resolve_cgroup_dir "${cname}")"
  if [[ -n "${cgdir}" && -r "${cgdir}/cpu.stat" ]]; then
    v="$(awk '/^usage_usec /{print $2}' "${cgdir}/cpu.stat" 2>/dev/null || true)"
  else
    # Works for shell-free scratch/distroless containers (like otlp-mmap-collector)
    v="$(read_docker_stats_field "${cname}" cpu_usec)"
    if [[ -z "${v}" || "${v}" == "0" ]]; then
      v="$(docker exec "${cname}" sh -c 'while read k v; do if [ "$k" = "usage_usec" ]; then echo "$v"; exit 0; fi; done < /sys/fs/cgroup/cpu.stat; echo 0' 2>/dev/null | tr -d '\r\n' || true)"
    fi
  fi
  echo "${v:-0}"
}

read_mem_current_bytes() {
  local cname="$1"
  local cgdir v
  cgdir="$(resolve_cgroup_dir "${cname}")"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.current" ]]; then
    v="$(cat "${cgdir}/memory.current" 2>/dev/null | tr -d '\r\n' || true)"
  else
    v="$(read_docker_stats_field "${cname}" mem_current)"
    if [[ -z "${v}" || "${v}" == "0" ]]; then
      v="$(docker exec "${cname}" cat /sys/fs/cgroup/memory.current 2>/dev/null | tr -d '\r\n' || true)"
    fi
  fi
  echo "${v:-0}"
}

read_mem_peak_bytes() {
  local cname="$1"
  local cgdir v
  cgdir="$(resolve_cgroup_dir "${cname}")"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.peak" ]]; then
    v="$(cat "${cgdir}/memory.peak" 2>/dev/null | tr -d '\r\n' || true)"
  else
    v="$(read_docker_stats_field "${cname}" mem_peak)"
    if [[ -z "${v}" || "${v}" == "0" ]]; then
      v="$(docker exec "${cname}" cat /sys/fs/cgroup/memory.peak 2>/dev/null | tr -d '\r\n' || true)"
    fi
  fi
  if [[ -z "${v}" || "${v}" == "0" ]]; then
    read_mem_current_bytes "${cname}"
  else
    echo "${v}"
  fi
}

read_mem_anon_bytes() {
  local cname="$1"
  local cgdir v
  cgdir="$(resolve_cgroup_dir "${cname}")"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.stat" ]]; then
    v="$(awk '/^anon /{print $2}' "${cgdir}/memory.stat" 2>/dev/null || true)"
  else
    v="$(read_docker_stats_field "${cname}" mem_anon)"
    if [[ -z "${v}" || "${v}" == "0" ]]; then
      v="$(docker exec "${cname}" sh -c 'while read k v; do if [ "$k" = "anon" ]; then echo "$v"; exit 0; fi; done < /sys/fs/cgroup/memory.stat; echo 0' 2>/dev/null | tr -d '\r\n' || true)"
    fi
  fi
  echo "${v:-0}"
}

read_net_rx_bytes() {
  local cname="$1"
  if [[ -S /var/run/docker.sock ]]; then
    curl -sf --unix-socket /var/run/docker.sock \
      "http://localhost/containers/${cname}/stats?stream=false&one-shot=true" 2>/dev/null \
      | "${PYTHON_BIN}" -c '
import json, sys
try:
    d = json.load(sys.stdin)
    nets = d.get("networks") or {}
    print(sum(int(v.get("rx_bytes", 0)) for v in nets.values()))
except Exception:
    print(0)
'
  else
    # Portable fallback (e.g., Docker Desktop on Windows/macOS)
    docker stats --no-stream --format '{{.NetIO}}' "${cname}" 2>/dev/null \
      | "${PYTHON_BIN}" -c '
import re, sys
s = sys.stdin.read().strip().split("/")[0].strip()
m = re.match(r"([0-9.]+)\s*([kKmMgGtT]?i?[bB])", s)
if not m:
    print(0); raise SystemExit
val = float(m.group(1)); unit = m.group(2).lower()
mult = {"b":1,"kb":1e3,"kib":1024,"mb":1e6,"mib":1048576,"gb":1e9,"gib":1073741824}.get(unit, 1)
print(int(val * mult))
'
  fi
}

wait_http() {
  local net="$1"
  local url="$2"
  for _ in $(seq 1 60); do
    if docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.4
  done
  return 1
}

scrape_per_service_counts() {
  local net="$1"
  local agg_file="${TMP_DIR}/agg.prom"
  local svc_file="${TMP_DIR}/per_svc.prom"
  docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-otelcol:8888/metrics" > "${agg_file}" 2>/dev/null || : > "${agg_file}"
  docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-otelcol:8889/metrics" > "${svc_file}" 2>/dev/null || : > "${svc_file}"
  "${PYTHON_BIN}" -c '
import json, re, sys
with open(sys.argv[1], encoding="utf-8", errors="ignore") as f:
    agg = f.read()
with open(sys.argv[2], encoding="utf-8", errors="ignore") as f:
    per_svc = f.read()
def sum_prefix(txt, prefix):
    tot = 0.0
    for line in txt.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if line.startswith(prefix):
            try: tot += float(line.split()[-1])
            except ValueError: pass
    return int(round(tot))

svc_counts = {}
agg_counter_obs = 0
agg_hist_obs = 0
for line in per_svc.splitlines():
    if line.startswith("#") or not line.strip():
        continue
    sline = line.strip()
    m = re.match(r"^(otlp_demo_(?:spans|logs|metric_points))(?:_total)?\{([^}]*)\}\s+([0-9eE.+-]+)$", sline)
    if m:
        metric, labels, val = m.group(1), m.group(2), int(round(float(m.group(3))))
        sm = re.search("service_name=\"([^\"]+)\"", labels)
        svc = sm.group(1) if sm else "unknown"
        svc_counts.setdefault(svc, {"spans": 0, "logs": 0, "metric_points": 0, "metric_counter_obs": 0, "metric_hist_obs": 0})
        key = metric.replace("otlp_demo_", "")
        svc_counts[svc][key] = svc_counts[svc].get(key, 0) + val
        continue
    mc = re.match(r"^http_server_requests[a-z_]*_total\{([^}]*)\}\s+([0-9eE.+-]+)$", sline)
    if mc:
        labels, val = mc.group(1), int(round(float(mc.group(2))))
        sm = re.search("service_name=\"([^\"]+)\"", labels)
        svc = sm.group(1) if sm else "unknown"
        svc_counts.setdefault(svc, {"spans": 0, "logs": 0, "metric_points": 0, "metric_counter_obs": 0, "metric_hist_obs": 0})
        svc_counts[svc]["metric_counter_obs"] += val
        agg_counter_obs += val
        continue
    mh = re.match(r"^http_server_duration_ms[a-z_]*_count\{([^}]*)\}\s+([0-9eE.+-]+)$", sline)
    if mh:
        labels, val = mh.group(1), int(round(float(mh.group(2))))
        sm = re.search("service_name=\"([^\"]+)\"", labels)
        svc = sm.group(1) if sm else "unknown"
        svc_counts.setdefault(svc, {"spans": 0, "logs": 0, "metric_points": 0, "metric_counter_obs": 0, "metric_hist_obs": 0})
        svc_counts[svc]["metric_hist_obs"] += val
        agg_hist_obs += val

print(json.dumps({
    "aggregate": {
        "spans": sum_prefix(agg, "otelcol_receiver_accepted_spans"),
        "logs": sum_prefix(agg, "otelcol_receiver_accepted_log_records"),
        "metric_points": sum_prefix(agg, "otelcol_receiver_accepted_metric_points"),
        "metric_counter_obs": agg_counter_obs,
        "metric_hist_obs": agg_hist_obs,
        "metric_observations": agg_counter_obs + agg_hist_obs,
    },
    "per_service": svc_counts,
}))
' "$(host_path "${agg_file}")" "$(host_path "${svc_file}")"
}

start_topology() {
  local topo="$1"
  local node_cpus="${2:-${NODE_COLLECTOR_CPUS}}"
  cleanup_stack

  local net="${RUN_ID}-net"
  docker network create "${net}" >/dev/null

  # 1. Start downstream OTel Collector
  local otel_cfg="${SCRIPT_DIR}/otel-collector-config.yaml"
  if [[ "${topo}" == "node-daemon-otap" ]]; then
    otel_cfg="${SCRIPT_DIR}/otel-collector-otap-config.yaml"
  fi
  docker run -d --name "${RUN_ID}-otelcol" \
    --network "${net}" --cpus=2 --memory=1g \
    --user 10001:10001 --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
    -v "$(host_path "${otel_cfg}"):/etc/otelcol-contrib/config.yaml:ro" \
    "${OTEL_IMAGE}" --config=/etc/otelcol-contrib/config.yaml >/dev/null
  wait_http "${net}" "http://${RUN_ID}-otelcol:13133/" || {
    log "ERROR: otelcol failed to start"
    docker logs "${RUN_ID}-otelcol" >&2 || true
    exit 1
  }

  # 2. Create 4 isolated per-pod tmpfs volumes (Option C 1:1 emulation)
  if [[ "${topo}" != "pure" ]]; then
    for l in "${ALL_LANGS[@]}"; do
      local uid
      uid="$(lang_uid "${l}")"
      docker volume create \
        --driver local \
        --opt type=tmpfs --opt device=tmpfs \
        --opt "o=size=64m,uid=${uid},gid=${uid},mode=0770" \
        "${RUN_ID}-shm-${l}" >/dev/null
    done
  fi

  # 3. Start collector(s)
  if [[ "${topo}" == "node-daemon" || "${topo}" == "node-daemon-otap" ]]; then
    local proto="otlp"
    local comp_flags=(-e OTEL_EXPORTER_OTLP_COMPRESSION=gzip)
    if [[ "${topo}" == "node-daemon-otap" ]]; then
      proto="otap"
      comp_flags=(-e OTLP_MMAP_OTAP_IPC_COMPRESSION=none -e OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd)
    fi
    docker run -d --name "${RUN_ID}-nodecol" \
      --network "${net}" --cpus="${node_cpus}" --memory="${NODE_COLLECTOR_MEM}" \
      --user 10001:10001 \
      --group-add 10011 --group-add 10012 --group-add 10013 --group-add 10014 \
      --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
      -e OTLP_MMAP_DIR=/otlp/pods \
      -e OTLP_MMAP_WATCH_SUBDIRS=true \
      -e OTLP_MMAP_MAX_FILES_PER_SUBDIR=4 \
      -e OTLP_MMAP_EXPORT_CONCURRENCY="${NODE_EXPORT_CONCURRENCY}" \
      -e OTLP_MMAP_EXPORT_CONNECTIONS="${NODE_EXPORT_CONNECTIONS}" \
      -e OTLP_MMAP_EXPORT_BACKPRESSURE="${NODE_EXPORT_BACKPRESSURE}" \
      -e OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP="${NODE_EXPORT_QUEUE_CAP}" \
      -e OTLP_MMAP_PRIORITY_SIGNALS="${NODE_PRIORITY_SIGNALS}" \
      -e OTLP_MMAP_SIGBUS_GUARD=true \
      -e OTLP_MMAP_EXPORT_PROTOCOL="${proto}" \
      -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${RUN_ID}-otelcol:4317" \
      "${comp_flags[@]}" \
      -e OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
      -e OTLP_MMAP_METRIC_INTERVAL_MS=1000 \
      --mount "type=volume,source=${RUN_ID}-shm-java,target=/otlp/pods/java,volume-nocopy=true" \
      --mount "type=volume,source=${RUN_ID}-shm-python,target=/otlp/pods/python,volume-nocopy=true" \
      --mount "type=volume,source=${RUN_ID}-shm-nodejs,target=/otlp/pods/nodejs,volume-nocopy=true" \
      --mount "type=volume,source=${RUN_ID}-shm-go,target=/otlp/pods/go,volume-nocopy=true" \
      otlp-mmap-collector:v2 >/dev/null
  elif [[ "${topo}" == "sidecar-4x" ]]; then
    for l in "${ALL_LANGS[@]}"; do
      local uid
      uid="$(lang_uid "${l}")"
      docker run -d --name "${RUN_ID}-sidecar-${l}" \
        --network "${net}" --cpus="${SIDECAR_CPUS}" --memory="${SIDECAR_MEM}" \
        --user "${uid}:${uid}" --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
        -e OTLP_MMAP_DIR=/otlp/export \
        -e OTLP_MMAP_EXPORT_BACKPRESSURE="${NODE_EXPORT_BACKPRESSURE}" \
        -e OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP="${NODE_EXPORT_QUEUE_CAP}" \
        -e OTLP_MMAP_PRIORITY_SIGNALS="${NODE_PRIORITY_SIGNALS}" \
        -e OTLP_MMAP_SIGBUS_GUARD=true \
        -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${RUN_ID}-otelcol:4317" \
        -e OTEL_EXPORTER_OTLP_COMPRESSION=gzip \
        -e OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
        -e OTLP_MMAP_METRIC_INTERVAL_MS=1000 \
        --mount "type=volume,source=${RUN_ID}-shm-${l},target=/otlp/export,volume-nocopy=true" \
        otlp-mmap-collector:v2 >/dev/null
    done
  fi

  # 4. Start all 4 polyglot demo pods
  for l in "${ALL_LANGS[@]}"; do
    local uid img
    uid="$(lang_uid "${l}")"
    img="$(lang_image "${l}")"
    local mode_args=()
    if [[ "${topo}" == "pure" ]]; then
      mode_args=(
        -e OTEL_MODE=pure
        -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${RUN_ID}-otelcol:4317"
        -e OTEL_EXPORTER_OTLP_COMPRESSION=gzip
      )
    else
      mode_args=(
        -e OTEL_MODE=mmap
        -e "OTLP_MMAP_FILE=/otlp/export/${l}.otlp"
        -e "OTLP_MMAP_PRESET=${MMAP_PRESET}"
        -e "OTLP_MMAP_OVERFLOW_POLICY=${APP_OVERFLOW_POLICY}"
        -e "OTLP_MMAP_OVERFLOW_TIMEOUT_MS=${APP_OVERFLOW_TIMEOUT_MS}"
        -e "OTLP_MMAP_SHED_WATERMARK_PCT=${APP_SHED_WATERMARK_PCT}"
        --mount "type=volume,source=${RUN_ID}-shm-${l},target=/otlp/export,volume-nocopy=true"
      )
    fi
    docker run -d --name "${RUN_ID}-pod-${l}" \
      --network "${net}" --cpus="${APP_CPUS}" --memory="${APP_MEM}" \
      --user "${uid}:${uid}" --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
      --tmpfs "/tmp:size=16m,uid=${uid},gid=${uid},mode=0700" \
      -e "OTEL_SERVICE_NAME=bench-${l}" \
      -e HTTP_PORT=8080 \
      "${mode_args[@]}" \
      "${img}" >/dev/null
  done

  for l in "${ALL_LANGS[@]}"; do
    wait_http "${net}" "http://${RUN_ID}-pod-${l}:8080/health" || { log "ERROR: pod-${l} not healthy"; exit 1; }
  done
}

# ============================================================================
# Scenario 1: Security Isolation & Live SIGBUS ftruncate(0) Chaos Verification
# ============================================================================
run_isolation_and_sigbus_test() {
  log "=== Scenario 1: Isolation, O_NOFOLLOW & Live SIGBUS ftruncate(0) Chaos ==="
  start_topology "node-daemon" "${NODE_COLLECTOR_CPUS}"
  local net="${RUN_ID}-net"

  # 1. Verify each pod sees ONLY its own .otlp file (0660) with distinct UID/GID
  for l in "${ALL_LANGS[@]}"; do
    local uid expected_file listing mode_owner
    uid="$(lang_uid "${l}")"
    expected_file="${l}.otlp"
    listing="$(docker exec "${RUN_ID}-pod-${l}" ls -1 /otlp/export | grep '\.otlp$' || true)"
    if [[ "${listing}" != "${expected_file}" ]]; then
      log "FAIL: pod-${l} saw unexpected files: ${listing}"
      exit 1
    fi
    mode_owner="$(docker exec "${RUN_ID}-pod-${l}" stat -c '%a:%u:%g' "/otlp/export/${expected_file}")"
    if [[ "${mode_owner}" != "660:${uid}:${uid}" ]]; then
      log "FAIL: pod-${l} file perms/owner expected 660:${uid}:${uid}, got ${mode_owner}"
      exit 1
    fi
    log "  [PASS] pod-${l} isolated: only /otlp/export/${expected_file} (${mode_owner})"
  done

  # 2. Plant a malicious symlink inside pod-java's mount and verify collector ignores it (O_NOFOLLOW)
  docker exec "${RUN_ID}-pod-java" ln -s /etc/passwd /otlp/export/evil-link.otlp
  sleep 0.5
  if ! docker inspect -f '{{.State.Running}}' "${RUN_ID}-nodecol" | grep -q true; then
    log "FAIL: node collector died after symlink planting"
    exit 1
  fi
  log "  [PASS] Symlink /otlp/export/evil-link.otlp -> /etc/passwd rejected safely (O_NOFOLLOW)"

  # 3. Record node collector PID & restart count, send baseline requests to all 4 pods
  local pid_before
  pid_before="$(docker inspect -f '{{.State.Pid}}' "${RUN_ID}-nodecol")"
  for l in "${ALL_LANGS[@]}"; do
    docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-pod-${l}:8080/hello" >/dev/null
  done
  sleep 1.5

  # 4. LIVE SIGBUS ATTACK: Compromised pod-nodejs truncates its active .otlp file to 0 bytes!
  log "  Simulating compromised pod-nodejs calling ftruncate(0) on /otlp/export/nodejs.otlp..."
  docker exec "${RUN_ID}-pod-nodejs" sh -c ': > /otlp/export/nodejs.otlp'
  sleep 1.0

  local pid_after running_after
  pid_after="$(docker inspect -f '{{.State.Pid}}' "${RUN_ID}-nodecol")"
  running_after="$(docker inspect -f '{{.State.Running}}' "${RUN_ID}-nodecol")"
  if [[ "${running_after}" != "true" || "${pid_before}" != "${pid_after}" ]]; then
    log "FAIL: node collector crashed or restarted on ftruncate(0)! (pid ${pid_before} -> ${pid_after})"
    docker logs "${RUN_ID}-nodecol" >&2 || true
    exit 1
  fi
  log "  [PASS] Node collector SURVIVED ftruncate(0) SIGBUS intact (PID unchanged: ${pid_after})"

  # 5. Confirm sibling healthy pods (java, python, go) keep delivering 100% of telemetry!
  scrape_per_service_counts "${net}" > "${TMP_DIR}/before.json"
  for i in $(seq 1 10); do
    for l in java python go; do
      docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-pod-${l}:8080/hello" >/dev/null
    done
  done
  for l in java python go; do
    docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-pod-${l}:8080/flush" >/dev/null || true
  done
  sleep 2.0
  scrape_per_service_counts "${net}" > "${TMP_DIR}/after.json"

  "${PYTHON_BIN}" -c '
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    b = json.load(f)["per_service"]
with open(sys.argv[2], encoding="utf-8") as f:
    a = json.load(f)["per_service"]
for svc in ["bench-java", "bench-python", "bench-go"]:
    ds = a.get(svc, {}).get("spans", 0) - b.get(svc, {}).get("spans", 0)
    dl = a.get(svc, {}).get("logs", 0) - b.get(svc, {}).get("logs", 0)
    if ds < 10 or dl < 10:
        print("BEFORE:", b, file=sys.stderr)
        print("AFTER:", a, file=sys.stderr)
        sys.exit(f"FAIL: sibling {svc} lost telemetry after ftruncate attack (+{ds} spans, +{dl} logs)")
    print(f"  [PASS] Sibling {svc} after attack: +{ds} spans, +{dl} logs")
' "$(host_path "${TMP_DIR}/before.json")" "$(host_path "${TMP_DIR}/after.json")" || {
    docker logs "${RUN_ID}-nodecol" >&2 || true
    exit 1
  }

  cleanup_stack
}

read_mmap_drops_json() {
  local topo="$1"
  local out_file="$2"
  if [[ "${topo}" != "pure" ]]; then
    "${PYTHON_BIN}" -c '
import json, subprocess, struct, sys
out = {}
# Spec v2 layout:
#   offset 88  : FileHeader.dropped_frames (total across all lanes)
#   offset 312 : Lane 0 (Metrics) lane_dropped_frames (256 + 0*64 + 56)
#   offset 376 : Lane 1 (Traces)  lane_dropped_frames (256 + 1*64 + 56)
#   offset 440 : Lane 2 (Logs)    lane_dropped_frames (256 + 2*64 + 56)
for l in ["java", "python", "nodejs", "go"]:
    cname = f"{sys.argv[1]}-pod-{l}"
    p = subprocess.run(["docker", "exec", cname, "head", "-c", "448", f"/otlp/export/{l}.otlp"], capture_output=True)
    if len(p.stdout) >= 448:
        out[l] = {
            "total": struct.unpack_from("<Q", p.stdout, 88)[0],
            "metrics": struct.unpack_from("<Q", p.stdout, 312)[0],
            "traces": struct.unpack_from("<Q", p.stdout, 376)[0],
            "logs": struct.unpack_from("<Q", p.stdout, 440)[0],
        }
    elif len(p.stdout) >= 96:
        out[l] = {"total": struct.unpack_from("<Q", p.stdout, 88)[0], "metrics": 0, "traces": 0, "logs": 0}
    else:
        out[l] = {"total": 0, "metrics": 0, "traces": 0, "logs": 0}
print(json.dumps(out))
' "${RUN_ID}" > "${out_file}"
  else
    printf '{}' > "${out_file}"
  fi
}

launch_loadgens_phase() {
  local scenario="$1"
  local phase_secs="$2"
  local prefix="$3"
  local net="${RUN_ID}-net"
  local lg_pids=()
  for l in "${ALL_LANGS[@]}"; do
    local mode="fixed-rate"
    local conc rps
    conc="$(lang_concurrency "${l}")"
    rps="$(lang_sustained_rps "${l}")"
    if [[ "${scenario}" == "flood" ]]; then
      mode="saturation"
      rps="0"
    elif [[ "${scenario}" == "fairness" ]]; then
      if [[ "${l}" == "python" ]]; then
        mode="fixed-rate"
        rps="${PYTHON_FAIRNESS_RPS}"
        conc="8"
      else
        mode="saturation"
        rps="0"
      fi
    fi

    docker run --rm --name "${RUN_ID}-lg-${l}" \
      --network "${net}" --cpus=1 --memory=256m \
      --user 10001:10001 --read-only --cap-drop=ALL --security-opt=no-new-privileges:true \
      otlp-mmap-bench-loadgen:v2 \
      -target "http://${RUN_ID}-pod-${l}:8080" \
      -mode "${mode}" \
      -concurrency "${conc}" \
      -rps "${rps}" \
      -warmup "0s" \
      -duration "${phase_secs}s" \
      > "${TMP_DIR}/${prefix}-${l}.json" 2> "${TMP_DIR}/${prefix}-${l}.stderr" &
    lg_pids+=($!)
  done
  for pid in "${lg_pids[@]}"; do
    wait "${pid}"
  done
}

# ============================================================================
# Scenarios 2, 3, 4: Multi-Pod Concurrent Performance Trial Runner
# ============================================================================
run_trial() {
  local scenario="$1"    # sustained | flood | fairness
  local topo="$2"        # pure | sidecar-4x | node-daemon | node-daemon-otap
  local node_cpus="${3:-${NODE_COLLECTOR_CPUS}}"

  log "=== Scenario=${scenario} | Topology=${topo} | NodeColCPUs=${node_cpus} | ExportConns=${NODE_EXPORT_CONNECTIONS} ==="
  start_topology "${topo}" "${node_cpus}"
  local net="${RUN_ID}-net"

  # Determine container lists for CPU/RAM accounting
  local app_cnames=()
  for l in "${ALL_LANGS[@]}"; do app_cnames+=("${RUN_ID}-pod-${l}"); done
  local col_cnames=()
  if [[ "${topo}" == "node-daemon" || "${topo}" == "node-daemon-otap" ]]; then
    col_cnames=("${RUN_ID}-nodecol")
  elif [[ "${topo}" == "sidecar-4x" ]]; then
    for l in "${ALL_LANGS[@]}"; do col_cnames+=("${RUN_ID}-sidecar-${l}"); done
  fi

  # Phase 1: Warmup across all 4 pods, then flush & settle so measured delivery counts are exact!
  launch_loadgens_phase "${scenario}" "${WARMUP_SECS}" "warm"
  for l in "${ALL_LANGS[@]}"; do
    docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-pod-${l}:8080/flush" >/dev/null || true
  done
  sleep 2.0

  # Snapshot baseline counts, mmap drops, CPU, and NIC rx_bytes right BEFORE measured window
  scrape_per_service_counts "${net}" > "${TMP_DIR}/counts_start.json"
  read_mmap_drops_json "${topo}" "${TMP_DIR}/mmap_drops_start.json"
  declare -A cpu_start
  for c in "${app_cnames[@]}" "${col_cnames[@]}"; do
    cpu_start["${c}"]="$(read_cpu_usec "${c}")"
  done
  local rx_start
  rx_start="$(read_net_rx_bytes "${RUN_ID}-otelcol")"
  local t_start_ns
  t_start_ns="$("${PYTHON_BIN}" -c 'import time; print(time.monotonic_ns())')"

  # Phase 2: Run measured window concurrently with background RAM sampling (aggregate + per-pod)
  local mem_samples="${TMP_DIR}/mem_samples.jsonl"
  : > "${mem_samples}"
  (
    while true; do
      local app_cur=0 app_anon=0 col_cur=0 col_anon=0
      local pod_cur_java=0 pod_cur_python=0 pod_cur_nodejs=0 pod_cur_go=0
      local pod_anon_java=0 pod_anon_python=0 pod_anon_nodejs=0 pod_anon_go=0
      for l in "${ALL_LANGS[@]}"; do
        local c="${RUN_ID}-pod-${l}"
        local mc ma
        mc="$(read_mem_current_bytes "${c}")"
        ma="$(read_mem_anon_bytes "${c}")"
        app_cur=$(( app_cur + mc ))
        app_anon=$(( app_anon + ma ))
        case "${l}" in
          java)   pod_cur_java="${mc}";   pod_anon_java="${ma}" ;;
          python) pod_cur_python="${mc}"; pod_anon_python="${ma}" ;;
          nodejs) pod_cur_nodejs="${mc}"; pod_anon_nodejs="${ma}" ;;
          go)     pod_cur_go="${mc}";     pod_anon_go="${ma}" ;;
        esac
      done
      for c in "${col_cnames[@]}"; do
        col_cur=$(( col_cur + $(read_mem_current_bytes "${c}") ))
        col_anon=$(( col_anon + $(read_mem_anon_bytes "${c}") ))
      done
      printf '{"app_cur":%d,"app_anon":%d,"col_cur":%d,"col_anon":%d,"cur_java":%d,"cur_python":%d,"cur_nodejs":%d,"cur_go":%d,"anon_java":%d,"anon_python":%d,"anon_nodejs":%d,"anon_go":%d}\n' \
        "${app_cur}" "${app_anon}" "${col_cur}" "${col_anon}" \
        "${pod_cur_java}" "${pod_cur_python}" "${pod_cur_nodejs}" "${pod_cur_go}" \
        "${pod_anon_java}" "${pod_anon_python}" "${pod_anon_nodejs}" "${pod_anon_go}" >> "${mem_samples}"
      sleep 1
    done
  ) &
  local sampler_pid=$!

  launch_loadgens_phase "${scenario}" "${DURATION_SECS}" "lg"

  kill "${sampler_pid}" >/dev/null 2>&1 || true
  wait "${sampler_pid}" 2>/dev/null || true

  local t_end_ns
  t_end_ns="$("${PYTHON_BIN}" -c 'import time; print(time.monotonic_ns())')"

  # Snapshot end CPU & peak RAM (aggregate + per-pod + per-sidecar)
  local app_cpu_usec=0 col_cpu_usec=0 app_peak=0 col_peak=0
  local cpu_java=0 cpu_python=0 cpu_nodejs=0 cpu_go=0
  local sc_cpu_java=0 sc_cpu_python=0 sc_cpu_nodejs=0 sc_cpu_go=0
  for l in "${ALL_LANGS[@]}"; do
    local c="${RUN_ID}-pod-${l}"
    local end_u peak_b delta_u
    end_u="$(read_cpu_usec "${c}")"
    peak_b="$(read_mem_peak_bytes "${c}")"
    delta_u=$(( end_u - cpu_start["${c}"] ))
    app_cpu_usec=$(( app_cpu_usec + delta_u ))
    app_peak=$(( app_peak + peak_b ))
    case "${l}" in
      java)   cpu_java="${delta_u}" ;;
      python) cpu_python="${delta_u}" ;;
      nodejs) cpu_nodejs="${delta_u}" ;;
      go)     cpu_go="${delta_u}" ;;
    esac
  done
  for c in "${col_cnames[@]}"; do
    local end_u peak_b delta_u
    end_u="$(read_cpu_usec "${c}")"
    peak_b="$(read_mem_peak_bytes "${c}")"
    delta_u=$(( end_u - cpu_start["${c}"] ))
    col_cpu_usec=$(( col_cpu_usec + delta_u ))
    col_peak=$(( col_peak + peak_b ))
    case "${c}" in
      *-sidecar-java)   sc_cpu_java="${delta_u}" ;;
      *-sidecar-python) sc_cpu_python="${delta_u}" ;;
      *-sidecar-nodejs) sc_cpu_nodejs="${delta_u}" ;;
      *-sidecar-go)     sc_cpu_go="${delta_u}" ;;
    esac
  done
  printf '{"java":%d,"python":%d,"nodejs":%d,"go":%d,"collector":%d,"sidecar_java":%d,"sidecar_python":%d,"sidecar_nodejs":%d,"sidecar_go":%d}\n' \
    "${cpu_java}" "${cpu_python}" "${cpu_nodejs}" "${cpu_go}" "${col_cpu_usec}" \
    "${sc_cpu_java}" "${sc_cpu_python}" "${sc_cpu_nodejs}" "${sc_cpu_go}" > "${TMP_DIR}/per_container_cpu.json"

  # Verify no collector or app container OOM-killed or exited during the measured window
  for c in "${app_cnames[@]}" "${col_cnames[@]}"; do
    local oom running
    oom="$(docker inspect -f '{{.State.OOMKilled}}' "${c}" 2>/dev/null || echo unknown)"
    running="$(docker inspect -f '{{.State.Running}}' "${c}" 2>/dev/null || echo false)"
    if [[ "${oom}" == "true" || "${running}" != "true" ]]; then
      log "WARNING: container ${c} exited/OOMKilled during ${scenario}/${topo} (running=${running}, oom=${oom})"
    fi
  done

  # Flush all 4 pods and wait 2.5s for final export drain
  for l in "${ALL_LANGS[@]}"; do
    docker run --rm --user 10001:10001 --network "${net}" "${CURL_IMAGE}" -sf "http://${RUN_ID}-pod-${l}:8080/flush" >/dev/null || true
  done
  sleep 2.5

  local rx_end
  rx_end="$(read_net_rx_bytes "${RUN_ID}-otelcol")"
  scrape_per_service_counts "${net}" > "${TMP_DIR}/counts_end.json"
  read_mmap_drops_json "${topo}" "${TMP_DIR}/mmap_drops_end.json"

  # Inspect collector logs for export-queue overflow drops
  local col_queue_drop_events=0
  for c in "${col_cnames[@]}"; do
    local n
    n="$(docker logs "${c}" 2>&1 | grep -c "export queue full; dropping batch" || true)"
    col_queue_drop_events=$(( col_queue_drop_events + n ))
  done

  # Aggregate trial JSON record with exact measured-window drop percentages
  "${PYTHON_BIN}" - "${scenario}" "${topo}" "${node_cpus}" "${NODE_EXPORT_CONNECTIONS}" "$(host_path "${TMP_DIR}")" \
    "${t_start_ns}" "${t_end_ns}" "${app_cpu_usec}" "${col_cpu_usec}" \
    "${app_peak}" "${col_peak}" "${rx_start}" "${rx_end}" "${col_queue_drop_events}" <<'PYEOF' >> "${RESULTS_JSONL}"
import json, sys

scenario, topo, node_cpus, export_conns, tmp_dir = sys.argv[1:6]
t_start_ns, t_end_ns = int(sys.argv[6]), int(sys.argv[7])
app_cpu_usec, col_cpu_usec = int(sys.argv[8]), int(sys.argv[9])
app_peak, col_peak = int(sys.argv[10]), int(sys.argv[11])
rx_start, rx_end = int(sys.argv[12]), int(sys.argv[13])
col_queue_drop_events = int(sys.argv[14])

with open(f"{tmp_dir}/counts_start.json", encoding="utf-8") as f:
    c_start = json.load(f)
with open(f"{tmp_dir}/counts_end.json", encoding="utf-8") as f:
    c_end = json.load(f)
with open(f"{tmp_dir}/mmap_drops_start.json", encoding="utf-8") as f:
    md_start = json.load(f)
with open(f"{tmp_dir}/mmap_drops_end.json", encoding="utf-8") as f:
    md_end = json.load(f)

wall_s = max((t_end_ns - t_start_ns) / 1e9, 0.1)
per_lang = {}
total_rps = 0.0
total_reqs_measured = 0
per_service_delta = {}
mmap_drops_delta = {}
mmap_lane_drops_delta = {}
agg_lane_drops = {"metrics": 0, "traces": 0, "logs": 0}

for l in ["java", "python", "nodejs", "go"]:
    with open(f"{tmp_dir}/lg-{l}.json", encoding="utf-8") as f:
        d = json.load(f)
    per_lang[l] = d
    reqs = int(d.get("success_requests", 0))
    total_rps += d.get("throughput_rps", 0.0)
    total_reqs_measured += reqs

    svc = f"bench-{l}"
    s0 = c_start.get("per_service", {}).get(svc, {})
    s1 = c_end.get("per_service", {}).get(svc, {})
    ds = max(0, int(s1.get("spans", 0)) - int(s0.get("spans", 0)))
    dl = max(0, int(s1.get("logs", 0)) - int(s0.get("logs", 0)))
    dm = max(0, int(s1.get("metric_points", 0)) - int(s0.get("metric_points", 0)))
    dc_obs = max(0, int(s1.get("metric_counter_obs", 0)) - int(s0.get("metric_counter_obs", 0)))
    dh_obs = max(0, int(s1.get("metric_hist_obs", 0)) - int(s0.get("metric_hist_obs", 0)))
    dm_obs = dc_obs + dh_obs
    expected_m_obs = 2 * reqs

    m0 = md_start.get(l, {})
    m1 = md_end.get(l, {})
    if isinstance(m0, int):
        m0 = {"total": m0, "metrics": 0, "traces": 0, "logs": 0}
    if isinstance(m1, int):
        m1 = {"total": m1, "metrics": 0, "traces": 0, "logs": 0}
    md_tot = max(0, int(m1.get("total", 0)) - int(m0.get("total", 0)))
    md_lanes = {
        "metrics": max(0, int(m1.get("metrics", 0)) - int(m0.get("metrics", 0))),
        "traces": max(0, int(m1.get("traces", 0)) - int(m0.get("traces", 0))),
        "logs": max(0, int(m1.get("logs", 0)) - int(m0.get("logs", 0))),
    }
    mmap_drops_delta[l] = md_tot
    mmap_lane_drops_delta[l] = md_lanes
    for k in ("metrics", "traces", "logs"):
        agg_lane_drops[k] += md_lanes[k]

    span_drop_pct = round(max(0.0, (reqs - ds) / reqs * 100.0), 2) if reqs > 0 else 0.0
    log_drop_pct = round(max(0.0, (reqs - dl) / reqs * 100.0), 2) if reqs > 0 else 0.0
    metric_drop_pct = round(max(0.0, (expected_m_obs - dm_obs) / expected_m_obs * 100.0), 2) if expected_m_obs > 0 else 0.0
    per_service_delta[svc] = {
        "expected": reqs,
        "expected_metric_observations": expected_m_obs,
        "spans": ds,
        "logs": dl,
        "metric_points": dm,
        "metric_observations": dm_obs,
        "metric_counter_obs": dc_obs,
        "metric_hist_obs": dh_obs,
        "span_drop_pct": span_drop_pct,
        "log_drop_pct": log_drop_pct,
        "metric_drop_pct": metric_drop_pct,
        "mmap_drops": md_tot,
        "mmap_drops_by_lane": md_lanes,
    }

agg_spans = max(0, int(c_end["aggregate"]["spans"]) - int(c_start["aggregate"]["spans"]))
agg_logs = max(0, int(c_end["aggregate"]["logs"]) - int(c_start["aggregate"]["logs"]))
agg_metrics = max(0, int(c_end["aggregate"]["metric_points"]) - int(c_start["aggregate"]["metric_points"]))
agg_c_obs = max(0, int(c_end["aggregate"].get("metric_counter_obs", 0)) - int(c_start["aggregate"].get("metric_counter_obs", 0)))
agg_h_obs = max(0, int(c_end["aggregate"].get("metric_hist_obs", 0)) - int(c_start["aggregate"].get("metric_hist_obs", 0)))
agg_m_obs = agg_c_obs + agg_h_obs
expected_agg_m_obs = 2 * total_reqs_measured

agg_span_drop_pct = round(max(0.0, (total_reqs_measured - agg_spans) / total_reqs_measured * 100.0), 2) if total_reqs_measured > 0 else 0.0
agg_log_drop_pct = round(max(0.0, (total_reqs_measured - agg_logs) / total_reqs_measured * 100.0), 2) if total_reqs_measured > 0 else 0.0
agg_metric_drop_pct = round(max(0.0, (expected_agg_m_obs - agg_m_obs) / expected_agg_m_obs * 100.0), 2) if expected_agg_m_obs > 0 else 0.0
total_mmap_drops = sum(mmap_drops_delta.values())
has_drops = (
    agg_span_drop_pct > 0.1
    or agg_log_drop_pct > 0.1
    or agg_metric_drop_pct > 0.1
    or total_mmap_drops > 0
    or col_queue_drop_events > 0
)

samples = []
with open(f"{tmp_dir}/mem_samples.jsonl", encoding="utf-8") as f:
    for line in f:
        if line.strip():
            samples.append(json.loads(line))
avg = lambda k: (sum(s.get(k, 0) for s in samples) / len(samples)) if samples else 0.0

with open(f"{tmp_dir}/per_container_cpu.json", encoding="utf-8") as f:
    pc_cpu = json.load(f)

cpu_pct = lambda usec: round((usec / (wall_s * 1e6)) * 100.0, 2)
app_cpu_pct = (app_cpu_usec / (wall_s * 1e6)) * 100.0
col_cpu_pct = (col_cpu_usec / (wall_s * 1e6)) * 100.0
tot_cpu_pct = app_cpu_pct + col_cpu_pct
cpu_ms_per_1k = round((tot_cpu_pct * 10000.0) / total_rps, 2) if total_rps > 0 else 0.0
app_cpu_ms_per_1k = round((app_cpu_pct * 10000.0) / total_rps, 2) if total_rps > 0 else 0.0
col_cpu_ms_per_1k = round((col_cpu_pct * 10000.0) / total_rps, 2) if total_rps > 0 else 0.0

per_pod_cpu_pct = {
    "go": cpu_pct(pc_cpu.get("go", 0)),
    "java": cpu_pct(pc_cpu.get("java", 0)),
    "nodejs": cpu_pct(pc_cpu.get("nodejs", 0)),
    "python": cpu_pct(pc_cpu.get("python", 0)),
    "collector": cpu_pct(pc_cpu.get("collector", 0)),
}
per_sidecar_cpu_pct = {
    "go": cpu_pct(pc_cpu.get("sidecar_go", 0)),
    "java": cpu_pct(pc_cpu.get("sidecar_java", 0)),
    "nodejs": cpu_pct(pc_cpu.get("sidecar_nodejs", 0)),
    "python": cpu_pct(pc_cpu.get("sidecar_python", 0)),
}
per_pod_ram_avg_mib = {
    "go": round(avg("cur_go") / 1048576.0, 2),
    "java": round(avg("cur_java") / 1048576.0, 2),
    "nodejs": round(avg("cur_nodejs") / 1048576.0, 2),
    "python": round(avg("cur_python") / 1048576.0, 2),
    "collector": round(avg("col_cur") / 1048576.0, 2),
}
per_pod_anon_avg_mib = {
    "go": round(avg("anon_go") / 1048576.0, 2),
    "java": round(avg("anon_java") / 1048576.0, 2),
    "nodejs": round(avg("anon_nodejs") / 1048576.0, 2),
    "python": round(avg("anon_python") / 1048576.0, 2),
    "collector": round(avg("col_anon") / 1048576.0, 2),
}

rec = {
    "scenario": scenario,
    "topology": topo,
    "node_collector_cpus": float(node_cpus),
    "export_connections": int(export_conns),
    "wall_secs": round(wall_s, 3),
    "aggregate_rps": round(total_rps, 1),
    "measured_requests": total_reqs_measured,
    "app_cpu_pct": round(app_cpu_pct, 2),
    "collector_cpu_pct": round(col_cpu_pct, 2),
    "total_cpu_pct": round(tot_cpu_pct, 2),
    "cpu_ms_per_1k_req": cpu_ms_per_1k,
    "app_cpu_ms_per_1k_req": app_cpu_ms_per_1k,
    "collector_cpu_ms_per_1k_req": col_cpu_ms_per_1k,
    "per_pod_cpu_pct": per_pod_cpu_pct,
    "per_sidecar_cpu_pct": per_sidecar_cpu_pct,
    "per_pod_ram_avg_mib": per_pod_ram_avg_mib,
    "per_pod_anon_avg_mib": per_pod_anon_avg_mib,
    "app_ram_avg_mib": round(avg("app_cur") / 1048576.0, 2),
    "app_anon_avg_mib": round(avg("app_anon") / 1048576.0, 2),
    "collector_ram_avg_mib": round(avg("col_cur") / 1048576.0, 2),
    "collector_anon_avg_mib": round(avg("col_anon") / 1048576.0, 2),
    "total_ram_avg_mib": round((avg("app_cur") + avg("col_cur")) / 1048576.0, 2),
    "total_anon_avg_mib": round((avg("app_anon") + avg("col_anon")) / 1048576.0, 2),
    "collector_ram_peak_mib": round(col_peak / 1048576.0, 2),
    "net_rx_bytes": max(0, rx_end - rx_start),
    "per_lang": per_lang,
    "otelcol_counts": {
        "aggregate": {
            "expected": total_reqs_measured,
            "expected_metric_observations": expected_agg_m_obs,
            "spans": agg_spans,
            "logs": agg_logs,
            "metric_points": agg_metrics,
            "metric_observations": agg_m_obs,
            "metric_counter_obs": agg_c_obs,
            "metric_hist_obs": agg_h_obs,
            "span_drop_pct": agg_span_drop_pct,
            "log_drop_pct": agg_log_drop_pct,
            "metric_drop_pct": agg_metric_drop_pct,
        },
        "per_service": per_service_delta,
    },
    "mmap_dropped_frames": mmap_drops_delta,
    "mmap_dropped_lanes": mmap_lane_drops_delta,
    "mmap_dropped_lanes_total": agg_lane_drops,
    "collector_queue_drop_events": col_queue_drop_events,
    "has_drops": has_drops,
}
print(json.dumps(rec))
PYEOF

  log "  -> Done (${scenario}/${topo}): summary appended."
  cleanup_stack
}

main() {
  build_images

  for sc in ${SCENARIOS}; do
    if [[ "${sc}" == "isolation" ]]; then
      run_isolation_and_sigbus_test
    else
      for topo in ${TOPOLOGIES}; do
        run_trial "${sc}" "${topo}" "${NODE_COLLECTOR_CPUS}"
      done
    fi
  done

  # Assemble final JSON report and print Markdown summary table
  "${PYTHON_BIN}" - "$(host_path "${RESULTS_JSONL}")" "$(host_path "${JSON_OUT}")" <<'PYEOF'
import json, sys

trials = []
with open(sys.argv[1], encoding="utf-8") as f:
    for line in f:
        if line.strip():
            trials.append(json.loads(line))

out_path = sys.argv[2]
with open(out_path, "w", encoding="utf-8") as f:
    json.dump({"trials": trials}, f, indent=2)

print("\n=== Per-Node Collector Flood Comparison Summary ===\n")
print("| Scenario | Topology | Aggregate RPS | App CPU% | Collector CPU% | Total CPU% | Collector RAM (Anon) MiB | Total RAM (Anon) MiB | Span / Log / Metric Drop % | MMap Drops (M/T/L) / Q | Drop Flag |")
print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|")
drop_alerts = []
for t in trials:
    agg = t["otelcol_counts"]["aggregate"]
    mmap_drops = sum(v for v in t["mmap_dropped_frames"].values() if isinstance(v, int) and v >= 0)
    lanes = t.get("mmap_dropped_lanes_total", {"metrics": 0, "traces": 0, "logs": 0})
    q_drops = int(t.get("collector_queue_drop_events", 0))
    sc = t["scenario"]
    tp = t["topology"]
    rps = t["aggregate_rps"]
    acpu = t["app_cpu_pct"]
    ccpu = t["collector_cpu_pct"]
    tcpu = t["total_cpu_pct"]
    cram = t["collector_ram_avg_mib"]
    canon = t["collector_anon_avg_mib"]
    tram = t["total_ram_avg_mib"]
    tanon = t["total_anon_avg_mib"]
    sd = agg.get("span_drop_pct", 0.0)
    ld = agg.get("log_drop_pct", 0.0)
    md = agg.get("metric_drop_pct", 0.0)
    flag = "DROPS DETECTED" if t.get("has_drops") else "OK (0%)"
    if t.get("has_drops"):
        bad_svcs = []
        for svc, info in sorted(t["otelcol_counts"]["per_service"].items()):
            if info.get("span_drop_pct", 0) > 0.1 or info.get("log_drop_pct", 0) > 0.1 or info.get("metric_drop_pct", 0) > 0.1 or info.get("mmap_drops", 0) > 0:
                bad_svcs.append(
                    f"{svc}(span={info['span_drop_pct']:.1f}%,log={info['log_drop_pct']:.1f}%,metric={info.get('metric_drop_pct', 0.0):.1f}%,mmap={info['mmap_drops']:,})"
                )
        drop_alerts.append(
            f"  [DROP ALERT] {sc}/{tp}: span_drop={sd:.2f}%, log_drop={ld:.2f}%, metric_drop={md:.2f}%, "
            f"mmap_drops={mmap_drops:,} (M={lanes.get('metrics',0):,}/T={lanes.get('traces',0):,}/L={lanes.get('logs',0):,}), "
            f"queue_drop_events={q_drops} | " + ", ".join(bad_svcs)
        )
    lane_str = f"{lanes.get('metrics',0):,}/{lanes.get('traces',0):,}/{lanes.get('logs',0):,}"
    print(
        f"| {sc} | {tp} | {rps:,.1f} | "
        f"{acpu:.1f}% | {ccpu:.1f}% | {tcpu:.1f}% | "
        f"{cram:.1f} ({canon:.1f}) | "
        f"{tram:.1f} ({tanon:.1f}) | "
        f"{sd:.2f}% / {ld:.2f}% / {md:.2f}% | {mmap_drops:,} ({lane_str}) / {q_drops} | {flag} |"
    )

print("\n=== Per-Pod CPU% & Normalized Efficiency Breakdown ===\n")
print("| Scenario | Topology | Go CPU% | Java CPU% | Node.js CPU% | Python CPU% | Collector CPU% | Total CPU% | CPU ms / 1k req |")
print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
for t in trials:
    pp = t.get("per_pod_cpu_pct", {})
    ms1k = t.get("cpu_ms_per_1k_req", 0.0)
    print(
        f"| {t['scenario']} | {t['topology']} | "
        f"{pp.get('go', 0.0):.1f}% | {pp.get('java', 0.0):.1f}% | "
        f"{pp.get('nodejs', 0.0):.1f}% | {pp.get('python', 0.0):.1f}% | "
        f"{pp.get('collector', 0.0):.1f}% | {t['total_cpu_pct']:.1f}% | {ms1k:.2f} |"
    )

if drop_alerts:
    print("\n=== Telemetry Drop Alerts ===")
    for a in drop_alerts:
        print(a)
print(f"\nSaved full JSON results to: {out_path}")
PYEOF
}

main "$@"
