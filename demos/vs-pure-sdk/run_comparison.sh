#!/usr/bin/env bash
# Controlled, sequential head-to-head Docker benchmark comparing:
#   - Traditional OpenTelemetry SDK (OTLP/gRPC with BatchSpanProcessor +
#     PeriodicExportingMetricReader/PeriodicMetricReader + BatchLogRecordProcessor)
#   - OTLP-MMAP v2 SDK + otlp-mmap-collector sidecar
#
# Runs Java 25, Python 3.14, Go, and Node.js 24 HTTP servers (/hello + /fib?n=15
# emitting Span + Counter + Histogram + Log on every request), one stack at a time
# so pure and mmap NEVER contend for CPU, under identical container limits.
#
# Measures BOTH:
#   1. saturation : Max-RPS closed-loop concurrency benchmark
#   2. fixed-rate : Apples-to-apples sustained fixed-RPS workload
#
# Collects:
#   - HTTP Throughput (req/s) and Latency (mean, p50, p95, p99 ms)
#   - Exact CPU core-seconds, Avg CPU%, and CPU-ms per 1,000 requests from Linux cgroup v2 cpu.stat
#   - Working-set RAM (memory.current avg & memory.peak MiB) + private anonymous RSS (memory.stat anon)
#   - Separate accounting for: pure App, mmap App only, otlp-mmap-collector Sidecar, and mmap Total (App + Sidecar)
#   - Downstream OTel Collector accepted telemetry counts (spans, metric points, log records) + mmap dropped_frames
#
# Usage:
#   ./demos/vs-pure-sdk/run_comparison.sh
#   SKIP_BUILD=1 ./demos/vs-pure-sdk/run_comparison.sh
#   JSON_OUT=/tmp/results.json ./demos/vs-pure-sdk/run_comparison.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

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

PYTHON_THREADS="${PYTHON_THREADS:-8}"
PYTHON_CONCURRENCY="${PYTHON_CONCURRENCY:-16}"
PYTHON_FIXED_RPS="${PYTHON_FIXED_RPS:-350}"

GO_CONCURRENCY="${GO_CONCURRENCY:-32}"
GO_FIXED_RPS="${GO_FIXED_RPS:-8000}"

NODEJS_CONCURRENCY="${NODEJS_CONCURRENCY:-32}"
NODEJS_FIXED_RPS="${NODEJS_FIXED_RPS:-2000}"

LANGUAGES="${LANGUAGES:-java python go nodejs}"
CASES="${CASES:-saturation fixed-rate}"
JSON_OUT="${JSON_OUT:-}"

RUN_ID="vsbench-$$"
TMP_DIR="$(mktemp -d "/tmp/${RUN_ID}.XXXXXX")"
RESULTS_JSONL="${TMP_DIR}/runs.jsonl"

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
        docker build -q -f "${SCRIPT_DIR}/java-server/Dockerfile" -t "otlp-mmap-vs-pure-java:v2" "${REPO_ROOT}" >/dev/null
        ;;
      python)
        docker build -q -f "${SCRIPT_DIR}/python-server/Dockerfile" -t "otlp-mmap-vs-pure-python:v2" "${REPO_ROOT}" >/dev/null
        ;;
      go)
        docker build -q -f "${SCRIPT_DIR}/go-server/Dockerfile" -t "otlp-mmap-vs-pure-go:v2" "${REPO_ROOT}" >/dev/null
        ;;
      nodejs)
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

read_cpu_usec() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/cpu.stat" ]]; then
    awk '/^usage_usec /{print $2}' "${cgdir}/cpu.stat"
  else
    docker exec "${cname}" sh -c 'while read k v; do [ "$k" = "usage_usec" ] && echo "$v"; done < /sys/fs/cgroup/cpu.stat'
  fi
}

read_mem_current_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.current" ]]; then
    cat "${cgdir}/memory.current"
  else
    docker exec "${cname}" cat /sys/fs/cgroup/memory.current
  fi
}

read_mem_peak_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.peak" ]]; then
    cat "${cgdir}/memory.peak"
  else
    docker exec "${cname}" cat /sys/fs/cgroup/memory.peak 2>/dev/null || read_mem_current_bytes "${cname}" "${cgdir}"
  fi
}

read_mem_anon_bytes() {
  local cname="$1"
  local cgdir="$2"
  if [[ -n "${cgdir}" && -r "${cgdir}/memory.stat" ]]; then
    awk '/^anon /{print $2}' "${cgdir}/memory.stat"
  else
    docker exec "${cname}" sh -c 'while read k v; do [ "$k" = "anon" ] && echo "$v"; done < /sys/fs/cgroup/memory.stat'
  fi
}

wait_http_ready() {
  local net="$1"
  local url="$2"
  local max_tries="${3:-60}"
  for ((i=0; i<max_tries; i++)); do
    if docker run --rm --network "${net}" curlimages/curl:latest -sf "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

scrape_otelcol_counts() {
  local net="$1"
  local metrics_text
  metrics_text="$(docker run --rm --network "${net}" curlimages/curl:latest -sf "http://${RUN_ID}-otelcol:8888/metrics" 2>/dev/null || true)"
  python3 -c '
import re, sys, json
txt = sys.stdin.read()
def sum_metric(prefix):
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
print(json.dumps({
    "spans": sum_metric("otelcol_receiver_accepted_spans"),
    "metric_points": sum_metric("otelcol_receiver_accepted_metric_points"),
    "logs": sum_metric("otelcol_receiver_accepted_log_records"),
}))
' <<< "${metrics_text}"
}

run_single_trial() {
  local lang="$1"
  local mode="$2"        # pure | mmap
  local case_name="$3"   # saturation | fixed-rate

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
    --opt o=size=256m,mode=1777 \
    "${vol}" >/dev/null

  log "=== [${lang} | ${mode} | ${case_name}] Starting downstream OTel Collector ==="
  docker run -d --name "${otelcol}" --network "${net}" \
    --user 10001:10001 \
    --cpus=2 --memory=1g \
    -v "${SCRIPT_DIR}/otel-collector-config.yaml:/etc/otelcol-contrib/config.yaml:ro" \
    otel/opentelemetry-collector-contrib:0.161.0 \
    --config=/etc/otelcol-contrib/config.yaml >/dev/null

  if ! wait_http_ready "${net}" "http://${otelcol}:13133/" 40; then
    echo "ERROR: otel-collector failed to become healthy" >&2
    docker logs "${otelcol}" >&2 || true
    exit 1
  fi

  local col_cg=""
  if [[ "${mode}" == "mmap" ]]; then
    docker run -d --name "${mmapcol}" --network "${net}" \
      --user 10001:10001 \
      --cpus="${COLLECTOR_CPUS}" --memory="${COLLECTOR_MEM}" \
      -e OTLP_MMAP_DIR=/otlp/export \
      -e "OTEL_EXPORTER_OTLP_ENDPOINT=http://${otelcol}:4317" \
      -e OTLP_MMAP_FLUSH_INTERVAL_MS=1000 \
      -e OTLP_MMAP_METRIC_INTERVAL_MS=1000 \
      -v "${vol}:/otlp/export" \
      otlp-mmap-collector:v2 >/dev/null
    sleep 0.5
    col_cg="$(find_cgroup_dir "${mmapcol}")"
  fi

  local mmap_file="/otlp/export/${lang}.otlp"
  local extra_args=()
  if [[ "${mode}" == "mmap" ]]; then
    extra_args+=(-v "${vol}:/otlp/export" -e "OTLP_MMAP_FILE=${mmap_file}" -e "OTLP_MMAP_PRESET=${MMAP_PRESET}")
  fi

  docker run -d --name "${app}" --network "${net}" \
    --user 10001:10001 \
    --cpus="${APP_CPUS}" --memory="${APP_MEM}" \
    -e "OTEL_MODE=${mode}" \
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

  local loadgen_args=(-target "http://${app}:8080" -mode "${case_name}" -concurrency "${concurrency}" -fib-n 15)
  if [[ "${case_name}" == "fixed-rate" ]]; then
    loadgen_args+=(-rps "${target_rps}")
  fi

  # 1. Warmup phase (JIT compile, connection pool, dictionary interning, steady state)
  log "  warmup (${WARMUP_SECS}s)..."
  docker run --rm --network "${net}" --cpus=2 --memory=512m \
    otlp-mmap-bench-loadgen:v2 \
    "${loadgen_args[@]}" -warmup 0s -duration "${WARMUP_SECS}s" >/dev/null 2>&1

  # Let any warmup burst settle briefly before snapshot
  sleep 0.5

  # 2. Snapshot cgroup CPU counters right before measured window
  local t0_ns app_cpu0 col_cpu0
  t0_ns="$(date +%s%N)"
  app_cpu0="$(read_cpu_usec "${app}" "${app_cg}")"
  col_cpu0=0
  if [[ "${mode}" == "mmap" ]]; then
    col_cpu0="$(read_cpu_usec "${mmapcol}" "${col_cg}")"
  fi

  # 3. Background RAM sampler (host cgroupfs, zero observer effect on container CPU)
  local mem_log="${TMP_DIR}/mem_${lang}_${mode}_${case_name}.csv"
  : > "${mem_log}"
  (
    while true; do
      local a_cur a_anon c_cur c_anon
      a_cur="$(read_mem_current_bytes "${app}" "${app_cg}" 2>/dev/null || echo 0)"
      a_anon="$(read_mem_anon_bytes "${app}" "${app_cg}" 2>/dev/null || echo 0)"
      if [[ "${mode}" == "mmap" ]]; then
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
  if [[ "${case_name}" == "fixed-rate" ]]; then
    log "  measuring (${DURATION_SECS}s, mode=${case_name}, concurrency=${concurrency}, target_rps=${target_rps})..."
  else
    log "  measuring (${DURATION_SECS}s, mode=${case_name}, concurrency=${concurrency})..."
  fi
  local load_json_file="${TMP_DIR}/load_${lang}_${mode}_${case_name}.json"
  docker run --rm --network "${net}" --cpus=2 --memory=512m \
    otlp-mmap-bench-loadgen:v2 \
    "${loadgen_args[@]}" -warmup 0s -duration "${DURATION_SECS}s" \
    >"${load_json_file}" 2>/dev/null

  # 5. Snapshot cgroup CPU + peak RAM immediately at end of measured window
  local t1_ns app_cpu1 col_cpu1 app_peak col_peak
  app_cpu1="$(read_cpu_usec "${app}" "${app_cg}")"
  app_peak="$(read_mem_peak_bytes "${app}" "${app_cg}")"
  col_cpu1=0
  col_peak=0
  if [[ "${mode}" == "mmap" ]]; then
    col_cpu1="$(read_cpu_usec "${mmapcol}" "${col_cg}")"
    col_peak="$(read_mem_peak_bytes "${mmapcol}" "${col_cg}")"
  fi
  t1_ns="$(date +%s%N)"

  kill "${sampler_pid}" >/dev/null 2>&1 || true
  wait "${sampler_pid}" 2>/dev/null || true

  # 6. Flush & verify downstream OTel Collector actually received spans, metrics, and logs
  docker run --rm --network "${net}" curlimages/curl:latest -sf "http://${app}:8080/flush" >/dev/null 2>&1 || true
  sleep 2.5
  local otelcol_counts
  otelcol_counts="$(scrape_otelcol_counts "${net}")"

  local dropped_frames=0
  if [[ "${mode}" == "mmap" ]]; then
    dropped_frames="$(docker run --rm --user 10001:10001 -v "${vol}:/otlp/export:ro" \
      alpine:3.24 sh -c "od -An -tu8 -j88 -N8 ${mmap_file} 2>/dev/null | tr -d ' '" || echo 0)"
    dropped_frames="${dropped_frames:-0}"
  fi

  # 7. Record complete trial result as one JSON line
  python3 - "${lang}" "${mode}" "${case_name}" \
    "${t0_ns}" "${t1_ns}" \
    "${app_cpu0}" "${app_cpu1}" "${app_peak}" \
    "${col_cpu0}" "${col_cpu1}" "${col_peak}" \
    "${dropped_frames}" "${load_json_file}" "${mem_log}" "${otelcol_counts}" >> "${RESULTS_JSONL}" <<'PYEOF'
import json, sys

(
    lang, mode, case_name,
    t0_ns, t1_ns,
    app_cpu0, app_cpu1, app_peak,
    col_cpu0, col_cpu1, col_peak,
    dropped_frames, load_json_file, mem_log, otelcol_counts_str,
) = sys.argv[1:16]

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

ok_reqs = max(1, int(load["success_requests"]))
otelcol = json.loads(otelcol_counts_str)

record = {
    "lang": lang,
    "mode": mode,
    "case": case_name,
    "wall_secs": round(wall_secs, 4),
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
    "otelcol_received": otelcol,
    "mmap_dropped_frames": int(dropped_frames),
}

print(json.dumps(record))
PYEOF

  # Verify downstream OTel Collector actually received all 3 signals
  python3 - "${lang}" "${mode}" "${case_name}" "${otelcol_counts}" "${dropped_frames}" <<'PYEOF'
import json, sys
lang, mode, case_name, raw, drops = sys.argv[1:6]
c = json.loads(raw)
print(
    f"  verified [{lang}/{mode}/{case_name}] downstream otel-collector accepted: "
    f"spans={c['spans']:,}, metric_points={c['metric_points']:,}, logs={c['logs']:,}"
    + (f", mmap_dropped_frames={drops}" if mode == "mmap" else ""),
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
  python3 - "${RESULTS_JSONL}" "${JSON_OUT}" <<'PYEOF'
import json, sys

jsonl_path, json_out = sys.argv[1], sys.argv[2]
rows = []
with open(jsonl_path, "r", encoding="utf-8") as fh:
    for line in fh:
        if line.strip():
            rows.append(json.loads(line))

if json_out:
    with open(json_out, "w", encoding="utf-8") as fh:
        json.dump(rows, fh, indent=2)

by_key = {(r["case"], r["lang"], r["mode"]): r for r in rows}
cases = []
for r in rows:
    if r["case"] not in cases:
        cases.append(r["case"])
langs = []
for r in rows:
    if r["lang"] not in langs:
        langs.append(r["lang"])

def pct(new, old):
    if old == 0:
        return 0.0
    return ((new - old) / old) * 100.0

def fmt_pct(val):
    return f"{val:+.1f}%"

for case_name in cases:
    print("")
    print(f"======================================================================")
    print(f"CASE: {case_name.upper()}")
    print(f"======================================================================")
    print("")
    print("### Raw Measured Metrics (Pure SDK vs MMAP v2 App / Sidecar / Total)")
    print("")
    print("| Language | Component | Throughput (req/s) | p50 (ms) | p95 (ms) | p99 (ms) | Avg CPU% | CPU Core-s | CPU ms/1k req | RAM Avg (MiB) | RAM Peak (MiB) | Anon RSS (MiB) | Spans / Metrics / Logs | Drops |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|")
    for lang in langs:
        pure = by_key.get((case_name, lang, "pure"))
        mmap = by_key.get((case_name, lang, "mmap"))
        if pure:
            l = pure["load"]
            a = pure["app"]
            oc = pure["otelcol_received"]
            print(
                f"| {lang} | Traditional OTel SDK (`pure`) | {l['throughput_rps']:,.1f} | {l['latency_p50_ms']:.2f} | {l['latency_p95_ms']:.2f} | {l['latency_p99_ms']:.2f} "
                f"| {a['cpu_pct']:.1f}% | {a['cpu_core_secs']:.2f} | {a['cpu_ms_per_1k_req']:.2f} | {a['ram_avg_mib']:.1f} | {a['ram_peak_mib']:.1f} | {a['anon_avg_mib']:.1f} "
                f"| {oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,} | - |"
            )
        if mmap:
            l = mmap["load"]
            a = mmap["app"]
            c = mmap["collector"]
            t = mmap["total"]
            oc = mmap["otelcol_received"]
            d = mmap["mmap_dropped_frames"]
            print(
                f"| {lang} | MMAP v2 App only (`mmap-app`) | {l['throughput_rps']:,.1f} | {l['latency_p50_ms']:.2f} | {l['latency_p95_ms']:.2f} | {l['latency_p99_ms']:.2f} "
                f"| {a['cpu_pct']:.1f}% | {a['cpu_core_secs']:.2f} | {a['cpu_ms_per_1k_req']:.2f} | {a['ram_avg_mib']:.1f} | {a['ram_peak_mib']:.1f} | {a['anon_avg_mib']:.1f} "
                f"| *(via sidecar)* | {d:,} |"
            )
            print(
                f"| {lang} | MMAP v2 Sidecar (`otlp-mmap-collector`) | - | - | - | - "
                f"| {c['cpu_pct']:.1f}% | {c['cpu_core_secs']:.2f} | {c['cpu_ms_per_1k_req']:.2f} | {c['ram_avg_mib']:.1f} | {c['ram_peak_mib']:.1f} | {c['anon_avg_mib']:.1f} "
                f"| {oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,} | - |"
            )
            print(
                f"| {lang} | **MMAP v2 Total (`app + sidecar`)** | **{l['throughput_rps']:,.1f}** | **{l['latency_p50_ms']:.2f}** | **{l['latency_p95_ms']:.2f}** | **{l['latency_p99_ms']:.2f}** "
                f"| **{t['cpu_pct']:.1f}%** | **{t['cpu_core_secs']:.2f}** | **{t['cpu_ms_per_1k_req']:.2f}** | **{t['ram_avg_mib']:.1f}** | **{t['ram_peak_mib']:.1f}** | **{t['anon_avg_mib']:.1f}** "
                f"| **{oc['spans']:,} / {oc['metric_points']:,} / {oc['logs']:,}** | **{d:,}** |"
            )

    print("")
    print("### Exact % Change: OTLP-MMAP v2 vs Traditional OTel SDK (`(mmap - pure) / pure`)")
    print("")
    lang_labels = {"java": "Java", "python": "Python", "go": "Go", "nodejs": "Node.js"}
    print("| Metric | " + " | ".join(f"{lang_labels.get(l, l.capitalize())} % Change" for l in langs) + " | Overall Avg % Change |")
    print("|---|" + "---:|" * (len(langs) + 1))

    metrics_spec = [
        ("Throughput (req/s)", lambda m, p: pct(m["load"]["throughput_rps"], p["load"]["throughput_rps"])),
        ("Latency p50 (ms)", lambda m, p: pct(m["load"]["latency_p50_ms"], p["load"]["latency_p50_ms"])),
        ("Latency p99 (ms)", lambda m, p: pct(m["load"]["latency_p99_ms"], p["load"]["latency_p99_ms"])),
        ("App CPU (%)", lambda m, p: pct(m["app"]["cpu_pct"], p["app"]["cpu_pct"])),
        ("Total CPU (App + Sidecar %)", lambda m, p: pct(m["total"]["cpu_pct"], p["app"]["cpu_pct"])),
        ("App CPU ms / 1k req", lambda m, p: pct(m["app"]["cpu_ms_per_1k_req"], p["app"]["cpu_ms_per_1k_req"])),
        ("Total CPU ms / 1k req (App + Sidecar)", lambda m, p: pct(m["total"]["cpu_ms_per_1k_req"], p["app"]["cpu_ms_per_1k_req"])),
        ("App RAM Avg (MiB)", lambda m, p: pct(m["app"]["ram_avg_mib"], p["app"]["ram_avg_mib"])),
        ("Total RAM Avg (App + Sidecar MiB)", lambda m, p: pct(m["total"]["ram_avg_mib"], p["app"]["ram_avg_mib"])),
        ("App RAM Peak (MiB)", lambda m, p: pct(m["app"]["ram_peak_mib"], p["app"]["ram_peak_mib"])),
        ("Total RAM Peak (App + Sidecar MiB)", lambda m, p: pct(m["total"]["ram_peak_mib"], p["app"]["ram_peak_mib"])),
        ("App Private Anon RSS (MiB)", lambda m, p: pct(m["app"]["anon_avg_mib"], p["app"]["anon_avg_mib"])),
        ("Total Private Anon RSS (MiB)", lambda m, p: pct(m["total"]["anon_avg_mib"], p["app"]["anon_avg_mib"])),
    ]

    for label, fn in metrics_spec:
        vals = []
        cells = []
        for lang in langs:
            pure = by_key.get((case_name, lang, "pure"))
            mmap = by_key.get((case_name, lang, "mmap"))
            if pure and mmap:
                v = fn(mmap, pure)
                vals.append(v)
                cells.append(fmt_pct(v))
            else:
                cells.append("n/a")
        avg_str = fmt_pct(sum(vals) / len(vals)) if vals else "n/a"
        print(f"| {label} | " + " | ".join(cells) + f" | **{avg_str}** |")
PYEOF
}

main() {
  build_images
  for case_name in ${CASES}; do
    for lang in ${LANGUAGES}; do
      run_single_trial "${lang}" "pure" "${case_name}"
      run_single_trial "${lang}" "mmap" "${case_name}"
    done
  done
  print_summary
}

main "$@"
