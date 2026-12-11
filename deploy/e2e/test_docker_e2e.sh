#!/usr/bin/env bash
# End-to-End Docker Verification Harness for OTLP-MMAP v2 (ADR-008)
#
# Runs all 4 mandatory containerized E2E & chaos scenarios:
#   1. interop : 5-Language Interop Matrix (Rust, Java, Go, Python, Node.js)
#   2. sigkill : Producer SIGKILL Crash-Durability (0 committed traces/logs lost)
#   3. restart : Collector 3s Restart Outage-Survival (0 dropped frames)
#   4. wakeup  : Cross-Container Shared `futex` Wakeup Latency (separate PID NS)
#
# Usage:
#   ./deploy/e2e/test_docker_e2e.sh
#
# Environment variables:
#   LANGUAGES    Space-separated subset of: rust java go python nodejs (default: all 5)
#   SCENARIOS    Space-separated subset of: interop sigkill restart wakeup (default: all 4)
#   CHAOS_LANG   Language container used for sigkill/restart/wakeup (default: first in LANGUAGES)
#   SKIP_BUILD   Set to 1 to skip `docker build` and reuse existing local images
#   FLUSH_WAIT   Max seconds to wait for OTel Collector JSON export flush (default: 25)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
VERIFIER="${SCRIPT_DIR}/verify_otlp_output.py"
OTEL_CONFIG="${REPO_ROOT}/demos/otel-collector-config.yaml"
# renovate: datasource=docker depName=otel/opentelemetry-collector-contrib
OTEL_IMAGE="otel/opentelemetry-collector-contrib:0.161.0"
# renovate: datasource=docker depName=alpine
HELPER_IMAGE="alpine:3.24"
# renovate: datasource=docker depName=python
PYTHON_IMAGE="python:3.13-alpine"
COLLECTOR_IMAGE="otlp-mmap-collector:v2"

LANGUAGES="${LANGUAGES:-rust java go python nodejs}"
SCENARIOS="${SCENARIOS:-interop sigkill restart wakeup}"
SKIP_BUILD="${SKIP_BUILD:-0}"
FLUSH_WAIT="${FLUSH_WAIT:-25}"
RUN_ID="e2e-$$"

read -r -a LANG_ARRAY <<< "${LANGUAGES}"
if [[ ${#LANG_ARRAY[@]} -eq 0 ]]; then
  echo "ERROR: LANGUAGES must contain at least one language." >&2
  exit 1
fi
CHAOS_LANG="${CHAOS_LANG:-${LANG_ARRAY[0]}}"

TMP_WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/otlp-mmap-docker-e2e.XXXXXX")"
ACTIVE_CONTAINERS=()
ACTIVE_VOLUMES=()
ACTIVE_NETWORKS=()

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

cleanup_resources() {
  for c in "${ACTIVE_CONTAINERS[@]:-}"; do
    [[ -n "${c}" ]] && docker rm -f "${c}" >/dev/null 2>&1 || true
  done
  ACTIVE_CONTAINERS=()
  for v in "${ACTIVE_VOLUMES[@]:-}"; do
    [[ -n "${v}" ]] && docker volume rm -f "${v}" >/dev/null 2>&1 || true
  done
  ACTIVE_VOLUMES=()
  for n in "${ACTIVE_NETWORKS[@]:-}"; do
    [[ -n "${n}" ]] && docker network rm "${n}" >/dev/null 2>&1 || true
  done
  ACTIVE_NETWORKS=()
}

on_exit() {
  cleanup_resources
  rm -rf "${TMP_WORKDIR}"
}
trap on_exit EXIT

image_for_lang() {
  echo "otlp-mmap-demo-$1:v2"
}

build_lang_image() {
  local lang="$1"
  local img
  img="$(image_for_lang "${lang}")"
  case "${lang}" in
    rust)
      docker build -f "${REPO_ROOT}/rust/sdk-demo.Dockerfile" -t "${img}" "${REPO_ROOT}/rust"
      ;;
    java)
      local m2_args=()
      local m2_dir="${M2_REPO:-${HOME}/.m2/repository}"
      if [[ -d "${m2_dir}" ]]; then
        m2_args=(--build-context "m2=${m2_dir}")
      fi
      docker build "${m2_args[@]}" -f "${REPO_ROOT}/sdk/java/Dockerfile" -t "${img}" "${REPO_ROOT}/sdk/java"
      ;;
    go)
      docker build -f "${REPO_ROOT}/sdk/go/Dockerfile" -t "${img}" "${REPO_ROOT}/sdk/go"
      ;;
    python)
      docker build -f "${REPO_ROOT}/sdk/python/Dockerfile" -t "${img}" "${REPO_ROOT}"
      ;;
    nodejs)
      docker build -f "${REPO_ROOT}/sdk/nodejs/Dockerfile" -t "${img}" "${REPO_ROOT}/sdk/nodejs"
      ;;
    *)
      echo "ERROR: unsupported language '${lang}'" >&2
      return 1
      ;;
  esac
}

build_all_images() {
  if [[ "${SKIP_BUILD}" == "1" ]]; then
    log "SKIP_BUILD=1: reusing existing local images."
    return 0
  fi
  log "Building ${COLLECTOR_IMAGE}..."
  docker build -f "${REPO_ROOT}/rust/collector.Dockerfile" -t "${COLLECTOR_IMAGE}" "${REPO_ROOT}/rust"
  for lang in "${LANG_ARRAY[@]}"; do
    log "Building $(image_for_lang "${lang}")..."
    build_lang_image "${lang}"
  done
}

# Spin up an isolated network + shared tmpfs mmap volume + otel-collector + otlp-mmap-collector.
# Sets globals: SC_NET, SC_MMAP_VOL, SC_OUT_VOL, SC_OTEL, SC_MMAP_COL
start_stack() {
  local tag="$1"
  local flush_ms="${2:-1000}"
  local metric_ms="${3:-1000}"

  SC_NET="otlp-${RUN_ID}-${tag}-net"
  SC_MMAP_VOL="otlp-${RUN_ID}-${tag}-mmap"
  SC_OUT_VOL="otlp-${RUN_ID}-${tag}-out"
  SC_OTEL="otlp-${RUN_ID}-${tag}-otel"
  SC_MMAP_COL="otlp-${RUN_ID}-${tag}-col"

  docker network create "${SC_NET}" >/dev/null
  ACTIVE_NETWORKS+=("${SC_NET}")

  docker volume create --driver local \
    --opt type=tmpfs --opt device=tmpfs --opt o=size=256m,uid=10001,gid=10001,mode=0770 \
    "${SC_MMAP_VOL}" >/dev/null
  ACTIVE_VOLUMES+=("${SC_MMAP_VOL}")

  docker volume create --driver local \
    --opt type=tmpfs --opt device=tmpfs --opt o=size=128m,uid=10001,gid=10001,mode=0750 \
    "${SC_OUT_VOL}" >/dev/null
  ACTIVE_VOLUMES+=("${SC_OUT_VOL}")

  docker run -d --name "${SC_OTEL}" \
    --network "${SC_NET}" --network-alias otel-collector \
    --user 10001:10001 \
    -v "${OTEL_CONFIG}:/etc/otelcol-contrib/config.yaml:ro" \
    -v "${SC_OUT_VOL}:/otel-output" \
    "${OTEL_IMAGE}" --config=/etc/otelcol-contrib/config.yaml >/dev/null
  ACTIVE_CONTAINERS+=("${SC_OTEL}")

  # Wait until otel-collector health_check (:13133) is ready
  local deadline=$((SECONDS + 30))
  until docker run --rm --user 10001:10001 --network "${SC_NET}" "${HELPER_IMAGE}" \
    wget -qO- http://otel-collector:13133/ >/dev/null 2>&1; do
    if (( SECONDS >= deadline )); then
      echo "ERROR: otel-collector failed to become healthy" >&2
      docker logs "${SC_OTEL}" >&2 || true
      return 1
    fi
    sleep 0.5
  done

  docker run -d --name "${SC_MMAP_COL}" \
    --network "${SC_NET}" \
    --user 10001:10001 \
    -e OTLP_MMAP_DIR=/otlp/export \
    -e OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
    -e "OTLP_MMAP_FLUSH_INTERVAL_MS=${flush_ms}" \
    -e "OTLP_MMAP_METRIC_INTERVAL_MS=${metric_ms}" \
    -v "${SC_MMAP_VOL}:/otlp/export" \
    "${COLLECTOR_IMAGE}" >/dev/null
  ACTIVE_CONTAINERS+=("${SC_MMAP_COL}")

  sleep 1
}

fetch_otlp_output() {
  local dest="$1"
  docker run --rm --user 10001:10001 \
    -v "${SC_OUT_VOL}:/otel-output:ro" \
    "${HELPER_IMAGE}" sh -c 'cat /otel-output/otlp-output.json 2>/dev/null || true' > "${dest}"
}

# Poll fetch_otlp_output + verify_otlp_output.py until verification passes or FLUSH_WAIT expires.
wait_and_verify() {
  local out_file="$1"
  shift
  local deadline=$((SECONDS + FLUSH_WAIT))
  local last_rc=1

  while true; do
    fetch_otlp_output "${out_file}"
    if [[ -s "${out_file}" ]]; then
      if python3 "${VERIFIER}" --file "${out_file}" "$@" >/dev/null 2>&1; then
        python3 "${VERIFIER}" --file "${out_file}" "$@"
        return 0
      else
        last_rc=$?
      fi
    fi
    if (( SECONDS >= deadline )); then
      log "Verification timed out after ${FLUSH_WAIT}s; running final verbose verification:"
      fetch_otlp_output "${out_file}"
      python3 "${VERIFIER}" --file "${out_file}" "$@" || last_rc=$?
      log "--- otlp-mmap-collector logs ---"
      docker logs --tail 50 "${SC_MMAP_COL}" >&2 || true
      log "--- otel-collector logs ---"
      docker logs --tail 50 "${SC_OTEL}" >&2 || true
      return "${last_rc}"
    fi
    sleep 1
  done
}

# Read File Header fields directly from shared tmpfs mmap file using exact spec offsets:
#   offset 12 (u32): feature_flags
#   offset 72 (u32): producer_state
#   offset 88 (u64): dropped_frames
#   offset 128 (u32): wait_state
#   offset 132 (u32): wake_epoch
inspect_mmap_header() {
  local rel_file="$1"
  docker run --rm --user 10001:10001 \
    -v "${SC_MMAP_VOL}:/otlp/export:ro" \
    "${PYTHON_IMAGE}" python3 -c "
import struct, sys
p = '/otlp/export/${rel_file}'
with open(p, 'rb') as f:
    hdr = f.read(256)
magic = hdr[0:8]
version, feature_flags = struct.unpack_from('<II', hdr, 8)
producer_state = struct.unpack_from('<I', hdr, 72)[0]
dropped_frames, dropped_bytes = struct.unpack_from('<QQ', hdr, 88)
wait_state, wake_epoch = struct.unpack_from('<II', hdr, 128)
print(f'{magic.decode(\"ascii\", \"replace\")} {version} {feature_flags} {producer_state} {dropped_frames} {dropped_bytes} {wait_state} {wake_epoch}')
"
}

# =============================================================================
# Scenario 1: 5-Language Interop Matrix
# =============================================================================
scenario_interop() {
  log "=== Scenario 1: Polyglot Interop Matrix (${LANGUAGES}) ==="
  start_stack "interop" 1000 1000

  local pids=()
  local services_csv=""
  for lang in "${LANG_ARRAY[@]}"; do
    local svc="demo-${lang}"
    services_csv="${services_csv:+${services_csv},}${svc}"
    local cname="otlp-${RUN_ID}-interop-${lang}"
    ACTIVE_CONTAINERS+=("${cname}")
    log "Launching ${svc}..."
    docker run --name "${cname}" \
      --network "${SC_NET}" \
      --user 10001:10001 \
      -e "OTLP_MMAP_FILE=/otlp/export/${lang}.otlp" \
      -e "OTLP_MMAP_DEMO_SERVICE=${svc}" \
      -e "OTLP_MMAP_DEMO_SPANS=50" \
      -e "OTLP_MMAP_DEMO_METRICS=100" \
      -e "OTLP_MMAP_DEMO_LOGS=50" \
      -e "OTLP_MMAP_DEMO_MODE=normal" \
      -v "${SC_MMAP_VOL}:/otlp/export" \
      "$(image_for_lang "${lang}")" &
    pids+=("$!")
  done

  local failed=0
  for pid in "${pids[@]}"; do
    if ! wait "${pid}"; then
      failed=1
    fi
  done
  if (( failed != 0 )); then
    echo "ERROR: one or more demo producer containers failed" >&2
    for lang in "${LANG_ARRAY[@]}"; do
      docker logs "otlp-${RUN_ID}-interop-${lang}" >&2 || true
    done
    cleanup_resources
    return 1
  fi

  local out_file="${TMP_WORKDIR}/interop-output.json"
  wait_and_verify "${out_file}" \
    --services "${services_csv}" \
    --expected-spans 50 \
    --expected-metrics 100 \
    --expected-logs 50

  cleanup_resources
  log "PASS: Scenario 1 (Polyglot Interop Matrix)"
}

# =============================================================================
# Scenario 2: Producer SIGKILL Crash-Durability Test
# =============================================================================
scenario_sigkill() {
  log "=== Scenario 2: Producer SIGKILL Crash-Durability (${CHAOS_LANG}) ==="
  start_stack "sigkill" 1000 1000

  local cname="otlp-${RUN_ID}-crash"
  ACTIVE_CONTAINERS+=("${cname}")

  docker run -d --name "${cname}" \
    --network "${SC_NET}" \
    --user 10001:10001 \
    -e "OTLP_MMAP_FILE=/otlp/export/crash.otlp" \
    -e "OTLP_MMAP_DEMO_SERVICE=demo-crash" \
    -e "OTLP_MMAP_DEMO_SPANS=50" \
    -e "OTLP_MMAP_DEMO_METRICS=100" \
    -e "OTLP_MMAP_DEMO_LOGS=50" \
    -e "OTLP_MMAP_DEMO_MODE=crash" \
    -v "${SC_MMAP_VOL}:/otlp/export" \
    "$(image_for_lang "${CHAOS_LANG}")" >/dev/null

  # Wait until producer signals all Codec 0x01 traces/logs are committed to mmap
  local deadline=$((SECONDS + 30))
  until docker logs "${cname}" 2>&1 | grep -q "READY_FOR_SIGKILL"; do
    if (( SECONDS >= deadline )); then
      echo "ERROR: producer did not emit READY_FOR_SIGKILL within 30s" >&2
      docker logs "${cname}" >&2 || true
      cleanup_resources
      return 1
    fi
    sleep 0.2
  done

  log "Received READY_FOR_SIGKILL; sending SIGKILL to ${cname}..."
  docker kill -s SIGKILL "${cname}" >/dev/null
  local exit_code
  exit_code="$(docker wait "${cname}")"
  log "Producer exited with code ${exit_code} (expected 137 for SIGKILL)."
  if [[ "${exit_code}" != "137" ]]; then
    echo "ERROR: expected exit code 137 after SIGKILL, got ${exit_code}" >&2
    cleanup_resources
    return 1
  fi

  local out_file="${TMP_WORKDIR}/sigkill-output.json"
  # Spec Section 2.1: Codec 0x01 Traces & Logs MUST survive SIGKILL with 0 committed loss.
  wait_and_verify "${out_file}" \
    --services "demo-crash" \
    --lang "${CHAOS_LANG}" \
    --expected-spans 50 \
    --expected-logs 50 \
    --skip-metrics

  cleanup_resources
  log "PASS: Scenario 2 (SIGKILL Crash-Durability: 100% Traces & Logs survived)"
}

# =============================================================================
# Scenario 3: Collector Restart Outage-Survival Test (3s outage, 0 drops)
# =============================================================================
scenario_restart() {
  log "=== Scenario 3: Collector 3s Restart Outage-Survival (${CHAOS_LANG}) ==="
  start_stack "restart" 1000 1000

  local cname="otlp-${RUN_ID}-sustained"
  ACTIVE_CONTAINERS+=("${cname}")

  docker run -d --name "${cname}" \
    --network "${SC_NET}" \
    --user 10001:10001 \
    -e "OTLP_MMAP_FILE=/otlp/export/sustained.otlp" \
    -e "OTLP_MMAP_DEMO_SERVICE=demo-sustained" \
    -e "OTLP_MMAP_DEMO_MODE=sustained" \
    -e "OTLP_MMAP_DEMO_DURATION_SECS=10" \
    -v "${SC_MMAP_VOL}:/otlp/export" \
    "$(image_for_lang "${CHAOS_LANG}")" >/dev/null

  # Allow steady-state flow, then stop collector for 3 seconds mid-stream
  sleep 2
  log "Stopping ${SC_MMAP_COL} for 3s outage while producer sustains load..."
  docker stop -t 1 "${SC_MMAP_COL}" >/dev/null
  sleep 3
  log "Restarting ${SC_MMAP_COL} on the same shared tmpfs volume..."
  docker start "${SC_MMAP_COL}" >/dev/null

  local exit_code
  exit_code="$(docker wait "${cname}")"
  local prod_logs
  prod_logs="$(docker logs "${cname}" 2>&1)"
  if [[ "${exit_code}" != "0" ]]; then
    echo "ERROR: sustained producer exited with ${exit_code}" >&2
    echo "${prod_logs}" >&2
    cleanup_resources
    return 1
  fi

  # Parse exact emitted counts from `SUSTAINED_DONE spans=<S> metrics=<M> logs=<L>`
  local emitted_spans="" emitted_metrics="" emitted_logs=""
  if [[ "${prod_logs}" =~ SUSTAINED_DONE[[:space:]]+spans=([0-9]+)[[:space:]]+metrics=([0-9]+)[[:space:]]+logs=([0-9]+) ]]; then
    emitted_spans="${BASH_REMATCH[1]}"
    emitted_metrics="${BASH_REMATCH[2]}"
    emitted_logs="${BASH_REMATCH[3]}"
    log "Sustained producer reported: spans=${emitted_spans} metrics=${emitted_metrics} logs=${emitted_logs}"
  else
    log "WARNING: SUSTAINED_DONE line not found; falling back to minimum threshold checks."
  fi

  # Assert dropped_frames == 0 directly from the mmap File Header (offset 88)
  local hdr_info
  hdr_info="$(inspect_mmap_header "sustained.otlp")"
  log "MMap header (magic ver flags state dropped_frames dropped_bytes wait wake): ${hdr_info}"
  read -r _magic _ver _flags _state dropped_frames _dropped_bytes _wait _wake <<< "${hdr_info}"
  if [[ "${dropped_frames}" != "0" ]]; then
    echo "ERROR: expected dropped_frames == 0 during 3s collector outage, got ${dropped_frames}" >&2
    cleanup_resources
    return 1
  fi

  local out_file="${TMP_WORKDIR}/restart-output.json"
  if [[ -n "${emitted_spans}" ]]; then
    wait_and_verify "${out_file}" \
      --services "demo-sustained" \
      --lang "${CHAOS_LANG}" \
      --expected-spans "${emitted_spans}" \
      --expected-metrics "${emitted_metrics}" \
      --expected-logs "${emitted_logs}"
  else
    wait_and_verify "${out_file}" \
      --services "demo-sustained" \
      --lang "${CHAOS_LANG}" \
      --min-spans 50 \
      --min-metrics 50 \
      --min-logs 50
  fi

  cleanup_resources
  log "PASS: Scenario 3 (Collector 3s Restart Outage-Survival: 0 dropped frames)"
}

# =============================================================================
# Scenario 4: Cross-Container Shared `futex` Wakeup Latency Test
# =============================================================================
scenario_wakeup() {
  log "=== Scenario 4: Cross-Container Shared futex Wakeup (${CHAOS_LANG}) ==="
  start_stack "wakeup" 200 200

  # Step 1: Run producer in `crash` mode in background so it emits telemetry and
  # stays alive (producer_state=1 ACTIVE) while the collector drains & parks in FUTEX_WAIT.
  local cname_init="otlp-${RUN_ID}-wakeup-init"
  ACTIVE_CONTAINERS+=("${cname_init}")
  docker run -d --name "${cname_init}" \
    --network "${SC_NET}" \
    --user 10001:10001 \
    -e "OTLP_MMAP_FILE=/otlp/export/wakeup.otlp" \
    -e "OTLP_MMAP_DEMO_SERVICE=demo-wakeup" \
    -e "OTLP_MMAP_DEMO_SPANS=10" \
    -e "OTLP_MMAP_DEMO_METRICS=10" \
    -e "OTLP_MMAP_DEMO_LOGS=10" \
    -e "OTLP_MMAP_DEMO_MODE=crash" \
    -v "${SC_MMAP_VOL}:/otlp/export" \
    "$(image_for_lang "${CHAOS_LANG}")" >/dev/null

  local deadline=$((SECONDS + 30))
  until docker logs "${cname_init}" 2>&1 | grep -q "READY_FOR_SIGKILL"; do
    if (( SECONDS >= deadline )); then
      echo "ERROR: wakeup producer did not emit READY_FOR_SIGKILL within 30s" >&2
      docker logs "${cname_init}" >&2 || true
      cleanup_resources
      return 1
    fi
    sleep 0.2
  done

  # Verify collector and producer use separate PID namespaces (default Docker isolation)
  local col_pid_ns prod_pid_ns
  col_pid_ns="$(docker inspect -f '{{.HostConfig.PidMode}}' "${SC_MMAP_COL}")"
  prod_pid_ns="$(docker inspect -f '{{.HostConfig.PidMode}}' "${cname_init}")"
  if [[ -n "${col_pid_ns}" || -n "${prod_pid_ns}" ]]; then
    echo "ERROR: expected isolated PID namespaces between producer and collector" >&2
    cleanup_resources
    return 1
  fi

  # Wait briefly for collector to drain the initial 10 events and park in FUTEX_WAIT
  sleep 0.5

  local hdr_info
  hdr_info="$(inspect_mmap_header "wakeup.otlp")"
  log "MMap header (magic ver flags state dropped_frames dropped_bytes wait wake): ${hdr_info}"
  read -r magic ver flags prod_state dropped_frames _dropped_bytes _wait wake_epoch <<< "${hdr_info}"
  if [[ "${magic}" != "OTLPMMP2" || "${ver}" != "2" ]]; then
    echo "ERROR: unexpected mmap header magic=${magic} ver=${ver}" >&2
    cleanup_resources
    return 1
  fi
  if [[ "${prod_state}" != "1" ]]; then
    echo "ERROR: expected active producer_state=1 during wakeup probe, got ${prod_state}" >&2
    cleanup_resources
    return 1
  fi
  if [[ "${dropped_frames}" != "0" ]]; then
    echo "ERROR: unexpected dropped_frames=${dropped_frames} in wakeup test" >&2
    cleanup_resources
    return 1
  fi

  # Step 2: From a third isolated container sharing the same tmpfs volume, wait until
  # the collector parks in wait_state == 1 (SLEEPING) and execute 3 shared SYS_futex
  # FUTEX_WAKE calls (WITHOUT FUTEX_PRIVATE_FLAG). Assert the kernel wakes the collector
  # across container PID & mount namespaces (woken >= 1) well below the 250ms fallback!
  docker run --rm --user 10001:10001 \
    -v "${SC_MMAP_VOL}:/otlp/export" \
    "${PYTHON_IMAGE}" python3 -c "
import ctypes, mmap, os, platform, statistics, struct, sys, time

arch = platform.machine()
sys_futex = {'x86_64': 202, 'aarch64': 98, 'arm64': 98}.get(arch)
if sys_futex is None:
    raise RuntimeError(f'Unsupported architecture for SYS_futex probe: {arch}')

FUTEX_WAKE = 1  # shared (explicitly NO FUTEX_PRIVATE_FLAG)
libc = ctypes.CDLL(None, use_errno=True)

path = '/otlp/export/wakeup.otlp'
fd = os.open(path, os.O_RDWR)
size = os.fstat(fd).st_size
mm = mmap.mmap(fd, size, mmap.MAP_SHARED, mmap.PROT_READ | mmap.PROT_WRITE)
buf_addr = ctypes.addressof(ctypes.c_char.from_buffer(mm, 128))

latencies_ms = []
woken_counts = []

for trial in range(3):
    deadline = time.monotonic() + 2.0
    wait_before = 0
    while time.monotonic() < deadline:
        wait_before = struct.unpack_from('<I', mm, 128)[0]
        if wait_before == 1:
            break
        time.sleep(0.002)
    assert wait_before == 1, f'Trial {trial}: collector never parked in FUTEX_WAIT (wait_state={wait_before})'

    wake_before = struct.unpack_from('<I', mm, 132)[0]
    t0 = time.perf_counter_ns()
    struct.pack_into('<I', mm, 132, (wake_before + 1) & 0xFFFFFFFF)
    woken = libc.syscall(sys_futex, ctypes.c_void_p(buf_addr), FUTEX_WAKE, 1, None, None, 0)
    if woken < 0:
        err = ctypes.get_errno()
        raise OSError(err, f'SYS_futex(FUTEX_WAKE) failed with errno={err}')

    # Measure time until woken collector clears wait_state -> 0 (or returns from FUTEX_WAIT)
    saw_zero = False
    while time.perf_counter_ns() - t0 < 250_000_000:
        if struct.unpack_from('<I', mm, 128)[0] == 0:
            saw_zero = True
            break
    t1 = time.perf_counter_ns()
    elapsed_ms = (t1 - t0) / 1e6
    assert woken >= 1, f'Trial {trial}: expected kernel to wake >= 1 cross-container waiter, got woken={woken}'
    woken_counts.append(woken)
    if saw_zero:
        latencies_ms.append(elapsed_ms)
    # Give collector a brief moment to re-park before next trial
    time.sleep(0.05)

mm.close()
os.close(fd)

assert latencies_ms, 'Never observed collector transitioning wait_state 1 -> 0 after FUTEX_WAKE'
med_ms = statistics.median(latencies_ms)
assert med_ms < 100.0, f'Cross-container shared futex wakeup too slow: median={med_ms:.3f} ms (expected < 100 ms)'
print(f'Verified cross-container shared futex wakeup across 3 trials: woken={woken_counts}, median={med_ms:.3f} ms, samples={[round(x, 3) for x in latencies_ms]} ms')
"

  # Step 3: Terminate the sleeping wakeup producer and verify end-to-end telemetry delivery
  docker kill -s SIGKILL "${cname_init}" >/dev/null 2>&1 || true

  local out_file="${TMP_WORKDIR}/wakeup-output.json"
  wait_and_verify "${out_file}" \
    --services "demo-wakeup" \
    --lang "${CHAOS_LANG}" \
    --expected-spans 10 \
    --expected-logs 10 \
    --skip-metrics

  cleanup_resources
  log "PASS: Scenario 4 (Cross-Container Shared futex Wakeup)"
}

main() {
  build_all_images

  for scenario in ${SCENARIOS}; do
    case "${scenario}" in
      interop)  scenario_interop ;;
      sigkill)  scenario_sigkill ;;
      restart)  scenario_restart ;;
      wakeup)   scenario_wakeup ;;
      *)
        echo "ERROR: unknown scenario '${scenario}' (valid: interop sigkill restart wakeup)" >&2
        exit 2
        ;;
    esac
  done

  log "ALL REQUESTED DOCKER E2E SCENARIOS PASSED (${SCENARIOS})!"
}

main "$@"
