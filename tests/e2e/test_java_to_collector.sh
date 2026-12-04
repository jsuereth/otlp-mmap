#!/usr/bin/env bash
set -euo pipefail

# End-to-end cross-language integration test:
#   Java/Scala MMAP SDK (Docker) -> shared mmap file -> Rust otlp-mmap-collector (Docker)
#   -> OpenTelemetry Collector (OTLP/gRPC) -> file exporter JSON verification.
#
# Environment variables:
#   SKIP_BUILD=1        Skip `docker build` steps (reuse existing e2e images)
#   E2E_TIMEOUT_SECS    Max seconds to wait for spans in OTel Collector output (default: 120)
#   OTEL_COLLECTOR_IMG  OTel Collector image (default: otel/opentelemetry-collector-contrib:0.161.0)

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OTEL_COLLECTOR_IMG="${OTEL_COLLECTOR_IMG:-otel/opentelemetry-collector-contrib:0.161.0}"
E2E_TIMEOUT_SECS="${E2E_TIMEOUT_SECS:-120}"
JAVA_IMAGE="otlp-mmap-java-demo:e2e"
COLLECTOR_IMAGE="otlp-mmap-collector:e2e"

RUN_ID="$$"
NET_NAME="otlp-mmap-e2e-${RUN_ID}"
OTEL_CONTAINER="otlp-mmap-otel-${RUN_ID}"
JAVA_CONTAINER="otlp-mmap-java-${RUN_ID}"
MMAP_CONTAINER="otlp-mmap-collector-${RUN_ID}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/otlp-mmap-e2e.XXXXXX")"
mkdir -p "${TMP_DIR}/export" "${TMP_DIR}/otel-output"
chmod 0777 "${TMP_DIR}/export" "${TMP_DIR}/otel-output"

cleanup() {
    local exit_code=$?
    if [[ ${exit_code} -ne 0 ]]; then
        echo "=== E2E FAILED (exit ${exit_code}) — dumping container logs ===" >&2
        echo "--- otel-collector logs ---" >&2
        docker logs "${OTEL_CONTAINER}" 2>&1 | tail -n 60 >&2 || true
        echo "--- java-demo logs ---" >&2
        docker logs "${JAVA_CONTAINER}" 2>&1 | tail -n 60 >&2 || true
        echo "--- mmap-collector logs ---" >&2
        docker logs "${MMAP_CONTAINER}" 2>&1 | tail -n 60 >&2 || true
    fi
    docker rm -f "${MMAP_CONTAINER}" "${JAVA_CONTAINER}" "${OTEL_CONTAINER}" >/dev/null 2>&1 || true
    docker network rm "${NET_NAME}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}" || true
}
trap cleanup EXIT

cat > "${TMP_DIR}/otel-config.yaml" <<'EOF'
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: "0.0.0.0:4317"
exporters:
  file:
    path: /otel-output/otlp-output.json
    flush_interval: 1s
  debug:
    verbosity: basic
service:
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [file, debug]
    metrics:
      receivers: [otlp]
      exporters: [file, debug]
    logs:
      receivers: [otlp]
      exporters: [file, debug]
EOF

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
    echo ">>> Building Java MMAP demo image (${JAVA_IMAGE})..."
    docker build -f "${ROOT_DIR}/java/otlp-mmap/Dockerfile" -t "${JAVA_IMAGE}" "${ROOT_DIR}/java/otlp-mmap"

    echo ">>> Building Rust otlp-mmap-collector image (${COLLECTOR_IMAGE})..."
    docker build -f "${ROOT_DIR}/rust/mmap-collector.Dockerfile" -t "${COLLECTOR_IMAGE}" "${ROOT_DIR}/rust"
fi

echo ">>> Creating Docker network ${NET_NAME}..."
docker network create "${NET_NAME}" >/dev/null

echo ">>> Starting OpenTelemetry Collector (${OTEL_COLLECTOR_IMG})..."
docker run -d \
    --name "${OTEL_CONTAINER}" \
    --network "${NET_NAME}" \
    --network-alias collector \
    -v "${TMP_DIR}/otel-config.yaml:/etc/otelcol-contrib/config.yaml:ro" \
    -v "${TMP_DIR}/otel-output:/otel-output" \
    "${OTEL_COLLECTOR_IMG}" \
    --config=/etc/otelcol-contrib/config.yaml >/dev/null

# Wait for OTel Collector to become ready
for _ in $(seq 1 30); do
    if docker logs "${OTEL_CONTAINER}" 2>&1 | grep -q "Everything is ready"; then
        break
    fi
    sleep 1
done
if ! docker logs "${OTEL_CONTAINER}" 2>&1 | grep -q "Everything is ready"; then
    echo "ERROR: OpenTelemetry Collector failed to become ready" >&2
    exit 1
fi
echo ">>> OpenTelemetry Collector is ready."

echo ">>> Starting Java MMAP SDK demo container..."
docker run -d \
    --name "${JAVA_CONTAINER}" \
    --network "${NET_NAME}" \
    -e SDK_MMAP_EXPORTER_FILE=/otlp/export/mmap-demo.otlp \
    -v "${TMP_DIR}/export:/otlp/export" \
    "${JAVA_IMAGE}" >/dev/null

# Wait until Java has created and initialized the mmap file (size > 64 bytes)
MMAP_FILE="${TMP_DIR}/export/mmap-demo.otlp"
for _ in $(seq 1 30); do
    if [[ -f "${MMAP_FILE}" ]] && [[ "$(wc -c < "${MMAP_FILE}")" -gt 64 ]]; then
        break
    fi
    sleep 1
done
if [[ ! -f "${MMAP_FILE}" ]] || [[ "$(wc -c < "${MMAP_FILE}")" -le 64 ]]; then
    echo "ERROR: Java demo did not initialize ${MMAP_FILE}" >&2
    exit 1
fi
echo ">>> Java demo initialized mmap file ($(wc -c < "${MMAP_FILE}") bytes)."

echo ">>> Starting Rust otlp-mmap-collector container..."
docker run -d \
    --name "${MMAP_CONTAINER}" \
    --network "${NET_NAME}" \
    -e SDK_MMAP_EXPORTER_FILE=/otlp/export/mmap-demo.otlp \
    -e OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4317 \
    -v "${TMP_DIR}/export:/otlp/export" \
    "${COLLECTOR_IMAGE}" >/dev/null

echo ">>> Waiting for Java demo to finish emitting 200 spans..."
JAVA_DONE=0
for _ in $(seq 1 60); do
    JAVA_STATUS="$(docker inspect -f '{{.State.Status}}' "${JAVA_CONTAINER}")"
    if [[ "${JAVA_STATUS}" == "exited" ]]; then
        JAVA_EXIT="$(docker inspect -f '{{.State.ExitCode}}' "${JAVA_CONTAINER}")"
        if [[ "${JAVA_EXIT}" != "0" ]]; then
            echo "ERROR: Java demo exited with code ${JAVA_EXIT}" >&2
            exit 1
        fi
        JAVA_DONE=1
        echo ">>> Java demo exited cleanly (code 0)."
        break
    fi
    if docker logs "${JAVA_CONTAINER}" 2>&1 | grep -q -- "-- Generating span: 199 --"; then
        # Brief grace period so the final span.end() flushes to the ringbuffer.
        sleep 1
        JAVA_DONE=1
        echo ">>> Java demo finished emitting 200 spans."
        break
    fi
    sleep 1
done
if [[ "${JAVA_DONE}" != "1" ]]; then
    echo "ERROR: Timed out waiting for Java demo to emit 200 spans" >&2
    exit 1
fi

echo ">>> Polling OTel Collector output (timeout ${E2E_TIMEOUT_SECS}s)..."
OUT_FILE="${TMP_DIR}/otel-output/otlp-output.json"
DEADLINE=$(( $(date +%s) + E2E_TIMEOUT_SECS ))

while true; do
    # Fail fast if mmap-collector crashed
    if [[ "$(docker inspect -f '{{.State.Running}}' "${MMAP_CONTAINER}")" != "true" ]]; then
        echo "ERROR: mmap-collector container exited unexpectedly!" >&2
        exit 1
    fi

    if [[ -s "${OUT_FILE}" ]]; then
        if python3 - "${OUT_FILE}" <<'PYEOF'
import json
import sys

path = sys.argv[1]
span_names = set()
valid_attrs = 0
valid_timestamps = 0
span_events_count = 0
log_records_count = 0

with open(path, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError:
            continue

        for rs in doc.get("resourceSpans", []):
            for ss in rs.get("scopeSpans", []):
                scope = ss.get("scope", {})
                if scope.get("name") != "test-spans":
                    continue
                for sp in ss.get("spans", []):
                    name = sp.get("name", "")
                    if name.startswith("span "):
                        span_names.add(name)
                    if sp.get("traceId") and sp.get("spanId") and int(sp.get("startTimeUnixNano", 0)) > 0 and int(sp.get("endTimeUnixNano", 0)) > 0:
                        valid_timestamps += 1
                    attrs = {}
                    for kv in sp.get("attributes", []):
                        val = kv.get("value", {})
                        attrs[kv.get("key")] = val
                    if attrs.get("test.int") == {"intValue": "1"} and attrs.get("test.string") == {"stringValue": "longer"}:
                        valid_attrs += 1
                    for ev in sp.get("events", []):
                        if ev.get("name") == "test":
                            span_events_count += 1

        for rl in doc.get("resourceLogs", []):
            for sl in rl.get("scopeLogs", []):
                if sl.get("scope", {}).get("name") != "test-spans":
                    continue
                for lr in sl.get("logRecords", []):
                    if lr.get("eventName") == "test" or lr.get("traceId"):
                        log_records_count += 1

expected = {f"span {i}" for i in range(200)}
missing = expected - span_names
if not missing and valid_attrs >= 200 and valid_timestamps >= 200 and (span_events_count >= 200 or log_records_count >= 200):
    print(
        f"VERIFIED: {len(span_names)}/200 spans, "
        f"{valid_attrs} with expected attributes, "
        f"{valid_timestamps} with valid IDs/timestamps, "
        f"{span_events_count} span events, {log_records_count} correlated log events."
    )
    sys.exit(0)
sys.exit(1)
PYEOF
        then
            echo ">>> E2E Java -> mmap -> Rust collector -> OTel Collector PASSED!"
            exit 0
        fi
    fi

    if [[ "$(date +%s)" -ge "${DEADLINE}" ]]; then
        echo "ERROR: Timed out after ${E2E_TIMEOUT_SECS}s waiting for all 200 spans in ${OUT_FILE}" >&2
        if [[ -f "${OUT_FILE}" ]]; then
            echo "--- partial output stats ---" >&2
            wc -l "${OUT_FILE}" >&2 || true
            head -c 2000 "${OUT_FILE}" >&2 || true
            echo "" >&2
        fi
        exit 1
    fi
    sleep 2
done
