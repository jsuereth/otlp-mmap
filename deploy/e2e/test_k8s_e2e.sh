#!/usr/bin/env bash
# Real Kubernetes End-to-End Verification Harness for OTLP-MMAP v2 (ADR-008)
#
# Runs the E2E native-sidecar Kustomize manifests in deploy/e2e/k8s/ on a real Kubernetes cluster:
#   - Uses the current kubeconfig context if USE_EXISTING_CONTEXT=1 (e.g. CI with helm/kind-action)
#   - Else creates an ephemeral `kind` cluster if `kind` is installed
#   - Else spins up an ephemeral single-node `rancher/k3s` Kubernetes cluster inside Docker
#
# Imports locally built images, deploys otel-collector + polyglot native-sidecar Jobs,
# waits for completion, fetches /otel-output/otlp-output.json via `kubectl exec`,
# and verifies all 3 signals with deploy/e2e/verify_otlp_output.py.
#
# Usage:
#   ./deploy/e2e/test_k8s_e2e.sh
#
# Environment variables:
#   LANGUAGES             Space-separated subset of: rust java go python nodejs (default: all 5)
#   SKIP_BUILD            Set to 1 to skip `docker build` and reuse existing local images
#   USE_EXISTING_CONTEXT  Set to 1 to use current kubectl context (auto-loads images if kind)
#   K8S_BACKEND           auto (default) | kind | k3s | existing
#   KIND_CLUSTER_NAME     kind cluster name (default: otlp-mmap-e2e)
#   K3S_IMAGE             k3s container image (default: rancher/k3s:v1.31.4-k3s1)
#   JOB_TIMEOUT           kubectl wait timeout for Jobs (default: 180s)
#   FLUSH_WAIT            Max seconds to poll OTel Collector output after Jobs finish (default: 25)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
K8S_DIR="${REPO_ROOT}/deploy/e2e/k8s"
VERIFIER="${SCRIPT_DIR}/verify_otlp_output.py"

NAMESPACE="otlp-mmap-e2e"
COLLECTOR_IMAGE="otlp-mmap-collector:v2"
# renovate: datasource=docker depName=otel/opentelemetry-collector-contrib
OTEL_IMAGE="otel/opentelemetry-collector-contrib:0.161.0"
# renovate: datasource=docker depName=alpine
HELPER_IMAGE="alpine:3.24"

LANGUAGES="${LANGUAGES:-rust java go python nodejs}"
SKIP_BUILD="${SKIP_BUILD:-0}"
USE_EXISTING_CONTEXT="${USE_EXISTING_CONTEXT:-0}"
K8S_BACKEND="${K8S_BACKEND:-auto}"
KIND_CLUSTER_NAME="${KIND_CLUSTER_NAME:-otlp-mmap-e2e}"
# renovate: datasource=docker depName=rancher/k3s
K3S_IMAGE="${K3S_IMAGE:-rancher/k3s:v1.31.4-k3s1}"
JOB_TIMEOUT="${JOB_TIMEOUT:-180s}"
FLUSH_WAIT="${FLUSH_WAIT:-25}"

read -r -a LANG_ARRAY <<< "${LANGUAGES}"
if [[ ${#LANG_ARRAY[@]} -eq 0 ]]; then
  echo "ERROR: LANGUAGES must contain at least one language." >&2
  exit 1
fi

TMP_WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/otlp-mmap-k8s-e2e.XXXXXX")"
K3S_CONTAINER="otlp-mmap-k3s-$$"
CREATED_KIND=0
CREATED_K3S=0
ACTIVE_BACKEND=""

log() {
  printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"
}

cleanup() {
  if [[ "${CREATED_KIND}" == "1" ]]; then
    log "Deleting ephemeral kind cluster '${KIND_CLUSTER_NAME}'..."
    kind delete cluster --name "${KIND_CLUSTER_NAME}" >/dev/null 2>&1 || true
  fi
  if [[ "${CREATED_K3S}" == "1" ]]; then
    log "Stopping ephemeral k3s container '${K3S_CONTAINER}'..."
    docker rm -f "${K3S_CONTAINER}" >/dev/null 2>&1 || true
  fi
  rm -rf "${TMP_WORKDIR}"
}
trap cleanup EXIT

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

select_backend() {
  if [[ "${USE_EXISTING_CONTEXT}" == "1" || "${K8S_BACKEND}" == "existing" ]]; then
    ACTIVE_BACKEND="existing"
  elif [[ "${K8S_BACKEND}" == "kind" ]]; then
    ACTIVE_BACKEND="kind"
  elif [[ "${K8S_BACKEND}" == "k3s" ]]; then
    ACTIVE_BACKEND="k3s"
  elif command -v kind >/dev/null 2>&1; then
    ACTIVE_BACKEND="kind"
  else
    ACTIVE_BACKEND="k3s"
  fi
  log "Selected Kubernetes E2E backend: ${ACTIVE_BACKEND}"
}

start_cluster() {
  case "${ACTIVE_BACKEND}" in
    existing)
      log "Using existing kubectl context: $(kubectl config current-context)"
      kubectl cluster-info >/dev/null
      ;;
    kind)
      log "Creating ephemeral kind cluster '${KIND_CLUSTER_NAME}'..."
      kind create cluster --name "${KIND_CLUSTER_NAME}" --wait 90s
      CREATED_KIND=1
      ;;
    k3s)
      local kube_dir="${TMP_WORKDIR}/kube"
      mkdir -p "${kube_dir}"

      log "Starting ephemeral single-node k3s cluster (${K3S_IMAGE})..."
      docker run -d --name "${K3S_CONTAINER}" \
        --privileged \
        --tmpfs /run \
        --tmpfs /var/run \
        -p "127.0.0.1:0:6443" \
        -e K3S_KUBECONFIG_OUTPUT=/output/kubeconfig.yaml \
        -e K3S_KUBECONFIG_MODE=600 \
        -v "${kube_dir}:/output" \
        "${K3S_IMAGE}" server \
        --disable=traefik \
        --disable=servicelb \
        --disable=metrics-server \
        --tls-san=127.0.0.1 >/dev/null
      CREATED_K3S=1

      local k3s_addr
      k3s_addr="$(docker port "${K3S_CONTAINER}" 6443/tcp | head -n 1)"
      log "k3s API server listening on ${k3s_addr}"

      local deadline=$((SECONDS + 90))
      until docker exec "${K3S_CONTAINER}" test -s /output/kubeconfig.yaml >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
          echo "ERROR: k3s did not write kubeconfig within 90s" >&2
          docker logs "${K3S_CONTAINER}" >&2 || true
          return 1
        fi
        sleep 1
      done

      (
        umask 077
        docker exec "${K3S_CONTAINER}" cat /output/kubeconfig.yaml \
          | sed "s|https://127.0.0.1:6443|https://${k3s_addr}|g" > "${TMP_WORKDIR}/kubeconfig"
      )
      chmod 600 "${TMP_WORKDIR}/kubeconfig"
      export KUBECONFIG="${TMP_WORKDIR}/kubeconfig"

      log "Waiting for k3s node to become Ready..."
      deadline=$((SECONDS + 90))
      until kubectl get nodes 2>/dev/null | grep -q " Ready"; do
        if (( SECONDS >= deadline )); then
          echo "ERROR: k3s node did not become Ready within 90s" >&2
          kubectl get nodes >&2 || true
          docker logs --tail 50 "${K3S_CONTAINER}" >&2 || true
          return 1
        fi
        sleep 2
      done
      ;;
  esac
}

load_images_into_cluster() {
  local images=("${COLLECTOR_IMAGE}")
  for lang in "${LANG_ARRAY[@]}"; do
    images+=("$(image_for_lang "${lang}")")
  done

  # Pre-pull public images if not already cached locally so k3s import is fast & offline-safe
  for pub_img in "${OTEL_IMAGE}" "${HELPER_IMAGE}"; do
    if ! docker image inspect "${pub_img}" >/dev/null 2>&1; then
      docker pull "${pub_img}" >/dev/null
    fi
    images+=("${pub_img}")
  done

  case "${ACTIVE_BACKEND}" in
    kind)
      for img in "${images[@]}"; do
        log "Loading ${img} into kind cluster '${KIND_CLUSTER_NAME}'..."
        kind load docker-image --name "${KIND_CLUSTER_NAME}" "${img}"
      done
      ;;
    existing)
      if command -v kind >/dev/null 2>&1; then
        local ctx
        ctx="$(kubectl config current-context 2>/dev/null || true)"
        if [[ "${ctx}" == kind-* ]]; then
          local kname="${ctx#kind-}"
          for img in "${images[@]}"; do
            log "Loading ${img} into existing kind cluster '${kname}'..."
            kind load docker-image --name "${kname}" "${img}"
          done
        fi
      fi
      ;;
    k3s)
      log "Importing ${#images[@]} images into k3s containerd..."
      docker save "${images[@]}" | docker exec -i "${K3S_CONTAINER}" ctr images import - >/dev/null
      ;;
  esac
}

deploy_manifests() {
  # Clean any prior run namespace if running against an existing cluster
  kubectl delete namespace "${NAMESPACE}" --ignore-not-found --wait=true >/dev/null 2>&1 || true

  # Phase 1: Deploy Namespace + otel-collector first (rendered via Kustomize so labels match)
  # and wait until Service/otel-collector has a Ready endpoint before launching producer Jobs.
  log "Applying Namespace and otel-collector from Kustomize (${K8S_DIR})..."
  kubectl kustomize "${K8S_DIR}" | python3 -c '
import re, sys
docs = [d.strip() for d in re.split(r"(?m)^---\s*$", sys.stdin.read()) if d.strip()]
selected = [d for d in docs if not re.search(r"(?m)^kind:\s*Job\s*$", d)]
sys.stdout.write("\n---\n".join(selected) + "\n")
' | kubectl apply -f -

  log "Waiting for otel-collector deployment rollout..."
  kubectl -n "${NAMESPACE}" rollout status deployment/otel-collector --timeout=120s

  log "Waiting for Service/otel-collector Ready endpoint..."
  local ep_deadline=$((SECONDS + 60))
  local ep_ip=""
  while true; do
    ep_ip="$(kubectl -n "${NAMESPACE}" get endpoints otel-collector \
      -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null || true)"
    if [[ -n "${ep_ip}" ]]; then
      log "Service/otel-collector Ready endpoint: ${ep_ip}"
      break
    fi
    if (( SECONDS >= ep_deadline )); then
      echo "ERROR: Service/otel-collector did not gain a Ready endpoint within 60s" >&2
      kubectl -n "${NAMESPACE}" describe svc/otel-collector endpoints/otel-collector >&2 || true
      return 1
    fi
    sleep 1
  done
  # Brief pause for kube-proxy/iptables endpoint propagation
  sleep 1

  # Phase 2: Launch polyglot native-sidecar Jobs now that otel-collector:4317 is ready
  if [[ "${#LANG_ARRAY[@]}" -eq 5 ]]; then
    log "Applying full Kustomize bundle (${K8S_DIR}) to launch all 5 language Jobs..."
    kubectl apply -k "${K8S_DIR}"
  else
    log "Launching filtered language Jobs (${LANGUAGES})..."
    kubectl kustomize "${K8S_DIR}" | python3 -c '
import re, sys
wanted = set(sys.argv[1].split())
docs = [d.strip() for d in re.split(r"(?m)^---\s*$", sys.stdin.read()) if d.strip()]
selected = []
for d in docs:
    if not re.search(r"(?m)^kind:\s*Job\s*$", d):
        continue
    m = re.search(r"(?m)^\s+otlp-mmap\.io/lang:\s*[\"\x27]?([^\s\"\x27]+)", d)
    if m and m.group(1) in wanted:
        selected.append(d)
sys.stdout.write("\n---\n".join(selected) + "\n")
' "${LANGUAGES}" | kubectl apply -f -
  fi
}

wait_and_verify() {
  local services_csv=""
  for lang in "${LANG_ARRAY[@]}"; do
    local job="demo-${lang}"
    services_csv="${services_csv:+${services_csv},}${job}"
    log "Waiting for Job/${job} to complete (timeout ${JOB_TIMEOUT})..."
    if ! kubectl -n "${NAMESPACE}" wait --for=condition=complete "job/${job}" --timeout="${JOB_TIMEOUT}"; then
      echo "ERROR: Job/${job} failed or timed out!" >&2
      kubectl -n "${NAMESPACE}" describe "job/${job}" >&2 || true
      kubectl -n "${NAMESPACE}" logs -l "job-name=${job}" --all-containers=true >&2 || true
      return 1
    fi
  done

  log "All Jobs completed. Polling /otel-output/otlp-output.json from otel-collector pod..."
  local out_file="${TMP_WORKDIR}/k8s-otlp-output.json"
  local deadline=$((SECONDS + FLUSH_WAIT))
  local last_rc=1

  while true; do
    kubectl -n "${NAMESPACE}" exec deploy/otel-collector -c output-reader -- \
      sh -c 'cat /otel-output/otlp-output.json 2>/dev/null || true' > "${out_file}" || true

    if [[ -s "${out_file}" ]]; then
      if python3 "${VERIFIER}" \
        --file "${out_file}" \
        --services "${services_csv}" \
        --expected-spans 50 \
        --expected-metrics 100 \
        --expected-logs 50 >/dev/null 2>&1; then
        python3 "${VERIFIER}" \
          --file "${out_file}" \
          --services "${services_csv}" \
          --expected-spans 50 \
          --expected-metrics 100 \
          --expected-logs 50
        log "PASS: Kubernetes Native-Sidecar E2E verified for (${LANGUAGES})!"
        return 0
      else
        last_rc=$?
      fi
    fi

    if (( SECONDS >= deadline )); then
      echo "ERROR: Kubernetes E2E verification timed out after ${FLUSH_WAIT}s" >&2
      python3 "${VERIFIER}" \
        --file "${out_file}" \
        --services "${services_csv}" \
        --expected-spans 50 \
        --expected-metrics 100 \
        --expected-logs 50 || last_rc=$?
      kubectl -n "${NAMESPACE}" get pods -o wide >&2 || true
      kubectl -n "${NAMESPACE}" logs deploy/otel-collector -c otel-collector --tail=50 >&2 || true
      kubectl -n "${NAMESPACE}" logs -l otlp-mmap.io/lang -c otlp-mmap-collector --tail=30 >&2 || true
      return "${last_rc}"
    fi
    sleep 1
  done
}

main() {
  # Offline Kustomize render check upfront (requires no API server)
  log "Validating Kustomize render (kubectl kustomize)..."
  kubectl kustomize "${K8S_DIR}" >/dev/null

  build_all_images
  select_backend
  start_cluster
  log "Validating manifests against live API server (kubectl apply --dry-run=client -k)..."
  kubectl apply --dry-run=client -k "${K8S_DIR}" >/dev/null
  load_images_into_cluster
  deploy_manifests
  wait_and_verify
}

main "$@"
