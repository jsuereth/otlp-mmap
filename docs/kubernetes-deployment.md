# Deploying `otlp-mmap-collector` on Kubernetes

`otlp-mmap-collector` supports **two production Kubernetes deployment models**, depending on your cluster density, security posture, and operational preferences:

1. **Deployment Mode 1: Native Sidecar (1 Collector per Pod)** — Zero cluster-level infrastructure, strongest process/memory isolation, works out of the box with standard `emptyDir: { medium: Memory }`.
2. **Deployment Mode 2: Per-Node DaemonSet + CSI Ephemeral Shared Memory** — Consolidates telemetry export to **one** `otlp-mmap-collector` per Kubernetes node (saving `N × 8–10 MiB` RAM and collapsing `N` downstream gRPC/OTAP streams into one) while keeping every application Pod isolated, unprivileged, and **Restricted Pod Security Standards (PSS)** compliant.

---

## Choosing Between Sidecar vs. Per-Node DaemonSet

| Dimension | Mode 1: Native Sidecar (1 / Pod) | Mode 2: Per-Node DaemonSet + CSI Ephemeral |
| :--- | :--- | :--- |
| **Cluster prerequisites** | Kubernetes 1.29+ (`initContainers` with `restartPolicy: Always`); zero cluster-scoped objects | One cluster-scoped `CSIDriver` (`storage.k8s.io/v1`, GA since K8s 1.21) + DaemonSet in `observability` |
| **Application Pod PSS** | `restricted` | `restricted` (`csi` inline ephemeral volumes are allowed in Restricted PSS; zero `hostPath` on app Pods) |
| **Pod-to-Pod Isolation** | Separate Pod, separate `emptyDir`, separate collector process | Separate per-pod bounded `tmpfs` mount (`sizeLimit`), separate mount namespace, `0770`/`0660` permissions, per-subdir file cap (`max_files_per_subdir` / `OTLP_MMAP_MAX_FILES_PER_SUBDIR`) |
| **Noisy-Neighbor Protection** | Complete (separate collector cgroup & export queue) | Per-file bounded export queues + fair round-robin dispatch + `export.concurrency` (`OTLP_MMAP_EXPORT_CONCURRENCY`) so a flooding pod only drops its own overflow |
| **Corrupt / Truncated File Isolation** | Blast radius limited to that Pod's own sidecar | Built-in fault isolation (`sigbus_guard: true` / `OTLP_MMAP_SIGBUS_GUARD=true`) automatically quarantines an offending pod's `.otlp` file without crashing the node collector or disrupting sibling Pods |
| **Collector Memory Footprint** | `N × ~8–10 MiB` RAM across `N` pods/node | **1× shared collector** (`~15–40 MiB` total for dozens of pods) + 1 shared OTAP/OTLP downstream connection pool |
| **Best fit** | Small-to-medium pod density (< ~20–30 pods/node), zero cluster-admin privileges, or strict per-tenant process isolation | Dense Kubernetes nodes (30–100+ pods/node), platform teams installing a shared `observability` stack via Helm/Kustomize |

> **Why CSI Ephemeral instead of `hostPath` + `subPathExpr`?**
> `CSIDriver` with `volumeLifecycleModes: ["Ephemeral"]` is standard GA Kubernetes (used by SPIRE, Secrets Store CSI, and cert-manager CSI). Unlike `hostPath`, it passes **Restricted PSS** on application namespaces, enforces a **hard per-pod `tmpfs` `sizeLimit`**, sets `0770` non-root directory ownership without requiring a `CAP_CHOWN` `initContainer`, and automatically unmounts & frees RAM on `NodeUnpublishVolume` when Pods exit.

---

## Mode 1: Native Sidecar (1 Collector per Pod)

In Kubernetes 1.29+, run `otlp-mmap-collector` as a native sidecar (`initContainers` with `restartPolicy: Always`) configured via a read-only `ConfigMap` mounted at `/etc/otlp-mmap/config.yaml`. Native sidecars start before the application container and terminate **after** the application container exits, ensuring crash-critical telemetry is drained and exported even on `SIGKILL` or OOMKill.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: otlp-mmap-collector-config
  namespace: apps
data:
  config.yaml: |
    file_format: "1.0"
    log_level: info

    meter_provider:
      exemplar_filter: trace_based
      readers:
        - periodic:
            interval: 1000
            timeout: 10000
            cardinality_limits:
              default: 2000

    tracer_provider:
      processors:
        - batch:
            schedule_delay: 1000
            export_timeout: 10000
            max_export_batch_size: 4096

    logger_provider:
      processors:
        - batch:
            schedule_delay: 1000
            export_timeout: 10000
            max_export_batch_size: 2048

    distribution:
      otlp_mmap:
        resource_merge_mode: fill_missing
        shutdown_drain_grace_ms: 3000
        input:
          dir: /otlp/export
          watch_subdirs: false
          sigbus_guard: true
          default_policy: default
        export:
          default_protocol: otap
          default_endpoint: http://otel-collector.observability.svc.cluster.local:4317
          otap_ipc_compression: none
          otap_grpc_compression: zstd
          max_retries: 3
        policies:
          default:
            priority: normal
            export_backpressure: drop
            queue_cap: 64
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-service
  namespace: apps
spec:
  template:
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      initContainers:
        - name: otlp-mmap-collector
          image: ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
          restartPolicy: Always
          args:
            - "--config"
            - "/etc/otlp-mmap/config.yaml"
          resources:
            requests:
              cpu: 50m
              memory: 32Mi
            limits:
              cpu: 500m
              memory: 128Mi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            # Mount with subPath so Kubernetes projects a regular read-only file
            - name: collector-config
              mountPath: /etc/otlp-mmap/config.yaml
              subPath: config.yaml
              readOnly: true
            - name: otlp-shm
              mountPath: /otlp/export
      containers:
        - name: app
          image: my-org/my-service:latest
          env:
            - name: OTLP_MMAP_FILE
              value: /otlp/export/app.otlp
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: otlp-shm
              mountPath: /otlp/export
      volumes:
        - name: collector-config
          configMap:
            name: otlp-mmap-collector-config
        - name: otlp-shm
          emptyDir:
            medium: Memory
            # At least 2x your SDK ring buffer preset (caps ring + dictionary growth)
            sizeLimit: 64Mi
```

> **Why `subPath: config.yaml`?** `otlp-mmap-collector` opens `--config` without following symlinks, so mounting a `ConfigMap` with `subPath: config.yaml` ensures Kubernetes projects a regular read-only file. Pair `subPath` with a content-hashed `ConfigMap` (Kustomize `configMapGenerator`) or a `checksum/config` pod annotation (Helm) so configuration edits trigger clean rolling updates.

Full 5-language native sidecar E2E manifests are available in [`deploy/e2e/k8s/`](../deploy/e2e/k8s/).

---

## Mode 2: Per-Node DaemonSet + CSI Ephemeral Driver

### How It Works on Each Node

One DaemonSet Pod per node runs three containers in the infrastructure namespace (default: `observability`):
1. **`otlp-mmap-csi-driver`** (`ghcr.io/jsuereth/otlp-mmap-csi-driver:v0.2.0`) — Lightweight static CSI v1 Ephemeral node plugin packaged in a minimal zero-shell container image. When a Pod starts, it mounts a **dedicated, bounded `tmpfs`** (`size=<sizeLimit>,mode=0770,noexec,nosuid,nodev`) at `/run/otlp-mmap/pods/<volume-id>` and bind-mounts it into the Pod. When the Pod is deleted, it gives the collector a brief drain window and unmounts/removes the `tmpfs`.
2. **`csi-node-driver-registrar`** — Standard Kubernetes SIG-Storage registrar sidecar that registers `mmap-collector.otlp.io` with Kubelet.
3. **`otlp-mmap-collector`** (`ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0`) — Runs **unprivileged** in a minimal zero-shell container image (`UID/GID 10001:10001`, `readOnlyRootFilesystem: true`, `cap_drop: [ALL]`, CA certificates bundled) launched with `--config /etc/otlp-mmap/config.yaml` from a read-only `ConfigMap` containing an OpenTelemetry Declarative Configuration (`file_format: "1.0"`):
   - `distribution.otlp_mmap.input`: `dir: /otlp/pods`, `watch_subdirs: true` (depth-1 non-symlink scan), `max_files_per_subdir: 4` (prevents one Pod from exhausting `max_active_files`), `sigbus_guard: true` (quarantines truncated or corrupted `.otlp` files without affecting sibling Pods)
   - `distribution.otlp_mmap.export`: `default_protocol: otap`, `concurrency: 4`, `connections: 0` (auto-matches concurrency so each worker gets its own HTTP/2 channel and OTAP stream session), and `file_priority_scope: pod` (fair round-robin dispatch limits noisy-neighbor impact)
   - `distribution.otlp_mmap.shutdown_drain_grace_ms: 3000`: grace window on `SIGTERM` to finish draining active files, exiting early once all watched files close cleanly
   - `distribution.otlp_mmap.policies` and `input.policy_rules`: default non-blocking `drop` policy plus a built-in `audit_lossless` critical blocking channel for `audit-*.otlp` files

### Option 2A: Install with Helm (Recommended)

The Helm chart renders an OpenTelemetry `1.0` Declarative Configuration `ConfigMap` (`<release>-otlp-mmap-collector-config`), mounts it read-only at `/etc/otlp-mmap/config.yaml`, and attaches a `checksum/config` pod annotation so `helm upgrade` rolls the DaemonSet cleanly whenever configuration changes.

Install the published chart directly from GitHub Container Registry (OCI) into `observability` (or any custom namespace via `-n <namespace>`):

```bash
helm upgrade --install otlp-mmap oci://ghcr.io/jsuereth/charts/otlp-mmap-collector \
  --version 0.2.0 \
  --namespace observability \
  --create-namespace \
  --set collector.endpoint=http://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.exportProtocol=otap
```

To install from a local repository checkout instead:

```bash
helm upgrade --install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --create-namespace \
  --set collector.endpoint=http://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.exportProtocol=otap
```

Key Helm values in [`deploy/helm/otlp-mmap-collector/values.yaml`](../deploy/helm/otlp-mmap-collector/values.yaml):
- `collector.endpoint` / `collector.exportProtocol`: downstream endpoint and wire protocol (`otap` or `otlp`)
- `collector.exportConcurrency` / `collector.exportConnections`: concurrent async downstream export workers (default `4`) and connection pool size (`0` = auto-match concurrency)
- `collector.maxFilesPerSubdir` / `collector.shutdownDrainGraceMs`: per-pod `.otlp` file quota (default `4`) and `SIGTERM` drain grace window in milliseconds (default `3000`)
- `collector.views`, `collector.loggerConfigurator`, `collector.resource`, `collector.policyRules`, `collector.extraPolicies`: structured overrides rendered directly into the generated `config.yaml`
- `collector.config` (YAML map) or `collector.configYaml` (raw YAML string): full OpenTelemetry `1.0` Declarative Configuration override for per-signal exporters, custom TLS/headers, or arbitrary Views and policies
- `collector.extraEnv`: optional extra environment variables (for example, `secretKeyRef` tokens interpolated with `${ENV_VAR}` inside `collector.configYaml`)
- `csiDriver.defaultSizeBytes` / `csiDriver.maxSizeBytes` / `csiDriver.kubeletDir`: per-pod `tmpfs` sizing (`64Mi` default, `256Mi` ceiling) and kubelet root directory override

Example custom `values.yaml` adding Metric Views, per-scope log filtering, and a custom policy:

```yaml
collector:
  endpoint: http://otel-collector.observability.svc.cluster.local:4317
  exportProtocol: otap
  views:
    - selector:
        instrument_name: "http.server.request.duration"
        instrument_type: histogram
      stream:
        aggregation:
          base2_exponential_bucket_histogram:
            max_size: 160
            max_scale: 20
        attribute_keys:
          included: [http.request.method, http.route, http.response.status_code]
    - selector:
        instrument_name: "debug.*"
      stream:
        aggregation:
          drop: {}
  loggerConfigurator:
    default_config:
      enabled: true
      minimum_severity: info
    loggers:
      - name: "noisy.library.*"
        config:
          enabled: true
          minimum_severity: warn
          trace_based: true
  policyRules:
    - file_starts_with: "audit-"
      policy: audit_lossless
    - subdir_regex: "^payments-"
      policy: payments_shed
  extraPolicies:
    audit_lossless:
      priority: critical
      export_backpressure: block
      queue_cap: 128
      priority_signals: [logs, traces]
    payments_shed:
      priority: high
      export_backpressure: drop
      queue_cap: 64
      priority_signals: [metrics]
      lanes:
        logs:
          backpressure: shed
          shed_watermark_pct: 75
          min_severity: warn
```

Apply with the published OCI chart (or pass `deploy/helm/otlp-mmap-collector` when installing from a local checkout):

```bash
helm upgrade --install otlp-mmap oci://ghcr.io/jsuereth/charts/otlp-mmap-collector \
  --version 0.2.0 \
  --namespace observability \
  --create-namespace \
  -f values.yaml
```

### Option 2B: Install with Kustomize

The Kustomize bundle at [`deploy/k8s/`](../deploy/k8s/) installs the `mmap-collector.otlp.io` `CSIDriver`, a content-hashed `ConfigMap` generated from [`deploy/k8s/otlp-mmap-collector-config.yaml`](../deploy/k8s/otlp-mmap-collector-config.yaml), the `otlp-mmap-collector` DaemonSet (collector, CSI node plugin, and registrar), `Namespace`, `ServiceAccount`, and `NetworkPolicy`:

```bash
kubectl apply -k deploy/k8s/
```

Because `deploy/k8s/kustomization.yaml` generates the `otlp-mmap-collector-config` ConfigMap via `configMapGenerator`, any change to `otlp-mmap-collector-config.yaml` produces a new hashed ConfigMap name and triggers a rolling update of the DaemonSet.

To customize `otlp-mmap-collector-config.yaml` (for example, to add Metric Views, `logger_configurator/development`, per-signal exporters, or custom policies) and deploy into a custom namespace, create a Kustomize overlay:

```yaml
# overlays/prod/kustomization.yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization

namespace: my-observability

resources:
  - ../../deploy/k8s

configMapGenerator:
  - name: otlp-mmap-collector-config
    behavior: replace
    files:
      - config.yaml=otlp-mmap-collector-config.yaml
```

Validate your custom configuration file locally before applying:

```bash
otlp-mmap-collector --validate-config --config overlays/prod/otlp-mmap-collector-config.yaml
kubectl apply -k overlays/prod/
```

### Wiring Any Application Pod to the Per-Node Collector

Application namespaces keep **Restricted Pod Security Standards** enforced (`pod-security.kubernetes.io/enforce: restricted`). Workload Pods mount a `csi` ephemeral volume pointing at `mmap-collector.otlp.io`—zero sidecar container, zero `hostPath`, zero root privileges:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-service
  namespace: apps
spec:
  template:
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10011
        runAsGroup: 10001   # Matches csiDriver.collectorGid
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: app
          image: my-org/my-service:latest
          env:
            - name: OTLP_MMAP_FILE
              value: /otlp/export/app.otlp
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: otlp-shm
              mountPath: /otlp/export
      volumes:
        - name: otlp-shm
          csi:
            driver: mmap-collector.otlp.io
            volumeAttributes:
              sizeLimit: "64Mi"
              uid: "10011"
```

> **Sizing `sizeLimit`**: Set `sizeLimit` to **at least 2× your SDK ring buffer preset size** (for example, `64Mi` for the default `Standard` `8 MiB` preset, which also leaves headroom for up to `32 MiB` of dictionary growth and restart overlap). `sizeLimit` caps how large the ring buffers and string/attribute dictionaries can grow in shared memory. See [Configuration & Tuning](configuration-and-tuning.md) for preset details.

See [`demos/node-daemon/k8s-workloads-example.yaml`](../demos/node-daemon/k8s-workloads-example.yaml) for a full Java, Python, Node.js, and Go Restricted-PSS workload example.

---

## Building the Images Locally

```bash
# 1. Collector image
docker build -f rust/collector.Dockerfile -t ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0 rust/

# 2. CSI Ephemeral Driver image
docker build -f rust/csi-driver.Dockerfile -t ghcr.io/jsuereth/otlp-mmap-csi-driver:v0.2.0 rust/
```

## Local Performance Comparison (Docker Compose)

To benchmark **Pure OTel SDKs** vs. **4× Sidecars** vs. **1× Per-Node Collector** under a simultaneous 4-language flood (including pod isolation and truncated-file fault isolation tests), see [`demos/node-daemon/README.md`](../demos/node-daemon/README.md).
