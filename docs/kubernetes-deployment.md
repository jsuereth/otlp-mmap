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

In Kubernetes 1.29+, run `otlp-mmap-collector` as a native sidecar (`initContainers` with `restartPolicy: Always`). Native sidecars start before the application container and terminate **after** the application container exits, ensuring crash-critical telemetry is drained and exported even on `SIGKILL` or OOMKill.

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
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      initContainers:
        - name: otlp-mmap-collector
          image: ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
          restartPolicy: Always
          env:
            - name: OTLP_MMAP_DIR
              value: /otlp/export
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: http://otel-collector.observability.svc.cluster.local:4317
            - name: OTLP_MMAP_EXPORT_PROTOCOL
              value: otap
            - name: OTLP_MMAP_OTAP_IPC_COMPRESSION
              value: none
            - name: OTLP_MMAP_OTAP_GRPC_COMPRESSION
              value: zstd
            - name: OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS
              value: "3000"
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
        - name: otlp-shm
          emptyDir:
            medium: Memory
            # At least 2x your SDK ring buffer preset (caps ring + dictionary growth)
            sizeLimit: 64Mi
```

Full 5-language native sidecar E2E manifests are available in [`deploy/e2e/k8s/polyglot-sidecar-pods.yaml`](../deploy/e2e/k8s/polyglot-sidecar-pods.yaml).

---

## Mode 2: Per-Node DaemonSet + CSI Ephemeral Driver

### How It Works on Each Node

One DaemonSet Pod per node runs three containers in the infrastructure namespace (default: `observability`):
1. **`otlp-mmap-csi-driver`** (`ghcr.io/jsuereth/otlp-mmap-csi-driver:v0.2.0`) — Lightweight static CSI v1 Ephemeral node plugin packaged in a minimal zero-shell container image. When a Pod starts, it mounts a **dedicated, bounded `tmpfs`** (`size=<sizeLimit>,mode=0770,noexec,nosuid,nodev`) at `/run/otlp-mmap/pods/<volume-id>` and bind-mounts it into the Pod. When the Pod is deleted, it gives the collector a brief drain window and unmounts/removes the `tmpfs`.
2. **`csi-node-driver-registrar`** — Standard Kubernetes SIG-Storage registrar sidecar that registers `mmap-collector.otlp.io` with Kubelet.
3. **`otlp-mmap-collector`** (`ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0`) — Runs **unprivileged** in a minimal zero-shell container image (`UID/GID 10001:10001`, `readOnlyRootFilesystem: true`, `cap_drop: [ALL]`, CA certificates bundled) with:
   - `OTLP_MMAP_DIR=/otlp/pods` + `OTLP_MMAP_WATCH_SUBDIRS=true` (depth-1 non-symlink scan)
   - `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4` (prevents one rogue Pod from exhausting `max_active_files`)
   - `OTLP_MMAP_EXPORT_CONCURRENCY=4` + `OTLP_MMAP_EXPORT_CONNECTIONS=0` (auto-matches concurrency to give each worker its own HTTP/2 channel / OTAP stream session) + fair per-file bounded export queues (round-robin dispatch limits noisy-neighbor impact)
   - `OTLP_MMAP_SIGBUS_GUARD=true` (automatic fault isolation protects sibling Pods if a misbehaving Pod truncates or corrupts its `.otlp` file)
   - `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS=3000` (grace window on `SIGTERM` to finish draining active files, exiting early once all watched files close cleanly)

### Option 2A: Install with Helm (Recommended)

Install into `observability` (or any custom namespace via `-n <namespace>`):

```bash
helm install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --create-namespace \
  --set collector.endpoint=http://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.exportProtocol=otap
```

Useful Helm overrides in [`deploy/helm/otlp-mmap-collector/values.yaml`](../deploy/helm/otlp-mmap-collector/values.yaml):
- `collector.exportProtocol`: `otap` (Apache Arrow + zstd, recommended) or `otlp` (OTLP/gRPC + gzip)
- `collector.exportConcurrency`: concurrent async downstream export tasks (default `4`)
- `collector.exportConnections`: downstream gRPC/OTAP connection pool size (`0` = auto-match `exportConcurrency`, `1` = single shared connection; default `0`)
- `collector.maxFilesPerSubdir`: per-pod `.otlp` file quota (default `4`)
- `collector.shutdownDrainGraceMs`: grace window in milliseconds after `SIGTERM` to keep draining active files (default `3000`; exits early once all watched files close)
- `csiDriver.defaultSizeBytes` / `csiDriver.maxSizeBytes`: default (`64Mi`) and hard ceiling (`256Mi`) for per-pod `tmpfs` mounts
- `csiDriver.kubeletDir`: override if your cluster uses a non-default kubelet root (e.g., `/var/lib/k0s/kubelet` or MicroK8s)

### Option 2B: Install with Kustomize

The Kustomize bundle at [`deploy/k8s/`](../deploy/k8s/) installs the `mmap-collector.otlp.io` `CSIDriver`, the `otlp-mmap-collector` DaemonSet (collector, CSI node plugin, and registrar), `Namespace`, `ServiceAccount`, and `NetworkPolicy`:

```bash
kubectl apply -k deploy/k8s/
```

To deploy into a custom namespace, create a 4-line Kustomize overlay overriding `namespace: my-observability`.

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
