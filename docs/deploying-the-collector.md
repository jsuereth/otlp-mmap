# Deploying `otlp-mmap-collector`

`otlp-mmap-collector` watches a shared directory for `.otlp` memory-mapped files, aggregates metrics, assembles spans and logs, and exports telemetry over OTLP/gRPC or OTAP (OpenTelemetry with Apache Arrow) to your OpenTelemetry Collector or backend.

A single `otlp-mmap-collector` instance can watch multiple `.otlp` files in the same directory and handles services starting, restarting, or crashing automatically.

## Configuration Options

Configure `otlp-mmap-collector` with command-line flags or environment variables:

| Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--dir` | `OTLP_MMAP_DIR` | `/otlp/export` | Directory to watch for `*.otlp` files. Recommended for most deployments. |
| `--file` | `OTLP_MMAP_FILE` | *(unset)* | Watch a single `.otlp` file instead of a directory. Takes precedence over `--dir` if both are set. |
| `--endpoint` | `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://127.0.0.1:4317` | Downstream OTLP/gRPC or OTAP endpoint (your OpenTelemetry Collector or backend). |
| `--export-protocol` | `OTLP_MMAP_EXPORT_PROTOCOL` | `otlp` | Downstream wire protocol: `otlp` (OTLP/gRPC) or `otap` (Apache Arrow streaming). |
| `--otlp-compression` | `OTEL_EXPORTER_OTLP_COMPRESSION` | `none` | Wire compression for OTLP/gRPC (`none`, `gzip`, or `zstd`). |
| `--otap-ipc-compression` | `OTLP_MMAP_OTAP_IPC_COMPRESSION` | `zstd` | Arrow IPC buffer compression in OTAP mode (`zstd`, `lz4`, or `none`). |
| `--otap-grpc-compression` | `OTLP_MMAP_OTAP_GRPC_COMPRESSION` | `zstd` | Wire gRPC stream compression in OTAP mode (`zstd`, `gzip`, or `none`). |
| `--flush-interval-ms` | `OTLP_MMAP_FLUSH_INTERVAL_MS` | `1000` | Trace and log flush interval in milliseconds (minimum `10`). |
| `--metric-interval-ms` | `OTLP_MMAP_METRIC_INTERVAL_MS` | `1000` | Aggregated metric export interval in milliseconds (minimum `10`). |
| `--max-retries` | `OTLP_MMAP_MAX_RETRIES` | `3` | Maximum retry attempts when the downstream endpoint is temporarily unavailable. |
| `--watch-subdirs` | `OTLP_MMAP_WATCH_SUBDIRS` | `false` | Also scan immediate depth-1 non-symlink subdirectories of `--dir` (for isolated per-pod DaemonSet mounts). |
| `--max-files-per-subdir` | `OTLP_MMAP_MAX_FILES_PER_SUBDIR` | `4` | Per-subdirectory `.otlp` file cap when `--watch-subdirs` is enabled. |
| `--export-concurrency` | `OTLP_MMAP_EXPORT_CONCURRENCY` | `1` | Concurrent downstream async export workers (`1..=16`) pulling round-robin from fair per-file queues. |
| `--export-connections` | `OTLP_MMAP_EXPORT_CONNECTIONS` | `0` | Downstream gRPC/OTAP connection pool size (`0..=16`). `0` automatically matches `--export-concurrency` so each worker gets its own HTTP/2 channel and OTAP stream session; set `1` to share a single connection. |
| `--export-backpressure` | `OTLP_MMAP_EXPORT_BACKPRESSURE` | `drop` | Per-file export queue overflow policy (`drop` or `block`). `block` pauses only the saturated file's drain loop, propagating backpressure back into that pod's shared-memory ring without affecting sibling pods. Files configured as high-priority blocking by the SDK automatically use `block` regardless of this default. |
| `--per-file-export-queue-cap` | `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP` | `64` | Bounded export queue depth per watched `.otlp` file. |
| `--priority-signals` | `OTLP_MMAP_PRIORITY_SIGNALS` | *(empty)* | Optional comma-separated list of signals (`metrics,traces,logs`) given a dedicated priority slot inside each file's export queue. Empty by default so no fixed signal hierarchy is assumed. |
| `--file-priority-scope` | `OTLP_MMAP_FILE_PRIORITY_SCOPE` | `pod` | Scope for multi-file priority scheduling (`pod` = inter-pod fair round-robin + intra-pod strict priority; `global` = cross-pod strict priority). |
| `--sigbus-guard` | `OTLP_MMAP_SIGBUS_GUARD` | `true` | Enable automatic fault isolation that quarantines a truncated or corrupted `.otlp` file without affecting sibling services. |
| `--shutdown-drain-grace-ms` | `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` | `0` | Grace window (ms) after `SIGTERM`/`SIGINT` to keep draining active `.otlp` files before final flush (`0` = immediate final drain). Exits early once all watched files close cleanly; recommended `3000` in Kubernetes sidecar and DaemonSet deployments. |

> **Multi-File Priority Channels**: To strictly isolate critical telemetry (such as compliance/audit logs or head-sampled traces) from high-volume regular telemetry without sharing a ring buffer or dictionary budget, open a separate `.otlp` file in the same pod mount (for example, `audit.otlp` configured as high-priority blocking alongside `app.otlp` configured with `drop` or `shed`). `otlp-mmap-collector` discovers up to `--max-files-per-subdir` files per pod and drains high-priority files ahead of sibling normal-priority files within each pod's fair turn. See [Tuning & Load-Shedding](tuning-and-load-shedding.md) for deployment profiles.

> **Kubernetes users**: See the dedicated [Kubernetes Deployment Guide](kubernetes-deployment.md) for a full comparison and Helm/Kustomize setup for both **Native Sidecars** and the **Per-Node DaemonSet + CSI Ephemeral Driver (`mmap-collector.otlp.io`)**.

## Option 1: Kubernetes Sidecar (Recommended)

In Kubernetes (1.29+), run `otlp-mmap-collector` as a native sidecar (`initContainers` with `restartPolicy: Always`) in the same Pod as your application, sharing a memory-backed `emptyDir` volume. Each service stays isolated to its own Pod, and because native sidecars terminate after the application container exits, `otlp-mmap-collector` drains and exports remaining telemetry even after an abrupt app crash.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-service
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
        # Native sidecar: starts before the app and stops after the app exits
        - name: otlp-mmap-collector
          image: ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
          restartPolicy: Always
          env:
            - name: OTLP_MMAP_DIR
              value: /otlp/export
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: http://otel-collector.observability.svc.cluster.local:4317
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
              value: /otlp/export/my-service.otlp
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
            # Set sizeLimit to at least 2x your SDK ring buffer preset (caps ring + dictionary growth)
            sizeLimit: 64Mi
```

See [`deploy/e2e/k8s/polyglot-sidecar-pods.yaml`](../deploy/e2e/k8s/polyglot-sidecar-pods.yaml) for a full working manifest.

## Option 2: Docker Compose

In Docker Compose, share a `tmpfs` volume between your service and `otlp-mmap-collector`, running both under the same non-root UID/GID (`10001:10001`):

```yaml
services:
  otlp-mmap-collector:
    image: ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
    user: "10001:10001"
    read_only: true
    cap_drop: ["ALL"]
    security_opt: ["no-new-privileges:true"]
    environment:
      OTLP_MMAP_DIR: /otlp/export
      OTEL_EXPORTER_OTLP_ENDPOINT: http://otel-collector:4317
    volumes:
      - otlp-shm:/otlp/export

  my-service:
    image: my-org/my-service:latest
    user: "10001:10001"
    environment:
      OTLP_MMAP_FILE: /otlp/export/my-service.otlp
    volumes:
      - otlp-shm:/otlp/export

volumes:
  otlp-shm:
    driver: local
    driver_opts:
      type: tmpfs
      device: tmpfs
      o: size=64m,uid=10001,gid=10001,mode=0770
```

## Option 3: Bare-Metal or VM Host

On a Linux host, use a directory on `/dev/shm` (or another local `tmpfs` mount) owned by a dedicated service user/group with `0750` or `0770` permissions:

```bash
mkdir -p /dev/shm/otlp-export
chmod 0770 /dev/shm/otlp-export

otlp-mmap-collector \
  --dir /dev/shm/otlp-export \
  --endpoint http://127.0.0.1:4317
```

Point each local service at its own file inside `/dev/shm/otlp-export/` (for example `/dev/shm/otlp-export/checkout.otlp`).

Always place `.otlp` files on a local filesystem (`tmpfs`, `/dev/shm`, or local disk). Do not use network filesystems such as NFS or EFS, which do not support cross-process shared memory synchronization.

## Exporting with OTAP (Apache Arrow)

By default, `otlp-mmap-collector` exports standard OTLP/gRPC (`--export-protocol otlp`). To export metrics, traces, and logs over OTAP streaming (`ArrowMetricsService`, `ArrowTracesService`, and `ArrowLogsService`), set `--export-protocol otap` or `OTLP_MMAP_EXPORT_PROTOCOL=otap`:

```bash
otlp-mmap-collector \
  --dir /dev/shm/otlp-export \
  --endpoint http://otel-collector:4317 \
  --export-protocol otap \
  --otap-ipc-compression none \
  --otap-grpc-compression zstd
```

In OTAP mode, shared-memory ingestion and aggregation stay unchanged; each periodic export batch is encoded into stateful Arrow streams that reuse schemas and delta dictionaries per signal. On transient stream failures, the collector reopens the stream with fresh encoder state. Using single-pass gRPC `zstd` compression (`--otap-ipc-compression none --otap-grpc-compression zstd`) avoids double-compressing buffers and keeps sidecar memory low.

To receive OTAP in the OpenTelemetry Collector Contrib distribution, enable the `otelarrow` receiver:

```yaml
receivers:
  otelarrow:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317

service:
  pipelines:
    metrics:
      receivers: [otelarrow]
      exporters: [debug]
    traces:
      receivers: [otelarrow]
      exporters: [debug]
    logs:
      receivers: [otelarrow]
      exporters: [debug]
```

For buffer sizing, overflow tuning, and production security settings, see [Configuration & Tuning](configuration-and-tuning.md) and [Tuning & Load-Shedding](tuning-and-load-shedding.md).
