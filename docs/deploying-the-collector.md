# Deploying `otlp-mmap-collector`

`otlp-mmap-collector` is a lightweight companion process that watches a shared directory for `.otlp` memory-mapped files, aggregates metrics, assembles spans and logs, and forwards standard OTLP/gRPC telemetry to your existing OpenTelemetry Collector or observability backend.

A single `otlp-mmap-collector` instance can watch multiple `.otlp` files in the same directory, and automatically handles services starting, restarting, or crashing.

---

## Configuration Options

You can configure `otlp-mmap-collector` with either command-line flags or environment variables:

| Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--dir` | `OTLP_MMAP_DIR` | `/otlp/export` | Directory to watch for `*.otlp` files. Recommended for most deployments. |
| `--file` | `OTLP_MMAP_FILE` | *(unset)* | Watch a single specific `.otlp` file instead of a directory. |
| `--endpoint` | `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://127.0.0.1:4317` | Downstream OTLP/gRPC endpoint (your OpenTelemetry Collector or backend). |
| `--flush-interval-ms` | `OTLP_MMAP_FLUSH_INTERVAL_MS` | `1000` | How often traces and logs are flushed downstream (in milliseconds). |
| `--metric-interval-ms` | `OTLP_MMAP_METRIC_INTERVAL_MS` | `1000` | How often aggregated metrics are exported downstream (in milliseconds). |
| `--max-retries` | `OTLP_MMAP_MAX_RETRIES` | `3` | Maximum retry attempts if the downstream endpoint is temporarily unavailable. |

---

## Option 1: Kubernetes Sidecar (Recommended)

In Kubernetes, run `otlp-mmap-collector` as a **native sidecar** inside the same Pod as your application, sharing a memory-backed `emptyDir` volume. This keeps every service isolated to its own Pod while giving your app full crash durability.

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
        # Native sidecar: starts before the app and stays running until after the app exits
        - name: otlp-mmap-collector
          image: ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0
          restartPolicy: Always
          env:
            - name: OTLP_MMAP_DIR
              value: /otlp/export
            - name: OTEL_EXPORTER_OTLP_ENDPOINT
              value: http://otel-collector.observability.svc.cluster.local:4317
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
            # Always set a sizeLimit larger than your chosen SDK buffer preset
            sizeLimit: 64Mi
```

> **Tip**: Because Kubernetes native sidecars shut down *after* your application container exits, `otlp-mmap-collector` automatically drains and exports any final telemetry left in shared memory—even if your app exits abruptly.

See [`deploy/k8s/polyglot-sidecar-pods.yaml`](../deploy/k8s/polyglot-sidecar-pods.yaml) for a complete working example.

---

## Option 2: Docker Compose

In Docker Compose, share a `tmpfs` volume between your service and `otlp-mmap-collector`, both running as the same non-root user (`10001:10001`):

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

---

## Option 3: Bare-Metal / VM Host Process

On a Linux host, mount or use a directory on `/dev/shm` (or another local `tmpfs` mount) owned by a dedicated service user/group with `0750` or `0770` permissions:

```bash
mkdir -p /dev/shm/otlp-export
chmod 0770 /dev/shm/otlp-export

otlp-mmap-collector \
  --dir /dev/shm/otlp-export \
  --endpoint http://127.0.0.1:4317
```

Then configure each local service to write to its own file inside `/dev/shm/otlp-export/` (for example `/dev/shm/otlp-export/checkout.otlp`).

> **Important**: Always use a **local** filesystem (`tmpfs`, `/dev/shm`, or local disk). Do not place `.otlp` files on network filesystems such as NFS or EFS, which do not support fast cross-process shared memory synchronization.
