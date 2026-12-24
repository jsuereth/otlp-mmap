# Deploying `otlp-mmap-collector`

`otlp-mmap-collector` watches a shared directory for `.otlp` memory-mapped files, aggregates metrics, assembles spans and logs, and exports telemetry over OTLP/gRPC or OTAP (OpenTelemetry with Apache Arrow) to your OpenTelemetry Collector or backend.

A single `otlp-mmap-collector` instance can watch multiple `.otlp` files in the same directory and handles services starting, restarting, or crashing automatically.

## Configuring `otlp-mmap-collector`

`otlp-mmap-collector` is configured using **OpenTelemetry Declarative Configuration (`file_format: "1.0"`)** YAML files.

### Command-Line Interface

| Flag | Environment Variable | Description |
| :--- | :--- | :--- |
| `-c, --config <PATH>` | `OTEL_CONFIG_FILE` | Path to an OpenTelemetry Declarative Configuration YAML file. When omitted, the collector uses its embedded default configuration. |
| `--validate-config` | — | Parse and validate the configuration (including `${ENV_VAR:-default}` substitution), print a redacted summary, and exit without starting the collector. |
| `--print-default-config` | — | Print the embedded default configuration YAML to standard output and exit. |

### Default Configuration & Environment Variables

When `--config` and `OTEL_CONFIG_FILE` are not set, `otlp-mmap-collector` runs with its embedded default configuration. That default YAML interpolates environment variables via `${ENV_VAR:-default}` syntax, so standard container and Kubernetes deployments can tune common settings with environment variables alone or export the template as a starting point (`otlp-mmap-collector --print-default-config > otel-config.yaml`):

```yaml
file_format: "1.0"

attribute_limits:
  attribute_count_limit: 128

meter_provider:
  exemplar_filter: trace_based
  readers:
    - periodic:
        interval: ${OTLP_MMAP_METRIC_INTERVAL_MS:-1000}
        timeout: 10000
        cardinality_limits:
          default: 2000

tracer_provider:
  limits:
    attribute_count_limit: 128
    event_count_limit: 128
    link_count_limit: 128
    event_attribute_count_limit: 128
    link_attribute_count_limit: 128
  processors:
    - batch:
        schedule_delay: ${OTLP_MMAP_FLUSH_INTERVAL_MS:-1000}
        export_timeout: 10000
        max_export_batch_size: 4096

logger_provider:
  limits:
    attribute_count_limit: 128
  processors:
    - batch:
        schedule_delay: ${OTLP_MMAP_FLUSH_INTERVAL_MS:-1000}
        export_timeout: 10000
        max_export_batch_size: 2048

distribution:
  otlp_mmap:
    resource_merge_mode: fill_missing
    shutdown_drain_grace_ms: ${OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS:-0}
    admin:
      listen_addr: ${OTLP_MMAP_ADMIN_LISTEN_ADDR:-}
      health_addr: ${OTLP_MMAP_HEALTH_ADDR:-}
      metrics_addr: ${OTLP_MMAP_METRICS_ADDR:-}
      liveness_timeout_ms: 10000
    input:
      file: ${OTLP_MMAP_FILE:-}
      dir: ${OTLP_MMAP_DIR:-/otlp/export}
      watch_subdirs: ${OTLP_MMAP_WATCH_SUBDIRS:-false}
      max_files_per_subdir: ${OTLP_MMAP_MAX_FILES_PER_SUBDIR:-4}
      max_active_files: 128
      sigbus_guard: ${OTLP_MMAP_SIGBUS_GUARD:-true}
      max_inflight_spans: 16384
      span_stale_timeout_ms: 60000
      default_policy: default
    export:
      default_protocol: ${OTLP_MMAP_EXPORT_PROTOCOL:-otlp}
      default_endpoint: ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4317}
      default_compression: ${OTEL_EXPORTER_OTLP_COMPRESSION:-none}
      default_headers_list: ${OTEL_EXPORTER_OTLP_HEADERS:-}
      default_tls:
        insecure: ${OTEL_EXPORTER_OTLP_INSECURE}
        ca_file: ${OTEL_EXPORTER_OTLP_CERTIFICATE:-}
        cert_file: ${OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE:-}
        key_file: ${OTEL_EXPORTER_OTLP_CLIENT_KEY:-}
        server_name: ${OTLP_MMAP_TLS_SERVER_NAME:-}
      otap_ipc_compression: ${OTLP_MMAP_OTAP_IPC_COMPRESSION:-zstd}
      otap_grpc_compression: ${OTLP_MMAP_OTAP_GRPC_COMPRESSION:-zstd}
      concurrency: ${OTLP_MMAP_EXPORT_CONCURRENCY:-1}
      connections: ${OTLP_MMAP_EXPORT_CONNECTIONS:-0}
      file_priority_scope: ${OTLP_MMAP_FILE_PRIORITY_SCOPE:-pod}
      max_retries: ${OTLP_MMAP_MAX_RETRIES:-3}
    policies:
      default:
        priority: normal
        export_backpressure: ${OTLP_MMAP_EXPORT_BACKPRESSURE:-drop}
        queue_cap: ${OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP:-64}
        priority_signals: ${OTLP_MMAP_PRIORITY_SIGNALS:-}
```

When you pass a custom YAML file via `--config` or `OTEL_CONFIG_FILE`, environment variables are only applied where explicitly referenced using `${ENV_VAR}`, `${env:ENV_VAR}`, `${ENV_VAR:-default}`, or `${env:ENV_VAR:-default}` inside that file.

### Environment Variables in the Default Configuration

| Environment Variable | Default | Description |
| :--- | :--- | :--- |
| `OTLP_MMAP_DIR` | `/otlp/export` | Directory to watch for `*.otlp` files. Recommended for most deployments. |
| `OTLP_MMAP_FILE` | *(unset)* | Watch a single `.otlp` file instead of a directory. Takes precedence over `OTLP_MMAP_DIR` if set. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://127.0.0.1:4317` | Downstream OTLP/gRPC or OTAP endpoint (`http://` or `https://`). |
| `OTEL_EXPORTER_OTLP_INSECURE` | *(unset)* | Set to `true` to explicitly acknowledge plaintext `http://` export to non-loopback endpoints. Cannot be combined with `https://` or TLS certificate settings. |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | *(unset)* | Path to a PEM-encoded custom CA certificate bundle for verifying downstream TLS servers (defaults to the host/container root trust store for `https://`). |
| `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` | *(unset)* | Path to a PEM-encoded client certificate chain for downstream mTLS (must be paired with `OTEL_EXPORTER_OTLP_CLIENT_KEY`). |
| `OTEL_EXPORTER_OTLP_CLIENT_KEY` | *(unset)* | Path to an unencrypted PEM-encoded client private key (PKCS#8, RSA, or EC) for downstream mTLS. |
| `OTLP_MMAP_TLS_SERVER_NAME` | *(unset)* | Optional TLS SNI / server certificate hostname override when the endpoint host differs from the certificate SAN. |
| `OTEL_EXPORTER_OTLP_HEADERS` | *(unset)* | Comma-separated gRPC metadata headers (`k=v,k2=v2`, percent-decoded per the OpenTelemetry/W3C Baggage specification) sent on both OTLP and OTAP exports. Values are redacted from logs and errors. |
| `OTLP_MMAP_EXPORT_PROTOCOL` | `otlp` | Downstream wire protocol: `otlp` (OTLP/gRPC) or `otap` (Apache Arrow streaming). |
| `OTEL_EXPORTER_OTLP_COMPRESSION` | `none` | Wire compression for OTLP/gRPC (`none`, `gzip`, or `zstd`). |
| `OTLP_MMAP_OTAP_IPC_COMPRESSION` | `zstd` | Arrow IPC buffer compression in OTAP mode (`zstd`, `lz4`, or `none`). |
| `OTLP_MMAP_OTAP_GRPC_COMPRESSION` | `zstd` | Wire gRPC stream compression in OTAP mode (`zstd`, `gzip`, or `none`). |
| `OTLP_MMAP_FLUSH_INTERVAL_MS` | `1000` | Trace and log flush interval in milliseconds (minimum `10`). |
| `OTLP_MMAP_METRIC_INTERVAL_MS` | `1000` | Aggregated metric export interval in milliseconds (minimum `10`). |
| `OTLP_MMAP_MAX_RETRIES` | `3` | Maximum retry attempts when the downstream endpoint is temporarily unavailable. |
| `OTLP_MMAP_WATCH_SUBDIRS` | `false` | Also scan immediate depth-1 non-symlink subdirectories of `OTLP_MMAP_DIR` (for isolated per-pod DaemonSet mounts). |
| `OTLP_MMAP_MAX_FILES_PER_SUBDIR` | `4` | Per-subdirectory `.otlp` file cap when `OTLP_MMAP_WATCH_SUBDIRS` is enabled. |
| `OTLP_MMAP_EXPORT_CONCURRENCY` | `1` | Concurrent downstream async export workers (`1..=16`) pulling round-robin from fair per-file queues. |
| `OTLP_MMAP_EXPORT_CONNECTIONS` | `0` | Downstream gRPC/OTAP connection pool size (`0..=16`). `0` automatically matches `OTLP_MMAP_EXPORT_CONCURRENCY` so each worker gets its own HTTP/2 channel and OTAP stream session; set `1` to share a single connection. |
| `OTLP_MMAP_EXPORT_BACKPRESSURE` | `drop` | Per-file export queue overflow policy (`drop` or `block`). `block` pauses only the saturated file's drain loop, propagating backpressure back into that pod's shared-memory ring without affecting sibling pods. Files configured as high-priority blocking by the SDK automatically use `block` regardless of this default. |
| `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP` | `64` | Bounded export queue depth per watched `.otlp` file. |
| `OTLP_MMAP_PRIORITY_SIGNALS` | *(empty)* | Optional comma-separated list of signals (`metrics,traces,logs`) given a dedicated priority slot inside each file's export queue. Empty by default so no fixed signal hierarchy is assumed. |
| `OTLP_MMAP_FILE_PRIORITY_SCOPE` | `pod` | Scope for multi-file priority scheduling (`pod` = inter-pod fair round-robin + intra-pod strict priority; `global` = cross-pod strict priority). |
| `OTLP_MMAP_SIGBUS_GUARD` | `true` | Enable automatic fault isolation that quarantines a truncated or corrupted `.otlp` file without affecting sibling services. |
| `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` | `0` | Grace window (ms) after `SIGTERM`/`SIGINT` to keep draining active `.otlp` files before final flush (`0` = immediate final drain). Exits early once all watched files close cleanly; recommended `3000` in Kubernetes sidecar and DaemonSet deployments. |
| `OTLP_MMAP_ADMIN_LISTEN_ADDR` | *(disabled)* | Optional unified HTTP bind address serving `/healthz`, `/readyz`, and `/metrics` on one listener (for example `127.0.0.1:13133`). Overridden per role when `OTLP_MMAP_HEALTH_ADDR` or `OTLP_MMAP_METRICS_ADDR` is set. |
| `OTLP_MMAP_HEALTH_ADDR` | *(disabled)* | Optional HTTP bind address serving `/healthz` (liveness) and `/readyz` (readiness), such as `127.0.0.1:13133` locally or `0.0.0.0:13133` inside a NetworkPolicy-protected Kubernetes Pod. Empty, `none`, or `disabled` keeps it off. |
| `OTLP_MMAP_METRICS_ADDR` | *(disabled)* | Optional HTTP bind address serving Prometheus `/metrics` (`text/plain; version=0.0.4`), such as `127.0.0.1:8888` or `0.0.0.0:8888`. Setting the same non-zero address as `OTLP_MMAP_HEALTH_ADDR` shares one unified listener. |

> **Multi-File Priority Channels**: To strictly isolate critical telemetry (such as compliance/audit logs or head-sampled traces) from high-volume regular telemetry without sharing a ring buffer or dictionary budget, open a separate `.otlp` file in the same pod mount (for example, `audit.otlp` matched to a high-priority blocking policy alongside `app.otlp` configured with `drop` or `block_timeout`). `otlp-mmap-collector` discovers up to `max_files_per_subdir` files per pod and drains high-priority files ahead of sibling normal-priority files within each pod's fair turn. See [Tuning & Load-Shedding](tuning-and-load-shedding.md) for deployment profiles.

### Custom Declarative Configuration Example

For Metric Views, cardinality limits, attribute length/count limits, per-scope log filtering, Entity-aware resource enrichment, per-signal exporters/headers, and named file/lane policies, pass a YAML configuration file with `--config /etc/otel/otel-config.yaml` (or `OTEL_CONFIG_FILE=/etc/otel/otel-config.yaml`):

```yaml
file_format: "1.0"

resource:
  attributes:
    - name: deployment.environment.name
      value: ${DEPLOY_ENV:-production}
  entities:
    - type: k8s.cluster
      identifying_attributes:
        - name: k8s.cluster.name
          value: ${K8S_CLUSTER_NAME:-prod-us-east1}

attribute_limits:
  attribute_value_length_limit: 4096
  attribute_count_limit: 128

meter_provider:
  exemplar_filter: trace_based
  readers:
    - periodic:
        interval: 15000
        timeout: 10000
        cardinality_limits:
          default: 2000
          histogram: 1000
        exporter:
          otap_grpc:
            endpoint: ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://otel-collector:4317}
            ipc_compression: none
            grpc_compression: zstd
            temporality_preference: delta
            headers:
              - name: x-tenant-id
                value: ${TENANT_ID:-default}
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
          included:
            - http.request.method
            - http.route
            - http.response.status_code
    - selector:
        instrument_name: "debug.*"
      stream:
        aggregation:
          drop: {}

tracer_provider:
  limits:
    attribute_count_limit: 64
    event_count_limit: 64
    link_count_limit: 32
  processors:
    - batch:
        schedule_delay: 1000
        max_export_batch_size: 4096
        exporter:
          otap_grpc:
            endpoint: ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://otel-collector:4317}
            ipc_compression: none
            grpc_compression: zstd

logger_provider:
  limits:
    attribute_count_limit: 64
  logger_configurator/development:
    default_config:
      enabled: true
      minimum_severity: info
      trace_based: false
    loggers:
      - name: "noisy.library.*"
        config:
          enabled: true
          minimum_severity: warn
          trace_based: true
  processors:
    - batch:
        schedule_delay: 1000
        max_export_batch_size: 2048
        exporter:
          otap_grpc:
            endpoint: ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://otel-collector:4317}
            ipc_compression: none
            grpc_compression: zstd

distribution:
  otlp_mmap:
    resource_merge_mode: fill_missing
    shutdown_drain_grace_ms: 3000
    input:
      dir: /otlp/pods
      watch_subdirs: true
      max_files_per_subdir: 4
      sigbus_guard: true
      default_policy: standard
      policy_rules:
        - file_starts_with: "audit-"
          policy: audit_lossless
        - subdir_regex: "^payments-"
          policy: high_priority_shed
    export:
      concurrency: 4
      connections: 0
      file_priority_scope: pod
      max_retries: 3
    policies:
      standard:
        priority: normal
        export_backpressure: drop
        queue_cap: 64
      audit_lossless:
        priority: critical
        export_backpressure: block
        queue_cap: 128
        priority_signals: [logs, traces]
      high_priority_shed:
        priority: high
        export_backpressure: drop
        queue_cap: 64
        priority_signals: [metrics]
        lanes:
          logs:
            backpressure: shed
            shed_watermark_pct: 75
            min_severity: warn
          traces:
            backpressure: shed
            shed_watermark_pct: 75
            trace_sample_rate: 0.1
```

Validate any configuration file before rollout with:

```bash
otlp-mmap-collector --config /etc/otel/otel-config.yaml --validate-config
```

> **Kubernetes users**: See the dedicated [Kubernetes Deployment Guide](kubernetes-deployment.md) for a full comparison and Helm/Kustomize setup for both **Native Sidecars** and the **Per-Node DaemonSet + CSI Ephemeral Driver (`mmap-collector.otlp.io`)**.

## Option 1: Kubernetes Sidecar (Recommended)

In Kubernetes (1.29+), run `otlp-mmap-collector` as a native sidecar (`initContainers` with `restartPolicy: Always`) in the same Pod as your application, configured via a read-only `ConfigMap` mounted at `/etc/otlp-mmap/config.yaml` and sharing a memory-backed `emptyDir` volume. Each service stays isolated to its own Pod, and because native sidecars terminate after the application container exits, `otlp-mmap-collector` drains and exports remaining telemetry even after an abrupt app crash.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: otlp-mmap-collector-config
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
            # Mount via subPath so Kubernetes projects a regular read-only file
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
        - name: collector-config
          configMap:
            name: otlp-mmap-collector-config
        - name: otlp-shm
          emptyDir:
            medium: Memory
            # Set sizeLimit to at least 2x your SDK ring buffer preset (caps ring + dictionary growth)
            sizeLimit: 64Mi
```

See [`deploy/e2e/k8s/`](../deploy/e2e/k8s/) for a full working Kustomize manifest with a generated `ConfigMap`, and the [Kubernetes Deployment Guide](kubernetes-deployment.md) for Helm and Kustomize per-node DaemonSet configurations.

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

OTLP_MMAP_DIR=/dev/shm/otlp-export \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
  otlp-mmap-collector
```

Or pass an explicit configuration file:

```bash
otlp-mmap-collector --config /etc/otel/otel-config.yaml
```

Point each local service at its own file inside `/dev/shm/otlp-export/` (for example `/dev/shm/otlp-export/checkout.otlp`).

Always place `.otlp` files on a local filesystem (`tmpfs`, `/dev/shm`, or local disk). Do not use network filesystems such as NFS or EFS, which do not support cross-process shared memory synchronization.

## Exporting with OTAP (Apache Arrow)

By default, `otlp-mmap-collector` exports standard OTLP/gRPC. To export metrics, traces, and logs over OTAP streaming (`ArrowMetricsService`, `ArrowTracesService`, and `ArrowLogsService`), either configure `otap_grpc:` in your YAML exporter blocks or set `OTLP_MMAP_EXPORT_PROTOCOL=otap` when using the default configuration:

```bash
OTLP_MMAP_DIR=/dev/shm/otlp-export \
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317 \
OTLP_MMAP_EXPORT_PROTOCOL=otap \
OTLP_MMAP_OTAP_IPC_COMPRESSION=none \
OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd \
  otlp-mmap-collector
```

In OTAP mode, shared-memory ingestion and aggregation stay unchanged; each periodic export batch is encoded into stateful Arrow streams that reuse schemas and delta dictionaries per signal. On transient stream failures, the collector reopens the stream with fresh encoder state. Using single-pass gRPC `zstd` compression (`ipc_compression: none` and `grpc_compression: zstd`) avoids double-compressing buffers and keeps collector memory low.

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

## Downstream TLS, mTLS, and Auth Headers

Both `otlp_grpc` and `otap_grpc` exporters support standard OpenTelemetry Declarative Configuration (`file_format: "1.0"`) TLS, mutual TLS (mTLS), custom CA bundles, SNI hostname overrides, and gRPC authentication headers.

### Declarative YAML Configuration (`otlp_grpc` and `otap_grpc`)

Configure `tls`, `headers`, and `headers_list` directly inside any signal exporter block (or under `distribution.otlp_mmap.export.default_tls` / `default_headers_list` to apply across all signals). Entries in `headers` take precedence over `headers_list`:

```yaml
file_format: "1.0"

meter_provider:
  readers:
    - periodic:
        interval: 1000
        exporter:
          otlp_grpc:
            endpoint: https://otel-collector.observability.svc.cluster.local:4317
            compression: gzip
            headers_list: ${OTEL_EXPORTER_OTLP_HEADERS:-}
            headers:
              - name: x-tenant-id
                value: prod
            tls:
              ca_file: /etc/otlp-mmap/tls/ca.crt
              cert_file: /etc/otlp-mmap/tls/tls.crt
              key_file: /etc/otlp-mmap/tls/tls.key
              server_name: otel-collector.observability.svc.cluster.local

tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: https://otel-collector.observability.svc.cluster.local:4317
            ipc_compression: none
            grpc_compression: zstd
            headers_list: ${OTEL_EXPORTER_OTLP_HEADERS:-}
            tls:
              ca_file: /etc/otlp-mmap/tls/ca.crt
              cert_file: /etc/otlp-mmap/tls/tls.crt
              key_file: /etc/otlp-mmap/tls/tls.key
```

When connecting to a public-CA `https://` endpoint without `ca_file`, the collector verifies the server certificate against the host or container root CA trust store (the official container image bundles `/etc/ssl/certs/ca-certificates.crt` via `SSL_CERT_FILE`).

### Environment Variables (Default Configuration) & Helm Secrets

When using the embedded default configuration, set the standard `OTEL_EXPORTER_OTLP_*` environment variables directly or wire Kubernetes Secrets through Helm:

```bash
kubectl -n observability create secret generic otlp-downstream-tls \
  --from-file=ca.crt=./ca.crt \
  --from-file=tls.crt=./client.crt \
  --from-file=tls.key=./client.key

kubectl -n observability create secret generic otlp-downstream-headers \
  --from-literal=OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20my-token,X-Tenant-Id=prod"

helm upgrade --install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --set collector.endpoint=https://otel-collector.observability.svc.cluster.local:4317 \
  --set collector.tls.secretName=otlp-downstream-tls \
  --set collector.tls.caCertFile=ca.crt \
  --set collector.tls.clientCertFile=tls.crt \
  --set collector.tls.clientKeyFile=tls.key \
  --set collector.headersSecretName=otlp-downstream-headers
```

> **Startup validation and secret redaction**: `otlp-mmap-collector` (including `--validate-config`) eagerly validates PEM formatting, file readability, size bounds, mTLS certificate/key pairing, and `https://` vs. `tls.insecure` consistency before starting export workers. Header values are percent-decoded per the OpenTelemetry/W3C Baggage specification (`+` is preserved literally for Base64 tokens) and redacted from startup logs, validation summaries, debug output, and error messages.

For short-lived or externally rotated credentials (reloadable bearer token files from Kubernetes projected ServiceAccount tokens, Secrets Store CSI, Vault Agent, SPIRE, or cron jobs, and OAuth 2.0 / RFC 8693 STS token exchange), see [Collector Downstream Authentication](collector-authentication.md).

## Self-Observability & Kubernetes Health Probes

`otlp-mmap-collector` includes a lightweight HTTP/1.1 admin server for Kubernetes health probes and Prometheus self-monitoring, configured under `distribution.otlp_mmap.admin` in your OpenTelemetry Declarative Configuration YAML (or via the `OTLP_MMAP_ADMIN_LISTEN_ADDR`, `OTLP_MMAP_HEALTH_ADDR`, and `OTLP_MMAP_METRICS_ADDR` environment variables in the default configuration). All admin listeners are **disabled by default** so standalone and sidecar deployments open no unexpected listening ports:

```yaml
distribution:
  otlp_mmap:
    admin:
      # Unified listener serving /healthz, /readyz, and /metrics on one address:
      listen_addr: 127.0.0.1:13133
      # Or bind health probes and Prometheus metrics on separate addresses:
      # health_addr: 0.0.0.0:13133
      # metrics_addr: 0.0.0.0:8888
      liveness_timeout_ms: 10000
```

- **Health probe routes** (`admin.listen_addr` or `admin.health_addr`):
  - `GET /healthz` (**liveness**): returns `200 OK` while the collector event loop is ticking within `liveness_timeout_ms` (including throughout any configured `shutdown_drain_grace_ms` window); returns `503 Service Unavailable` if the event loop stalls.
  - `GET /readyz` (**readiness**): returns `503 Service Unavailable` during startup, returns `200 OK` once exporter initialization, admin listeners, and file watching are active, and flips immediately back to `503 Service Unavailable` when graceful shutdown (`SIGTERM`/`SIGINT`) begins so draining pods stop reporting ready.
- **Prometheus metrics route** (`admin.listen_addr` or `admin.metrics_addr`):
  - `GET /metrics` (**Prometheus `0.0.4`**): exposes lock-free atomic collector and producer health metrics with zero steady-state heap allocations.
  - All metrics, units, descriptions, and typed attribute enums are defined in the OpenTelemetry semantic convention registry and published in both the [live interactive Collector Self-Observability Telemetry Reference](https://jsuereth.github.io/otlp-mmap/telemetry/) and the generated in-repo Markdown reference ([Metrics](telemetry/otlp-mmap/metrics.md) and [Attributes](telemetry/otlp-mmap/README.md)).
  - **OpenTelemetry-to-Prometheus mapping**: dotted OpenTelemetry names map deterministically to Prometheus names and labels by replacing `.` with `_`, appending `_seconds` for unit `s`, and appending `_total` for monotonic counters (for example, `otlp_mmap.collector.export.duration` with attributes `otlp_mmap.export.protocol` and `otlp_mmap.signal` is exposed as `otlp_mmap_collector_export_duration_seconds{otlp_mmap_export_protocol="...",otlp_mmap_signal="..."}`).

### Kubernetes NetworkPolicy & Probe Security

- **DaemonSet health probes**: Both `deploy/helm/otlp-mmap-collector/` and `deploy/k8s/` configure `distribution.otlp_mmap.admin.health_addr: "0.0.0.0:13133"` in the collector `ConfigMap` (`deploy/k8s/otlp-mmap-collector-config.yaml` and Helm `templates/configmap.yaml`) and wire `livenessProbe` (`/healthz`) and `readinessProbe` (`/readyz`) on the `DaemonSet`. `NetworkPolicy` keeps `ingress: []` by default — node-local kubelet probes reach the Pod IP without opening cluster-wide ingress or exposing port `13133` on any `Service`.
- **Opt-in Prometheus scraping**: In Helm, `/metrics` is disabled by default (`collector.metrics.enabled: false`). Because the collector runs as a per-node `DaemonSet`, each Pod must be scraped independently rather than behind a load-balanced `Service`. Enabling `collector.metrics.enabled=true` opens port `8888` and adds standard `prometheus.io/{scrape,port,path}` Pod annotations (alongside a scoped Prometheus ingress rule in `NetworkPolicy`):

```bash
helm upgrade --install otlp-mmap deploy/helm/otlp-mmap-collector \
  --namespace observability \
  --set collector.metrics.enabled=true \
  --set networkPolicy.metricsIngress.enabled=true \
  --set networkPolicy.metricsIngress.namespace=monitoring
```

If your cluster scrapes pods with a CRD such as Prometheus Operator `PodMonitor` or Google Cloud Managed Service for Prometheus `PodMonitoring`, pass `--set collector.metrics.podAnnotations=false` to prevent double-scraping and apply a pod-level scrape resource selecting the `DaemonSet` pods directly:

```yaml
# Prometheus Operator (monitoring.coreos.com/v1)
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: otlp-mmap-collector
  namespace: observability
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: otlp-mmap-collector
      app.kubernetes.io/instance: otlp-mmap
  podMetricsEndpoints:
    - port: metrics
      path: /metrics
      interval: 30s
      scrapeTimeout: 10s
```

```yaml
# Google Cloud Managed Service for Prometheus (monitoring.googleapis.com/v1)
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
metadata:
  name: otlp-mmap-collector
  namespace: observability
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: otlp-mmap-collector
      app.kubernetes.io/instance: otlp-mmap
  endpoints:
    - port: metrics
      path: /metrics
      interval: 30s
```

For buffer sizing, overflow tuning, named policies, Entity-aware resource merging, and production security settings, see [Configuration & Tuning](configuration-and-tuning.md) and [Tuning & Load-Shedding](tuning-and-load-shedding.md).
