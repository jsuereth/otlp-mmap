# Collector Downstream Authentication

`otlp-mmap-collector` supports multiple ways to authenticate downstream OTLP/gRPC (`otlp_grpc`) and OTAP (`otap_grpc`) exports to your OpenTelemetry Collector or telemetry backend.

## Choosing an Authentication Method

| Method | When to use | Credential rotation |
| :--- | :--- | :--- |
| **mTLS (`tls.cert_file` + `tls.key_file`)** | Cluster-internal or service-mesh deployments (for example, cert-manager, SPIRE, or a private PKI) where client identity is bound to an X.509 certificate. | Restart or remount on cert rotation, or terminate mTLS at an in-cluster gateway collector. |
| **Static headers (`headers` / `headers_list` / `OTEL_EXPORTER_OTLP_HEADERS`)** | Long-lived API keys or tenant routing headers injected from Kubernetes Secrets or environment variables. | Requires collector restart when the static secret changes. |
| **Reloadable token file (`auth.bearer_token_file`)** | Short-lived or externally rotated bearer tokens written to disk by Kubernetes projected ServiceAccount volumes, Secrets Store CSI Driver, Vault Agent, SPIRE, or a cron job / sidecar helper. | Automatic — reloads on a configurable interval and immediately retries once on `UNAUTHENTICATED` without dropping batches. |
| **Gateway OpenTelemetry Collector** | Cloud-proprietary request-signing protocols (such as AWS SigV4) or centralized credential brokering where edge nodes should not hold backend credentials. | Handled centrally at the gateway collector; edge `otlp-mmap-collector` instances authenticate to the gateway using mTLS or `bearer_token_file`. |

## Reloadable Bearer Token File (`bearer_token_file`)

Use `auth.bearer_token_file` when another component on the host or pod keeps a fresh token file on disk. Both `otlp_grpc` and `otap_grpc` exporters share the same configuration syntax and automatically pick up rotated tokens:

- **Proactive reload**: Checks the token file every `refresh_interval_ms` (default `60000`, minimum `1000`). When the token changes, `otlp_grpc` attaches the new header to subsequent RPCs and `otap_grpc` transparently rotates its bidirectional gRPC streams onto the new token.
- **Reactive recovery**: If the downstream endpoint returns gRPC `UNAUTHENTICATED`, the collector immediately triggers a rate-limited file reload and retries the batch once with the updated token so rotated tokens do not drop telemetry.
- **Atomic swap safety**: Follows symlinks intentionally (supporting Kubernetes `..data/` atomic volume updates), enforces a 64 KiB file size cap, strips trailing `\r\n`, and retains the last-known-good token if a transient read error occurs while logging a redacted warning.
- **Secret redaction**: Token bytes are never printed in logs, validation summaries, or error messages.

### Configuration Reference

Configure `auth.bearer_token_file` under `distribution.otlp_mmap.export.default_auth` to apply across all signals, or inside an individual `otlp_grpc` / `otap_grpc` exporter block to override the default for a specific signal:

| Field | Default | Description |
| :--- | :--- | :--- |
| `path` | *(required)* | Path to the token file on disk. |
| `scheme` | `"Bearer"` | Authentication scheme prefix prepended before the token. Set to `""` to send the raw token value without a prefix. |
| `header` | `"authorization"` | Target HTTP/2 gRPC metadata header name (normalized to lowercase). Cannot collide with a static header of the same name in `headers` or `headers_list`. |
| `refresh_interval_ms` | `60000` | Interval in milliseconds between proactive reload checks (minimum `1000`). |

### Example: Declarative Configuration with Default & Per-Signal Override

```yaml
file_format: "1.0"

distribution:
  otlp_mmap:
    export:
      default_endpoint: https://otel-gateway.observability.svc.cluster.local:4317
      default_auth:
        bearer_token_file:
          path: /var/run/secrets/otel/token
          scheme: Bearer
          header: authorization
          refresh_interval_ms: 30000

meter_provider:
  readers:
    - periodic:
        interval: 10000
        exporter:
          otap_grpc:
            endpoint: https://otel-gateway.observability.svc.cluster.local:4317
            tls:
              ca_file: /etc/otlp-mmap/tls/ca.crt

tracer_provider:
  processors:
    - batch:
        exporter:
          otlp_grpc:
            endpoint: https://traces.example.com:4317
            auth:
              bearer_token_file:
                path: /var/run/secrets/traces/api-key
                scheme: ""
                header: x-api-key
                refresh_interval_ms: 60000
```

### Example: Kubernetes Projected ServiceAccount Token Volume

Mount a projected ServiceAccount token with a dedicated audience and expiration so Kubernetes rotates the token automatically on disk:

```yaml
volumes:
  - name: otel-sa-token
    projected:
      defaultMode: 0440
      sources:
        - serviceAccountToken:
            audience: https://otel-gateway.observability.svc.cluster.local
            expirationSeconds: 3600
            path: token
```

Mount `otel-sa-token` read-only at `/var/run/secrets/otel` in the `otlp-mmap-collector` container and point `auth.bearer_token_file.path` to `/var/run/secrets/otel/token`.

### Example: Cron-Refreshed Token File on Linux VMs

When running on a Linux host without Kubernetes, refresh the token file atomically from a cron job or systemd timer using a temporary file and `mv` (atomic rename prevents partial reads):

```bash
#!/usr/bin/env bash
set -euo pipefail
umask 0077
tmp="$(mktemp /run/otlp-mmap/token.XXXXXX)"
# Fetch a fresh short-lived token from your identity provider or CLI
fetch-my-short-lived-token > "${tmp}"
chmod 0440 "${tmp}"
mv -f "${tmp}" /run/otlp-mmap/token
```

### Offline Validation

Verify configuration syntax, header conflict checks, and token file readability before deploying:

```bash
otlp-mmap-collector --validate-config --config /etc/otlp-mmap/config.yaml
```

`--validate-config` verifies that the configured token file exists, is a regular file within size bounds, and encodes into a valid HTTP/2 metadata header without printing any secret material.
