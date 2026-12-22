# Collector Downstream Authentication

`otlp-mmap-collector` supports multiple ways to authenticate downstream OTLP/gRPC (`otlp_grpc`) and OTAP (`otap_grpc`) exports to your OpenTelemetry Collector or telemetry backend.

## Choosing an Authentication Method

| Method | When to use | Credential rotation |
| :--- | :--- | :--- |
| **mTLS (`tls.cert_file` + `tls.key_file`)** | Cluster-internal or service-mesh deployments (for example, cert-manager, SPIRE, or a private PKI) where client identity is bound to an X.509 certificate. | Restart or remount on cert rotation, or terminate mTLS at an in-cluster gateway collector. |
| **Static headers (`headers` / `headers_list` / `OTEL_EXPORTER_OTLP_HEADERS`)** | Long-lived API keys or tenant routing headers injected from Kubernetes Secrets or environment variables. | Requires collector restart when the static secret changes. |
| **Reloadable token file (`auth.bearer_token_file`)** | Short-lived or externally rotated bearer tokens written to disk by Kubernetes projected ServiceAccount volumes, Secrets Store CSI Driver, Vault Agent, SPIRE, or a cron job / sidecar helper. | Automatic — reloads on a configurable interval and immediately retries once on `UNAUTHENTICATED` without dropping batches. |
| **OAuth 2.0 / RFC 8693 STS (`auth.sts`)** | Federated workload identity or OAuth 2.0 backends that accept short-lived access tokens exchanged directly via RFC 8693 token exchange, RFC 6749 `client_credentials`, RFC 7523 JWT client assertions, or optional token impersonation. | Automatic — caches access tokens, refreshes proactively before expiry, re-reads subject/assertion files on each exchange, and retries once on `UNAUTHENTICATED`. |
| **Gateway OpenTelemetry Collector** | Cloud-proprietary request-signing protocols (such as AWS SigV4) or centralized credential brokering where edge nodes should not hold backend credentials. | Handled centrally at the gateway collector; edge `otlp-mmap-collector` instances authenticate to the gateway using mTLS, `bearer_token_file`, or `sts`. |

> **AWS SigV4 and custom request signers**: Protocols that sign every request body and timestamp (such as AWS SigV4) are best handled by routing `otlp-mmap-collector` to an in-cluster gateway OpenTelemetry Collector using mTLS or `bearer_token_file`, and letting the gateway collector sign outbound requests to the cloud endpoint.

## Reloadable Bearer Token File (`bearer_token_file`)

Use `auth.bearer_token_file` when another component on the host or pod keeps a fresh token file on disk. Both `otlp_grpc` and `otap_grpc` exporters share the same configuration syntax and automatically pick up rotated tokens:

- **Proactive reload**: Checks the token file every `refresh_interval_ms` (default `60000`, minimum `1000`). When the token changes, `otlp_grpc` attaches the new header to subsequent RPCs and `otap_grpc` transparently rotates its bidirectional gRPC streams onto the new token.
- **Reactive recovery**: If the downstream endpoint returns gRPC `UNAUTHENTICATED`, the collector immediately triggers a rate-limited file reload and retries the batch once with the updated token so rotated tokens do not drop telemetry.
- **Atomic swap safety**: Follows symlinks intentionally (supporting Kubernetes `..data/` atomic volume updates), enforces a 64 KiB file size cap, strips trailing `\r\n`, and retains the last-known-good token if a transient read error occurs while logging a redacted warning.
- **Secret redaction**: Token bytes are never printed in logs, validation summaries, or error messages.

### `bearer_token_file` Configuration Reference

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

## OAuth 2.0 / RFC 8693 STS Token Exchange (`sts`)

Use `auth.sts` when your downstream telemetry endpoint requires short-lived OAuth 2.0 access tokens obtained from a Security Token Service (STS) or OAuth 2.0 authorization server.

- **Standards-based flows**: Supports RFC 8693 Token Exchange (`urn:ietf:params:oauth:grant-type:token-exchange`, default), RFC 6749 `client_credentials`, RFC 7523 JWT client assertions (`client_assertion_file`), and an optional secondary token-impersonation step (`impersonation_url`).
- **HTTPS by default**: Both `token_url` and `impersonation_url` require `https://` unless `tls.insecure: true` is explicitly configured. Custom CAs, client mTLS certificates, and SNI overrides are supported through the nested `tls` block.
- **Automatic rotation for OTLP and OTAP**: Caches the exchanged access token, refreshes proactively before expiry (`max(1s, expires_in - refresh_margin_secs)`, or 80% of `expires_in` for short TTLs), re-reads `subject_token_file` / `client_secret_file` / `client_assertion_file` from disk on every exchange, proactively rotates OTAP streams onto the new token, and reactively refreshes + retries once on gRPC `UNAUTHENTICATED`.
- **Single-flight sharing**: Pooled HTTP/2 export connections targeting the same auth configuration share a single cached token and refresh lock to avoid redundant STS calls.
- **Secret redaction**: Subject tokens, client secrets, client assertions, access tokens, and raw STS response bodies are never printed in logs, validation summaries, or error messages.

### `sts` Configuration Reference

`auth.sts` is mutually exclusive with `auth.bearer_token_file` on the same exporter and cannot collide with a static header of the same name in `headers` or `headers_list`.

| Field | Default | Description |
| :--- | :--- | :--- |
| `token_url` | *(required)* | HTTPS OAuth 2.0 / STS token endpoint URL (`http://` is rejected unless `tls.insecure: true`). |
| `grant_type` | `"urn:ietf:params:oauth:grant-type:token-exchange"` | OAuth 2.0 grant type: `"urn:ietf:params:oauth:grant-type:token-exchange"` (RFC 8693) or `"client_credentials"` (RFC 6749 / RFC 7523). |
| `subject_token_file` | *(required for `token-exchange`)* | Path to the subject token file (re-read on each exchange; follows Kubernetes `..data/` symlinks). |
| `subject_token_type` | `"urn:ietf:params:oauth:token-type:jwt"` | RFC 8693 `subject_token_type` URI. |
| `requested_token_type` | *(unset)* | Optional RFC 8693 `requested_token_type` URI (for example, `"urn:ietf:params:oauth:token-type:access_token"`). |
| `audience` | *(unset)* | Optional target audience parameter sent in the token request. |
| `scope` | *(unset)* | Optional space-delimited OAuth 2.0 scopes (also forwarded as `{"scope": [...]}` when `impersonation_url` is set). |
| `resource` | *(unset)* | Optional target resource URI. |
| `client_id` | *(unset)* | Optional OAuth 2.0 `client_id`. |
| `client_secret_file` | *(unset)* | Optional path to a file containing the OAuth 2.0 `client_secret` (mutually exclusive with `client_assertion_file`). |
| `client_assertion_file` | *(unset)* | Optional path to an RFC 7523 JWT client assertion file (re-read on each exchange; mutually exclusive with `client_secret_file`). |
| `client_assertion_type` | `"urn:ietf:params:oauth:client-assertion-type:jwt-bearer"` | RFC 7523 `client_assertion_type` URI used when `client_assertion_file` is set. |
| `impersonation_url` | *(unset)* | Optional secondary HTTPS endpoint URL to exchange the STS access token for an impersonated access token (`http://` is rejected unless `tls.insecure: true`). |
| `tls` | *(system roots)* | Optional TLS/mTLS configuration (`ca_file`, `cert_file`, `key_file`, `server_name`, `insecure`) applied to `token_url` and `impersonation_url`. |
| `scheme` | `"Bearer"` | Authentication scheme prefix prepended before the access token (`""` sends the raw token). |
| `header` | `"authorization"` | Target HTTP/2 gRPC metadata header name (normalized to lowercase). |
| `timeout_ms` | `10000` | Per-request timeout in milliseconds for STS and impersonation calls (minimum `100`). |
| `refresh_margin_secs` | `60` | Seconds before token expiration to proactively trigger a refresh. |

### Example: RFC 8693 Token Exchange with Kubernetes Projected ServiceAccount Token

Exchange a Kubernetes-rotated projected ServiceAccount JWT for a federated short-lived access token (and optionally impersonate a target service account via `impersonation_url`):

```yaml
file_format: "1.0"

distribution:
  otlp_mmap:
    export:
      default_endpoint: https://telemetry.example.com:4317
      default_auth:
        sts:
          token_url: https://sts.example.com/v1/token
          grant_type: urn:ietf:params:oauth:grant-type:token-exchange
          subject_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
          subject_token_type: urn:ietf:params:oauth:token-type:jwt
          requested_token_type: urn:ietf:params:oauth:token-type:access_token
          audience: //iam.example.com/projects/123456/locations/global/workloadIdentityPools/prod/providers/k8s
          scope: https://example.com/auth/telemetry.write
          # Optional secondary impersonation step (for example, generateAccessToken):
          # impersonation_url: https://iamcredentials.example.com/v1/projects/-/serviceAccounts/otel-writer@example.iam:generateAccessToken
          refresh_margin_secs: 60
```

### Example: RFC 7523 JWT Client Assertion (`client_credentials`) with Custom CA

Authenticate to an enterprise OAuth 2.0 / OIDC identity provider using a signed JWT assertion file and a private CA bundle:

```yaml
file_format: "1.0"

meter_provider:
  readers:
    - periodic:
        interval: 10000
        exporter:
          otlp_grpc:
            endpoint: https://otlp.internal.example:4317
            tls:
              ca_file: /etc/otlp-mmap/tls/ca.crt
            auth:
              sts:
                token_url: https://idp.internal.example/oauth2/token
                grant_type: client_credentials
                client_id: otlp-mmap-collector
                client_assertion_file: /var/run/secrets/idp/client-assertion.jwt
                scope: telemetry:write
                tls:
                  ca_file: /etc/otlp-mmap/tls/ca.crt
                  server_name: idp.internal.example
```

## Offline Validation

Verify configuration syntax, mutual exclusion, HTTPS enforcement, header conflict checks, TLS PEM files, and local token/secret file readability before deploying:

```bash
otlp-mmap-collector --validate-config --config /etc/otlp-mmap/config.yaml
```

`--validate-config` runs completely offline (making no outbound network requests to `token_url` or `impersonation_url`) and never prints raw tokens or secret file contents.
