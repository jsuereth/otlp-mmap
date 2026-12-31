# Configuration & Tuning

## Choosing a Buffer Size Preset

Your application's SDK creates the memory-mapped file and chooses its size. `otlp-mmap-collector` reads the layout from the file automatically, so you do not need to configure matching buffer sizes on the collector side.

Every SDK provides four built-in presets:

| Preset | Ring Buffer Size | Max Dictionary Size | Use Case |
| :--- | :--- | :--- | :--- |
| `Edge` | 2 MiB | 8 MiB | Small containers, CLI tools, or low-volume workers with tight memory limits. |
| `Standard` (default) | 8 MiB | 32 MiB | Most web services and APIs. |
| `High-Throughput` | 32 MiB | 64 MiB | Busy services with high request rates or heavy span and log volume. |
| `Extreme` | 128 MiB | 128 MiB | High-volume gateways or batch processors needing longer outage buffering. |

### Sizing your shared memory volume

Size your `tmpfs` mount or Kubernetes `emptyDir` `sizeLimit` with room for:
1. Each active service's `.otlp` file, including dictionary growth if your service emits many unique attribute names or metric instruments.
2. Brief overlap when a service restarts and opens a new file before the collector finishes draining the old one.

A practical rule of thumb is **at least 2×** your ring buffer preset per service (typically **2× to 4×**, for example `64Mi` for a single service using the `Standard` `8 MiB` preset). Leaving extra headroom prevents out-of-space errors during dictionary growth or restarts.

## Graceful Shutdown & Crash Behavior

- **Normal shutdown**: Call your SDK's `shutdown()` or `close()` method when your service stops. This flushes buffered metrics, marks the file closed, and signals `otlp-mmap-collector` to export remaining data. On Kubernetes, set `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS=3000` (or `distribution.otlp_mmap.shutdown_drain_grace_ms: 3000`) so the collector finishes draining co-terminating apps on `SIGTERM` and exits early once all files close.
- **Unexpected crashes**: Traces and logs are written directly into shared memory on every call. If your process crashes or is OOM-killed, `otlp-mmap-collector` detects the exited process and exports everything already written.
- **Collector restarts**: When `otlp-mmap-collector` restarts, telemetry buffers in shared memory until the collector returns. Under the default `production` profile, metrics and traces wait up to `2 ms` while a healthy collector is attached and fall back immediately to `drop` when no collector is running or its heartbeat stops. Logs always use `drop` by default. Drop counters increment whenever a record is dropped.

## Overflow Profiles, Backpressure & Load-Shedding

Every SDK supports named overflow profiles and per-signal overrides via environment variables or programmatic `OverflowConfig` builders. See [Tuning & Load-Shedding](tuning-and-load-shedding.md) for deployment recipes and measured overload tradeoffs.

| Environment Variable | Default | Values | Purpose |
| :--- | :--- | :--- | :--- |
| `OTLP_MMAP_OVERFLOW_PROFILE` | `production` | `production` \| `critical` | Named profile: `production` uses `block_timeout` (`2 ms`) on metrics/traces and `drop` on logs; `critical` uses `block` on all 3 lanes. |
| `OTLP_MMAP_OVERFLOW_POLICY` | *(from profile)* | `drop` \| `block_timeout` \| `block` | Overrides all 3 lanes globally; set `drop` for zero-wait ultra-low-latency services. |
| `OTLP_MMAP_METRICS_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-signal override for Metrics. |
| `OTLP_MMAP_TRACES_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-signal override for Traces. |
| `OTLP_MMAP_LOGS_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-signal override for Logs. |
| `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` | `2` | `1..=60000` | Maximum wait duration (ms) in `block_timeout` mode before falling back to `drop`. |
| `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` | `5000` | `0` or `100..=300000` | Heartbeat staleness threshold (ms) after which blocking falls back immediately to `drop`; set `0` to wait indefinitely in batch jobs. |

Per-signal policies apply uniformly within a single `.otlp` file. To mix policies within one signal (for example, lossless audit logs alongside droppable debug logs), open separate `.otlp` files in the same shared directory.

### Pairing SDK Policies with Collector Named Policies

In `otlp-mmap-collector`'s declarative YAML (`distribution.otlp_mmap.policies` and `input.policy_rules`), bind named policies to files or subdirectories using `file_starts_with`, `subdir_starts_with`, `file_glob`, `file_regex`, or `subdir_regex`:

- **Low-latency (`drop` / `production`)**: Keep `export_backpressure: drop` (or `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`) so downstream stalls never slow application writes.
- **Lossless (`critical` / `block`)**: Set `export_backpressure: block` on the target policy so downstream backpressure pauses only that saturated file's drain loop without affecting sibling pods.
- **Multi-file priority isolation**: Match critical files (such as `audit-*.otlp`) to a policy with `priority: critical` and `export_backpressure: block`, while regular files use `priority: normal`. With `file_priority_scope: pod`, the collector drains critical files ahead of normal files within each pod's fair turn.
- **Intra-file priority & lane shedding**: Set `priority_signals: [metrics]` to reserve a priority slot for metric flushes, and configure `lanes.logs` or `lanes.traces` with `backpressure: shed`, `shed_watermark_pct`, `min_severity`, and `trace_sample_rate` to shed verbose traffic under collector queue pressure.

## Collector Resource Merging, Views & Filtering

When running `otlp-mmap-collector` with a declarative YAML file (`--config <path>` or `OTEL_CONFIG_FILE`), you can apply standard OpenTelemetry policies in the collector:

- **Entity-aware Resource merging (`distribution.otlp_mmap.resource_merge_mode`)**:
  - `fill_missing` *(default)*: Keeps SDK resource attributes and entities (`service`, `process`) while adding missing cluster/node attributes and non-conflicting entities (`k8s.cluster`, `k8s.node`).
  - `override`: Replaces matching entity types declared in the collector config while preserving unrelated SDK entities.
  - `sdk_only`: Exports SDK resources unchanged.
- **Metric Views & Cardinality Limits (`meter_provider.views`, `cardinality_limits`, `exemplar_filter`)**: Drop or rename instruments, switch to `base2_exponential_bucket_histogram`, filter attribute keys, override temporality (`cumulative`, `delta`, `low_memory`), cap series cardinality, and filter exemplars (`trace_based`, `always_on`, `always_off`).
- **Attribute & Signal Limits (`attribute_limits`, `tracer_provider.limits`, `logger_provider.limits`)**: Enforce Unicode character length truncation for strings, nesting depth limits (`64`) for nested arrays and maps, and attribute, event, and link count caps across OTLP and OTAP exports (without truncating log bodies or resource attributes). For binary (`bytes`) attributes exceeding `attribute_value_length_limit`, configure `distribution.otlp_mmap.oversized_bytes_policy`:
  - `redact` *(default)*: Replaces oversized binary values with an empty value (and logs a warning) to prevent emitting corrupted binary payloads.
  - `truncate`: Truncates byte slices to `attribute_value_length_limit` bytes to match literal OpenTelemetry byte-array truncation.
- **Logger Configurator (`logger_provider.logger_configurator/development`)**: Filter logs per instrumentation scope glob by `enabled`, `minimum_severity`, and `trace_based` correlation.

See [Deploying the Collector](deploying-the-collector.md) for the embedded default configuration and full YAML examples.

## Production Security Checklist

Because OTLP-MMAP shares memory between processes on the same machine, apply these practices in production:

1. **Choose the right Kubernetes isolation model**: Use either **one native sidecar per Pod** (`emptyDir: { medium: Memory }`) or the **Per-Node DaemonSet + CSI Ephemeral `tmpfs` driver** ([`deploy/helm/otlp-mmap-collector/`](../deploy/helm/otlp-mmap-collector/), [`deploy/k8s/`](../deploy/k8s/), see [Kubernetes Deployment Guide](kubernetes-deployment.md)), which gives every Restricted-PSS Pod its own bounded `tmpfs` mount (`0770`/`0660`), per-pod file caps, fair export queuing, and automatic file fault isolation (`sigbus_guard: true` / `OTLP_MMAP_SIGBUS_GUARD=true`).
2. **Cap the shared memory volume**: Set `sizeLimit` on Kubernetes `emptyDir: { medium: Memory }` or CSI `volumeAttributes.sizeLimit` (or `size=` on Docker `tmpfs`) so a misbehaving process cannot exhaust node RAM.
3. **Restrict shared directory permissions**: Run your app and collector under a dedicated non-root UID/GID (such as `10001:10001`) and mount the shared directory with `0770` or `0750` permissions—never world-writable (`1777`) or world-readable (`0755`).
4. **Lock down container privileges**: Enable `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, and a Kubernetes `NetworkPolicy` restricting egress to your downstream OpenTelemetry Collector. Use `https://` when exporting to a non-loopback collector across a network.
5. **Use unique filenames per service**: Give each process writing to a shared directory its own `.otlp` file (for example `/otlp/export/orders-api.otlp`). Never point two independent services at the same file.
6. **Monitor drop counters**: OTLP-MMAP SDKs drop oversized or unencodable records instead of throwing exceptions into application code. Check `otlp-mmap-collector` logs and drop counters if expected telemetry is missing.
