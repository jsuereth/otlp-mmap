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

A practical rule of thumb is **at least 2×** your ring buffer preset per service (typically **2× to 4×**, for example `64Mi` for a single service using the `Standard` `8 MiB` preset). Because `sizeLimit` caps how large both the ring buffers and dictionaries can grow in shared memory, leaving extra headroom ensures dictionary growth and restart overlap never hit out-of-space errors.

## Graceful Shutdown & Crash Behavior

- **Normal shutdown**: Call your SDK's `shutdown()` or `close()` method when your service stops. This flushes any buffered metrics, marks the file as closed, and signals `otlp-mmap-collector` to drain and export all remaining data. In Kubernetes sidecar and DaemonSet deployments, set `distribution.otlp_mmap.shutdown_drain_grace_ms` / `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS` (for example `3000`) so `otlp-mmap-collector` continues draining co-terminating apps on `SIGTERM` and exits early as soon as all watched files close cleanly.
- **Unexpected crashes**: Traces and logs are written directly into shared memory on every call. If your process crashes or is killed unexpectedly, `otlp-mmap-collector` detects the exited process and exports what was already written.
- **Collector restarts**: If `otlp-mmap-collector` restarts or is absent, telemetry queues in the fixed-size memory buffers until the collector returns and drains them. Under the default `Production` profile, metrics and traces wait up to `2 ms` while a live collector is heartbeating and fail open immediately to tail-drop when no collector is attached or the collector heartbeat exceeds `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (default `5000 ms`); logs tail-drop immediately without waiting. Drop counters increment whenever a record is dropped.

## Overflow Profiles, Backpressure & Load-Shedding

Every SDK supports named overflow profiles and per-lane overrides via environment variables (or programmatic `OverflowConfig` builders), paired with collector-side named backpressure and load-shedding policies. See [Tuning & Load-Shedding](tuning-and-load-shedding.md) for profile guidance and measured overload tradeoffs.

| Environment Variable | Default | Values | Purpose |
| :--- | :--- | :--- | :--- |
| `OTLP_MMAP_OVERFLOW_PROFILE` | `production` | `production` \| `critical` | Named overflow profile. `production` sets `metrics`/`traces` to `block_timeout` (`2 ms`) and `logs` to `drop` *(chunked `overwrite` planned for logs)*. `critical` sets `block` on all 3 lanes. |
| `OTLP_MMAP_OVERFLOW_POLICY` | *(from profile)* | `drop` \| `block_timeout` \| `block` | Explicit global overflow policy overriding the profile across all 3 lanes (set to `drop` for zero-wait ultra-low-latency paths). |
| `OTLP_MMAP_METRICS_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-lane override for Metrics. |
| `OTLP_MMAP_TRACES_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-lane override for Traces. |
| `OTLP_MMAP_LOGS_OVERFLOW_POLICY` | *(from profile/global)* | `drop` \| `block_timeout` \| `block` | Per-lane override for Logs. |
| `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` | `2` | `1..=60000` | Max per-write wait in `block_timeout` mode before failing open to tail-drop. |
| `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` | `5000` | `0` or `100..=300000` | Heartbeat staleness threshold after which blocking fails open immediately (`collector_pid == 0` fails open immediately whenever `> 0`; set `0` to block indefinitely for strict audit/batch jobs). |

> **MPSC Overflow Fallback Caveat**: Per-signal policies apply per lane (use separate `.otlp` files with file priority for mixed policies within one signal). For `overwrite` mode (planned for logs), head-eviction runs strictly on per-thread SPSC shards—any writes that exceed `num_spsc_shards` and spill onto the shared MPSC overflow shard fall back to `drop` (drop-newest), so size `num_spsc_shards` appropriately for peak concurrent writer threads.

### Pairing SDK Policies with Collector Named Policies

In `otlp-mmap-collector`'s declarative configuration (`distribution.otlp_mmap.policies` and `distribution.otlp_mmap.input.policy_rules`), define named policies for both file-level and per-lane behavior and bind them to files or subdirectories using `file_starts_with`, `subdir_starts_with`, `file_glob`, `file_regex`, or `subdir_regex`:

- **Non-blocking / Low-latency (`drop`)**: Keep `export_backpressure: drop` (or set `OTLP_MMAP_EXPORT_BACKPRESSURE=drop` with the default configuration). Application writes never stall.
- **Lossless (`block` or `block_timeout`)**: Bind critical files to a policy with `export_backpressure: block` (or set `OTLP_MMAP_EXPORT_BACKPRESSURE=block`) so downstream backpressure pauses only the saturated file's drain loop and reflects cleanly back into that pod's shared-memory ring without affecting sibling pods.
- **Multi-file priority isolation**: Open a second `.otlp` file in the same shared directory (for example, `audit.otlp` matched by `file_starts_with: "audit-"` to a `priority: critical` + `export_backpressure: block` policy, alongside `app.otlp` using `priority: normal` + `drop`). The collector drains `critical` files ahead of `normal` files within each pod's fair round-robin turn (`file_priority_scope: pod`).
- **Intra-file signal priority & lane shedding**: Set `priority_signals: [metrics]` on a policy to give periodic metric flushes a dedicated queue slot inside a single file's export queue, and configure `lanes.logs` / `lanes.traces` with `backpressure: shed`, `shed_watermark_pct`, `min_severity`, and `trace_sample_rate` to shed low-priority traffic under collector queue pressure.

## Collector Resource Merging, Views & Filtering

When running `otlp-mmap-collector` with a declarative YAML configuration (`--config <path>` / `OTEL_CONFIG_FILE`), you can also apply standard OpenTelemetry policies in the collector:

- **Entity-aware Resource merging (`distribution.otlp_mmap.resource_merge_mode`)**:
  - `fill_missing` *(default)*: Preserves application SDK resource attributes and OpenTelemetry Entities (such as `service` and `process`), filling only missing cluster/node attributes and non-conflicting Entities (such as `k8s.cluster` and `k8s.node`).
  - `override`: Atomically replaces matching Entity types declared in the collector configuration while keeping unrelated SDK Entities intact.
  - `sdk_only`: Emits application SDK resources unchanged.
- **Metric Views & Cardinality Limits (`meter_provider.views`, `cardinality_limits`, `exemplar_filter`)**: Drop noisy instruments, rename streams, switch explicit histograms to `base2_exponential_bucket_histogram`, filter attribute keys (`included` / `excluded`), override temporality (`cumulative`, `delta`, `low_memory`), bound per-instrument series cardinality, and filter exemplars (`trace_based`, `always_on`, `always_off`).
- **Attribute & Signal Limits (`attribute_limits`, `tracer_provider.limits`, `logger_provider.limits`)**: Enforce UTF-8-safe `attribute_value_length_limit` truncation and attribute/event/link count caps across OTLP and OTAP exports.
- **Logger Configurator (`logger_provider.logger_configurator/development`)**: Gate logs per instrumentation scope glob by `enabled`, `minimum_severity`, and `trace_based` correlation.

See [Deploying the Collector](deploying-the-collector.md) for the embedded default configuration and full YAML examples.

## Production Security Checklist

Because OTLP-MMAP shares memory between processes on the same machine, apply these practices in production:

1. **Choose the right Kubernetes isolation model**: Use either **one native sidecar per Pod** (`emptyDir: { medium: Memory }`) or the **Per-Node DaemonSet + CSI Ephemeral `tmpfs` driver** ([`deploy/helm/otlp-mmap-collector/`](../deploy/helm/otlp-mmap-collector/), [`deploy/k8s/`](../deploy/k8s/), see [Kubernetes Deployment Guide](kubernetes-deployment.md)), which gives every Restricted-PSS Pod its own bounded `tmpfs` mount (`0770`/`0660`), per-pod file caps, fair export queuing, and automatic file fault isolation (`sigbus_guard: true` / `OTLP_MMAP_SIGBUS_GUARD=true`).
2. **Cap the shared memory volume**: Set `sizeLimit` on Kubernetes `emptyDir: { medium: Memory }` or CSI `volumeAttributes.sizeLimit` (or `size=` on Docker `tmpfs`) so a misbehaving process cannot exhaust node RAM.
3. **Restrict shared directory permissions**: Run your app and collector under a dedicated non-root UID/GID (such as `10001:10001`) and mount the shared directory with `0770` or `0750` permissions—never world-writable (`1777`) or world-readable (`0755`).
4. **Lock down container privileges**: Enable `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, and a Kubernetes `NetworkPolicy` restricting egress to your downstream OpenTelemetry Collector. Use `https://` when exporting to a non-loopback collector across a network.
5. **Use unique filenames per service**: Give each process writing to a shared directory its own `.otlp` file (for example `/otlp/export/orders-api.otlp`). Never point two independent services at the same file.
6. **Monitor drop counters**: OTLP-MMAP SDKs drop oversized or unencodable records instead of throwing exceptions into application code. Check `otlp-mmap-collector` logs and drop counters if expected telemetry is missing.
