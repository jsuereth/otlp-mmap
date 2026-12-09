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

A practical rule of thumb is at least 2× to 4× your ring buffer preset per service (for example, `64Mi` for a single service using the `Standard` 8 MiB preset, which also leaves headroom for dictionary growth).

## Graceful Shutdown & Crash Behavior

- **Normal shutdown**: Call your SDK's `shutdown()` or `close()` method when your service stops. This flushes any buffered metrics, marks the file as closed, and signals `otlp-mmap-collector` to drain and export all remaining data.
- **Unexpected crashes**: Traces and logs are written directly into shared memory on every call. If your process crashes or is killed unexpectedly, `otlp-mmap-collector` detects the exited process and exports what was already written.
- **Collector restarts**: If `otlp-mmap-collector` restarts, your service keeps running without blocking. Telemetry queues in the fixed-size memory buffers until the collector returns and drains them. If a buffer fills during a long outage, new records are dropped rather than blocking or crashing your app, and drop counters are incremented.

## Production Security Checklist

Because OTLP-MMAP shares memory between processes on the same machine, apply these practices in production:

1. **Use one sidecar per Pod in Kubernetes**: Running `otlp-mmap-collector` as a Pod sidecar isolates each service's telemetry and failure domain from other workloads on the node.
2. **Cap the shared memory volume**: Set `sizeLimit` on Kubernetes `emptyDir: { medium: Memory }` (or `size=` on Docker `tmpfs`) so a misbehaving process cannot exhaust node RAM.
3. **Restrict shared directory permissions**: Run your app and collector under a dedicated non-root UID/GID (such as `10001:10001`) and mount the shared directory with `0770` or `0750` permissions—never world-writable (`1777`) or world-readable (`0755`).
4. **Lock down container privileges**: Enable `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, and a Kubernetes `NetworkPolicy` restricting egress to your downstream OpenTelemetry Collector. Use `https://` when exporting to a non-loopback collector across a network.
5. **Use unique filenames per service**: Give each process writing to a shared directory its own `.otlp` file (for example `/otlp/export/orders-api.otlp`). Never point two independent services at the same file.
6. **Monitor drop counters**: OTLP-MMAP SDKs drop oversized or unencodable records instead of throwing exceptions into application code. Check `otlp-mmap-collector` logs and drop counters if expected telemetry is missing.
