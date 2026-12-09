# Configuration & Tuning

## Choosing a Buffer Size Preset

Your application's SDK creates the memory-mapped file and chooses its size. The collector automatically detects the layout—you do not need to configure matching buffer sizes in `otlp-mmap-collector`.

Every SDK supports four built-in presets:

| Preset | Approximate File Size | Recommended Use Case |
| :--- | :--- | :--- |
| **Edge** (`2 MiB`) | ~2 MiB | Small containers, CLI tools, or low-volume background workers where memory is tight. |
| **Standard** (`8 MiB`, default) | ~8 MiB | Most web services and APIs (up to tens of thousands of requests per second). Absorbs multi-second collector restarts with zero drops. |
| **High-Throughput** (`32 MiB`) | ~32 MiB | Very busy services (high request rates or heavy span/log volume) that need longer outage buffering. |
| **Extreme** (`128 MiB`) | ~128 MiB | Ultra-high-throughput gateways or batch processors needing maximum burst headroom. |

### Sizing your shared memory volume

Make sure your `tmpfs` or Kubernetes `emptyDir` `sizeLimit` has enough room for:
1. Each active service's `.otlp` file (plus room for its dictionary to grow if you emit many unique attribute names or metric instruments).
2. Brief overlap if a service restarts and creates a fresh file before the collector finishes draining the old one.

A good rule of thumb is **at least 2× to 4× your chosen preset size per service** (for example, `64Mi` for a single service using the `Standard` 8 MiB preset).

---

## Graceful Shutdown & Crash Behavior

- **Normal shutdown**: Call your SDK's `shutdown()` / `close()` method when your service stops. This flushes any buffered metrics, marks the file as closed, and notifies `otlp-mmap-collector` to finish draining and exporting all remaining data.
- **Unexpected crashes**: Traces and logs are written directly into shared memory on every call. If your process crashes or is killed unexpectedly, `otlp-mmap-collector` detects the exited process and exports everything already written.
- **Collector restarts**: If `otlp-mmap-collector` restarts, your service keeps running without blocking. Telemetry queues inside the fixed-size memory buffers until the collector comes back and drains them. If a buffer completely fills during a prolonged outage, new records are dropped cleanly (never blocking or crashing your app) and drop counters are recorded.

---

## Production Security Checklist

Because OTLP-MMAP shares memory between processes on the same machine, follow these deployment practices in production:

1. **Prefer one sidecar per Pod in Kubernetes**: Running `otlp-mmap-collector` as a sidecar inside each Pod isolates each application's telemetry and failure domain from other workloads on the node.
2. **Always cap your memory volume**: Set `sizeLimit` on Kubernetes `emptyDir: { medium: Memory }` (or `size=` on Docker `tmpfs`) so a runaway process can never exhaust node RAM.
3. **Restrict shared directory permissions**: Run your app and collector under a dedicated non-root UID/GID (such as `10001:10001`) and mount the shared directory with `0770` or `0750` permissions—never world-writable (`1777`) or world-readable (`0755`) if your telemetry contains sensitive data.
4. **Lock down container privileges**: Enable `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, and a Kubernetes `NetworkPolicy` restricting egress to your downstream OpenTelemetry Collector.
5. **Use unique filenames per service**: Give each process writing to a shared directory its own `.otlp` file name (for example `/otlp/export/orders-api.otlp`). Never point two independent services at the same `.otlp` file.
6. **Keep your application hot path safe**: OTLP-MMAP SDKs are designed to drop oversized or unencodable records instead of throwing exceptions into your business logic. Monitor your collector's logs and drop counters if you suspect records are being trimmed.
