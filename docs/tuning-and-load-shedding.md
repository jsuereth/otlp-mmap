# Tuning & Load-Shedding Guide

Under normal traffic, `otlp-mmap-collector` drains shared memory faster than your application writes to it, so telemetry flows out with zero drops and no waiting.

When traffic spikes, the collector restarts, or a downstream backend slows down, a fixed-size shared-memory buffer can fill up. OTLP-MMAP splits overload control into two clear layers:

- **Application SDK**: Decides what happens when the local shared-memory buffer fills—wait briefly (`block_timeout`), drop new records immediately (`drop`), or pace writes until space frees (`block`).
- **`otlp-mmap-collector`**: Controls downstream export concurrency, queue depth, per-file backpressure, multi-file priority, and per-lane load shedding.

---

## Quick Start: Choosing a Profile

Select a built-in SDK profile via `OTLP_MMAP_OVERFLOW_PROFILE` or programmatically with `OverflowConfig`:

| Profile | Metrics | Traces | Logs | Wait Cap | Best For |
| :--- | :--- | :--- | :--- | ---: | :--- |
| **`production`** *(Default)* | `block_timeout` | `block_timeout` | `drop` | `2 ms` | Most web services and APIs. Absorbs brief bursts on metrics and traces while keeping logs non-blocking. |
| **`critical`** | `block` | `block` | `block` | Until drained | Lossless audit, billing, compliance, and batch pipelines where zero loss outweighs request pacing. |

If your service cannot tolerate even a `2 ms` wait on request threads, opt into non-blocking tail-drop across all three signals with `OTLP_MMAP_OVERFLOW_POLICY=drop` (or `OverflowConfig::drop_all()` / `OverflowConfig.dropAll()`).

---

## How Overflow Policies Work

Each signal lane (`metrics`, `traces`, `logs`) uses one of three transport policies:

- **`block_timeout`** *(default for metrics and traces)*: Waits up to `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (default `2 ms`) for space to free, then falls back to `drop`. Absorbs collector flush jitter and micro-bursts with bounded tail latency.
- **`drop`** *(default for logs)*: Discards incoming records immediately with zero waiting and increments drop counters.
- **`block`** *(used by `critical`)*: Waits for `otlp-mmap-collector` to free buffer space so telemetry exports with **0% loss**.

**Dead-collector safeguard**: If no collector is running or its heartbeat stops for 5 seconds, `block` and `block_timeout` immediately fall back to `drop` so your service never hangs. Adjust the threshold with `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (default `5000`), or set it to `0` in batch jobs that should wait indefinitely.

**Per-signal overrides**: You can override the active profile globally with `OTLP_MMAP_OVERFLOW_POLICY`, or per signal with `OTLP_MMAP_METRICS_OVERFLOW_POLICY`, `OTLP_MMAP_TRACES_OVERFLOW_POLICY`, and `OTLP_MMAP_LOGS_OVERFLOW_POLICY`. To mix different policies within the same signal (for example, lossless audit logs alongside droppable debug logs), open separate `.otlp` files as shown in [Setup 4](#4-mixed-workloads-via-separate-files).

---

## Common Deployment Setups

### 1. Production Service *(Default)*

Absorbs brief spikes on metrics and traces with a `2 ms` ceiling, never blocks on logs, and fails open immediately if the collector is unavailable.

- **App (SDK)** *(defaults—no extra env vars required)*:
  - Buffer preset: `Standard` (`8 MiB`) or `HighThroughput` (`32 MiB`)
  - `OTLP_MMAP_OVERFLOW_PROFILE=production` (`metrics=block_timeout`, `traces=block_timeout`, `logs=drop`)
  - `OTLP_MMAP_OVERFLOW_TIMEOUT_MS=2`
  - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000`
- **Collector**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap` *(or `otlp` if your backend does not support `otelarrow`)*
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`
  - `OTLP_MMAP_PRIORITY_SIGNALS=metrics` *(optional when a service writes one `.otlp` file)*
  - Optional YAML shedding under `distribution.otlp_mmap.policies`: set `lanes.logs` (`backpressure: shed`, `shed_watermark_pct: 75`, `min_severity: warn`) and `lanes.traces` (`backpressure: shed`, `shed_watermark_pct: 75`, `trace_sample_rate: 0.1`) to drop verbose telemetry first under export queue pressure.

### 2. Lossless / Audit Pipeline

Guarantees zero telemetry loss end-to-end for billing, compliance, or offline batch jobs by propagating backpressure from the collector into the shared buffer.

- **App (SDK)**:
  - Buffer preset: `HighThroughput` (`32 MiB`) or `Extreme` (`128 MiB`)
  - `OTLP_MMAP_OVERFLOW_PROFILE=critical` (`block` on all 3 lanes)
  - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000` *(or `0` to wait indefinitely in batch jobs)*
- **Collector**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=block`
  - `OTLP_MMAP_EXPORT_CONCURRENCY=8`
  - `OTLP_MMAP_EXPORT_CONNECTIONS=0`
  - `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP=24`

### 3. Ultra-Low-Latency Service

Keeps request latency completely unaffected by observability, even during prolonged downstream stalls.

- **App (SDK)**:
  - Buffer preset: `Standard` (`8 MiB`)
  - `OTLP_MMAP_OVERFLOW_POLICY=drop` *(or `OverflowConfig::drop_all()` / `OverflowConfig.dropAll()`)*
- **Collector**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`

### 4. Mixed Workloads via Separate Files

Separates critical streams (audit logs, head-sampled traces) from high-volume operational telemetry by opening two `.otlp` files in the same shared directory:

- **App (SDK)**:
  - `audit.otlp`: High-priority file with `critical` profile (`block` + blocking collector backpressure).
  - `app.otlp`: Normal-priority file with `production` profile or `OTLP_MMAP_OVERFLOW_POLICY=drop`.
- **Collector**:
  - `OTLP_MMAP_WATCH_SUBDIRS=true` (`input.watch_subdirs: true`)
  - `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4` (`input.max_files_per_subdir: 4`)
  - `OTLP_MMAP_FILE_PRIORITY_SCOPE=pod` (`export.file_priority_scope: pod`)
  - Optionally bind each filename pattern (`file_starts_with`, `file_glob`, `file_regex`) to a dedicated named policy under `distribution.otlp_mmap.policies`.

Each file has its own buffer and dictionary budget. Within each pod's fair turn, `otlp-mmap-collector` drains critical files ahead of normal files.

---

## Measured Overload Tradeoffs

### Benchmark Setup

Four services (Java 25, Python 3.14, Node.js 24, and Go 1.26) were driven at unthrottled saturation into a deliberately constrained **2 vCPU** `otlp-mmap-collector` exporting over OTAP:

- **Aggregate RPS**: Combined HTTP requests per second completed across all four services.
- **Span / Log / Metric Drop %**: Percentage of each signal dropped during the flood.
- **Go p99 / Java p99**: 99th-percentile HTTP latency on the two highest-throughput services.

### Overload Behavior Comparison

| SDK Policy / Collector Backpressure | Aggregate RPS | Span / Log / Metric Drop % | Go p99 | Java p99 | Behavior Under Overload |
| :--- | ---: | :---: | ---: | ---: | :--- |
| **`drop`** / `drop` | **113,365** | `48.87% / 35.84% / 0.00%` | `3.12 ms` | `3.10 ms` | Zero waiting; drops excess records once the buffer fills. |
| **`block_timeout` (`5 ms`)** / `block` | **83,489** | `0.55% / 0.00% / 0.00%` | `18.59 ms` | `11.10 ms` | Absorbs bursts with bounded tail latency; fails open under sustained overload. |
| **`block`** / `block` *(`critical`, `Standard` 8 MiB)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | `14.39 ms` | `4.59 ms` | Lossless end-to-end; paces writes to match collector drain rate. |
| **`block`** / `block` *(`critical`, `HighThroughput` 32 MiB, `c=8`)* | **89,818** | **`0.00% / 0.00% / 0.00%`** | **`5.14 ms`** | **`3.84 ms`** | Lossless with larger buffers and higher export concurrency for lower p99. |

---

## Tuning `otlp-mmap-collector`

- **Protocol & compression**: Prefer OTAP with single-pass gRPC `zstd` (`OTLP_MMAP_EXPORT_PROTOCOL=otap`, `OTLP_MMAP_OTAP_IPC_COMPRESSION=none`, `OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd`) when your downstream collector enables `otelarrow`. For standard OTLP/gRPC backends, use `OTLP_MMAP_EXPORT_PROTOCOL=otlp` with `OTEL_EXPORTER_OTLP_COMPRESSION=gzip`.
- **Concurrency & connections**: For per-node DaemonSets, set `OTLP_MMAP_EXPORT_CONCURRENCY=4` (or `8` on high-core nodes) and `OTLP_MMAP_EXPORT_CONNECTIONS=0` so each export worker gets its own HTTP/2 connection and OTAP stream.
- **Queue depth & backpressure**: `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP` (default `64`; lower to `24` under tight memory limits) bounds in-flight batches per file. Set `OTLP_MMAP_EXPORT_BACKPRESSURE=block` when pairing with `critical` SDKs—blocking pauses only the saturated file without slowing sibling pods.
- **Multi-tenant defaults**: The Helm chart and Kustomize manifests enable `OTLP_MMAP_WATCH_SUBDIRS=true`, `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4`, `OTLP_MMAP_FILE_PRIORITY_SCOPE=pod`, and `OTLP_MMAP_SIGBUS_GUARD=true` automatically.

---

## Related Guides

- [Configuration & Tuning](configuration-and-tuning.md) — Buffer sizing presets, shared-memory volume sizing, SDK environment variables, collector filtering/views, and security checklist.
- [Deploying the Collector](deploying-the-collector.md) — Declarative YAML configuration (`file_format: "1.0"`), collector environment variables, Kubernetes/Docker examples, and health probes.
