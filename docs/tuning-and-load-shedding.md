# Tuning & Load-Shedding Guide

Under normal traffic, `otlp-mmap-collector` drains shared memory faster than your application writes to it, so telemetry flows out with zero drops and no waiting.

When traffic spikes, the collector restarts, or your downstream backend slows down, a fixed-size shared-memory ring buffer can fill up. OTLP-MMAP lets you choose—globally, per signal (metrics, traces, logs), or per `.otlp` file—whether your application should **never wait**, **shed low-priority noise early**, **wait briefly**, or **pace writes for zero loss**.

> **Current Defaults vs. Recommended Production Setup**: Out of the box, every SDK defaults to the **`Standard` (`8 MiB`)** buffer preset and non-blocking **`drop`** overflow handling so adopting OTLP-MMAP never unexpectedly slows down application requests. For most production web services, we recommend enabling the **Resilient Production Service** profile below so noisy `DEBUG`/`INFO` logs and routine traces are shed proactively while `ERROR` spans, error logs, and metrics stay intact.

---

## Understanding Overflow Policies

Every SDK supports four overflow policies via `OTLP_MMAP_OVERFLOW_POLICY` (or per-signal overrides):

- **`drop`** *(SDK default)*: Never blocks application threads. Once a ring buffer reaches 100% full, new records are dropped immediately and drop counters increment. Best when telemetry must never add even a millisecond of latency.
- **`shed`**: Never blocks application threads, but begins **adaptive priority load-shedding** early once the buffer reaches a watermark (default **75% full**):
  - **Logs**: Drops logs below `OTLP_MMAP_SHED_MIN_LOG_SEVERITY` (default `13` / `WARN`), keeping `WARN`, `ERROR`, and `FATAL` logs intact.
  - **Traces**: Keeps `ERROR` spans and deterministically samples non-error traces by hashing `trace_id` (`OTLP_MMAP_SHED_TRACE_SAMPLE_RATE`). Because shedding hashes `trace_id`, entire traces are either kept or shed together rather than producing broken partial traces.
  - **Metrics**: Continues writing aggregated measurements so dashboards and alerts stay accurate.
- **`block_timeout`**: Waits up to `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (default `2 ms`) for `otlp-mmap-collector` to free ring space before failing open to drop. Absorbs short bursts and collector flush jitter while bounding tail latency. Can be combined with a shedding watermark (`OTLP_MMAP_SHED_WATERMARK_PCT=75`) to shed noise first and wait briefly only when critical data hits a burst.
- **`block`**: Waits for collector drain space so telemetry is delivered with **0% loss**. If the collector stops heartbeating for longer than `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (default `5000 ms`), the SDK automatically fails open to drop so a dead collector never deadlocks your service (set to `0` in batch or compliance jobs that should wait indefinitely).

You can also override the policy independently per signal lane:

- `OTLP_MMAP_METRICS_OVERFLOW_POLICY`
- `OTLP_MMAP_TRACES_OVERFLOW_POLICY`
- `OTLP_MMAP_LOGS_OVERFLOW_POLICY`

For example, a service can protect metrics with `METRICS=block_timeout`, shed routine spans with `TRACES=shed`, and tail-drop debug logs with `LOGS=drop`.

---

## Recommended Deployment Profiles

Start with **Profile 1 (Resilient Production Service)** for typical production APIs and microservices, then adjust if your workload requires strict zero-wait latency or guaranteed zero-loss delivery.

### 1. Resilient Production Service *(Recommended for Most Production Services)*

Sheds verbose `DEBUG`/`INFO` logs and routine traces early when buffers hit 75% full, absorbs brief micro-bursts (`<= 2 ms`), and preserves `ERROR` spans, warning/error logs, and metrics—while failing open automatically if the collector is down.

- **SDK settings**:
  - Buffer preset: `Standard` (`8 MiB`) or `HighThroughput` (`32 MiB`)
  - `OTLP_MMAP_OVERFLOW_POLICY=block_timeout`
  - `OTLP_MMAP_OVERFLOW_TIMEOUT_MS=2`
  - `OTLP_MMAP_SHED_WATERMARK_PCT=75`
  - `OTLP_MMAP_SHED_MIN_LOG_SEVERITY=13` (`WARN`)
  - `OTLP_MMAP_SHED_TRACE_SAMPLE_RATE=0.1`
- **Collector settings** *(via environment variables in the default configuration or declarative YAML)*:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap` *(or `otlp` if your backend does not support `otelarrow`)*
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`
  - `OTLP_MMAP_PRIORITY_SIGNALS=metrics` *(optional when using a single `.otlp` file per service)*

### 2. Ultra-Low-Latency Microservice *(Out-of-the-Box SDK Default)*

Best for latency-critical edge or trading APIs where observability must never introduce any wait time on request threads.

- **SDK settings**:
  - Buffer preset: `Standard` (`8 MiB`)
  - `OTLP_MMAP_OVERFLOW_POLICY=drop`
- **Collector settings**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`

### 3. Lossless / Audit / Batch Pipeline

Best for billing, compliance, audit streams, or offline batch jobs where zero telemetry loss matters more than request pacing.

- **SDK settings**:
  - Buffer preset: `HighThroughput` (`32 MiB`) or `Extreme` (`128 MiB`)
  - `OTLP_MMAP_OVERFLOW_POLICY=block`
  - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000` *(or `0` to wait indefinitely in batch jobs)*
- **Collector settings**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=block`
  - `OTLP_MMAP_EXPORT_CONCURRENCY=8`
  - `OTLP_MMAP_EXPORT_CONNECTIONS=0`
  - `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP=24`

### 4. Multi-File Priority Isolation

Best for services that emit both high-volume operational telemetry and strict zero-loss audit logs or head-sampled traces. Open two `.otlp` files inside the same pod shared-memory directory:

- `audit.otlp`: configured as high-priority with `block` overflow policy (requests blocking backpressure from the collector).
- `app.otlp`: configured as normal priority with `drop` or `shed`.

Pair with these collector settings (or bind each file to a named policy under `distribution.otlp_mmap.policies` and `distribution.otlp_mmap.input.policy_rules`):

- `OTLP_MMAP_WATCH_SUBDIRS=true` (`input.watch_subdirs: true`)
- `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4` (`input.max_files_per_subdir: 4`)
- `OTLP_MMAP_FILE_PRIORITY_SCOPE=pod` (`export.file_priority_scope: pod`)

Each file keeps its own ring buffer and dictionary budget, and `otlp-mmap-collector` drains critical files ahead of normal files within each pod's fair turn. In declarative YAML, you can also attach per-lane shedding policies (`lanes.logs` and `lanes.traces` with `backpressure: shed`, `shed_watermark_pct`, `min_severity`, and `trace_sample_rate`) to specific files or subdirectories using `file_starts_with`, `subdir_starts_with`, `file_glob`, `file_regex`, or `subdir_regex`.

---

## Measured Overload Tradeoffs

### Benchmark Setup

To illustrate the tradeoff between throughput, tail latency, and telemetry loss under extreme overload, 4 polyglot services (Java 25, Python 3.14, Node.js 24, and Go 1.26) were driven at unthrottled saturation into a deliberately constrained **2 vCPU** `otlp-mmap-collector` exporting over OTAP:

- **Aggregate RPS**: Combined HTTP requests per second completed across all 4 services.
- **Span / Log / Metric Drop %**: Percentage of each signal dropped during the saturation flood.
- **Go p99 / Java p99**: 99th-percentile HTTP response latency on the two highest-throughput services.

### Overload Behavior Comparison

| SDK Policy / Collector Backpressure | Aggregate RPS | Span / Log / Metric Drop % | Go p99 | Java p99 | Behavior Under Overload |
| :--- | ---: | :---: | ---: | ---: | :--- |
| **`drop`** / `drop` *(SDK default)* | **113,365** | `48.87% / 35.84% / 0.00%` | `3.12 ms` | `3.10 ms` | Zero app stalls; tail-drops once the ring reaches 100% full. |
| **`shed` (`75%`)** / `drop` | **109,382** | `31.86% / 26.67% / 0.00%` | `3.73 ms` | `3.50 ms` | Zero app stalls; proactively sheds low-severity logs and consistent `trace_id`-hashed routine traces at 75% fill to preserve `ERROR` spans/logs and metrics. |
| **`block_timeout` (`5 ms`)** / `block` | **83,489** | `0.55% / 0.00% / 0.00%` | `18.59 ms` | `11.10 ms` | Absorbs transient bursts and flush jitter with bounded tail latency; fails open on sustained overload or collector outage. |
| **`block`** / `block` *(Standard 8 MiB)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | `14.39 ms` | `4.59 ms` | Lossless end-to-end; paces producer writes to match collector drain rate (fails open after `dead_collector_ms`). |
| **`block`** / `block` *(`HighThroughput 32 MiB`, `c=8`)* | **89,818** | **`0.00% / 0.00% / 0.00%`** | **`5.14 ms`** | **`3.84 ms`** | Lossless with larger ring absorption and higher export concurrency for low tail latency. |

---

## Tuning `otlp-mmap-collector`

Pair your SDK settings with these collector knobs for best efficiency and multi-tenant stability:

- **Export protocol & compression**:
  - Prefer OTAP with single-pass gRPC `zstd` compression (`OTLP_MMAP_EXPORT_PROTOCOL=otap`, `OTLP_MMAP_OTAP_IPC_COMPRESSION=none`, `OTLP_MMAP_OTAP_GRPC_COMPRESSION=zstd` — or `otap_grpc: { ipc_compression: none, grpc_compression: zstd }` in YAML) whenever your downstream OpenTelemetry Collector enables the `otelarrow` receiver. Single-pass `zstd` on the gRPC stream avoids double compression and minimizes collector CPU and memory.
  - For standard OTLP/gRPC backends, use `OTLP_MMAP_EXPORT_PROTOCOL=otlp` with `OTEL_EXPORTER_OTLP_COMPRESSION=gzip` (or `otlp_grpc: { compression: gzip }` in YAML).
- **Concurrency & connection pooling**:
  - For per-node DaemonSets, set `OTLP_MMAP_EXPORT_CONCURRENCY=4` (or `8` on high-core nodes) and `OTLP_MMAP_EXPORT_CONNECTIONS=0` (`export.concurrency` / `export.connections` in YAML; `0` automatically matches concurrency so each worker gets its own HTTP/2 channel and OTAP stream session).
- **Queue depth & backpressure**:
  - `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP` / `policies.<name>.queue_cap` (default `64`; lower to `24` under tight collector memory limits) bounds in-flight memory per watched `.otlp` file.
  - Set `OTLP_MMAP_EXPORT_BACKPRESSURE=block` (or `export_backpressure: block` on a named policy) when pairing with lossless (`block` or `block_timeout`) SDKs. Blocking pauses only the saturated file's drain loop and propagates backpressure into that pod's ring buffer without slowing down sibling pods.
- **Multi-tenant safety**:
  - Enable `OTLP_MMAP_WATCH_SUBDIRS=true`, `OTLP_MMAP_MAX_FILES_PER_SUBDIR=4`, `OTLP_MMAP_FILE_PRIORITY_SCOPE=pod`, and `OTLP_MMAP_SIGBUS_GUARD=true` (all enabled by default in the Helm chart and Kustomize manifests).

---

## Configuration Surfaces

SDK overflow and load-shedding settings are configured via environment variables (`OTLP_MMAP_*`) or programmatic SDK configuration at startup. `otlp-mmap-collector` is configured via OpenTelemetry Declarative Configuration (`file_format: "1.0"`) YAML (`--config` / `OTEL_CONFIG_FILE`), or via environment variables (`OTLP_MMAP_*` and `OTEL_EXPORTER_OTLP_*`) interpolated into its embedded default configuration. See:

- [Configuration & Tuning](configuration-and-tuning.md) for the complete SDK sizing preset table, volume sizing formula, environment variable reference, collector resource/view/filter policies, and security checklist.
- [Deploying the Collector](deploying-the-collector.md) for the embedded default YAML, full declarative configuration example, and environment variable reference.
