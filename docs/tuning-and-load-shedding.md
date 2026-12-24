# Tuning & Load-Shedding Guide

Under normal traffic, `otlp-mmap-collector` drains shared memory faster than your application writes to it, so telemetry flows out with zero drops and no waiting.

When traffic spikes, the collector restarts, or your downstream backend slows down, a fixed-size shared-memory ring buffer can fill up. OTLP-MMAP lets you choose—via a named overflow profile, per signal (`metrics`, `traces`, `logs`), or per `.otlp` file—how your application handles a full ring buffer, while `otlp-mmap-collector` enforces per-file priority, backpressure, and per-lane load-shedding policies.

> **Out-of-the-Box Default (`Production` Profile)**: Every SDK defaults to the **`Standard` (`8 MiB`)** buffer preset and the **`Production`** overflow profile: bounded **`block_timeout` (`2 ms`)** on **metrics** and **traces** (absorbing brief micro-bursts and collector flush jitter while failing open immediately if no collector is attached or the collector heartbeat goes stale) and non-blocking **`drop`** on **logs** *(chunked `overwrite` / drop-oldest is planned for logs so the most recent diagnostic logs survive sustained spikes)*.

---

## Understanding Overflow Policies & Named Profiles

### Named Overflow Profiles (`OTLP_MMAP_OVERFLOW_PROFILE`)

Select a profile via `OTLP_MMAP_OVERFLOW_PROFILE` or programmatically via `OverflowConfig`:

| Profile | `metrics` Lane | `traces` Lane | `logs` Lane | `timeout_ms` | `dead_collector_ms` | Best For |
| :--- | :--- | :--- | :--- | ---: | ---: | :--- |
| **`production`** *(Default)* | `block_timeout` | `block_timeout` | `drop` *(chunked `overwrite` planned)* | `2` | `5000` | Most production APIs and microservices: absorbs transient bursts with bounded `<= 2 ms` tail latency on metrics/traces and never blocks on logs. |
| **`critical`** | `block` | `block` | `block` | `2` | `5000` *(set `0` for strict batch/audit)* | Lossless audit, billing, compliance, and capacity benchmarks where zero loss outweighs request pacing. |

For latency-critical edge or trading paths where telemetry must never wait even `2 ms`, explicitly opt into non-blocking tail-drop across all three lanes with `OTLP_MMAP_OVERFLOW_POLICY=drop` (or `OverflowConfig::drop_all()` / `OverflowConfig.dropAll()`).

### Producer Overflow Policies

Each signal lane (`metrics`, `traces`, `logs`) supports one transport overflow policy, configurable globally via `OTLP_MMAP_OVERFLOW_POLICY` or individually via `OTLP_MMAP_{METRICS,TRACES,LOGS}_OVERFLOW_POLICY` (explicit policy settings cleanly override `OTLP_MMAP_OVERFLOW_PROFILE`):

- **`block_timeout`** *(default on metrics & traces)*: Waits up to `OTLP_MMAP_OVERFLOW_TIMEOUT_MS` (default `2 ms`) for `otlp-mmap-collector` to free ring space before failing open to drop. Absorbs short bursts and collector flush jitter while bounding tail latency.
- **`drop`** *(drop-newest / tail-drop; default on logs)*: Never blocks application threads. Once a ring buffer reaches 100% full, incoming records are dropped immediately and drop counters increment.
- **`block`** *(default in `Critical` profile)*: Waits for collector drain space so telemetry is delivered with **0% loss**. Guarded by `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS` (default `5000 ms`): if no collector is attached (`collector_pid == 0`) or the collector stops heartbeating longer than the threshold, the SDK fails open immediately to drop so a missing or dead collector never deadlocks your service (set to `0` in batch or compliance jobs that should wait indefinitely).
- **`overwrite`** *(drop-oldest / head-evict, planned for logs)*: Evicts the oldest unread chunk on per-thread SPSC shards to preserve the newest records without blocking application threads.

> **Important Sizing Caveat for `overwrite` (MPSC `drop` Fallback)**: Lock-free `overwrite` operates strictly on per-thread SPSC shards—the shared Aeron MPSC overflow shard always falls back to **`drop`** (drop-newest) when full. Even when a lane is configured for `overwrite`, records can still be tail-dropped if the number of concurrent active writer threads exceeds `num_spsc_shards` (or when `num_spsc_shards == 0`, such as in the `Edge` `2 MiB` preset) and writes spill onto MPSC. Size `num_spsc_shards` (or pick a sizing preset such as `Standard`, `HighThroughput`, or `Extreme`) to match your peak concurrent writer threads.

Per-signal policies apply uniformly to all records on that lane within a single `.otlp` file. When a service needs mixed policies within the same signal—for example, lossless audit logs alongside droppable debug logs—open separate `.otlp` files with [Multi-File Priority Isolation](#4-multi-file-priority-isolation).

---

## Recommended Deployment Profiles

Start with **Profile 1 (`Production` — Out-of-the-Box SDK Default)** for typical production APIs and microservices, then adjust if your workload requires strict lossless delivery or zero-wait tail-drop.

### 1. Production Service *(Out-of-the-Box SDK Default)*

Absorbs brief micro-bursts (`<= 2 ms`) on metrics and traces with bounded tail latency, never blocks on logs, fails open immediately if the collector is absent or down, and pairs cleanly with collector-side per-lane load-shedding policies under downstream queue pressure.

- **SDK settings** *(built-in defaults)*:
  - Buffer preset: `Standard` (`8 MiB`) or `HighThroughput` (`32 MiB`)
  - `OTLP_MMAP_OVERFLOW_PROFILE=production` (`metrics=block_timeout`, `traces=block_timeout`, `logs=drop`)
  - `OTLP_MMAP_OVERFLOW_TIMEOUT_MS=2`
  - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000`
- **Collector settings** *(via declarative YAML or environment variables in the default configuration)*:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap` *(or `otlp` if your backend does not support `otelarrow`)*
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`
  - `OTLP_MMAP_PRIORITY_SIGNALS=metrics` *(optional when using a single `.otlp` file per service)*
  - In declarative YAML (`distribution.otlp_mmap.policies`), configure `lanes.logs` (`backpressure: shed`, `shed_watermark_pct: 75`, `min_severity: warn`) and `lanes.traces` (`backpressure: shed`, `shed_watermark_pct: 75`, `trace_sample_rate: 0.1`) to shed low-priority traffic under collector queue pressure.

### 2. Critical / Lossless / Audit Pipeline (`OTLP_MMAP_OVERFLOW_PROFILE=critical`)

Best for billing, compliance, audit streams, or offline batch jobs where zero telemetry loss matters more than request pacing.

- **SDK settings**:
  - Buffer preset: `HighThroughput` (`32 MiB`) or `Extreme` (`128 MiB`)
  - `OTLP_MMAP_OVERFLOW_PROFILE=critical` (`block` on all 3 lanes)
  - `OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS=5000` *(or `0` to wait indefinitely in batch jobs)*
- **Collector settings**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=block`
  - `OTLP_MMAP_EXPORT_CONCURRENCY=8`
  - `OTLP_MMAP_EXPORT_CONNECTIONS=0`
  - `OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP=24`

### 3. Ultra-Low-Latency Microservice (`OTLP_MMAP_OVERFLOW_POLICY=drop`)

Best for latency-critical edge or trading APIs where observability must never introduce even a `2 ms` bounded wait on request threads.

- **SDK settings**:
  - Buffer preset: `Standard` (`8 MiB`)
  - `OTLP_MMAP_OVERFLOW_POLICY=drop` *(or `OverflowConfig::drop_all()` / `OverflowConfig.dropAll()`)*
- **Collector settings**:
  - `OTLP_MMAP_EXPORT_PROTOCOL=otap`
  - `OTLP_MMAP_EXPORT_BACKPRESSURE=drop`

### 4. Multi-File Priority Isolation

Best for services that emit both high-volume operational telemetry and strict zero-loss audit logs or head-sampled traces. Open two `.otlp` files inside the same pod shared-memory directory:

- `audit.otlp`: configured as high-priority with the `Critical` profile (`block` overflow policy, requesting blocking backpressure from the collector).
- `app.otlp`: configured as normal priority with the `Production` profile or explicit `drop`.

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
| **`drop`** / `drop` *(explicit `drop_all`)* | **113,365** | `48.87% / 35.84% / 0.00%` | `3.12 ms` | `3.10 ms` | Zero app stalls; tail-drops once the ring reaches 100% full. |
| **`block_timeout` (`5 ms`)** / `block` | **83,489** | `0.55% / 0.00% / 0.00%` | `18.59 ms` | `11.10 ms` | Absorbs transient bursts and flush jitter with bounded tail latency; fails open on sustained overload or collector outage. |
| **`block`** / `block` *(`Critical`, Standard 8 MiB)* | **87,553** | **`0.00% / 0.00% / 0.00%`** | `14.39 ms` | `4.59 ms` | Lossless end-to-end; paces producer writes to match collector drain rate (fails open after `dead_collector_ms`). |
| **`block`** / `block` *(`Critical`, `HighThroughput 32 MiB`, `c=8`)* | **89,818** | **`0.00% / 0.00% / 0.00%`** | **`5.14 ms`** | **`3.84 ms`** | Lossless with larger ring absorption and higher export concurrency for low tail latency. |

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

SDK overflow settings are configured via environment variables (`OTLP_MMAP_*`) or programmatic SDK configuration at startup. `otlp-mmap-collector` backpressure and load-shedding policies are configured via OpenTelemetry Declarative Configuration (`file_format: "1.0"`) YAML (`--config` / `OTEL_CONFIG_FILE`), or via environment variables (`OTLP_MMAP_*` and `OTEL_EXPORTER_OTLP_*`) interpolated into its embedded default configuration. See:

- [Configuration & Tuning](configuration-and-tuning.md) for the complete SDK sizing preset table, volume sizing formula, environment variable reference, collector resource/view/filter policies, and security checklist.
- [Deploying the Collector](deploying-the-collector.md) for the embedded default YAML, full declarative configuration example, and environment variable reference.
