# OTLP-MMAP User Guide

OTLP-MMAP is an OpenTelemetry SDK suite (Rust, Java, Go, Python, and Node.js) and local collector (`otlp-mmap-collector`) that transfers traces, metrics, and logs through a shared memory-mapped file instead of over the network from inside your application.

Your service writes telemetry directly into a fixed-size file in shared memory. A local `otlp-mmap-collector` process running alongside it reads that file, aggregates metrics, and exports OTLP/gRPC or OTAP (Apache Arrow) telemetry to your OpenTelemetry Collector or backend.

## Why use OTLP-MMAP?

- **Fast application writes**: Telemetry writes go straight to shared memory instead of competing with request handling for serialization and network I/O.
- **Telemetry survives process crashes**: Because records are written into OS-backed shared memory, traces and logs emitted right before a crash or OOM kill remain in memory like a flight recorder and are still exported after the process exits.
- **Buffers through collector restarts**: If the local collector restarts or the downstream network stalls, the fixed-size shared buffer absorbs traffic without growing your application's heap or blocking requests.
- **Moves export work out of your service**: Metric aggregation, OTLP or OTAP encoding, compression, retries, and gRPC networking run in the separate `otlp-mmap-collector` process rather than inside your application.

## When is it a good fit?

OTLP-MMAP works best when:
- Your service runs on Linux (containers, Kubernetes pods, or VMs) and can share a local memory-backed directory with a co-located `otlp-mmap-collector` sidecar or host process.
- You want lower application CPU and memory overhead, lower tail latency, or better telemetry survival across crashes than an in-process OTLP exporter provides.

Stick with a standard OTLP/gRPC or OTLP/HTTP exporter if you cannot run a local sidecar or agent on the same machine (for example, serverless functions without sidecar support, or browser and mobile clients).

## Guides

- [Getting Started](getting-started.md) — Run the local demo and wire OTLP-MMAP into a service.
- [Deploying the Collector](deploying-the-collector.md) — Run `otlp-mmap-collector` in Kubernetes, Docker Compose, or on a Linux host.
- [Collector Downstream Authentication](collector-authentication.md) — Choose and configure mTLS, static headers, reloadable bearer token files, and OAuth 2.0 / RFC 8693 STS token exchange for downstream OTLP/OTAP export.
- [Collector Self-Observability Metrics](telemetry/otlp-mmap/metrics.md) — Prometheus metrics and attribute reference generated from the OpenTelemetry semantic convention registry (also published as a [live interactive HTML reference](https://jsuereth.github.io/otlp-mmap/telemetry/)).
- [Kubernetes Deployment Guide](kubernetes-deployment.md) — Compare and deploy **Native Sidecars** vs. **Per-Node DaemonSet + CSI Ephemeral Shared Memory** (Helm & Kustomize).
- [Configuration & Tuning](configuration-and-tuning.md) — Choose a buffer preset, size shared memory volumes, configure SDK environment variables, and apply production security settings.
- [Tuning & Load-Shedding](tuning-and-load-shedding.md) — Recommended production profiles, SDK overflow policies (`drop`, `block_timeout`, `block`), multi-file priority channels, and collector backpressure and load-shedding tuning.
- [SDK Conformance](sdk-conformance.md) — Cross-language OpenTelemetry specification conformance matrix, upstream reference SDK quirks, and links to interactive diff reports.
- Language SDKs:
  - [Rust](sdks/rust.md)
  - [Java](sdks/java.md)
  - [Go](sdks/go.md)
  - [Python](sdks/python.md)
  - [Node.js / TypeScript](sdks/nodejs.md)
