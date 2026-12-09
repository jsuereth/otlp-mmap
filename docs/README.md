# OTLP-MMAP User Guide

OTLP-MMAP is an OpenTelemetry SDK and local collector that sends traces, metrics, and logs through a **shared memory-mapped file** instead of sending them over a network connection from inside your application.

Instead of your service spending CPU and memory on batching, metric aggregation, serialization, retries, and gRPC networking, your service writes telemetry directly into a fixed-size file in memory. A lightweight local `otlp-mmap-collector` running next to your service reads that file and forwards standard OTLP telemetry to your OpenTelemetry Collector or backend.

## Why use it with your service?

- **Keep telemetry when your service crashes**: Because telemetry is written into shared memory managed by the operating system, traces and logs written right before an unexpected crash or out-of-memory kill are still picked up and exported after the process exits.
- **Keep your service fast and lean**: Heavy work—metric aggregation, encoding, compression, retries, and network I/O—moves out of your application process into a tiny shared sidecar.
- **Absorb collector restarts without blocking your app**: If your telemetry collector restarts or the network hiccups, the fixed-size memory buffer absorbs traffic without growing your application's heap or slowing down requests.

## When is it a good fit?

OTLP-MMAP works best when:
- Your service runs on Linux (containers, Kubernetes pods, or VMs) and can share a local memory-backed directory with a co-located `otlp-mmap-collector` sidecar or host agent.
- You want lower tail latency, lower application memory usage, or better crash forensics than a traditional in-process OTLP exporter.

Stick with a traditional OTLP/gRPC or OTLP/HTTP exporter if you cannot run a local sidecar or agent on the same machine (for example, serverless functions with no sidecar support, or browser/mobile clients).

## Documentation Map

- **[Getting Started](getting-started.md)** — Run the local demo in a couple of minutes and see telemetry flow end-to-end.
- **[Deploying the Collector](deploying-the-collector.md)** — Run `otlp-mmap-collector` next to your services in Kubernetes, Docker Compose, or on a host.
- **[Configuration & Tuning](configuration-and-tuning.md)** — Pick a buffer size, size your shared memory volume, and apply production security best practices.
- **Language Guides** — Add OTLP-MMAP to your service:
  - [Java](sdks/java.md)
  - [Go](sdks/go.md)
  - [Python](sdks/python.md)
  - [Node.js / TypeScript](sdks/nodejs.md)
  - [Rust](sdks/rust.md)
