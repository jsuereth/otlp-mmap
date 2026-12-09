# Getting Started

This guide walks through running the local OTLP-MMAP demo and adopting OTLP-MMAP in your own service.

## Prerequisites

- Docker and Docker Compose (for the local demo)
- A Linux environment or container runtime with a memory-backed directory (such as `tmpfs` or a Kubernetes memory-backed `emptyDir`)

## 1. Run the local demo

From the repository root, start the multi-language Docker Compose demo:

```bash
docker compose -f demos/docker-compose.yml up --build
```

This starts:
1. Sample services in Rust, Java, Go, Python, and Node.js writing traces, metrics, and logs to a shared `tmpfs` volume.
2. One `otlp-mmap-collector` container reading those files and exporting OTLP/gRPC.
3. A standard OpenTelemetry Collector receiving and logging the exported telemetry.

When finished, stop and remove the containers and volumes:

```bash
docker compose -f demos/docker-compose.yml down -v
```

## 2. Adopt OTLP-MMAP in your service

Switching an existing OpenTelemetry-instrumented service to OTLP-MMAP takes three steps:

1. **Mount a shared memory directory** accessible to both your service and `otlp-mmap-collector` (for example `/otlp/export`).
2. **Run `otlp-mmap-collector`** pointed at that directory and your existing OpenTelemetry Collector or backend (`OTEL_EXPORTER_OTLP_ENDPOINT`). See [Deploying the Collector](deploying-the-collector.md).
3. **Swap your SDK initialization** to use the OTLP-MMAP provider for your language, writing to a unique file inside the shared directory (for example `/otlp/export/my-service.otlp`). Your existing `Tracer`, `Meter`, and `Logger` instrumentation stays the same.

Choose your language guide:
- [Rust](sdks/rust.md)
- [Java](sdks/java.md)
- [Go](sdks/go.md)
- [Python](sdks/python.md)
- [Node.js / TypeScript](sdks/nodejs.md)

## Optional: Compare against a traditional OpenTelemetry SDK

To compare CPU, memory, latency, and throughput on your own machine with real HTTP services, run:

```bash
./demos/vs-pure-sdk/run_comparison.sh
```

The script runs identical HTTP servers in Java, Go, Python, and Node.js one at a time with a traditional OpenTelemetry SDK and with OTLP-MMAP, then prints a summary of throughput, latency, CPU, RAM, and delivery counts.
