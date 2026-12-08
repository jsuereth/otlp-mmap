# Getting Started

This guide walks you through running OTLP-MMAP locally and then wiring it into your own service.

## Prerequisites

- Docker and Docker Compose (for the local demo)
- A local Linux environment or container runtime with a memory-backed directory (such as `tmpfs` or a Kubernetes memory volume)

---

## Step 1: Run the local demo

The fastest way to see OTLP-MMAP in action is the multi-language Docker Compose demo. It starts:

1. Sample services written in Rust, Java, Go, Python, and Node.js writing traces, metrics, and logs into a shared memory volume.
2. One `otlp-mmap-collector` container reading those shared memory files and exporting standard OTLP/gRPC.
3. A standard OpenTelemetry Collector receiving the exported telemetry.

From the repository root:

```bash
docker compose -f demos/docker-compose.yml up --build
```

You will see each sample service finish emitting telemetry and the OpenTelemetry Collector log the received spans, metrics, and log records.

When you are done, stop and remove the containers and volumes:

```bash
docker compose -f demos/docker-compose.yml down -v
```

---

## Step 2: Compare against a traditional OpenTelemetry SDK

If you want to measure the CPU, memory, latency, and throughput difference on your own machine using real HTTP services, run the side-by-side comparison benchmark:

```bash
./demos/vs-pure-sdk/run_comparison.sh
```

This runs identical HTTP servers (Java, Go, Python, and Node.js) one at a time with a traditional OpenTelemetry SDK and with OTLP-MMAP, and prints a summary of throughput, latency, CPU, RAM, and delivery counts.

---

## Step 3: Adopt OTLP-MMAP in your own service

Adopting OTLP-MMAP in an existing OpenTelemetry-instrumented service takes three steps:

1. **Mount a shared memory directory** accessible to both your application and `otlp-mmap-collector` (for example `/otlp/export`).
2. **Run `otlp-mmap-collector`** pointed at that directory and at your existing OpenTelemetry Collector or backend endpoint (`OTEL_EXPORTER_OTLP_ENDPOINT`). See [Deploying the Collector](deploying-the-collector.md).
3. **Swap your OpenTelemetry SDK initialization** to use the OTLP-MMAP provider for your language, pointed at a unique file inside the shared directory (for example `/otlp/export/my-service.otlp`). Your existing instrumentation code (`Tracer`, `Meter`, `Logger`) stays the same!

Pick your language guide to get started:
- [Java](sdks/java.md)
- [Go](sdks/go.md)
- [Python](sdks/python.md)
- [Node.js / TypeScript](sdks/nodejs.md)
- [Rust](sdks/rust.md)
