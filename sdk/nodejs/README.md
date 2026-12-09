# OTLP-MMAP Node.js SDK (`@jsuereth/otlp-mmap`)

Node.js OpenTelemetry SDK for OTLP-MMAP, combining a C++ N-API native addon with a TypeScript OpenTelemetry API wrapper. It writes traces, metrics, and logs to local OS-backed shared memory for collection by `otlp-mmap-collector`.

For usage examples and configuration options, see [the Node.js SDK guide](../../docs/sdks/nodejs.md). For wire format details, see [the protocol specification](../../spec/OTLP_MMAP_SPEC.md).

## Components

- **Native addon (`native/`)**: C++ N-API binding with no protobuf or external C++ library dependencies. Handles `mmap` file creation and lifecycle, lock-free ring buffers (with `worker_threads` attach support), binary dictionary interning, trace/log/metric encoding, and OS wakeups (`futex` on Linux with `AF_UNIX` fallback).
- **TypeScript API (`src/`)**: Implements `@opentelemetry/api` (`TracerProvider`, `Tracer`, `Span`, `MeterProvider`, `Meter`, synchronous and observable instruments) and `@opentelemetry/api-logs` (`LoggerProvider`, `Logger`). Background flush, heartbeat, and observable timers are `.unref()`'d so processes exit cleanly.

## Build, Test & Benchmark

```bash
cd sdk/nodejs
npm install
npm run build
npm test
npm run bench
```

## Docker Demo

```bash
docker build -f sdk/nodejs/Dockerfile -t otlp-mmap-demo-nodejs sdk/nodejs
```
