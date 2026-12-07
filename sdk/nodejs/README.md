# OTLP-MMAP v2 Node.js SDK (`@opentelemetry/otlp-mmap`)

High-performance Node.js SDK for the **OTLP-MMAP v2** shared-memory binary telemetry protocol (`magic = "OTLPMMP2"`, `version = 2`), built with a zero-protobuf **C++20 N-API** native addon and a strict **TypeScript** OpenTelemetry API wrapper.

## Architecture

- **Native Addon (`native/`)**: Pure C++20 N-API (`<node_api.h>`, zero protobuf dependency, zero external C++ build deps):
  - Full v2 File Header (`256 B`, `INIT -> ACTIVE -> DRAINING -> CLOSED`), 3×64 B Lane Directory (Metrics, Traces, Logs).
  - Lock-free **SPSC byte-stream shard** for the main event loop thread (zero CAS, zero `memset`) with automatic **Aeron MPSC 2-phase negative-length overflow shard** spill and `worker_threads` attach support.
  - Pure binary **Dictionary v2** (`String`, `Resource`, `InstrumentationScope`, `MetricRef` with all 5 aggregation kinds and optional memoized `start_time_unix_nano`, `AttributeSet` interning cache) with dynamic `ftruncate` growth.
  - **Codec `0x01`** (crash-immediate Single-Record Compact Binary for `Measurement`, all 7 `SpanEvent` kinds, and `LogEvent` with recursive TLV depth cap `64`).
  - **Codec `0x02`** (Columnar SoA Metrics micro-batcher with `<= 2 ms` flush bound, intra-batch string deduplication, strict `<= 8 KiB` cap).
  - Linux shared `SYS_futex` wakeup + `AF_UNIX` `SOCK_DGRAM` doorbell fallback.
  - Hard security boundaries (`max_frame_size`, zero dictionary spilling).
- **TypeScript OpenTelemetry API (`src/`)**:
  - Implements `@opentelemetry/api` (`TracerProvider`, `Tracer`, `Span`, `MeterProvider`, `Meter`, Counter/UpDownCounter/Gauge/Histogram + Observable instruments) and `@opentelemetry/api-logs` (`LoggerProvider`, `Logger`).
  - All background flush/heartbeat/observable timers are `.unref()`'d so Node.js exits cleanly.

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
