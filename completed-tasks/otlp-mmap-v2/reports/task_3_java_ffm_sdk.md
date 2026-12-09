# Task Report: Phase 3 (Tasks 3.1–3.2) - Pure Java 25 FFM SDK

## 📋 Metadata
- **Status**: Completed & Verified
- **Target Files**: `sdk/java/pom.xml`, `sdk/java/src/main/java/io/opentelemetry/mmap/`, `sdk/java/src/test/java/io/opentelemetry/mmap/`, `sdk/java/Dockerfile`

## 🛠️ Implementation Summary
- Built pure Java 25 FFM SDK (`sdk/java/`, zero Scala, zero protobuf runtime dependencies; runtime deps strictly `io.opentelemetry:opentelemetry-api:1.49.0` + `opentelemetry-context`).
- Implemented single-`FileChannel.map` `MemorySegment` transport using aligned `VarHandle` (`Acquire`/`Release`/`CAS`) and `ValueLayout.*_UNALIGNED` little-endian access, `ThreadLocal` SPSC shards for platform threads with automatic Aeron MPSC routing for Virtual Threads (`Thread.isVirtual()`), `S=0`, or full-shard spill, Linux FFM `SYS_futex` + `AF_UNIX` `SOCK_DGRAM` wakeup, pure binary Dictionary v2 with dynamic growth, Codec `0x01`, and bounded Codec `0x02` `MetricsBatcher` (`<= 2 ms` daemon flush + shutdown hook).
- Provided idiomatic OpenTelemetry Java `MmapOpenTelemetry` (`TracerProvider`, `MeterProvider`, `LoggerProvider`), `MmapDemoApp`, `MmapBenchmark`, and multi-stage `sdk/java/Dockerfile` (`maven:3.9-eclipse-temurin-25` -> `eclipse-temurin:25-jre`, UID `10001`, `-XX:-UsePerfData`).

## 🧪 Verification & QA Results
- **Compilation & Linting (`mvn -B test`, `-Xlint:all -Werror`)**: Zero warnings, zero errors
- **Test Suite (`mvn -B test` in `maven:3.9-eclipse-temurin-25`)**: **25 passed, 0 failed** (including all 20/20 hex vectors in `spec/CONFORMANCE_VECTORS.md` byte-for-byte, prefix-truncation safety, 64-Virtual-Thread MPSC stress with `claimed_spsc_mask == 0`, 8-platform-thread stress, tombstone recovery, security drop counters, and OTel API round-trip)
- **Benchmarks (`MmapBenchmark`, Java 25, `N = 1,000,000`)**:
  - Raw SPSC Codec `0x01` Measurement (`attr_set_ref`): **9.20M ops/s** (108.7 ns/op), **0.0 B/op**
  - Raw Aeron MPSC Codec `0x01` Measurement (`S=0`): **7.61M ops/s** (131.4 ns/op), **0.0 B/op**
  - OTel API `LongCounter.add` (Codec `0x01` direct): **7.27M ops/s** (137.5 ns/op), **0.0 B/op**
  - OTel API `LongCounter.add` (Codec `0x02` SoA): **4.02M ops/s** (248.7 ns/op), 52.2 B/op
  - OTel API `LogRecord.emit` (Codec `0x01`): **2.13M ops/s** (469.5 ns/op)
  - OTel API `Span` start+end (Codec `0x01`): **875k spans/s** (1.75M events/s)
  - Virtual Threads (16 VT -> MPSC `0x01`): **1.38M ops/s**
- **Live Container E2E**: Passed 5-language Docker `interop` (`50/100/100/50`), Docker `sigkill` 0-loss durability (exit 137, `50/50` spans+logs), and live k3s Kubernetes native-sidecar E2E (`demo-java` `50/100/100/50` PASS).
