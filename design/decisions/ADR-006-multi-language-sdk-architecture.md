# ADR-006: Multi-Language SDK & Collector Architecture

- **Status**: Accepted
- **Date**: 2026-12-07
- **Evidence Source**: `perf/baseline` Rank 6 audit; `perf/ipc-prototypes` & `perf/wire-prototypes` Cross-Language Implementability Matrices
- **Specification Reference**: [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md)

---

## Context

OTLP-MMAP v2 must deliver first-class, byte-interoperable SDKs across **5 languages** (Rust, Java, Go, Python, Node.js) feeding a single high-performance Rust `otlp-mmap-collector`.

Auditing v1 (`perf/baseline` Rank 6) exposed critical cross-language pitfalls to avoid in v2:
- **v1 Java/Scala**: Called `channel.map()` **once per ringbuffer slot** (`1,024+` OS VMAs per ring) and `1–2` `channel.map()` syscalls per dictionary operation, allocated a `ByteBuffer` wrapper on every write, spun infinitely when full (`6×` CPU regression), and carried a Scala/sbt dependency barrier for Java users.
- **v1 Python (PyO3)**: `convert_attributes` delegated to `convert_attributes_hashable`, double-allocating and sorting an unused `Vec` on every event, and `MmapTracer.start_span` invoked `secrets.token_bytes()` (OS CSPRNG syscall) for every `trace_id` and `span_id`.
- **Virtual Threads & Goroutines**: Unbounded lightweight threads (Java Loom Virtual Threads, Go goroutines) cannot hold exclusive per-thread SPSC shards without leaking or mutex-locking; they require seamless spillover to the lane's Aeron MPSC overflow shard.

## Decision

Adopt a clean-slate polyglot workspace layout (zero `-v2` suffix clutter on package/crate names, while wire protocol header carries `version = 2` and `magic = b"OTLPMMP2"`):

| Component | Path | Language / Runtime | Ring / Memory Implementation | Codecs & Wakeup |
| :--- | :--- | :--- | :--- | :--- |
| **Rust Core, Collector & SDK** | `rust/crates/{otlp-mmap-core, otlp-mmap-collector, otlp-mmap-sdk}` | Rust 1.100+ | `memmap2` + `AtomicU64`/`AtomicI32` (`AcqRel`); `unsafe` strictly isolated to mmap slice access; `#![deny(unsafe_code)]` on all codecs & aggregator. Thread-local SPSC shard lease + MPSC overflow spill. | Codec `0x01` + `0x02` + Dictionary v2; native Linux `SYS_futex` + `AF_UNIX` `SOCK_DGRAM` fallback. |
| **Java SDK** | `sdk/java/` | **Pure Java 22+** (JDK 25/27 FFM API, **zero Scala**, zero protobuf) | **Single** `FileChannel.map()` → `MemorySegment` + `asSlice` (1 VMA per file, eliminating v1's thousands of VMAs!). `VarHandle.getAcquire`/`setRelease`/`compareAndSet` + `ValueLayout.JAVA_LONG_UNALIGNED` (LE). Platform threads may lease SPSC shards (`ThreadLocal`); **Virtual Threads** (`Thread.isVirtual()`) write directly to the Aeron MPSC overflow shard. | Zero-GC `0x01` writer (+ optional `0x02` Metrics batcher); FFM `Linker.downcallHandle` to `syscall(SYS_futex)` on Linux or `AF_UNIX` doorbell fallback. |
| **Go SDK** | `sdk/go/` | Go 1.27+ (zero cgo!) | `golang.org/x/sys/unix.Mmap` + `sync/atomic` (`Uint64`/`Int32`) + `encoding/binary.LittleEndian` zero-alloc slice writes. Goroutines write to Aeron MPSC overflow shard (or `sync.Pool`-leased SPSC shard pool without pinning `M`). | Codec `0x01` + optional `0x02` Metrics; `unix.Syscall6(unix.SYS_FUTEX, ...)` for `FUTEX_WAKE` (non-blocking) + `net.Dial("unixgram")` fallback. |
| **Python SDK** | `rust/crates/otlp-mmap-pybindings` + `sdk/python/` | Python 3.13/3.14 + PyO3 | Thin PyO3 native extension directly over `otlp-mmap-core` (releases GIL during ring writes/flushes, direct zero-double-alloc attribute conversion, fast thread-local PRNG for trace/span IDs instead of per-span `secrets.token_bytes`). | Full Codec `0x01` + `0x02` + `AttributeSet` + Linux `futex` inherited directly from Rust `otlp-mmap-core`. |
| **Node.js SDK** | `sdk/nodejs/` | Node.js 24+ (C++20 N-API native addon + TypeScript OpenTelemetry API) | C++20 `mmap()` + `std::atomic_ref<uint64_t>`/`int32_t` (`memory_order_acq_rel`) inside a clean N-API addon (`node-addon-api`), exposing standard `@opentelemetry/api` `TracerProvider`, `MeterProvider`, and `LoggerProvider` in TypeScript. | Codec `0x01` + `0x02` Metrics batcher in C++20; direct `syscall(SYS_futex)` on Linux + `AF_UNIX` fallback. |

### Shared Interoperability Contract

1. Every SDK MUST implement the exact binary specification in [`spec/OTLP_MMAP_SPEC.md`](../../spec/OTLP_MMAP_SPEC.md) with zero protobuf dependency.
2. Every SDK MUST include unit tests asserting **byte-for-byte identity** against all relevant vectors in [`spec/CONFORMANCE_VECTORS.md`](../../spec/CONFORMANCE_VECTORS.md).
3. Every SDK MUST expose standard idiomatic OpenTelemetry API hooks (`TracerProvider`, `MeterProvider`, `LoggerProvider`) and pass the shared Docker/Kubernetes E2E suite against the Rust `otlp-mmap-collector`.

## Consequences

- **Positive**: Eliminates Scala and protobuf friction across the entire polyglot surface; eliminates v1 Java VMA exhaustion and Python per-event double-allocation/CSPRNG syscalls; supports Java Virtual Threads, Go goroutines, and Node.js single-threaded event loops cleanly without lock contention.
- **Negative**: Maintaining 4 native wire encoders (Rust/PyO3, Java FFM, Go, C++20 N-API) requires strict adherence to [`CONFORMANCE_VECTORS.md`](../../spec/CONFORMANCE_VECTORS.md) and automated cross-language CI tests.
