# Using OTLP-MMAP with Rust

The Rust SDK implements the official OpenTelemetry Rust API (`opentelemetry 0.33.1`) traits—`TracerProvider`, `MeterProvider`, and `LoggerProvider`—and writes telemetry to a local shared-memory file for `otlp-mmap-collector` to export, without pulling protobuf or gRPC dependencies into your application crate. Telemetry stays in OS-backed memory so it survives application crashes and buffers through collector restarts.

## Requirements

- Rust 1.100 or newer (2024 edition)
- Linux (or Unix with `mmap` support)

## Add the Dependencies

Add `opentelemetry` and `otlp-mmap-sdk` in your `Cargo.toml`:

```toml
[dependencies]
opentelemetry = { version = "0.33.1", default-features = false, features = ["trace", "metrics", "logs"] }
otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
```

## Initialize and Instrument Your Service (Standard OpenTelemetry API)

Build a single [`OtlpMmapProvider`](../../rust/crates/otlp-mmap-sdk/src/otel/mod.rs) at startup using `OtlpMmapProvider::builder()`, instrument your service with standard `opentelemetry` traits, and call `flush()` and `shutdown()` before exiting.

`OtlpMmapProvider` implements `TracerProvider`, `MeterProvider`, and `LoggerProvider` directly, and also exposes scoped per-signal handles (`OtlpMmapTracerProvider`, `OtlpMmapMeterProvider`, and `OtlpMmapLoggerProvider`) via `tracer_provider()`, `meter_provider()`, and `logger_provider()` for global registration or dependency injection:

```rust
use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{SpanKind, Status, TraceContextExt, Tracer, TracerProvider};
use opentelemetry::{KeyValue, global};
use otlp_mmap_sdk::SizingPreset;
use otlp_mmap_sdk::otel::OtlpMmapProvider;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mmap_file = std::env::var("OTLP_MMAP_FILE")
        .unwrap_or_else(|_| "/otlp/export/my-rust-service.otlp".to_owned());

    // Presets: Edge2MiB, Standard8MiB (default), HighThroughput32MiB, Extreme128MiB
    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Standard8MiB)
        .with_service_name("my-rust-service")
        .build(&mmap_file)?;

    // Optional: register globally so libraries using opentelemetry::global pick it up
    global::set_tracer_provider(provider.tracer_provider());
    global::set_meter_provider(provider.meter_provider());

    let tracer = provider.tracer("my-rust-service");
    let meter = provider.meter("my-rust-service");
    let logger = provider.logger("my-rust-service");

    let requests = meter
        .u64_counter("http.server.requests")
        .with_description("Total HTTP requests")
        .with_unit("{request}")
        .build();
    let duration = meter
        .f64_histogram("http.server.duration_ms")
        .with_description("Request latency")
        .with_unit("ms")
        .with_boundaries(vec![5.0, 10.0, 25.0, 50.0, 100.0])
        .build();

    let route_attrs = [
        KeyValue::new("http.method", "GET"),
        KeyValue::new("http.route", "/hello"),
    ];

    let span_builder = tracer
        .span_builder("GET /hello")
        .with_kind(SpanKind::Server)
        .with_attributes(route_attrs.clone());

    tracer.in_span_with_builder(span_builder, |cx| {
        // Active span context is automatically captured for metric exemplars and log correlation
        requests.add(1, &route_attrs);
        duration.record(0.4, &route_attrs);

        let mut record = logger.create_log_record();
        record.set_event_name("request.handled");
        record.set_severity_number(Severity::Info);
        record.set_severity_text("INFO");
        record.set_body(AnyValue::from("Handled /hello"));
        record.add_attribute("http.route", "/hello");
        logger.emit(record);

        cx.span().set_status(Status::Ok);
    });

    provider.flush();
    provider.shutdown();
    Ok(())
}
```

### Resource Configuration & Asynchronous Instruments

- **Resource defaults & environment variables**: Both `OtlpMmapProvider` and `OtlpMmapSdk` populate `telemetry.sdk.name`, `telemetry.sdk.language`, `telemetry.sdk.version`, and a default `service.name`, and honor `OTEL_RESOURCE_ATTRIBUTES` and `OTEL_SERVICE_NAME` using standard OpenTelemetry precedence. Add custom attributes with `.with_resource_attribute(KeyValue::new(...))`, `.with_resource_attributes(...)`, `.with_resource_schema_url(...)`, or `.with_entity_ref(EntityRefConfig { ... })`.
- **Asynchronous (observable) instruments**: All standard `opentelemetry::metrics` observable instruments (`u64_observable_counter`, `f64_observable_counter`, `i64_observable_up_down_counter`, `f64_observable_up_down_counter`, `u64_observable_gauge`, `i64_observable_gauge`, and `f64_observable_gauge`) are collected on a background thread every `1s` by default, plus once on `flush()` and `shutdown()`. Customize the interval with `.with_observable_interval(Duration)` (or pass `Duration::ZERO` to collect only on `flush()` and `shutdown()`).

## Direct Zero-Allocation Hot-Path API (`OtlpMmapSdk`)

For ultra-low-latency paths where you want to pre-register metric attribute sets once and avoid repeated attribute lookup on every call, `otlp-mmap-sdk` also exposes a lower-level direct API via `OtlpMmapSdk`:

```rust
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SizingPreset};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mmap_file = std::env::var("OTLP_MMAP_FILE")
        .unwrap_or_else(|_| "/otlp/export/my-rust-service.otlp".to_owned());

    let cfg = SdkConfig::with_preset(SizingPreset::Standard8MiB, "my-rust-service");
    let sdk = OtlpMmapSdk::create(&mmap_file, cfg)?;

    let meter = sdk.meter("my-rust-service", "1.0.0")?;
    let requests = meter.u64_counter("http.server.requests", "Total HTTP requests", "{request}")?;
    let duration = meter.f64_histogram(
        "http.server.duration_ms",
        "Request latency",
        "ms",
        vec![5.0, 10.0, 25.0, 50.0, 100.0],
    )?;

    // Intern common attribute combinations once and reuse the handle on busy paths
    let route_attrs = sdk.intern_attribute_set(&[
        ("http.method", AttrValue::from("GET")),
        ("http.route", AttrValue::from("/hello")),
    ])?;

    requests.add_with_attr_set(1, route_attrs)?;
    duration.record_with_attr_set(0.4, route_attrs)?;

    sdk.flush();
    sdk.shutdown();
    Ok(())
}
```

## Notes

- **Sizing presets**: `SizingPreset` is re-exported directly from `otlp_mmap_sdk` (`Edge2MiB`, `Standard8MiB`, `HighThroughput32MiB`, `Extreme128MiB`; default `Standard8MiB`).
- **Overflow configuration**: Pass `.with_overflow_config(OverflowConfig { ... })` on `OtlpMmapProviderBuilder` (or set `SdkConfig.overflow_config`) to override the default environment-driven overflow policy.
- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full examples: [`rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs`](../../rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs) and [`tests/equivalence/runners/rust/src/harness/mmap.rs`](../../tests/equivalence/runners/rust/src/harness/mmap.rs).
