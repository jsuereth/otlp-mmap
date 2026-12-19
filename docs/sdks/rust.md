# Using OTLP-MMAP with Rust

The Rust SDK writes traces, metrics, and logs to a local shared-memory file for `otlp-mmap-collector` to export, without pulling protobuf or gRPC dependencies into your application crate. Telemetry stays in OS-backed memory so it survives application crashes and buffers through collector restarts.

## Requirements

- Rust 1.100 or newer (2024 edition)
- Linux (or Unix with `mmap` support)

## Add the Dependency

Add `otlp-mmap-sdk` in your `Cargo.toml`:

```toml
[dependencies]
otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", tag = "v0.2.0" }
```

## Initialize and Instrument Your Service

Create one `OtlpMmapSdk` instance at startup and call `flush()` and `shutdown()` before exiting:

```rust
use anyhow::Result;
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SpanKind, SpanStatus};

fn main() -> Result<()> {
    let mmap_file = std::env::var("OTLP_MMAP_FILE")
        .unwrap_or_else(|_| "/otlp/export/my-rust-service.otlp".to_owned());

    // Uses the default Standard (8 MiB) preset
    let cfg = SdkConfig {
        service_name: "my-rust-service".to_owned(),
        ..SdkConfig::default()
    };
    let sdk = OtlpMmapSdk::create(&mmap_file, cfg)?;

    let tracer = sdk.tracer("my-rust-service", "1.0.0")?;
    let meter = sdk.meter("my-rust-service", "1.0.0")?;
    let logger = sdk.logger("my-rust-service", "1.0.0")?;

    let requests = meter.u64_counter("http.server.requests", "Total HTTP requests", "{req}")?;
    let duration = meter.f64_histogram(
        "http.server.duration_ms",
        "Request latency",
        "ms",
        vec![5.0, 10.0, 25.0, 50.0, 100.0],
    )?;

    // Pre-register reused attribute sets once to avoid repeated encoding on hot paths
    let route_attrs = sdk.intern_attribute_set(&[
        ("http.method", AttrValue::from("GET")),
        ("http.route", AttrValue::from("/hello")),
    ])?;

    let span = tracer.start_span(
        "GET /hello",
        SpanKind::Server,
        None,
        &[("http.method", AttrValue::from("GET"))],
    )?;
    let ctx = span.context();

    requests.add_with_attr_set(1, route_attrs)?;
    duration.record_with_attr_set(0.4, route_attrs)?;

    let body = AttrValue::from("Handled /hello");
    logger.emit(
        Some("request.handled"),
        9, // INFO
        Some("INFO"),
        Some(&body),
        Some(ctx),
        &[("http.route", AttrValue::from("/hello"))],
    )?;

    span.end_with_status(SpanStatus::Ok, None)?;

    sdk.flush();
    sdk.shutdown();
    Ok(())
}
```

## Notes

- **Sizing presets**: `SdkConfig::default()` selects the `Standard` (`8 MiB`) preset. To choose another preset (`Edge2MiB`, `HighThroughput32MiB`, or `Extreme128MiB`), pass `SdkConfig::with_preset(SizingPreset::..., "my-rust-service")` (`SizingPreset` is re-exported directly from `otlp_mmap_sdk` on `main`, or imported from `otlp_mmap_core::layout::SizingPreset` in `v0.2.0`).
- Pre-register common attribute combinations with `sdk.intern_attribute_set(...)` and pass the handle to `add_with_attr_set` / `record_with_attr_set` on busy paths.
- See [Configuration & Tuning](../configuration-and-tuning.md) and [Tuning & Load-Shedding](../tuning-and-load-shedding.md) for buffer preset sizing, overflow policies, and shutdown details.
- Full example: [`rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs`](../../rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs).
