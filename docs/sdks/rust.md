# Using OTLP-MMAP with Rust

The Rust SDK writes traces, metrics, and logs directly into shared memory with zero protobuf or gRPC dependencies in your application crate.

## Add the Dependencies

Add `otlp-mmap-sdk` and `otlp-mmap-core` directly from GitHub in your `Cargo.toml`:

```toml
[dependencies]
otlp-mmap-core = { git = "https://github.com/jsuereth/otlp-mmap.git", branch = "main" }
otlp-mmap-sdk = { git = "https://github.com/jsuereth/otlp-mmap.git", branch = "main" }
```

*(Pin to `tag = "v0.2.0"` or a specific `rev = "..."` for reproducible builds.)*

## Initialize and Instrument Your Service

Create one `OtlpMmapSdk` instance at startup and call `flush()` and `shutdown()` before exiting:

```rust
use anyhow::Result;
use otlp_mmap_core::layout::SizingPreset;
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SpanKind, SpanStatus};

fn main() -> Result<()> {
    let mmap_file = std::env::var("OTLP_MMAP_FILE")
        .unwrap_or_else(|_| "/otlp/export/my-rust-service.otlp".to_owned());

    // Pick a preset: Edge2MiB, Standard8MiB, HighThroughput32MiB, or Extreme128MiB
    let cfg = SdkConfig::with_preset(SizingPreset::Standard8MiB, "my-rust-service");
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

    // Pre-register common attribute sets once for zero-allocation hot paths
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

## Full Example

See [`rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs`](../../rust/crates/otlp-mmap-sdk/src/bin/otlp-mmap-rust-demo.rs).
