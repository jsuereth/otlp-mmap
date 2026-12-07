#![deny(unsafe_code)]

//! `otlp-mmap-rust-demo`: Polyglot E2E demo producer honoring the normative
//! Demo Container Contract (`OTLP_MMAP_FILE`, `OTLP_MMAP_DEMO_SERVICE`,
//! `OTLP_MMAP_DEMO_SPANS`, `OTLP_MMAP_DEMO_METRICS`, `OTLP_MMAP_DEMO_LOGS`,
//! `OTLP_MMAP_DEMO_MODE`, `OTLP_MMAP_DEMO_DURATION_SECS`, `OTLP_MMAP_DEMO_READY_FILE`).

use anyhow::Result;
use otlp_mmap_core::layout::SizingPreset;
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SpanKind, SpanStatus};
use std::io::Write;
use std::time::{Duration, Instant};

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() -> Result<()> {
    let mmap_file = env_str("OTLP_MMAP_FILE", "/otlp/export/telemetry.otlp");
    let service_name = env_str("OTLP_MMAP_DEMO_SERVICE", "demo-rust");
    let num_spans = env_usize("OTLP_MMAP_DEMO_SPANS", 50);
    let num_metrics = env_usize("OTLP_MMAP_DEMO_METRICS", 100);
    let num_logs = env_usize("OTLP_MMAP_DEMO_LOGS", 50);
    let mode = env_str("OTLP_MMAP_DEMO_MODE", "normal");
    let duration_secs = env_usize("OTLP_MMAP_DEMO_DURATION_SECS", 10) as u64;
    let ready_file = std::env::var("OTLP_MMAP_DEMO_READY_FILE").ok();

    let cfg = SdkConfig::with_preset(SizingPreset::Standard8MiB, service_name);
    let sdk = OtlpMmapSdk::create(&mmap_file, cfg)?;

    let tracer = sdk.tracer("otlp-mmap-rust-demo", "0.2.0")?;
    let meter = sdk.meter("otlp-mmap-rust-demo", "0.2.0")?;
    let logger = sdk.logger("otlp-mmap-rust-demo", "0.2.0")?;

    let counter = meter.u64_counter("demo.requests", "Total demo requests", "{request}")?;
    let histogram = meter.f64_histogram(
        "demo.latency_ms",
        "Demo request latency",
        "ms",
        vec![5.0, 10.0, 25.0, 50.0, 100.0],
    )?;

    let metric_attr_set = sdk.intern_attribute_set(&[
        ("demo.lang", AttrValue::from("rust")),
        ("http.method", AttrValue::from("GET")),
    ])?;

    match mode.as_str() {
        "sustained" => {
            let start = Instant::now();
            let target = Duration::from_secs(duration_secs);
            let mut count = 0usize;
            while start.elapsed() < target {
                let span_name = format!("span-{count}");
                let span = tracer.start_span(
                    &span_name,
                    SpanKind::Server,
                    None,
                    &[
                        ("demo.lang", AttrValue::from("rust")),
                        ("demo.seq", AttrValue::Int(count as i64)),
                    ],
                )?;
                span.add_event("work.done", &[])?;
                let ctx = span.context();
                span.end_with_status(SpanStatus::Ok, None)?;

                let body = AttrValue::from(format!("hello from rust {count}"));
                logger.emit(
                    Some("demo.log"),
                    9,
                    Some("INFO"),
                    Some(&body),
                    Some(ctx),
                    &[("demo.lang", AttrValue::from("rust"))],
                )?;

                counter.add_with_attr_set(1, metric_attr_set)?;
                histogram.record_with_attr_set(1.0 + (count % 50) as f64, metric_attr_set)?;

                count += 1;
                std::thread::sleep(Duration::from_millis(10));
            }
            sdk.flush();
            sdk.shutdown();
            println!("SUSTAINED_DONE spans={count} metrics={count} logs={count}");
            let _ = std::io::stdout().flush();
        }
        "crash" => {
            for i in 0..num_spans {
                let span_name = format!("span-{i}");
                let span = tracer.start_span(
                    &span_name,
                    SpanKind::Server,
                    None,
                    &[
                        ("demo.lang", AttrValue::from("rust")),
                        ("demo.seq", AttrValue::Int(i as i64)),
                    ],
                )?;
                span.add_event("work.done", &[])?;
                span.end_with_status(SpanStatus::Ok, None)?;
            }
            for i in 0..num_logs {
                let body = AttrValue::from(format!("hello from rust {i}"));
                logger.emit(
                    Some("demo.log"),
                    9,
                    Some("INFO"),
                    Some(&body),
                    None,
                    &[("demo.lang", AttrValue::from("rust"))],
                )?;
            }
            for i in 0..num_metrics {
                counter.add_with_attr_set(1, metric_attr_set)?;
                histogram.record_with_attr_set(1.0 + (i % 50) as f64, metric_attr_set)?;
            }
            // Traces & Logs are already committed in mmap via crash-immediate Codec 0x01;
            // signal E2E runner and wait for SIGKILL WITHOUT calling shutdown()!
            if let Some(rf) = ready_file {
                let _ = std::fs::write(&rf, b"READY_FOR_SIGKILL\n");
            }
            println!("READY_FOR_SIGKILL");
            let _ = std::io::stdout().flush();
            std::thread::sleep(Duration::from_secs(30));
        }
        _ => {
            // normal mode
            for i in 0..num_spans {
                let span_name = format!("span-{i}");
                let span = tracer.start_span(
                    &span_name,
                    SpanKind::Server,
                    None,
                    &[
                        ("demo.lang", AttrValue::from("rust")),
                        ("demo.seq", AttrValue::Int(i as i64)),
                    ],
                )?;
                span.add_event("work.done", &[])?;
                span.end_with_status(SpanStatus::Ok, None)?;
            }
            for i in 0..num_metrics {
                counter.add_with_attr_set(1, metric_attr_set)?;
                histogram.record_with_attr_set(1.0 + (i % 50) as f64, metric_attr_set)?;
            }
            for i in 0..num_logs {
                let body = AttrValue::from(format!("hello from rust {i}"));
                logger.emit(
                    Some("demo.log"),
                    9,
                    Some("INFO"),
                    Some(&body),
                    None,
                    &[("demo.lang", AttrValue::from("rust"))],
                )?;
            }
            sdk.flush();
            sdk.shutdown();
        }
    }

    Ok(())
}
