use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{Span, Tracer, TracerProvider};
use otlp_mmap_sdk::otel::OtlpMmapProvider;
use otlp_mmap_sdk::{FileConfig, OverflowConfig, SizingPreset};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;

#[derive(Debug, Clone)]
struct CapturedEvent {
    level: Level,
    target: String,
    fields: Vec<(String, String)>,
}

struct FieldRecorder(Vec<(String, String)>);

impl Visit for FieldRecorder {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_owned(), value.to_owned()));
    }
}

struct CapturingLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl<S: Subscriber> Layer<S> for CapturingLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut recorder = FieldRecorder(Vec::new());
        event.record(&mut recorder);
        self.events.lock().unwrap().push(CapturedEvent {
            level: *event.metadata().level(),
            target: event.metadata().target().to_owned(),
            fields: recorder.0,
        });
    }
}

fn with_captured_tracing<F: FnOnce(&Arc<Mutex<Vec<CapturedEvent>>>)>(f: F) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(CapturingLayer {
        events: Arc::clone(&events),
    });
    tracing::subscriber::with_default(subscriber, || f(&events));
}

#[test]
fn async_callback_panic_and_invalid_boundaries_route_to_otel_internal_logs() {
    with_captured_tracing(|events| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rust-error-hooks.otlp");

        let provider = OtlpMmapProvider::builder()
            .with_preset(SizingPreset::Edge2MiB)
            .with_observable_interval(Duration::ZERO)
            .build(&path)
            .unwrap();

        let meter = provider.meter("rust-err-hook-test");
        let healthy_ran = Arc::new(AtomicBool::new(false));
        let healthy_flag = Arc::clone(&healthy_ran);

        let _failing = meter
            .u64_observable_gauge("failing.gauge")
            .with_callback(|_obs| {
                panic!("boom-rust-async-callback");
            })
            .build();

        let _healthy = meter
            .u64_observable_gauge("healthy.gauge")
            .with_callback(move |obs| {
                healthy_flag.store(true, Ordering::SeqCst);
                obs.observe(42, &[]);
            })
            .build();

        // Non-monotonic histogram boundaries should emit an otel_warn! diagnostic.
        let _bad_hist = meter
            .f64_histogram("bad.hist")
            .with_boundaries(vec![10.0, 5.0])
            .build();

        provider.flush();
        provider.shutdown();

        assert!(
            healthy_ran.load(Ordering::SeqCst),
            "sibling async callback must still execute after a panicking callback"
        );

        let captured = events.lock().unwrap();
        let saw_panic_error = captured.iter().any(|ev| {
            ev.level == Level::ERROR
                && ev.target == "otlp-mmap-sdk"
                && ev
                    .fields
                    .iter()
                    .any(|(k, v)| k == "name" && v == "OtlpMmap.Meter.CallbackPanic")
                && ev
                    .fields
                    .iter()
                    .any(|(k, v)| k == "reason" && v.contains("boom-rust-async-callback"))
        });
        assert!(
            saw_panic_error,
            "expected OtlpMmap.Meter.CallbackPanic ERROR event via otel_error!, got: {captured:?}"
        );

        let saw_bad_boundaries_warn = captured.iter().any(|ev| {
            ev.level == Level::WARN
                && ev.target == "otlp-mmap-sdk"
                && ev
                    .fields
                    .iter()
                    .any(|(k, v)| k == "name" && v == "OtlpMmap.Metrics.InvalidHistogramBoundaries")
        });
        assert!(
            saw_bad_boundaries_warn,
            "expected InvalidHistogramBoundaries WARN event via otel_warn!, got: {captured:?}"
        );
    });
}

#[test]
fn oversized_span_logs_warn_and_ring_saturation_does_not_spam() {
    with_captured_tracing(|events| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rust-sat-hooks.otlp");

        let mut cfg = FileConfig::from_preset(SizingPreset::Edge2MiB);
        cfg.traces.num_spsc_shards = 0;
        cfg.traces.mpsc_capacity = 4096;
        cfg.traces.max_frame_size = 256;

        let provider = OtlpMmapProvider::builder()
            .with_file_config(cfg)
            .with_overflow_config(OverflowConfig::drop_all())
            .with_observable_interval(Duration::ZERO)
            .build(&path)
            .unwrap();

        let tracer = provider.tracer("rust-sat-test");

        // 1. Oversized span name exceeds max_frame_size (256 B) -> should emit WARN.
        let mut oversized = tracer.start("x".repeat(1024));
        oversized.end();

        let saw_oversized_warn = events.lock().unwrap().iter().any(|ev| {
            ev.level == Level::WARN
                && ev.target == "otlp-mmap-sdk"
                && ev.fields.iter().any(|(k, v)| {
                    k == "name"
                        && (v == "OtlpMmap.Traces.EncodeFailed"
                            || v == "OtlpMmap.RingWrite.MessageTooLarge")
                })
        });
        assert!(
            saw_oversized_warn,
            "expected WARN diagnostic for oversized span, got: {:?}",
            events.lock().unwrap()
        );

        // 2. Normal ring saturation must NOT emit diagnostic log spam.
        events.lock().unwrap().clear();
        for _ in 0..300 {
            let mut sp = tracer.start("small");
            sp.end();
        }
        assert!(
            provider.writer().stats().dropped_frames > 0,
            "expected ring saturation drops"
        );
        assert!(
            events.lock().unwrap().is_empty(),
            "normal ring saturation must not spam internal logs, got: {:?}",
            events.lock().unwrap()
        );

        provider.shutdown();
    });
}

#[test]
fn repeated_hot_path_errors_and_panics_are_rate_limited() {
    with_captured_tracing(|events| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rust-rl-hooks.otlp");

        let mut cfg = FileConfig::from_preset(SizingPreset::Edge2MiB);
        cfg.traces.num_spsc_shards = 0;
        cfg.traces.mpsc_capacity = 4096;
        cfg.traces.max_frame_size = 256;

        let provider = OtlpMmapProvider::builder()
            .with_file_config(cfg)
            .with_overflow_config(OverflowConfig::drop_all())
            .with_observable_interval(Duration::ZERO)
            .build(&path)
            .unwrap();

        let meter = provider.meter("rust-rl-test");
        let _failing = meter
            .u64_observable_gauge("failing.repeat.gauge")
            .with_callback(|_obs| {
                panic!("repeat-rust-boom");
            })
            .build();

        for _ in 0..30 {
            provider.flush();
        }

        let panic_events = events
            .lock()
            .unwrap()
            .iter()
            .filter(|ev| {
                ev.level == Level::ERROR
                    && ev
                        .fields
                        .iter()
                        .any(|(k, v)| k == "name" && v == "OtlpMmap.Meter.CallbackPanic")
            })
            .count();
        assert_eq!(
            panic_events, 5,
            "expected repeated callback panics to be capped at burst=5"
        );

        events.lock().unwrap().clear();
        let tracer = provider.tracer("rust-rl-trace");
        let big = "x".repeat(1024);
        for _ in 0..30 {
            let mut sp = tracer.start(big.clone());
            sp.end();
        }
        let trace_warns = events
            .lock()
            .unwrap()
            .iter()
            .filter(|ev| {
                ev.level == Level::WARN
                    && ev.fields.iter().any(|(k, v)| {
                        k == "name"
                            && (v == "OtlpMmap.Traces.EncodeFailed"
                                || v == "OtlpMmap.RingWrite.MessageTooLarge")
                    })
            })
            .count();
        assert_eq!(
            trace_warns, 5,
            "expected repeated oversized trace errors to be capped at burst=5"
        );

        provider.shutdown();
    });
}
