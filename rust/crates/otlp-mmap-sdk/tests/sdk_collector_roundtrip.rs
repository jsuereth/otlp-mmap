#![deny(unsafe_code)]

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
    logs_service_server::{LogsService, LogsServiceServer},
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    metrics_service_server::{MetricsService, MetricsServiceServer},
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
    trace_service_server::{TraceService, TraceServiceServer},
};
use otlp_mmap_collector::{CollectorConfig, run_collector};
use otlp_mmap_core::layout::SizingPreset;
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SpanKind, SpanStatus};
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

#[derive(Default, Clone)]
struct MockReceiver {
    metrics: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
    traces: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    logs: Arc<Mutex<Vec<ExportLogsServiceRequest>>>,
}

#[tonic::async_trait]
impl MetricsService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.metrics.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.traces.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.logs.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

async fn start_mock_server() -> (
    std::net::SocketAddr,
    MockReceiver,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockReceiver::default();
    let sm = mock.clone();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(sm.clone()))
            .add_service(TraceServiceServer::new(sm.clone()))
            .add_service(LogsServiceServer::new(sm))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (addr, mock, handle)
}

#[tokio::test]
async fn rust_sdk_to_collector_full_round_trip() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("sdk_rt.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let sdk = OtlpMmapSdk::create(
        &path,
        SdkConfig::with_preset(SizingPreset::Standard8MiB, "rust-sdk-test"),
    )
    .unwrap();
    let tracer = sdk.tracer("sdk.test", "0.2.0").unwrap();
    let meter = sdk.meter("sdk.test", "0.2.0").unwrap();
    let logger = sdk.logger("sdk.test", "0.2.0").unwrap();

    let counter = meter.u64_counter("demo.requests", "req", "{req}").unwrap();
    let hist = meter
        .f64_histogram("demo.latency_ms", "lat", "ms", vec![10.0, 50.0])
        .unwrap();
    let gauge = meter.f64_gauge("demo.queue_depth", "q", "1").unwrap();
    let aset = sdk
        .intern_attribute_set(&[
            ("demo.lang", AttrValue::from("rust")),
            ("http.method", AttrValue::from("GET")),
        ])
        .unwrap();

    for i in 0..25 {
        let span = tracer
            .start_span(
                &format!("span-{i}"),
                SpanKind::Server,
                None,
                &[
                    ("demo.lang", AttrValue::from("rust")),
                    ("demo.seq", AttrValue::Int(i)),
                ],
            )
            .unwrap();
        span.add_event("work.done", &[]).unwrap();
        let ctx = span.context();
        span.end_with_status(SpanStatus::Ok, None).unwrap();

        let body = AttrValue::from(format!("hello from rust {i}"));
        logger
            .emit(
                Some("demo.log"),
                9,
                Some("INFO"),
                Some(&body),
                Some(ctx),
                &[("demo.lang", AttrValue::from("rust"))],
            )
            .unwrap();

        counter.add_with_attr_set(1, aset).unwrap();
        hist.record_with_attr_set(1.0 + (i % 50) as f64, aset)
            .unwrap();
        gauge.record_with_attr_set(i as f64, aset).unwrap();
    }
    sdk.shutdown();

    for _ in 0..40 {
        let spans: usize = mock
            .traces
            .lock()
            .unwrap()
            .iter()
            .flat_map(|r| &r.resource_spans)
            .flat_map(|rs| &rs.scope_spans)
            .map(|ss| ss.spans.len())
            .sum();
        let logs: usize = mock
            .logs
            .lock()
            .unwrap()
            .iter()
            .flat_map(|r| &r.resource_logs)
            .flat_map(|rl| &rl.scope_logs)
            .map(|sl| sl.log_records.len())
            .sum();
        if spans >= 25 && logs >= 25 && !mock.metrics.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    collector.await.unwrap();
    server.abort();

    let total_spans: usize = mock
        .traces
        .lock()
        .unwrap()
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| &rs.scope_spans)
        .map(|ss| ss.spans.len())
        .sum();
    let total_logs: usize = mock
        .logs
        .lock()
        .unwrap()
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .map(|sl| sl.log_records.len())
        .sum();
    assert_eq!(total_spans, 25);
    assert_eq!(total_logs, 25);
    assert!(!mock.metrics.lock().unwrap().is_empty());
}

#[tokio::test]
async fn sigkill_crash_salvage_preserves_100_percent_traces_and_logs() {
    let demo_bin = env!("CARGO_BIN_EXE_otlp-mmap-rust-demo");
    let dir = tempdir().unwrap();
    let mmap_path = dir.path().join("crash_demo.otlp");

    let mut child = Command::new(demo_bin)
        .env("OTLP_MMAP_FILE", &mmap_path)
        .env("OTLP_MMAP_DEMO_SERVICE", "demo-rust-crash")
        .env("OTLP_MMAP_DEMO_SPANS", "30")
        .env("OTLP_MMAP_DEMO_LOGS", "30")
        .env("OTLP_MMAP_DEMO_METRICS", "40")
        .env("OTLP_MMAP_DEMO_MODE", "crash")
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn otlp-mmap-rust-demo");

    // Wait for READY_FOR_SIGKILL, then immediately SIGKILL!
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "READY_FOR_SIGKILL");

    child.kill().unwrap();
    let _ = child.wait().unwrap();

    // Now start collector AFTER the producer has already been SIGKILLed!
    let (addr, mock, server) = start_mock_server().await;
    let cfg = CollectorConfig {
        mmap_file: Some(mmap_path),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    for _ in 0..40 {
        let spans: usize = mock
            .traces
            .lock()
            .unwrap()
            .iter()
            .flat_map(|r| &r.resource_spans)
            .flat_map(|rs| &rs.scope_spans)
            .map(|ss| ss.spans.len())
            .sum();
        let logs: usize = mock
            .logs
            .lock()
            .unwrap()
            .iter()
            .flat_map(|r| &r.resource_logs)
            .flat_map(|rl| &rl.scope_logs)
            .map(|sl| sl.log_records.len())
            .sum();
        if spans >= 30 && logs >= 30 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    collector.await.unwrap();
    server.abort();

    let total_spans: usize = mock
        .traces
        .lock()
        .unwrap()
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| &rs.scope_spans)
        .map(|ss| ss.spans.len())
        .sum();
    let total_logs: usize = mock
        .logs
        .lock()
        .unwrap()
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .map(|sl| sl.log_records.len())
        .sum();

    assert_eq!(
        total_spans, 30,
        "100% of committed spans must survive SIGKILL"
    );
    assert_eq!(
        total_logs, 30,
        "100% of committed logs must survive SIGKILL"
    );
}
