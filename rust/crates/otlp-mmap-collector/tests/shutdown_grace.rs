#![deny(unsafe_code)]

//! Integration tests for native `SIGTERM` drain grace (`--shutdown-drain-grace-ms` /
//! `OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS`, `I-12`).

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
use otlp_mmap_core::codec01::{
    LogEventWrite, SpanEventBodyWrite, SpanEventWrite, encode_log_event, encode_span_event,
};
use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
use otlp_mmap_core::file::MmapWriter;
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind};
use otlp_mmap_core::tlv::AnyValueRef;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[derive(Default, Clone)]
struct CountingOtlpServer {
    logs: Arc<AtomicUsize>,
    spans: Arc<AtomicUsize>,
    metrics: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl LogsService for CountingOtlpServer {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let count: usize = request
            .into_inner()
            .resource_logs
            .iter()
            .flat_map(|rl| rl.scope_logs.iter())
            .map(|sl| sl.log_records.len())
            .sum();
        self.logs.fetch_add(count, Ordering::Relaxed);
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for CountingOtlpServer {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let count: usize = request
            .into_inner()
            .resource_spans
            .iter()
            .flat_map(|rs| rs.scope_spans.iter())
            .map(|ss| ss.spans.len())
            .sum();
        self.spans.fetch_add(count, Ordering::Relaxed);
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl MetricsService for CountingOtlpServer {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let count: usize = request
            .into_inner()
            .resource_metrics
            .iter()
            .flat_map(|rm| rm.scope_metrics.iter())
            .map(|sm| sm.metrics.len())
            .sum();
        self.metrics.fetch_add(count, Ordering::Relaxed);
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

async fn start_mock_server() -> (
    std::net::SocketAddr,
    CountingOtlpServer,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = CountingOtlpServer::default();
    let s = srv.clone();
    let handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(LogsServiceServer::new(s.clone()))
            .add_service(TraceServiceServer::new(s.clone()))
            .add_service(MetricsServiceServer::new(s))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (addr, srv, handle)
}

fn setup_writer(path: &std::path::Path) -> (MmapWriter, u32) {
    let writer = MmapWriter::create(path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();
    let scope_name = d.intern_string("grace-test").unwrap();
    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
            entity_refs: vec![],
        })
        .unwrap();
    let scope_ref = d
        .write_scope(&ScopeEntry {
            resource_ref: res_ref,
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    (writer, scope_ref)
}

fn emit_logs(writer: &MmapWriter, scope_ref: u32, start_idx: u64, count: u64) {
    let mut buf = [0u8; 256];
    for i in start_idx..(start_idx + count) {
        let body = format!("log-{i}");
        let ev = LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_000_000_000_000 + i,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(AnyValueRef::String(&body)),
            attrs: &[],
        };
        let len = encode_log_event(&mut buf, &ev).unwrap();
        writer
            .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..len])
            .unwrap();
    }
    writer.notify_collector();
}

fn emit_span(writer: &MmapWriter, scope_ref: u32, id: u8) {
    let mut buf = [0u8; 256];
    let start_len = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [id; 16],
            span_id: [id; 8],
            timestamp_ns: 1_700_000_000_000_000_000,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 1,
                flags: 1,
                parent_span_id: None,
                dropped_attributes_count: None,
                name: "late-span",
                trace_state: None,
                attrs: &[],
            },
        },
    )
    .unwrap();
    writer
        .write_mpsc(
            SignalKind::Traces,
            CodecId::CompactBinary,
            &buf[..start_len],
        )
        .unwrap();

    let end_len = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [id; 16],
            span_id: [id; 8],
            timestamp_ns: 1_700_000_000_001_000_000,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Traces, CodecId::CompactBinary, &buf[..end_len])
        .unwrap();
    writer.notify_collector();
}

#[tokio::test]
async fn shutdown_drain_grace_drains_late_writes_and_exits_early_when_files_close() {
    let (addr, srv, srv_handle) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let (writer, scope_ref) = setup_writer(&dir.path().join("app.otlp"));

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(200),
        shutdown_drain_grace: Duration::from_secs(5),
        max_retries: 0,
        ..CollectorConfig::default()
    };
    let col_handle = tokio::spawn(async move { run_collector(cfg, c_shutdown).await });

    // Emit initial batch and verify collector attached and exported it.
    emit_logs(&writer, scope_ref, 0, 5);
    let wait_dl = Instant::now() + Duration::from_secs(2);
    while srv.logs.load(Ordering::Relaxed) < 5 && Instant::now() < wait_dl {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(srv.logs.load(Ordering::Relaxed), 5);

    // Trigger SIGTERM shutdown while producer is still ACTIVE.
    let sigterm_at = Instant::now();
    shutdown.store(true, Ordering::Release);

    // Wait 150ms into the 5s grace window: collector MUST still be alive waiting for producer!
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !col_handle.is_finished(),
        "collector must remain active during shutdown_drain_grace while files are still open"
    );

    // Co-terminating app writes final late logs + span after SIGTERM and closes its .otlp file.
    emit_logs(&writer, scope_ref, 5, 10);
    emit_span(&writer, scope_ref, 7);
    writer.close();

    // Collector must drain all late records and exit EARLY (well before the 5s grace deadline).
    let res = tokio::time::timeout(Duration::from_secs(3), col_handle)
        .await
        .expect("collector should exit early once all watched files transition to CLOSED");
    let elapsed = sigterm_at.elapsed();
    assert!(res.unwrap().is_ok());
    assert!(
        elapsed < Duration::from_secs(2),
        "expected early exit well below 5s grace window, took {elapsed:?}"
    );
    assert_eq!(
        srv.logs.load(Ordering::Relaxed),
        15,
        "all 5 initial + 10 post-SIGTERM late logs must be drained and exported"
    );
    assert_eq!(
        srv.spans.load(Ordering::Relaxed),
        1,
        "post-SIGTERM late span must be drained and exported"
    );

    srv_handle.abort();
}

#[tokio::test]
async fn shutdown_drain_grace_drains_late_writes_until_deadline_when_producer_stays_open() {
    let (addr, srv, srv_handle) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let (writer, scope_ref) = setup_writer(&dir.path().join("open.otlp"));

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let grace = Duration::from_millis(450);
    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(200),
        shutdown_drain_grace: grace,
        max_retries: 0,
        ..CollectorConfig::default()
    };
    let col_handle = tokio::spawn(async move { run_collector(cfg, c_shutdown).await });

    // Allow collector to discover and attach to `open.otlp`.
    tokio::time::sleep(Duration::from_millis(180)).await;

    // Trigger SIGTERM while producer stays ACTIVE (never calls `close()`).
    let sigterm_at = Instant::now();
    shutdown.store(true, Ordering::Release);

    // Emit late logs mid-grace window without closing the file.
    tokio::time::sleep(Duration::from_millis(150)).await;
    emit_logs(&writer, scope_ref, 0, 8);

    let res = tokio::time::timeout(Duration::from_secs(3), col_handle)
        .await
        .expect("collector must exit promptly after shutdown_drain_grace elapses");
    let elapsed = sigterm_at.elapsed();
    assert!(res.unwrap().is_ok());
    assert!(
        elapsed >= Duration::from_millis(350),
        "collector must remain open through the grace window when files stay ACTIVE (elapsed={elapsed:?})"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "collector must exit promptly after grace deadline (elapsed={elapsed:?})"
    );
    assert_eq!(
        srv.logs.load(Ordering::Relaxed),
        8,
        "late logs written during grace window must be flushed on grace deadline"
    );

    srv_handle.abort();
}

#[tokio::test]
async fn shutdown_drain_grace_zero_exits_immediately() {
    let (addr, srv, srv_handle) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let (writer, scope_ref) = setup_writer(&dir.path().join("instant.otlp"));

    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(200),
        max_retries: 0,
        ..CollectorConfig::default()
    };
    assert_eq!(cfg.shutdown_drain_grace, Duration::ZERO);

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let col_handle = tokio::spawn(async move { run_collector(cfg, c_shutdown).await });

    emit_logs(&writer, scope_ref, 0, 3);
    let wait_dl = Instant::now() + Duration::from_secs(2);
    while srv.logs.load(Ordering::Relaxed) < 3 && Instant::now() < wait_dl {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let sigterm_at = Instant::now();
    shutdown.store(true, Ordering::Release);

    let res = tokio::time::timeout(Duration::from_secs(2), col_handle)
        .await
        .expect("default 0ms grace must shut down immediately");
    assert!(res.unwrap().is_ok());
    assert!(sigterm_at.elapsed() < Duration::from_secs(1));
    assert_eq!(srv.logs.load(Ordering::Relaxed), 3);

    srv_handle.abort();
}

#[tokio::test]
async fn shutdown_drain_grace_discovers_short_lived_job_file_at_shutdown() {
    let (addr, srv, srv_handle) = start_mock_server().await;
    let dir = tempdir().unwrap();

    // Simulate a short-lived Kubernetes Job whose producer wrote & closed its file
    // right as the native sidecar received SIGTERM (before first discovery scan).
    let (writer, scope_ref) = setup_writer(&dir.path().join("job.otlp"));
    emit_logs(&writer, scope_ref, 0, 6);
    writer.close();

    // Shutdown is ALREADY true when collector runs its post-shutdown grace pass!
    let shutdown = Arc::new(AtomicBool::new(true));
    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(200),
        shutdown_drain_grace: Duration::from_secs(3),
        max_retries: 0,
        ..CollectorConfig::default()
    };

    let t0 = Instant::now();
    let res = tokio::time::timeout(Duration::from_secs(3), run_collector(cfg, shutdown))
        .await
        .expect("collector must drain short-lived job file and exit early");
    assert!(res.is_ok());
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "expected early exit after draining closed job file, took {:?}",
        t0.elapsed()
    );
    assert_eq!(
        srv.logs.load(Ordering::Relaxed),
        6,
        "all 6 logs from short-lived Job file must be exported"
    );

    srv_handle.abort();
}
