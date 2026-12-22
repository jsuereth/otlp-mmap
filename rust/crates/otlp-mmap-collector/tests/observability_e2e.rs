#![deny(unsafe_code)]

//! End-to-end tests for `otlp-mmap-collector` self-observability (`/metrics`), Kubernetes
//! liveness/readiness probes (`/healthz`, `/readyz`), producer header drop/shed/backpressure
//! counters, export retries/durations, export queue drops, and `SIGBUS`/corrupt quarantine
//! counters.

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
use otlp_mmap_collector::{
    AdminRoutes, CollectorConfig, CollectorMetrics, CollectorObservability, FileProcessor,
    HealthState, OtlpMmapQuarantineReason, OtlpMmapSignal, run_collector_with_observability,
    spawn_admin_server,
};
use otlp_mmap_core::codec01::{
    LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite, SpanEventWrite,
    encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapWriter, OverflowConfig, OverflowMode};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::AnyValueRef;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

async fn http_request(addr: SocketAddr, raw_req: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw_req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8(resp).unwrap();
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .expect("valid HTTP/1.1 response with CRLFCRLF header separator");
    let status_line = headers.lines().next().unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (code, headers.to_owned(), body.to_owned())
}

fn parse_prometheus_metric(body: &str, metric_key: &str) -> Option<f64> {
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix(metric_key)
            && rest.starts_with(' ')
        {
            return rest.trim().parse::<f64>().ok();
        }
    }
    None
}

#[tokio::test]
async fn admin_http_server_enforces_routes_methods_limits_and_probe_transitions() {
    let shutdown = Arc::new(AtomicBool::new(false));
    let health = Arc::new(HealthState::new(
        Arc::clone(&shutdown),
        Duration::from_millis(80),
    ));
    let metrics = Arc::new(CollectorMetrics::new());

    // 1. Health-only server isolates `/metrics` -> 404
    let health_srv = spawn_admin_server(
        "127.0.0.1:0".parse().unwrap(),
        AdminRoutes {
            serve_health: true,
            serve_metrics: false,
        },
        Arc::clone(&health),
        Arc::clone(&metrics),
    )
    .await
    .unwrap();
    let h_addr = health_srv.local_addr();

    // Before mark_ready(): /healthz=200, /readyz=503, /metrics=404
    let (code, _, body) =
        http_request(h_addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 200);
    assert_eq!(body, "ok\n");

    let (code, _, body) =
        http_request(h_addr, "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 503);
    assert_eq!(body, "not ready\n");

    let (code, _, _) =
        http_request(h_addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 404);

    // HEAD returns headers + empty body; POST returns 405; huge header returns 431
    let (code, headers, body) =
        http_request(h_addr, "HEAD /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 200);
    assert!(headers.contains("Content-Length: 3"));
    assert!(body.is_empty());

    let (code, headers, _) =
        http_request(h_addr, "POST /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 405);
    assert!(headers.contains("Allow: GET, HEAD"));

    let giant_header = format!(
        "GET /healthz HTTP/1.1\r\nX-Pad: {}\r\n\r\n",
        "a".repeat(5000)
    );
    let (code, _, _) = http_request(h_addr, &giant_header).await;
    assert_eq!(code, 431);

    // 2. Unified server serves all three routes on a single listener
    let unified = spawn_admin_server(
        "127.0.0.1:0".parse().unwrap(),
        AdminRoutes {
            serve_health: true,
            serve_metrics: true,
        },
        Arc::clone(&health),
        Arc::clone(&metrics),
    )
    .await
    .unwrap();
    let u_addr = unified.local_addr();

    health.mark_loop_tick();
    health.mark_ready();

    let (code, _, body) = http_request(
        u_addr,
        "GET /readyz?verbose=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 200);
    assert_eq!(body, "ok\n");

    let (code, headers, body) =
        http_request(u_addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 200);
    assert!(headers.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert!(body.contains("# TYPE otlp_mmap_collector_active_files gauge"));

    // Shutdown flips /readyz from 200 -> 503 immediately
    shutdown.store(true, Ordering::Release);
    let (code, _, body) =
        http_request(u_addr, "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 503);
    assert_eq!(body, "shutting down\n");

    // Stalled event loop flips /healthz from 200 -> 503 after liveness_timeout
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (code, _, body) =
        http_request(u_addr, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert_eq!(code, 503);
    assert!(body.contains("stalled"));

    health_srv.shutdown().await;
    unified.shutdown().await;
}

#[derive(Clone)]
struct FlakyThenOkOtlpServer {
    metrics_attempts: Arc<AtomicUsize>,
    traces_received: Arc<AtomicUsize>,
    logs_received: Arc<AtomicUsize>,
    hold_next_log: Arc<AtomicBool>,
    log_held_notify: Arc<Notify>,
    log_release_notify: Arc<Notify>,
}

#[tonic::async_trait]
impl MetricsService for FlakyThenOkOtlpServer {
    async fn export(
        &self,
        _request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let attempt = self.metrics_attempts.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            return Err(Status::unavailable("injected transient failure"));
        }
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for FlakyThenOkOtlpServer {
    async fn export(
        &self,
        _request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.traces_received.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for FlakyThenOkOtlpServer {
    async fn export(
        &self,
        _request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.logs_received.fetch_add(1, Ordering::Relaxed);
        if self.hold_next_log.swap(false, Ordering::AcqRel) {
            let released = self.log_release_notify.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            self.log_held_notify.notify_waiters();
            let _ = tokio::time::timeout(Duration::from_secs(3), released).await;
        }
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tokio::test]
async fn collector_self_observability_e2e_ingest_export_retries_and_shutdown_readiness() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    let hold_next_log = Arc::new(AtomicBool::new(false));
    let log_held_notify = Arc::new(Notify::new());
    let log_release_notify = Arc::new(Notify::new());
    let mock = FlakyThenOkOtlpServer {
        metrics_attempts: Arc::new(AtomicUsize::new(0)),
        traces_received: Arc::new(AtomicUsize::new(0)),
        logs_received: Arc::new(AtomicUsize::new(0)),
        hold_next_log: Arc::clone(&hold_next_log),
        log_held_notify: Arc::clone(&log_held_notify),
        log_release_notify: Arc::clone(&log_release_notify),
    };
    let srv_mock = mock.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(srv_mock.clone()))
            .add_service(TraceServiceServer::new(srv_mock.clone()))
            .add_service(LogsServiceServer::new(srv_mock))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let dir = tempdir().unwrap();
    let file_path = dir.path().join("svc.otlp");
    let shutdown = Arc::new(AtomicBool::new(false));
    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{grpc_addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        max_retries: 2,
        health_addr: Some("127.0.0.1:0".parse().unwrap()),
        metrics_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..CollectorConfig::default()
    };
    let obs = Arc::new(CollectorObservability::new(
        Arc::clone(&shutdown),
        cfg.liveness_timeout,
    ));
    let col_obs = Arc::clone(&obs);
    let col_shutdown = Arc::clone(&shutdown);
    let col_handle = tokio::spawn(async move {
        run_collector_with_observability(cfg, col_shutdown, col_obs)
            .await
            .unwrap();
    });

    obs.wait_ready().await;
    let health_addr = obs.bound_health_addr().expect("health listener bound");
    let metrics_addr = obs.bound_metrics_addr().expect("metrics listener bound");

    // Verify /healthz and /readyz return 200 once running
    let (code, _, _) = http_request(
        health_addr,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 200);
    let (code, _, _) = http_request(
        health_addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 200);

    // Create producer file, emit metrics + traces + logs, plus producer header drop/shed stats
    let writer =
        MmapWriter::create(&file_path, FileConfig::from_preset(SizingPreset::Edge2MiB)).unwrap();
    let d = writer.dict();
    let scope_name = d.intern_string("obs-test-scope").unwrap();
    let metric_name = d.intern_string("demo.requests").unwrap();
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
    let sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: metric_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 1_700_000_000_000_000_000,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();

    let mut buf = [0u8; 512];
    let m_len = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: sum_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Int(42),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &buf[..m_len])
        .unwrap();

    let trace_id = [0x11u8; 16];
    let span_id = [0x22u8; 8];
    let s_start_len = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 1_700_000_001_000_000_000,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 2,
                flags: 1,
                parent_span_id: None,
                dropped_attributes_count: None,
                name: "GET /health",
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
            &buf[..s_start_len],
        )
        .unwrap();

    let s_end_len = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 1_700_000_002_000_000_000,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    writer
        .write_mpsc(
            SignalKind::Traces,
            CodecId::CompactBinary,
            &buf[..s_end_len],
        )
        .unwrap();

    let l_len = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(AnyValueRef::String("hello observability")),
            attrs: &[],
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..l_len])
        .unwrap();

    // Record producer-side drops and watermark sheds directly in the .otlp headers
    writer.record_drop(SignalKind::Logs, 128);
    writer.record_drop(SignalKind::Logs, 128);
    writer.record_shed(SignalKind::Traces, 64);
    writer.notify_collector();

    // Wait until all 3 signals have exported and header stats have synced
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut metrics_body = String::new();
    while Instant::now() < deadline {
        let (code, _, body) = http_request(
            metrics_addr,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert_eq!(code, 200);
        let m_ok = parse_prometheus_metric(
            &body,
            "otlp_mmap_collector_export_batches_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_export_status=\"ok\",otlp_mmap_signal=\"metrics\"}",
        )
        .unwrap_or(0.0);
        let t_ok = parse_prometheus_metric(
            &body,
            "otlp_mmap_collector_export_batches_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_export_status=\"ok\",otlp_mmap_signal=\"traces\"}",
        )
        .unwrap_or(0.0);
        let l_ok = parse_prometheus_metric(
            &body,
            "otlp_mmap_collector_export_batches_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_export_status=\"ok\",otlp_mmap_signal=\"logs\"}",
        )
        .unwrap_or(0.0);
        let shed = parse_prometheus_metric(&body, "otlp_mmap_collector_producer_shed_frames_total")
            .unwrap_or(0.0);
        if m_ok >= 1.0 && t_ok >= 1.0 && l_ok >= 1.0 && shed >= 1.0 {
            metrics_body = body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !metrics_body.is_empty(),
        "timed out waiting for exported metrics/traces/logs and producer stats in /metrics"
    );

    assert_eq!(
        parse_prometheus_metric(&metrics_body, "otlp_mmap_collector_active_files"),
        Some(1.0)
    );
    assert!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"metrics\"}"
        )
        .unwrap_or(0.0)
            >= 1.0
    );
    assert!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"traces\"}"
        )
        .unwrap_or(0.0)
            >= 2.0
    );
    assert!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_frames_drained_total{otlp_mmap_signal=\"logs\"}"
        )
        .unwrap_or(0.0)
            >= 1.0
    );
    assert_eq!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_producer_dropped_frames_total{otlp_mmap_signal=\"logs\"}"
        ),
        Some(2.0)
    );
    assert_eq!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_producer_dropped_frames_total{otlp_mmap_signal=\"traces\"}"
        ),
        Some(1.0)
    );
    assert_eq!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_producer_shed_frames_total"
        ),
        Some(1.0)
    );
    // Injected first-attempt Unavailable on metrics MUST increment retry counter
    assert!(
        parse_prometheus_metric(
            &metrics_body,
            "otlp_mmap_collector_export_retries_total{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\"}"
        )
        .unwrap_or(0.0)
            >= 1.0
    );
    // Histogram +Inf bucket must equal _count and be >= 1
    let count = parse_prometheus_metric(
        &metrics_body,
        "otlp_mmap_collector_export_duration_seconds_count{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\"}",
    )
    .unwrap();
    let inf = parse_prometheus_metric(
        &metrics_body,
        "otlp_mmap_collector_export_duration_seconds_bucket{otlp_mmap_export_protocol=\"otlp\",otlp_mmap_signal=\"metrics\",le=\"+Inf\"}",
    )
    .unwrap();
    assert!(count >= 1.0);
    assert_eq!(count, inf);

    // Deterministically hold one final log export open during shutdown so we can assert
    // `/readyz` flips 200 -> 503 ("shutting down") before the collector finishes draining.
    let held = log_held_notify.notified();
    tokio::pin!(held);
    held.as_mut().enable();
    hold_next_log.store(true, Ordering::Release);
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..l_len])
        .unwrap();
    writer.notify_collector();
    tokio::time::timeout(Duration::from_secs(3), held)
        .await
        .expect("final log export should reach mock server");

    writer.close();
    shutdown.store(true, Ordering::Release);

    let (code, _, body) = http_request(
        health_addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(
        code, 503,
        "/readyz must flip to 503 immediately on shutdown"
    );
    assert_eq!(body, "shutting down\n");

    log_release_notify.notify_waiters();
    col_handle.await.unwrap();
    srv_handle.abort();
}

#[test]
fn producer_backpressure_waits_and_export_queue_drops_are_recorded() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bp.otlp");

    // Configure BlockTimeout with tiny 2ms timeout and dead_collector_ms = 0 (always wait briefly)
    let overflow = OverflowConfig {
        lane_modes: [OverflowMode::BlockTimeout; 3],
        timeout_ms: 5,
        dead_collector_ms: 0,
        ..OverflowConfig::default()
    };
    let writer =
        MmapWriter::create_with_overflow(&path, FileConfig::minimal_conformance(), overflow)
            .unwrap();
    let d = writer.dict();
    let scope_name = d.intern_string("bp-scope").unwrap();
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

    // Fill the tiny 4 KiB MPSC log ring until BlockTimeout triggers at least 1 backpressure wait + drop
    let mut buf = [0u8; 512];
    let body_pad = "x".repeat(200);
    let len = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(AnyValueRef::String(&body_pad)),
            attrs: &[],
        },
    )
    .unwrap();
    let mut hit_full = false;
    for _ in 0..64 {
        if writer
            .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..len])
            .is_err()
        {
            hit_full = true;
            break;
        }
    }
    assert!(hit_full, "expected tiny log ring to overflow");

    let metrics = Arc::new(CollectorMetrics::new());
    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        max_log_batch_size: 2,
        ..CollectorConfig::default()
    };
    let mut proc =
        FileProcessor::open_with_metrics(&path, &cfg, Some(Arc::clone(&metrics))).unwrap();
    assert!(
        metrics.producer_backpressure_waits.get() >= 1,
        "producer backpressure waits must be read from .otlp header"
    );
    assert!(
        metrics.producer_dropped_frames.get(OtlpMmapSignal::Logs) >= 1,
        "producer dropped frames must be read from .otlp lane header"
    );

    // Drain into a 1-slot bounded channel without draining the receiver -> forces export queue drops
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let _ = proc.drain_burst_and_flush(&tx, false);
    proc.flush_exports(&tx, false);
    assert!(
        metrics.export_queue_drops.get(OtlpMmapSignal::Logs) >= 1,
        "full export queue must increment otlp_mmap_collector_export_queue_drops_total"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn collector_metrics_track_sigbus_and_corrupt_file_quarantine() {
    use otlp_mmap_core::layout::{FILE_HEADER_SIZE, MAGIC, PROTOCOL_VERSION};
    use std::fs::OpenOptions;

    let root = tempdir().unwrap();
    let evil_dir = root.path().join("pod-evil");
    let corrupt_dir = root.path().join("pod-corrupt");
    std::fs::create_dir_all(&evil_dir).unwrap();
    std::fs::create_dir_all(&corrupt_dir).unwrap();

    let evil_path = evil_dir.join("evil.otlp");
    let corrupt_path = corrupt_dir.join("corrupt.otlp");

    let evil_writer = MmapWriter::create(&evil_path, FileConfig::minimal_conformance()).unwrap();

    // Craft a file that passes peek_file_generation (valid magic, v2, non-zero generation)
    // but has invalid lane_dir_offset=0 so FileProcessor::open quarantines it as `corrupt`.
    let mut bad_bytes = vec![0u8; 512];
    bad_bytes[0..8].copy_from_slice(&MAGIC);
    bad_bytes[8..12].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    bad_bytes[48..56].copy_from_slice(&0xDEAD_BEEFu64.to_le_bytes());
    // Set producer_state = Active (1) at offset 72 so open doesn't treat it as ProducerInitializing
    bad_bytes[72..76].copy_from_slice(&1u32.to_le_bytes());
    assert!(bad_bytes.len() >= FILE_HEADER_SIZE);
    std::fs::write(&corrupt_path, &bad_bytes).unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let cfg = CollectorConfig {
        mmap_dir: Some(root.path().to_path_buf()),
        watch_subdirs: true,
        max_files_per_subdir: 4,
        enable_sigbus_guard: true,
        otlp_endpoint: "http://127.0.0.1:1".to_owned(),
        max_retries: 0,
        metrics_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..CollectorConfig::default()
    };
    let obs = Arc::new(CollectorObservability::new(
        Arc::clone(&shutdown),
        cfg.liveness_timeout,
    ));
    let col_obs = Arc::clone(&obs);
    let col_shutdown = Arc::clone(&shutdown);
    let col_handle = tokio::spawn(async move {
        run_collector_with_observability(cfg, col_shutdown, col_obs)
            .await
            .unwrap();
    });

    obs.wait_ready().await;
    let metrics_addr = obs.bound_metrics_addr().expect("metrics listener bound");

    // Wait until evil.otlp is attached and corrupt.otlp is quarantined
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if obs.metrics().active_files.get() >= 1
            && obs
                .metrics()
                .quarantined_files
                .get(OtlpMmapQuarantineReason::Corrupt)
                >= 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(obs.metrics().active_files.get(), 1);

    // Trigger live SIGBUS via ftruncate(0) on evil.otlp
    let evil_fd = OpenOptions::new().write(true).open(&evil_path).unwrap();
    evil_fd.set_len(0).unwrap();
    drop(evil_fd);
    drop(evil_writer);

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut final_body = String::new();
    while Instant::now() < deadline {
        let (code, _, body) = http_request(
            metrics_addr,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert_eq!(code, 200);
        let sigbus = parse_prometheus_metric(
            &body,
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"sigbus\"}",
        )
        .unwrap_or(0.0);
        let corrupt = parse_prometheus_metric(
            &body,
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"corrupt\"}",
        )
        .unwrap_or(0.0);
        let active =
            parse_prometheus_metric(&body, "otlp_mmap_collector_active_files").unwrap_or(1.0);
        if sigbus >= 1.0 && corrupt >= 1.0 && active == 0.0 {
            final_body = body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    col_handle.await.unwrap();

    assert!(
        !final_body.is_empty(),
        "expected both sigbus and corrupt quarantine counters >= 1 and active_files == 0"
    );
    assert_eq!(
        parse_prometheus_metric(
            &final_body,
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"sigbus\"}"
        ),
        Some(1.0)
    );
    assert_eq!(
        parse_prometheus_metric(
            &final_body,
            "otlp_mmap_collector_quarantined_files_total{otlp_mmap_quarantine_reason=\"corrupt\"}"
        ),
        Some(1.0)
    );
    assert_eq!(
        parse_prometheus_metric(&final_body, "otlp_mmap_collector_active_files"),
        Some(0.0)
    );
}

#[tokio::test]
async fn healthz_stays_live_while_readyz_flips_503_during_shutdown_drain_grace() {
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("grace.otlp");
    let writer = MmapWriter::create(&file_path, FileConfig::minimal_conformance()).unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: "http://127.0.0.1:1".to_owned(),
        max_retries: 0,
        shutdown_drain_grace: Duration::from_millis(300),
        liveness_timeout: Duration::from_millis(120),
        health_addr: Some("127.0.0.1:0".parse().unwrap()),
        ..CollectorConfig::default()
    };
    let obs = Arc::new(CollectorObservability::new(
        Arc::clone(&shutdown),
        cfg.liveness_timeout,
    ));
    let col_obs = Arc::clone(&obs);
    let col_shutdown = Arc::clone(&shutdown);
    let col_handle = tokio::spawn(async move {
        run_collector_with_observability(cfg, col_shutdown, col_obs)
            .await
            .unwrap();
    });

    obs.wait_ready().await;
    let health_addr = obs.bound_health_addr().expect("health listener bound");

    // Wait for active file attachment so shutdown_drain_grace stays open rather than exiting early.
    let deadline = Instant::now() + Duration::from_secs(3);
    while obs.metrics().active_files.get() < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(obs.metrics().active_files.get(), 1);

    let (code, _, _) = http_request(
        health_addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 200);

    // Trigger shutdown: `/readyz` flips to 503 immediately while `/healthz` keeps ticking 200
    // past `liveness_timeout` (120 ms) during the 300 ms shutdown_drain_grace window.
    shutdown.store(true, Ordering::Release);
    let (code, _, body) = http_request(
        health_addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 503);
    assert_eq!(body, "shutting down\n");

    tokio::time::sleep(Duration::from_millis(180)).await;
    let (code, _, body) = http_request(
        health_addr,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(
        code, 200,
        "/healthz must stay 200 OK while draining during shutdown_drain_grace"
    );
    assert_eq!(body, "ok\n");

    let (code, _, _) = http_request(
        health_addr,
        "GET /readyz HTTP/1.1\r\nHost: localhost\r\n\r\n",
    )
    .await;
    assert_eq!(code, 503);

    writer.close();
    col_handle.await.unwrap();
}

#[test]
fn declarative_config_distribution_otlp_mmap_admin_compiles_unified_and_split_modes() {
    use otlp_mmap_collector::{load_default_config, parse_config_str};

    // 1. Default embedded config keeps admin listeners disabled unless env vars are set
    let default_cfg = load_default_config().unwrap();
    assert_eq!(default_cfg.health_addr, None);
    assert_eq!(default_cfg.metrics_addr, None);
    assert_eq!(default_cfg.liveness_timeout, Duration::from_secs(10));

    // 2. Unified `listen_addr` populates both health_addr and metrics_addr
    let unified_yaml = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    admin:
      listen_addr: "127.0.0.1:13133"
      liveness_timeout_ms: 5000
"#;
    let unified_cfg = parse_config_str(unified_yaml).unwrap();
    assert_eq!(
        unified_cfg.health_addr,
        Some("127.0.0.1:13133".parse().unwrap())
    );
    assert_eq!(
        unified_cfg.metrics_addr,
        Some("127.0.0.1:13133".parse().unwrap())
    );
    assert_eq!(unified_cfg.liveness_timeout, Duration::from_secs(5));

    // 3. Split `health_addr` and `metrics_addr` override `listen_addr` cleanly
    let split_yaml = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    admin:
      health_addr: "0.0.0.0:13133"
      metrics_addr: "0.0.0.0:8888"
"#;
    let split_cfg = parse_config_str(split_yaml).unwrap();
    assert_eq!(
        split_cfg.health_addr,
        Some("0.0.0.0:13133".parse().unwrap())
    );
    assert_eq!(
        split_cfg.metrics_addr,
        Some("0.0.0.0:8888".parse().unwrap())
    );

    // 4. Invalid socket address fails fast at config validation time
    let bad_yaml = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    admin:
      listen_addr: "not-a-socket-addr"
"#;
    assert!(parse_config_str(bad_yaml).is_err());
}
