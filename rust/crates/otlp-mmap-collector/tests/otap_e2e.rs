#![deny(unsafe_code)]

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
use opentelemetry_proto::tonic::metrics::v1::{metric::Data as MetricData, number_data_point};
use otlp_mmap_collector::otap::{
    BatchArrowRecords, BatchStatus, OtapDecoder, OtapError, OtapGrpcExporter, StatusCode,
    arrow_logs_service_server::{ArrowLogsService, ArrowLogsServiceServer},
    arrow_metrics_service_server::{ArrowMetricsService, ArrowMetricsServiceServer},
    arrow_traces_service_server::{ArrowTracesService, ArrowTracesServiceServer},
};
use otlp_mmap_collector::{CollectorConfig, ExportProtocol, IpcCompression, run_collector};
use otlp_mmap_core::layout::SizingPreset;
use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig, SpanKind, SpanStatus};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

#[derive(Default, Clone)]
struct MockOtapReceiver {
    metrics: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
    traces: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    logs: Arc<Mutex<Vec<ExportLogsServiceRequest>>>,
    metric_batches: Arc<AtomicUsize>,
    trace_batches: Arc<AtomicUsize>,
    log_batches: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ArrowMetricsService for MockOtapReceiver {
    type ArrowMetricsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(32);
        let store = Arc::clone(&self.metrics);
        let counter = Arc::clone(&self.metric_batches);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_metrics(&mut bar) {
                            Ok(decoded) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: e.to_string(),
                                    }))
                                    .await;
                            }
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowTracesService for MockOtapReceiver {
    type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_traces(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowTracesStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(32);
        let store = Arc::clone(&self.traces);
        let counter = Arc::clone(&self.trace_batches);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_traces(&mut bar) {
                            Ok(decoded) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: e.to_string(),
                                    }))
                                    .await;
                            }
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowLogsService for MockOtapReceiver {
    type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_logs(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowLogsStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(32);
        let store = Arc::clone(&self.logs);
        let counter = Arc::clone(&self.log_batches);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_logs(&mut bar) {
                            Ok(decoded) => {
                                counter.fetch_add(1, Ordering::SeqCst);
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(e) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: e.to_string(),
                                    }))
                                    .await;
                            }
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn start_mock_otap_server() -> (
    std::net::SocketAddr,
    MockOtapReceiver,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockOtapReceiver::default();
    let sm = mock.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ArrowMetricsServiceServer::new(sm.clone()))
            .add_service(ArrowTracesServiceServer::new(sm.clone()))
            .add_service(ArrowLogsServiceServer::new(sm))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (addr, mock, server)
}

#[tokio::test]
async fn sdk_to_collector_to_otap_grpc_end_to_end_all_three_signals() {
    let (addr, mock, server_handle) = start_mock_otap_server().await;
    let dir = tempdir().unwrap();
    let file_path = dir.path().join("otap_e2e.otlp");

    let cfg = CollectorConfig {
        mmap_file: None,
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        export_protocol: ExportProtocol::Otap,
        otap_ipc_compression: IpcCompression::Zstd,
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let collector_handle = tokio::spawn(async move {
        run_collector(cfg, c_shutdown).await.unwrap();
    });

    // Write all 3 signals using the real OtlpMmapSdk into a real mmap file.
    let sdk = OtlpMmapSdk::create(
        &file_path,
        SdkConfig::with_preset(SizingPreset::Edge2MiB, "otap-e2e-service"),
    )
    .unwrap();
    let tracer = sdk.tracer("otap.e2e.scope", "0.2.0").unwrap();
    let meter = sdk.meter("otap.e2e.scope", "0.2.0").unwrap();
    let logger = sdk.logger("otap.e2e.scope", "0.2.0").unwrap();

    let counter = meter
        .u64_counter("otap.requests", "total requests", "{req}")
        .unwrap();
    let hist = meter
        .f64_histogram("otap.latency_ms", "latency", "ms", vec![10.0, 50.0, 100.0])
        .unwrap();
    let gauge = meter
        .f64_gauge("otap.queue_depth", "queue depth", "1")
        .unwrap();
    let aset = sdk
        .intern_attribute_set(&[
            ("http.method", AttrValue::from("POST")),
            ("http.route", AttrValue::from("/v1/telemetry")),
        ])
        .unwrap();

    const COUNT: usize = 20;
    for i in 0..COUNT {
        let span = tracer
            .start_span(
                &format!("otap-span-{i}"),
                SpanKind::Server,
                None,
                &[
                    ("http.method", AttrValue::from("POST")),
                    ("seq", AttrValue::Int(i as i64)),
                ],
            )
            .unwrap();
        span.add_event("processed", &[("step", AttrValue::from("encode"))])
            .unwrap();
        let ctx = span.context();
        span.end_with_status(SpanStatus::Ok, None).unwrap();

        let body = AttrValue::from(format!("otap log message {i}"));
        logger
            .emit(
                Some("otap.event"),
                9,
                Some("INFO"),
                Some(&body),
                Some(ctx),
                &[("http.method", AttrValue::from("POST"))],
            )
            .unwrap();

        counter.add_with_attr_set(1, aset).unwrap();
        hist.record_with_attr_set(((i % 4) as f64 + 1.0) * 15.0, aset)
            .unwrap();
        gauge.record_with_attr_set(i as f64, aset).unwrap();
    }
    sdk.shutdown();

    // Wait for all 3 signals to arrive over live OTAP Arrow streams.
    for _ in 0..60 {
        let spans: usize = mock
            .traces
            .lock()
            .iter()
            .flat_map(|r| &r.resource_spans)
            .flat_map(|rs| &rs.scope_spans)
            .map(|ss| ss.spans.len())
            .sum();
        let logs: usize = mock
            .logs
            .lock()
            .iter()
            .flat_map(|r| &r.resource_logs)
            .flat_map(|rl| &rl.scope_logs)
            .map(|sl| sl.log_records.len())
            .sum();
        let has_all_metrics = mock.metrics.lock().iter().any(|r| {
            r.resource_metrics
                .iter()
                .flat_map(|rm| &rm.scope_metrics)
                .flat_map(|sm| &sm.metrics)
                .any(|m| {
                    m.name == "otap.requests"
                        && matches!(
                            m.data,
                            Some(MetricData::Sum(ref s))
                                if s.data_points.iter().any(|dp| {
                                    dp.value == Some(number_data_point::Value::AsInt(COUNT as i64))
                                })
                        )
                })
        });
        if spans >= COUNT && logs >= COUNT && has_all_metrics {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    collector_handle.await.unwrap();
    server_handle.abort();

    // Verify all 3 OTAP Arrow services received decoded batches.
    assert!(mock.metric_batches.load(Ordering::SeqCst) >= 1);
    assert!(mock.trace_batches.load(Ordering::SeqCst) >= 1);
    assert!(mock.log_batches.load(Ordering::SeqCst) >= 1);

    // 1. Verify Traces decoded from ArrowTracesService
    let traces = mock.traces.lock();
    let all_spans: Vec<_> = traces
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| {
            let svc = rs
                .resource
                .as_ref()
                .and_then(|res| res.attributes.iter().find(|kv| kv.key == "service.name"))
                .and_then(|kv| kv.value.as_ref())
                .and_then(|v| v.value.as_ref());
            assert_eq!(
                svc,
                Some(&ProtoValue::StringValue("otap-e2e-service".into()))
            );
            &rs.scope_spans
        })
        .flat_map(|ss| {
            assert_eq!(ss.scope.as_ref().unwrap().name, "otap.e2e.scope");
            &ss.spans
        })
        .collect();
    assert_eq!(all_spans.len(), COUNT);
    assert!(all_spans.iter().any(|s| s.name == "otap-span-0"));
    assert!(all_spans.iter().any(|s| s.name == "otap-span-19"));
    for s in &all_spans {
        assert_eq!(s.events.len(), 1);
        assert_eq!(s.events[0].name, "processed");
        assert_eq!(s.status.as_ref().unwrap().code, 1);
    }

    // 2. Verify Logs decoded from ArrowLogsService
    let logs = mock.logs.lock();
    let all_logs: Vec<_> = logs
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .flat_map(|sl| &sl.log_records)
        .collect();
    assert_eq!(all_logs.len(), COUNT);
    for lr in &all_logs {
        assert_eq!(lr.event_name, "otap.event");
        assert_eq!(lr.severity_number, 9);
        assert_eq!(lr.severity_text, "INFO");
        assert_eq!(lr.trace_id.len(), 16);
        assert_eq!(lr.span_id.len(), 8);
    }
    assert!(all_logs.iter().any(|lr| {
        lr.body.as_ref().and_then(|b| b.value.as_ref())
            == Some(&ProtoValue::StringValue("otap log message 0".into()))
    }));

    // 3. Verify Metrics decoded from ArrowMetricsService
    let metrics = mock.metrics.lock();
    let mut max_sum = 0i64;
    let mut max_hist_count = 0u64;
    let mut saw_gauge = false;
    for req in metrics.iter() {
        for rm in &req.resource_metrics {
            for sm in &rm.scope_metrics {
                for m in &sm.metrics {
                    match (m.name.as_str(), &m.data) {
                        ("otap.requests", Some(MetricData::Sum(s))) => {
                            for dp in &s.data_points {
                                if let Some(number_data_point::Value::AsInt(v)) = dp.value {
                                    max_sum = max_sum.max(v);
                                }
                                assert!(dp.attributes.iter().any(|kv| kv.key == "http.method"
                                    && kv.value.as_ref().and_then(|v| v.value.as_ref())
                                        == Some(&ProtoValue::StringValue("POST".into()))));
                            }
                        }
                        ("otap.latency_ms", Some(MetricData::Histogram(h))) => {
                            for dp in &h.data_points {
                                max_hist_count = max_hist_count.max(dp.count);
                                assert_eq!(dp.explicit_bounds, vec![10.0, 50.0, 100.0]);
                            }
                        }
                        ("otap.queue_depth", Some(MetricData::Gauge(g)))
                            if !g.data_points.is_empty() =>
                        {
                            saw_gauge = true;
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    assert_eq!(max_sum, COUNT as i64);
    assert_eq!(max_hist_count, COUNT as u64);
    assert!(saw_gauge, "expected otap.queue_depth gauge datapoint");
}

#[tokio::test]
async fn otap_exporter_reconnects_on_transient_failure_and_resyncs_arrow_state() {
    struct FlakyOtapTracesService {
        streams_opened: Arc<AtomicUsize>,
        batches_seen: Arc<AtomicUsize>,
        decoded: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    }

    #[tonic::async_trait]
    impl ArrowTracesService for FlakyOtapTracesService {
        type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

        async fn arrow_traces(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowTracesStream>, Status> {
            let stream_num = self.streams_opened.fetch_add(1, Ordering::SeqCst) + 1;
            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel(8);
            let batches_seen = Arc::clone(&self.batches_seen);
            let decoded_store = Arc::clone(&self.decoded);

            tokio::spawn(async move {
                let mut decoder = OtapDecoder::new();
                while let Some(Ok(mut bar)) = inbound.next().await {
                    batches_seen.fetch_add(1, Ordering::SeqCst);
                    let batch_id = bar.batch_id;
                    if stream_num < 3 {
                        // Fail first 2 streams transiently; client must drop stream & open a new
                        // stream with fresh Arrow IPC schema/dictionary state.
                        let _ = tx
                            .send(Ok(BatchStatus {
                                batch_id,
                                status_code: StatusCode::Unavailable as i32,
                                status_message: "transient overload".to_owned(),
                            }))
                            .await;
                        break;
                    }
                    let decoded = decoder.decode_traces(&mut bar).unwrap();
                    decoded_store.lock().push(decoded);
                    let _ = tx
                        .send(Ok(BatchStatus {
                            batch_id,
                            status_code: StatusCode::Ok as i32,
                            status_message: String::new(),
                        }))
                        .await;
                }
            });

            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let streams_opened = Arc::new(AtomicUsize::new(0));
    let batches_seen = Arc::new(AtomicUsize::new(0));
    let decoded = Arc::new(Mutex::new(Vec::new()));

    let svc = FlakyOtapTracesService {
        streams_opened: Arc::clone(&streams_opened),
        batches_seen: Arc::clone(&batches_seen),
        decoded: Arc::clone(&decoded),
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ArrowTracesServiceServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let exporter = OtapGrpcExporter::new(format!("http://{addr}"), 3, IpcCompression::Lz4).unwrap();
    let req = ExportTraceServiceRequest {
        resource_spans: vec![opentelemetry_proto::tonic::trace::v1::ResourceSpans {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource::default()),
            scope_spans: vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope::default(),
                ),
                spans: vec![opentelemetry_proto::tonic::trace::v1::Span {
                    trace_id: vec![0x44; 16],
                    span_id: vec![0x55; 8],
                    name: "reconnected-span".to_owned(),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };

    exporter.export_traces(req).await.unwrap();
    exporter.shutdown().await.unwrap();
    server.abort();

    assert_eq!(streams_opened.load(Ordering::SeqCst), 3);
    assert_eq!(batches_seen.load(Ordering::SeqCst), 3);
    let guard = decoded.lock();
    assert_eq!(guard.len(), 1);
    assert_eq!(
        guard[0].resource_spans[0].scope_spans[0].spans[0].name,
        "reconnected-span"
    );
}

#[tokio::test]
async fn otap_exporter_does_not_retry_permanent_rejection_and_cancels_on_shutdown() {
    struct RejectingOtapLogsService {
        batches_seen: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl ArrowLogsService for RejectingOtapLogsService {
        type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;

        async fn arrow_logs(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowLogsStream>, Status> {
            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel(8);
            let batches_seen = Arc::clone(&self.batches_seen);

            tokio::spawn(async move {
                while let Some(Ok(bar)) = inbound.next().await {
                    batches_seen.fetch_add(1, Ordering::SeqCst);
                    let _ = tx
                        .send(Ok(BatchStatus {
                            batch_id: bar.batch_id,
                            status_code: StatusCode::InvalidArgument as i32,
                            status_message: "bad schema".to_owned(),
                        }))
                        .await;
                }
            });

            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let batches_seen = Arc::new(AtomicUsize::new(0));
    let svc = RejectingOtapLogsService {
        batches_seen: Arc::clone(&batches_seen),
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ArrowLogsServiceServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let exporter =
        OtapGrpcExporter::new(format!("http://{addr}"), 5, IpcCompression::Zstd).unwrap();
    let req = ExportLogsServiceRequest {
        resource_logs: vec![opentelemetry_proto::tonic::logs::v1::ResourceLogs {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource::default()),
            scope_logs: vec![opentelemetry_proto::tonic::logs::v1::ScopeLogs {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope::default(),
                ),
                log_records: vec![opentelemetry_proto::tonic::logs::v1::LogRecord {
                    severity_number: 9,
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };

    let err = exporter.export_logs(req).await.unwrap_err();
    assert!(matches!(
        err.downcast_ref::<OtapError>(),
        Some(OtapError::BatchRejected {
            status_code: StatusCode::InvalidArgument,
            ..
        })
    ));
    assert_eq!(batches_seen.load(Ordering::SeqCst), 1);
    server.abort();

    // Shutdown cancellation check (`R-12`): retry backoff sleeps cancel immediately.
    let shutdown = Arc::new(AtomicBool::new(true));
    let notify = Arc::new(Notify::new());
    notify.notify_waiters();
    let dead_exporter = OtapGrpcExporter::new("http://127.0.0.1:1", 10, IpcCompression::Zstd)
        .unwrap()
        .with_shutdown(shutdown, notify);
    let t0 = Instant::now();
    let res = dead_exporter.export_logs(Default::default()).await;
    assert!(res.is_err());
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "shutdown must cancel OTAP retry backoff sleeps promptly"
    );
}

#[tokio::test]
async fn otap_exporter_interoperates_with_deferred_response_headers_server() {
    // Go gRPC servers (including upstream otel-collector-contrib's otelarrowreceiver)
    // wait to read the first BatchArrowRecords before sending HTTP/2 response headers.
    struct DeferredHeaderTracesService {
        decoded: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    }

    #[tonic::async_trait]
    impl ArrowTracesService for DeferredHeaderTracesService {
        type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

        async fn arrow_traces(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowTracesStream>, Status> {
            let mut inbound = request.into_inner();
            let (tx, rx) = mpsc::channel(8);
            let mut decoder = OtapDecoder::new();

            // Block BEFORE returning Ok(Response::new(...)) until the first batch arrives,
            // matching Go grpc-go's deferred response header behavior.
            let first = inbound
                .next()
                .await
                .ok_or_else(|| Status::cancelled("client closed stream before first batch"))??;
            let mut first = first;
            let first_id = first.batch_id;
            let decoded_first = decoder
                .decode_traces(&mut first)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            self.decoded.lock().push(decoded_first);
            let _ = tx
                .send(Ok(BatchStatus {
                    batch_id: first_id,
                    status_code: StatusCode::Ok as i32,
                    status_message: String::new(),
                }))
                .await;

            let decoded_store = Arc::clone(&self.decoded);
            tokio::spawn(async move {
                while let Some(Ok(mut bar)) = inbound.next().await {
                    let batch_id = bar.batch_id;
                    let decoded = decoder.decode_traces(&mut bar).unwrap();
                    decoded_store.lock().push(decoded);
                    let _ = tx
                        .send(Ok(BatchStatus {
                            batch_id,
                            status_code: StatusCode::Ok as i32,
                            status_message: String::new(),
                        }))
                        .await;
                }
            });

            Ok(Response::new(ReceiverStream::new(rx)))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let decoded = Arc::new(Mutex::new(Vec::new()));
    let svc = DeferredHeaderTracesService {
        decoded: Arc::clone(&decoded),
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ArrowTracesServiceServer::new(svc))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let exporter = OtapGrpcExporter::new(format!("http://{addr}"), 0, IpcCompression::Zstd)
        .unwrap()
        .with_ack_timeout(Duration::from_secs(3));
    for name in ["first-deferred-span", "second-streamed-span"] {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![opentelemetry_proto::tonic::trace::v1::ResourceSpans {
                resource: Some(opentelemetry_proto::tonic::resource::v1::Resource::default()),
                scope_spans: vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                    scope: Some(
                        opentelemetry_proto::tonic::common::v1::InstrumentationScope::default(),
                    ),
                    spans: vec![opentelemetry_proto::tonic::trace::v1::Span {
                        trace_id: vec![0x11; 16],
                        span_id: vec![0x22; 8],
                        name: name.to_owned(),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        exporter.export_traces(req).await.unwrap();
    }
    exporter.shutdown().await.unwrap();
    server.abort();

    let guard = decoded.lock();
    assert_eq!(guard.len(), 2);
    assert_eq!(
        guard[0].resource_spans[0].scope_spans[0].spans[0].name,
        "first-deferred-span"
    );
    assert_eq!(
        guard[1].resource_spans[0].scope_spans[0].spans[0].name,
        "second-streamed-span"
    );
}
