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

#[test]
fn otap_roundtrip_preserves_exemplar_filtered_attributes_and_cumulative_reset() {
    use otlp_mmap_collector::MetricStorage;
    use otlp_mmap_collector::otap::OtapEncoder;
    use otlp_mmap_core::codec01::{
        MeasurementWrite, MetricValue, decode_measurement, encode_measurement,
    };
    use otlp_mmap_core::dict_codec::{
        AggregationConfig, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
    };
    use otlp_mmap_core::file::{MmapReader, MmapWriter};
    use otlp_mmap_core::layout::FileConfig;
    use otlp_mmap_core::tlv::{AnyValueRef, SpanContext, TlvAttrRef};

    let dir = tempdir().unwrap();
    let path = dir.path().join("otap_exemplars.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let k_keep = d.intern_string("http.route").unwrap();
    let k_drop = d.intern_string("trace.user_id").unwrap();
    let scope_name = d.intern_string("otap.exemplar.scope").unwrap();
    let sum_name = d.intern_string("otap.filtered.sum").unwrap();
    let hist_name = d.intern_string("otap.filtered.hist").unwrap();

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
            name_ref: sum_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            allowed_attr_key_refs: vec![k_keep],
            metadata_attrs: vec![],
            is_async: false,
        })
        .unwrap();
    let hist_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: hist_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![10.0, 50.0],
            },
            allowed_attr_key_refs: vec![k_keep],
            metadata_attrs: vec![],
            is_async: false,
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::new(1000);
    let mut buf = [0u8; 512];
    let attrs = [
        TlvAttrRef::new(k_keep as u64, AnyValueRef::String("/checkout")),
        TlvAttrRef::new(k_drop as u64, AnyValueRef::String("usr-999")),
    ];

    let n1 = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: sum_ref,
            time_unix_nano: 2000,
            value: MetricValue::Int(4),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: Some(SpanContext {
                trace_id: [0x12; 16],
                span_id: [0x34; 8],
                flags: 1,
            }),
            attrs: &attrs,
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n1]).unwrap(), dict);

    let n2 = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: hist_ref,
            time_unix_nano: 2001,
            value: MetricValue::Double(25.0),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: Some(SpanContext {
                trace_id: [0x56; 16],
                span_id: [0x78; 8],
                flags: 1,
            }),
            attrs: &attrs,
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n2]).unwrap(), dict);

    let req_cycle1 = storage.export_otlp(dict, 3000).unwrap();
    let req_cycle2 = storage.export_otlp(dict, 4000).unwrap();

    let mut encoder = OtapEncoder::with_compression(IpcCompression::Zstd);
    let mut decoder = OtapDecoder::new();

    let mut bar1 = encoder.encode_metrics(&req_cycle1).unwrap();
    let decoded1 = decoder.decode_metrics(&mut bar1).unwrap();
    let metrics1 = &decoded1.resource_metrics[0].scope_metrics[0].metrics;

    let sum_m = metrics1
        .iter()
        .find(|m| m.name == "otap.filtered.sum")
        .unwrap();
    if let Some(MetricData::Sum(ref s)) = sum_m.data {
        let dp = &s.data_points[0];
        assert_eq!(dp.attributes.len(), 1);
        assert_eq!(dp.attributes[0].key, "http.route");
        assert_eq!(dp.exemplars.len(), 1);
        assert_eq!(dp.exemplars[0].filtered_attributes.len(), 1);
        assert_eq!(dp.exemplars[0].filtered_attributes[0].key, "trace.user_id");
        assert_eq!(
            dp.exemplars[0].filtered_attributes[0]
                .value
                .as_ref()
                .and_then(|v| v.value.as_ref()),
            Some(&ProtoValue::StringValue("usr-999".to_owned()))
        );
    } else {
        panic!("expected Sum");
    }

    let hist_m = metrics1
        .iter()
        .find(|m| m.name == "otap.filtered.hist")
        .unwrap();
    if let Some(MetricData::Histogram(ref h)) = hist_m.data {
        let dp = &h.data_points[0];
        assert_eq!(dp.attributes.len(), 1);
        assert_eq!(dp.attributes[0].key, "http.route");
        assert_eq!(dp.exemplars.len(), 1);
        assert_eq!(dp.exemplars[0].filtered_attributes.len(), 1);
        assert_eq!(dp.exemplars[0].filtered_attributes[0].key, "trace.user_id");
        assert_eq!(
            dp.exemplars[0].filtered_attributes[0]
                .value
                .as_ref()
                .and_then(|v| v.value.as_ref()),
            Some(&ProtoValue::StringValue("usr-999".to_owned()))
        );
    } else {
        panic!("expected Histogram");
    }

    let mut bar2 = encoder.encode_metrics(&req_cycle2).unwrap();
    let decoded2 = decoder.decode_metrics(&mut bar2).unwrap();
    for m in &decoded2.resource_metrics[0].scope_metrics[0].metrics {
        match m.data.as_ref().unwrap() {
            MetricData::Sum(s) => assert!(s.data_points[0].exemplars.is_empty()),
            MetricData::Histogram(h) => assert!(h.data_points[0].exemplars.is_empty()),
            other => panic!("unexpected metric data {other:?}"),
        }
    }
}

#[test]
fn otap_roundtrip_preserves_always_on_traceless_exemplars_with_empty_ids() {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
    use opentelemetry_proto::tonic::metrics::v1::{exemplar, metric::Data as MetricData};
    use otlp_mmap_collector::config::parse_config_str;
    use otlp_mmap_collector::{MetricStorage, OtapEncoder};
    use otlp_mmap_core::codec01::{
        MeasurementWrite, MetricValue, decode_measurement, encode_measurement,
    };
    use otlp_mmap_core::dict_codec::{
        AggregationConfig, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
    };
    use otlp_mmap_core::file::{MmapReader, MmapWriter};
    use otlp_mmap_core::layout::FileConfig;
    use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};
    use std::sync::Arc;
    use tempfile::tempdir;

    let dir = tempdir().unwrap();
    let path = dir.path().join("otap_traceless_exemplar.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let scope_name = d.intern_string("otap.traceless.scope").unwrap();
    let k_keep = d.intern_string("http.route").unwrap();
    let k_drop = d.intern_string("request.id").unwrap();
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
    let sum_name = d.intern_string("otap.traceless.sum").unwrap();
    let sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: sum_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            allowed_attr_key_refs: vec![k_keep],
            metadata_attrs: vec![],
            is_async: false,
        })
        .unwrap();

    let cfg = parse_config_str(
        r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: always_on
"#,
    )
    .unwrap();
    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::with_policies(
        1000,
        None,
        Arc::clone(&cfg.views),
        cfg.exemplar_filter,
        cfg.temporality_preference,
        cfg.default_histogram_aggregation,
        cfg.cardinality_limits,
        Arc::clone(&cfg.resource_merger),
    );

    let mut buf = [0u8; 512];
    let attrs = [
        TlvAttrRef::new(k_keep as u64, AnyValueRef::String("/health")),
        TlvAttrRef::new(k_drop as u64, AnyValueRef::String("req-no-trace")),
    ];
    let n = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: sum_ref,
            time_unix_nano: 2500,
            value: MetricValue::Int(30),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &attrs,
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n]).unwrap(), dict);

    let req = storage.export_otlp(dict, 3000).unwrap();
    let mut encoder = OtapEncoder::with_compression(IpcCompression::Zstd);
    let mut decoder = OtapDecoder::new();
    let mut bar = encoder.encode_metrics(&req).unwrap();
    let decoded = decoder.decode_metrics(&mut bar).unwrap();
    let m = &decoded.resource_metrics[0].scope_metrics[0].metrics[0];
    if let Some(MetricData::Sum(ref s)) = m.data {
        let dp = &s.data_points[0];
        assert_eq!(dp.exemplars.len(), 1);
        let ex = &dp.exemplars[0];
        assert!(
            ex.trace_id.is_empty(),
            "OTAP roundtrip traceless exemplar must have empty trace_id, got {:?}",
            ex.trace_id
        );
        assert!(
            ex.span_id.is_empty(),
            "OTAP roundtrip traceless exemplar must have empty span_id, got {:?}",
            ex.span_id
        );
        assert_eq!(ex.time_unix_nano, 2500);
        assert_eq!(ex.value, Some(exemplar::Value::AsInt(30)));
        assert_eq!(ex.filtered_attributes.len(), 1);
        assert_eq!(ex.filtered_attributes[0].key, "request.id");
        assert_eq!(
            ex.filtered_attributes[0]
                .value
                .as_ref()
                .and_then(|v| v.value.as_ref()),
            Some(&ProtoValue::StringValue("req-no-trace".to_owned()))
        );
    } else {
        panic!("expected Sum");
    }
}

#[tokio::test]
async fn otap_exporter_enforces_single_batch_deadline_across_retries() {
    use prost::Message;

    #[derive(Clone, PartialEq, Message)]
    struct TestRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<TestAny>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestAny {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestRetryInfo {
        #[prost(message, optional, tag = "1")]
        retry_delay: Option<TestDuration>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestDuration {
        #[prost(int64, tag = "1")]
        seconds: i64,
        #[prost(int32, tag = "2")]
        nanos: i32,
    }

    fn status_with_retry_info(code: tonic::Code, msg: &str, secs: i64, nanos: i32) -> Status {
        let info = TestRetryInfo {
            retry_delay: Some(TestDuration {
                seconds: secs,
                nanos,
            }),
        };
        let rpc_status = TestRpcStatus {
            code: code as i32,
            message: msg.to_owned(),
            details: vec![TestAny {
                type_url: "type.googleapis.com/google.rpc.RetryInfo".to_owned(),
                value: info.encode_to_vec(),
            }],
        };
        Status::with_details(code, msg, rpc_status.encode_to_vec().into())
    }

    #[derive(Clone)]
    enum OtapMode {
        /// Delay before returning an in-stream `BatchStatus::Unavailable`.
        SlowUnavailable(Duration),
        /// Immediately reject the stream with a gRPC status (e.g. carrying `RetryInfo`).
        ImmediateGrpcStatus(Status),
        /// Hang before sending HTTP/2 response headers.
        HangOnOpen(Duration),
        /// Accept the first batch (keeping the stream open), then delay and reject subsequent
        /// batches with `BatchStatus::Unavailable`.
        AcceptFirstThenSlowUnavailable(Duration),
    }

    #[derive(Clone)]
    struct DeadlineOtapService {
        mode: Arc<Mutex<OtapMode>>,
        streams_opened: Arc<AtomicUsize>,
        batches_seen: Arc<AtomicUsize>,
    }

    impl DeadlineOtapService {
        async fn serve_stream(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<ReceiverStream<Result<BatchStatus, Status>>>, Status> {
            self.streams_opened.fetch_add(1, Ordering::SeqCst);
            let mode = self.mode.lock().clone();
            match mode {
                OtapMode::ImmediateGrpcStatus(status) => Err(status),
                OtapMode::HangOnOpen(dur) => {
                    tokio::time::sleep(dur).await;
                    Err(Status::unavailable("late open failure"))
                }
                OtapMode::SlowUnavailable(dur) => {
                    let mut inbound = request.into_inner();
                    let (tx, rx) = mpsc::channel(8);
                    let batches_seen = Arc::clone(&self.batches_seen);
                    tokio::spawn(async move {
                        if let Some(Ok(bar)) = inbound.next().await {
                            batches_seen.fetch_add(1, Ordering::SeqCst);
                            if !dur.is_zero() {
                                tokio::time::sleep(dur).await;
                            }
                            let _ = tx
                                .send(Ok(BatchStatus {
                                    batch_id: bar.batch_id,
                                    status_code: StatusCode::Unavailable as i32,
                                    status_message: "transient overload".to_owned(),
                                }))
                                .await;
                        }
                    });
                    Ok(Response::new(ReceiverStream::new(rx)))
                }
                OtapMode::AcceptFirstThenSlowUnavailable(dur) => {
                    let mut inbound = request.into_inner();
                    let (tx, rx) = mpsc::channel(8);
                    let batches_seen = Arc::clone(&self.batches_seen);
                    tokio::spawn(async move {
                        while let Some(Ok(bar)) = inbound.next().await {
                            let seen = batches_seen.fetch_add(1, Ordering::SeqCst);
                            if seen == 0 {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id: bar.batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            } else {
                                tokio::time::sleep(dur).await;
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id: bar.batch_id,
                                        status_code: StatusCode::Unavailable as i32,
                                        status_message: "second batch transient failure".to_owned(),
                                    }))
                                    .await;
                                break;
                            }
                        }
                    });
                    Ok(Response::new(ReceiverStream::new(rx)))
                }
            }
        }
    }

    #[tonic::async_trait]
    impl ArrowMetricsService for DeadlineOtapService {
        type ArrowMetricsStream = ReceiverStream<Result<BatchStatus, Status>>;
        async fn arrow_metrics(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
            self.serve_stream(request).await
        }
    }

    #[tonic::async_trait]
    impl ArrowTracesService for DeadlineOtapService {
        type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;
        async fn arrow_traces(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowTracesStream>, Status> {
            self.serve_stream(request).await
        }
    }

    #[tonic::async_trait]
    impl ArrowLogsService for DeadlineOtapService {
        type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;
        async fn arrow_logs(
            &self,
            request: Request<Streaming<BatchArrowRecords>>,
        ) -> Result<Response<Self::ArrowLogsStream>, Status> {
            self.serve_stream(request).await
        }
    }

    fn sample_trace_req() -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![opentelemetry_proto::tonic::trace::v1::ResourceSpans {
                resource: Some(opentelemetry_proto::tonic::resource::v1::Resource::default()),
                scope_spans: vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                    scope: Some(
                        opentelemetry_proto::tonic::common::v1::InstrumentationScope::default(),
                    ),
                    spans: vec![opentelemetry_proto::tonic::trace::v1::Span {
                        trace_id: vec![0x11; 16],
                        span_id: vec![0x22; 8],
                        name: "deadline-span".to_owned(),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = DeadlineOtapService {
        mode: Arc::new(Mutex::new(OtapMode::SlowUnavailable(Duration::ZERO))),
        streams_opened: Arc::new(AtomicUsize::new(0)),
        batches_seen: Arc::new(AtomicUsize::new(0)),
    };
    let sm = svc.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ArrowMetricsServiceServer::new(sm.clone()))
            .add_service(ArrowTracesServiceServer::new(sm.clone()))
            .add_service(ArrowLogsServiceServer::new(sm))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    // Warm up TCP/HTTP2 channel before measuring tight deadlines.
    let warmup = OtapGrpcExporter::new(format!("http://{addr}"), 0, IpcCompression::None)
        .unwrap()
        .with_ack_timeout(Duration::from_secs(2));
    let _ = warmup.export_traces(sample_trace_req()).await;

    // 1. Repeated Unavailable across retries with timeout = 200ms, max_retries = 5:
    //    Total elapsed MUST stay bounded near 200ms (not 6 * timeout).
    svc.streams_opened.store(0, Ordering::SeqCst);
    svc.batches_seen.store(0, Ordering::SeqCst);
    *svc.mode.lock() = OtapMode::SlowUnavailable(Duration::from_millis(60));
    let exporter = OtapGrpcExporter::new(format!("http://{addr}"), 5, IpcCompression::None)
        .unwrap()
        .with_ack_timeout(Duration::from_millis(200));
    let t0 = Instant::now();
    let err = exporter
        .export_traces(sample_trace_req())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    let opened = svc.streams_opened.load(Ordering::SeqCst);
    assert!(
        matches!(
            err.downcast_ref::<OtapError>(),
            Some(OtapError::DeadlineExceeded { .. })
        ),
        "expected OtapError::DeadlineExceeded, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(450),
        "OTAP batch deadline must bound total retry time near 200ms, took {elapsed:?} across {opened} attempts"
    );
    assert!(
        (1..6).contains(&opened),
        "OTAP must stop retrying before all 6 attempts when deadline elapses, got {opened}"
    );

    // 2. RetryInfo delay (5s) exceeding remaining budget (250ms) MUST abort immediately without sleeping.
    svc.streams_opened.store(0, Ordering::SeqCst);
    *svc.mode.lock() = OtapMode::ImmediateGrpcStatus(status_with_retry_info(
        tonic::Code::Unavailable,
        "throttled",
        5,
        0,
    ));
    let exporter_ri = OtapGrpcExporter::new(format!("http://{addr}"), 5, IpcCompression::None)
        .unwrap()
        .with_ack_timeout(Duration::from_millis(250));
    let t0 = Instant::now();
    let err = exporter_ri
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    assert!(
        matches!(
            err.downcast_ref::<OtapError>(),
            Some(OtapError::DeadlineExceeded { .. })
        ),
        "expected OtapError::DeadlineExceeded, got {err:?}"
    );
    assert_eq!(
        svc.streams_opened.load(Ordering::SeqCst),
        1,
        "OTAP must not retry when RetryInfo delay exceeds remaining budget"
    );
    assert!(
        elapsed < Duration::from_millis(150),
        "OTAP must abort immediately without sleeping when RetryInfo (5s) >= remaining (250ms), took {elapsed:?}"
    );

    // 3. Hanging stream open MUST be bounded by ack_timeout (200ms), NOT DEFAULT_CONNECT_TIMEOUT (5s),
    //    and MUST NOT retry after the batch deadline expires.
    svc.streams_opened.store(0, Ordering::SeqCst);
    *svc.mode.lock() = OtapMode::HangOnOpen(Duration::from_secs(2));
    let exporter_hang = OtapGrpcExporter::new(format!("http://{addr}"), 3, IpcCompression::None)
        .unwrap()
        .with_ack_timeout(Duration::from_millis(200));
    let t0 = Instant::now();
    let err = exporter_hang
        .export_logs(ExportLogsServiceRequest::default())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    assert!(
        matches!(
            err.downcast_ref::<OtapError>(),
            Some(OtapError::DeadlineExceeded { .. })
        ),
        "expected OtapError::DeadlineExceeded, got {err:?}"
    );
    assert_eq!(svc.streams_opened.load(Ordering::SeqCst), 1);
    assert!(
        elapsed >= Duration::from_millis(180) && elapsed < Duration::from_millis(450),
        "OTAP stream open must time out once at ~200ms batch deadline (not 5s connect_timeout), took {elapsed:?}"
    );

    // 4. Existing open stream `send_and_ack` + reconnect retry MUST share a single batch deadline.
    svc.streams_opened.store(0, Ordering::SeqCst);
    svc.batches_seen.store(0, Ordering::SeqCst);
    *svc.mode.lock() = OtapMode::AcceptFirstThenSlowUnavailable(Duration::from_millis(110));
    let exporter_open = OtapGrpcExporter::new(format!("http://{addr}"), 5, IpcCompression::None)
        .unwrap()
        .with_ack_timeout(Duration::from_millis(220));
    // First batch opens the persistent stream and succeeds.
    exporter_open
        .export_traces(sample_trace_req())
        .await
        .unwrap();
    assert_eq!(svc.streams_opened.load(Ordering::SeqCst), 1);

    // Second batch uses `send_and_ack` on the open stream, fails after 110ms, and any retry is
    // bounded by the remaining ~110ms of the single 220ms batch deadline.
    let t0 = Instant::now();
    let err = exporter_open
        .export_traces(sample_trace_req())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    assert!(
        matches!(
            err.downcast_ref::<OtapError>(),
            Some(OtapError::DeadlineExceeded { .. })
        ),
        "expected OtapError::DeadlineExceeded on second batch, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(450),
        "OTAP open-stream send_and_ack + reconnect must stay bounded by 220ms batch deadline, took {elapsed:?}"
    );

    exporter_open.shutdown().await.unwrap();
    server.abort();
}
