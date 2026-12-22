#![deny(unsafe_code)]

//! End-to-end tests for dynamic downstream exporter authentication (`bearer_token_file`)
//! across both `otlp_grpc` and `otap_grpc`, including declarative config validation,
//! `--validate-config` offline checks, reactive `UNAUTHENTICATED` reload with zero dropped
//! batches, and proactive OTAP stream rotation.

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
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, InstrumentationScope, KeyValue, any_value::Value as AnyVal,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    metric::Data, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use otlp_mmap_collector::otap::{
    BatchArrowRecords, BatchStatus, OtapDecoder, StatusCode,
    arrow_logs_service_server::{ArrowLogsService, ArrowLogsServiceServer},
    arrow_metrics_service_server::{ArrowMetricsService, ArrowMetricsServiceServer},
    arrow_traces_service_server::{ArrowTracesService, ArrowTracesServiceServer},
};
use otlp_mmap_collector::{TelemetryExporter, parse_config_str};
use parking_lot::{Mutex, RwLock};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

fn sample_metrics_req(metric_name: &str) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_owned(),
                    key_strindex: 0,
                    value: Some(AnyValue {
                        value: Some(AnyVal::StringValue("auth-e2e-svc".to_owned())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "auth.meter".to_owned(),
                    version: "1.0.0".to_owned(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                metrics: vec![Metric {
                    name: metric_name.to_owned(),
                    description: "auth test counter".to_owned(),
                    unit: "1".to_owned(),
                    metadata: vec![],
                    data: Some(Data::Sum(Sum {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![],
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            time_unix_nano: 1_700_000_001_000_000_000,
                            value: Some(number_data_point::Value::AsInt(7)),
                            exemplars: vec![],
                            flags: 0,
                        }],
                        aggregation_temporality: AggregationTemporality::Cumulative as i32,
                        is_monotonic: true,
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn sample_traces_req(span_name: &str) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_owned(),
                    key_strindex: 0,
                    value: Some(AnyValue {
                        value: Some(AnyVal::StringValue("auth-e2e-svc".to_owned())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "auth.tracer".to_owned(),
                    version: "1.0.0".to_owned(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                spans: vec![Span {
                    trace_id: vec![0x33; 16],
                    span_id: vec![0x44; 8],
                    trace_state: String::new(),
                    parent_span_id: vec![],
                    flags: 1,
                    name: span_name.to_owned(),
                    kind: 2,
                    start_time_unix_nano: 1_700_000_000_000_000_000,
                    end_time_unix_nano: 1_700_000_000_500_000_000,
                    attributes: vec![],
                    dropped_attributes_count: 0,
                    events: vec![],
                    dropped_events_count: 0,
                    links: vec![],
                    dropped_links_count: 0,
                    status: None,
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn sample_logs_req(body: &str) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_owned(),
                    key_strindex: 0,
                    value: Some(AnyValue {
                        value: Some(AnyVal::StringValue("auth-e2e-svc".to_owned())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "auth.logger".to_owned(),
                    version: "1.0.0".to_owned(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                log_records: vec![LogRecord {
                    time_unix_nano: 1_700_000_000_000_000_000,
                    observed_time_unix_nano: 1_700_000_000_100_000_000,
                    severity_number: 9,
                    severity_text: "INFO".to_owned(),
                    body: Some(AnyValue {
                        value: Some(AnyVal::StringValue(body.to_owned())),
                    }),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                    flags: 0,
                    trace_id: vec![],
                    span_id: vec![],
                    event_name: String::new(),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

struct AuthMockState {
    accepted_auth_values: RwLock<Vec<String>>,
    unauthenticated_rejections: AtomicUsize,
    seen_auth_headers: Mutex<Vec<String>>,
    otlp_metrics: Mutex<Vec<ExportMetricsServiceRequest>>,
    otlp_traces: Mutex<Vec<ExportTraceServiceRequest>>,
    otlp_logs: Mutex<Vec<ExportLogsServiceRequest>>,
    otap_metrics: Mutex<Vec<ExportMetricsServiceRequest>>,
    otap_traces: Mutex<Vec<ExportTraceServiceRequest>>,
    otap_logs: Mutex<Vec<ExportLogsServiceRequest>>,
    otap_stream_opens: AtomicUsize,
}

impl AuthMockState {
    fn new(initial_expected: &str) -> Arc<Self> {
        Arc::new(Self {
            accepted_auth_values: RwLock::new(vec![initial_expected.to_owned()]),
            unauthenticated_rejections: AtomicUsize::new(0),
            seen_auth_headers: Mutex::new(Vec::new()),
            otlp_metrics: Mutex::new(Vec::new()),
            otlp_traces: Mutex::new(Vec::new()),
            otlp_logs: Mutex::new(Vec::new()),
            otap_metrics: Mutex::new(Vec::new()),
            otap_traces: Mutex::new(Vec::new()),
            otap_logs: Mutex::new(Vec::new()),
            otap_stream_opens: AtomicUsize::new(0),
        })
    }

    fn set_accepted(&self, values: Vec<String>) {
        *self.accepted_auth_values.write() = values;
    }

    fn check_auth(&self, meta: &MetadataMap) -> Result<String, Status> {
        let Some(val) = meta.get("authorization").and_then(|v| v.to_str().ok()) else {
            self.unauthenticated_rejections
                .fetch_add(1, Ordering::Relaxed);
            return Err(Status::unauthenticated("missing authorization header"));
        };
        let accepted = self.accepted_auth_values.read();
        if !accepted.iter().any(|allowed| allowed == val) {
            self.unauthenticated_rejections
                .fetch_add(1, Ordering::Relaxed);
            return Err(Status::unauthenticated("token expired or rotated"));
        }
        self.seen_auth_headers.lock().push(val.to_owned());
        Ok(val.to_owned())
    }
}

#[derive(Clone)]
struct AuthMockService {
    state: Arc<AuthMockState>,
}

#[tonic::async_trait]
impl MetricsService for AuthMockService {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.state.check_auth(request.metadata())?;
        self.state.otlp_metrics.lock().push(request.into_inner());
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for AuthMockService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.state.check_auth(request.metadata())?;
        self.state.otlp_traces.lock().push(request.into_inner());
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for AuthMockService {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.state.check_auth(request.metadata())?;
        self.state.otlp_logs.lock().push(request.into_inner());
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl ArrowMetricsService for AuthMockService {
    type ArrowMetricsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let stream_auth = self.state.check_auth(request.metadata())?;
        self.state.otap_stream_opens.fetch_add(1, Ordering::Relaxed);
        let state = Arc::clone(&self.state);
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(msg) = inbound.next().await {
                match msg {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        // Re-check stream token against current server policy so rotated tokens
                        // abort an already-open stream with UNAUTHENTICATED.
                        let still_valid = state
                            .accepted_auth_values
                            .read()
                            .iter()
                            .any(|a| a == &stream_auth);
                        if !still_valid {
                            state
                                .unauthenticated_rejections
                                .fetch_add(1, Ordering::Relaxed);
                            let _ = tx
                                .send(Err(Status::unauthenticated("stream bearer token expired")))
                                .await;
                            break;
                        }
                        let decoded = decoder.decode_metrics(&mut bar).unwrap();
                        state.otap_metrics.lock().push(decoded);
                        let _ = tx
                            .send(Ok(BatchStatus {
                                batch_id,
                                status_code: StatusCode::Ok as i32,
                                status_message: String::new(),
                            }))
                            .await;
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowTracesService for AuthMockService {
    type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_traces(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowTracesStream>, Status> {
        let stream_auth = self.state.check_auth(request.metadata())?;
        self.state.otap_stream_opens.fetch_add(1, Ordering::Relaxed);
        let state = Arc::clone(&self.state);
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(msg) = inbound.next().await {
                match msg {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        let still_valid = state
                            .accepted_auth_values
                            .read()
                            .iter()
                            .any(|a| a == &stream_auth);
                        if !still_valid {
                            state
                                .unauthenticated_rejections
                                .fetch_add(1, Ordering::Relaxed);
                            let _ = tx
                                .send(Err(Status::unauthenticated("stream bearer token expired")))
                                .await;
                            break;
                        }
                        let decoded = decoder.decode_traces(&mut bar).unwrap();
                        state.otap_traces.lock().push(decoded);
                        let _ = tx
                            .send(Ok(BatchStatus {
                                batch_id,
                                status_code: StatusCode::Ok as i32,
                                status_message: String::new(),
                            }))
                            .await;
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowLogsService for AuthMockService {
    type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_logs(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowLogsStream>, Status> {
        let stream_auth = self.state.check_auth(request.metadata())?;
        self.state.otap_stream_opens.fetch_add(1, Ordering::Relaxed);
        let state = Arc::clone(&self.state);
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(msg) = inbound.next().await {
                match msg {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        let still_valid = state
                            .accepted_auth_values
                            .read()
                            .iter()
                            .any(|a| a == &stream_auth);
                        if !still_valid {
                            state
                                .unauthenticated_rejections
                                .fetch_add(1, Ordering::Relaxed);
                            let _ = tx
                                .send(Err(Status::unauthenticated("stream bearer token expired")))
                                .await;
                            break;
                        }
                        let decoded = decoder.decode_logs(&mut bar).unwrap();
                        state.otap_logs.lock().push(decoded);
                        let _ = tx
                            .send(Ok(BatchStatus {
                                batch_id,
                                status_code: StatusCode::Ok as i32,
                                status_message: String::new(),
                            }))
                            .await;
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn spawn_auth_mock_server(
    state: Arc<AuthMockState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let svc = AuthMockService { state };
    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(MetricsServiceServer::new(svc.clone()))
            .add_service(TraceServiceServer::new(svc.clone()))
            .add_service(LogsServiceServer::new(svc.clone()))
            .add_service(
                ArrowMetricsServiceServer::new(svc.clone())
                    .accept_compressed(CompressionEncoding::Zstd),
            )
            .add_service(
                ArrowTracesServiceServer::new(svc.clone())
                    .accept_compressed(CompressionEncoding::Zstd),
            )
            .add_service(
                ArrowLogsServiceServer::new(svc).accept_compressed(CompressionEncoding::Zstd),
            )
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn bearer_token_file_declarative_config_inheritance_overrides_and_cli_validate() {
    let dir = tempdir().unwrap();
    let default_tok = dir.path().join("default.token");
    let override_tok = dir.path().join("override.token");
    std::fs::write(&default_tok, "super-secret-default-token\n").unwrap();
    std::fs::write(&override_tok, "super-secret-override-token\n").unwrap();

    // 1. default_auth applies across signals while per-exporter auth overrides it.
    let yaml = format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_endpoint: http://127.0.0.1:4317
      default_auth:
        bearer_token_file:
          path: {default_tok}
          refresh_interval_ms: 5000
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: http://127.0.0.1:4317
            auth:
              bearer_token_file:
                path: {override_tok}
                scheme: ""
                header: X-Api-Key
                refresh_interval_ms: 2000
"#,
        default_tok = default_tok.display(),
        override_tok = override_tok.display(),
    );
    let cfg = parse_config_str(&yaml).unwrap();
    assert_eq!(
        cfg.metrics_exporter.auth.as_ref().unwrap().header_name(),
        "authorization"
    );
    assert_eq!(
        cfg.logs_exporter.auth.as_ref().unwrap().header_name(),
        "authorization"
    );
    assert_eq!(
        cfg.traces_exporter.auth.as_ref().unwrap().header_name(),
        "x-api-key"
    );

    // 2. --validate-config succeeds offline and never prints raw token values.
    let cfg_path = dir.path().join("valid-auth.yaml");
    std::fs::write(&cfg_path, &yaml).unwrap();
    let bin = env!("CARGO_BIN_EXE_otlp-mmap-collector");
    let out = Command::new(bin)
        .args(["--validate-config", "--config", cfg_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "expected --validate-config success:\nstderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("auth: bearer_token_file(header=authorization)"));
    assert!(stdout.contains("auth: bearer_token_file(header=x-api-key)"));
    assert!(!stdout.contains("super-secret-default-token"));
    assert!(!stdout.contains("super-secret-override-token"));

    // 3. --validate-config fails fast when bearer_token_file does not exist.
    let missing_yaml = format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        bearer_token_file:
          path: {}
"#,
        dir.path().join("does-not-exist.token").display()
    );
    let missing_path = dir.path().join("missing-auth.yaml");
    std::fs::write(&missing_path, &missing_yaml).unwrap();
    let bad_out = Command::new(bin)
        .args([
            "--validate-config",
            "--config",
            missing_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());

    // 4. Static header collision is rejected.
    let conflict_yaml = format!(
        r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            headers:
              - name: Authorization
                value: Bearer static-secret
            auth:
              bearer_token_file:
                path: {}
"#,
        default_tok.display()
    );
    let err = parse_config_str(&conflict_yaml).unwrap_err();
    assert!(
        err.to_string()
            .contains("conflicting authentication configuration"),
        "unexpected error: {err}"
    );
    assert!(!err.to_string().contains("static-secret"));

    // 5. refresh_interval_ms below 1000 ms is rejected.
    let too_fast_yaml = format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        bearer_token_file:
          path: {}
          refresh_interval_ms: 250
"#,
        default_tok.display()
    );
    assert!(parse_config_str(&too_fast_yaml).is_err());

    // 6. Empty auth block is rejected.
    let empty_auth_yaml = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth: {}
"#;
    assert!(parse_config_str(empty_auth_yaml).is_err());
}

#[tokio::test]
async fn bearer_token_file_rotates_reactively_and_proactively_across_otlp_and_otap() {
    let dir = tempdir().unwrap();
    let token_path = dir.path().join("token");
    std::fs::write(&token_path, "token-v1\n").unwrap();

    let state = AuthMockState::new("Bearer token-v1");
    let (endpoint, server_handle) = spawn_auth_mock_server(Arc::clone(&state)).await;

    // Configure BOTH OTLP and OTAP exporters via declarative YAML with refresh_interval_ms=1000
    // and max_retries=0 so that reactive UNAUTHENTICATED recovery MUST succeed on its own!
    let yaml = format!(
        r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: {endpoint}
            auth:
              bearer_token_file:
                path: {tok}
                refresh_interval_ms: 1000
tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: {endpoint}
            auth:
              bearer_token_file:
                path: {tok}
                refresh_interval_ms: 1000
"#,
        tok = token_path.display()
    );
    let cfg = parse_config_str(&yaml).unwrap();
    let otlp = TelemetryExporter::from_spec(&cfg.metrics_exporter, 0).unwrap();
    let otap = TelemetryExporter::from_spec(&cfg.traces_exporter, 0).unwrap();

    // Phase 1: initial batches succeed with token-v1 on both OTLP (all 3 signals) and OTAP (all 3 signals).
    otlp.export_metrics(sample_metrics_req("m_v1"))
        .await
        .unwrap();
    otlp.export_traces(sample_traces_req("s_v1")).await.unwrap();
    otlp.export_logs(sample_logs_req("l_v1")).await.unwrap();

    otap.export_metrics(sample_metrics_req("m_v1"))
        .await
        .unwrap();
    otap.export_traces(sample_traces_req("s_v1")).await.unwrap();
    otap.export_logs(sample_logs_req("l_v1")).await.unwrap();

    assert_eq!(state.otlp_metrics.lock().len(), 1);
    assert_eq!(state.otlp_traces.lock().len(), 1);
    assert_eq!(state.otlp_logs.lock().len(), 1);
    assert_eq!(state.otap_metrics.lock().len(), 1);
    assert_eq!(state.otap_traces.lock().len(), 1);
    assert_eq!(state.otap_logs.lock().len(), 1);
    assert_eq!(state.unauthenticated_rejections.load(Ordering::Relaxed), 0);
    let opens_after_v1 = state.otap_stream_opens.load(Ordering::Relaxed);
    assert_eq!(opens_after_v1, 3);

    // Phase 2: Atomic token rotation on disk + server rejects token-v1 with UNAUTHENTICATED.
    // Both OTLP and OTAP MUST reactively reload token-v2 and deliver every batch with ZERO drops!
    let tmp_tok = dir.path().join("token.tmp");
    std::fs::write(&tmp_tok, "token-v2\n").unwrap();
    std::fs::rename(&tmp_tok, &token_path).unwrap();
    state.set_accepted(vec!["Bearer token-v2".to_owned()]);

    otlp.export_metrics(sample_metrics_req("m_v2"))
        .await
        .unwrap();
    otlp.export_traces(sample_traces_req("s_v2")).await.unwrap();
    otlp.export_logs(sample_logs_req("l_v2")).await.unwrap();

    otap.export_metrics(sample_metrics_req("m_v2"))
        .await
        .unwrap();
    otap.export_traces(sample_traces_req("s_v2")).await.unwrap();
    otap.export_logs(sample_logs_req("l_v2")).await.unwrap();

    assert_eq!(state.otlp_metrics.lock().len(), 2);
    assert_eq!(state.otlp_traces.lock().len(), 2);
    assert_eq!(state.otlp_logs.lock().len(), 2);
    assert_eq!(state.otap_metrics.lock().len(), 2);
    assert_eq!(state.otap_traces.lock().len(), 2);
    assert_eq!(state.otap_logs.lock().len(), 2);
    // At least 1 rejection on OTLP + 1 on OTAP triggered reactive reloads!
    assert!(state.unauthenticated_rejections.load(Ordering::Relaxed) >= 2);
    let opens_after_v2 = state.otap_stream_opens.load(Ordering::Relaxed);
    assert!(
        opens_after_v2 >= opens_after_v1 + 3,
        "expected OTAP streams to reconnect with token-v2"
    );

    // Phase 3: Proactive periodic rotation (refresh_interval_ms = 1000) without UNAUTHENTICATED.
    // Server accepts BOTH token-v2 and token-v3 during grace window; OTAP must proactively close
    // its v2 stream and open a fresh v3 stream once the refresh interval elapses!
    let tmp_tok3 = dir.path().join("token.tmp3");
    std::fs::write(&tmp_tok3, "token-v3\n").unwrap();
    std::fs::rename(&tmp_tok3, &token_path).unwrap();
    state.set_accepted(vec![
        "Bearer token-v2".to_owned(),
        "Bearer token-v3".to_owned(),
    ]);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

    let rej_before_v3 = state.unauthenticated_rejections.load(Ordering::Relaxed);
    otap.export_metrics(sample_metrics_req("m_v3"))
        .await
        .unwrap();
    otlp.export_metrics(sample_metrics_req("m_v3"))
        .await
        .unwrap();

    assert_eq!(
        state.unauthenticated_rejections.load(Ordering::Relaxed),
        rej_before_v3,
        "proactive refresh should rotate cleanly without UNAUTHENTICATED"
    );
    assert!(
        state.otap_stream_opens.load(Ordering::Relaxed) > opens_after_v2,
        "expected OTAP to proactively reconnect its metrics stream for token-v3"
    );
    let seen = state.seen_auth_headers.lock().clone();
    assert!(seen.iter().any(|h| h == "Bearer token-v3"));

    otap.shutdown().await.unwrap();
    server_handle.abort();
}
