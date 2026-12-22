#![deny(unsafe_code)]

//! End-to-end tests for dynamic downstream exporter authentication (`bearer_token_file`)
//! across both `otlp_grpc` and `otap_grpc`, including declarative config validation,
//! `--validate-config` offline checks, reactive `UNAUTHENTICATED` reload with zero dropped
//! batches, and proactive OTAP stream rotation.

use http::{Request as HttpRequest, Response as HttpResponse, StatusCode as HttpStatus};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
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
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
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

struct EphemeralStsPki {
    _dir: TempDir,
    ca_cert_path: PathBuf,
    server_cert_path: PathBuf,
    server_key_path: PathBuf,
}

fn run_openssl(args: &[&str]) {
    let output = Command::new("openssl")
        .args(args)
        .output()
        .expect("openssl CLI must be installed to run HTTPS STS integration tests");
    assert!(
        output.status.success(),
        "openssl {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn generate_sts_pki() -> EphemeralStsPki {
    let dir = tempdir().unwrap();
    let p = |name: &str| dir.path().join(name);

    let ca_key = p("ca.key");
    let ca_cert = p("ca.crt");
    let srv_key = p("sts.key");
    let srv_csr = p("sts.csr");
    let srv_cert = p("sts.crt");
    let srv_ext = p("sts.ext");

    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_cert.to_str().unwrap(),
        "-subj",
        "/CN=OTLP-MMAP STS Test Root CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);

    std::fs::write(
        &srv_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:sts.test.local,DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=sts.test.local",
    ]);

    run_openssl(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_cert.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_cert.to_str().unwrap(),
        "-days",
        "2",
        "-extfile",
        srv_ext.to_str().unwrap(),
    ]);

    EphemeralStsPki {
        _dir: dir,
        ca_cert_path: ca_cert,
        server_cert_path: srv_cert,
        server_key_path: srv_key,
    }
}

struct MockStsState {
    token_calls: AtomicUsize,
    impersonation_calls: AtomicUsize,
    expires_in_secs: u64,
    recorded_forms: Mutex<Vec<HashMap<String, String>>>,
    recorded_impersonation_auth: Mutex<Vec<String>>,
    recorded_impersonation_bodies: Mutex<Vec<serde_json::Value>>,
}

impl MockStsState {
    fn new(expires_in_secs: u64) -> Arc<Self> {
        Arc::new(Self {
            token_calls: AtomicUsize::new(0),
            impersonation_calls: AtomicUsize::new(0),
            expires_in_secs,
            recorded_forms: Mutex::new(Vec::new()),
            recorded_impersonation_auth: Mutex::new(Vec::new()),
            recorded_impersonation_bodies: Mutex::new(Vec::new()),
        })
    }
}

async fn spawn_https_mock_sts(
    pki: &EphemeralStsPki,
    sts_state: Arc<MockStsState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let cert_bytes = std::fs::read(&pki.server_cert_path).unwrap();
    let key_bytes = std::fs::read(&pki.server_key_path).unwrap();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_bytes)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(&key_bytes).unwrap();

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let state = Arc::clone(&sts_state);
            tokio::spawn(async move {
                let Ok(tls_stream) = acceptor.accept(tcp).await else {
                    return;
                };
                let svc = service_fn(move |req: HttpRequest<Incoming>| {
                    let state = Arc::clone(&state);
                    async move {
                        let path = req.uri().path().to_owned();
                        let auth_hdr = req
                            .headers()
                            .get(http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        let body_bytes = req.into_body().collect().await.unwrap().to_bytes();

                        if path == "/token" {
                            let form: HashMap<String, String> =
                                form_urlencoded::parse(&body_bytes).into_owned().collect();
                            state.recorded_forms.lock().push(form);
                            let idx = state.token_calls.fetch_add(1, Ordering::SeqCst) + 1;
                            let payload = serde_json::json!({
                                "access_token": format!("sts-tok-{idx}"),
                                "token_type": "Bearer",
                                "expires_in": state.expires_in_secs,
                            });
                            Ok::<_, hyper::Error>(
                                HttpResponse::builder()
                                    .status(HttpStatus::OK)
                                    .header(http::header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&payload).unwrap(),
                                    )))
                                    .unwrap(),
                            )
                        } else if path == "/impersonate" {
                            if let Some(a) = auth_hdr {
                                state.recorded_impersonation_auth.lock().push(a);
                            }
                            let json_body: serde_json::Value =
                                serde_json::from_slice(&body_bytes).unwrap();
                            state.recorded_impersonation_bodies.lock().push(json_body);
                            let idx = state.impersonation_calls.fetch_add(1, Ordering::SeqCst) + 1;
                            let payload = serde_json::json!({
                                "accessToken": format!("impersonated-tok-{idx}"),
                                "expireTime": "2099-01-01T00:00:00Z",
                            });
                            Ok::<_, hyper::Error>(
                                HttpResponse::builder()
                                    .status(HttpStatus::OK)
                                    .header(http::header::CONTENT_TYPE, "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&payload).unwrap(),
                                    )))
                                    .unwrap(),
                            )
                        } else {
                            Ok::<_, hyper::Error>(
                                HttpResponse::builder()
                                    .status(HttpStatus::NOT_FOUND)
                                    .body(Full::new(Bytes::from_static(b"not found")))
                                    .unwrap(),
                            )
                        }
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(tls_stream), svc)
                    .await;
            });
        }
    });

    (format!("https://{addr}"), handle)
}

#[test]
fn sts_declarative_config_validation_https_enforcement_and_offline_cli_validate() {
    let pki = generate_sts_pki();
    let dir = tempdir().unwrap();
    let subj = dir.path().join("subject.jwt");
    let secret = dir.path().join("client.secret");
    let assertion = dir.path().join("assertion.jwt");
    std::fs::write(&subj, "super-secret-subject-jwt\n").unwrap();
    std::fs::write(&secret, "super-secret-client-secret\n").unwrap();
    std::fs::write(&assertion, "super-secret-assertion-jwt\n").unwrap();

    // 1. Plaintext http:// token_url rejected unless tls.insecure: true
    let http_err = parse_config_str(&format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        sts:
          token_url: http://127.0.0.1:8080/token
          subject_token_file: {}
"#,
        subj.display()
    ))
    .unwrap_err();
    assert!(http_err.to_string().contains("plaintext http://"));

    // 2. Plaintext http:// impersonation_url rejected
    let imp_http_err = parse_config_str(&format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        sts:
          token_url: https://sts.example.com/token
          subject_token_file: {}
          impersonation_url: http://127.0.0.1:8080/impersonate
"#,
        subj.display()
    ))
    .unwrap_err();
    assert!(imp_http_err.to_string().contains("plaintext http://"));

    // 3. Mutual exclusion between bearer_token_file and sts
    let both_err = parse_config_str(&format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        bearer_token_file:
          path: {p}
        sts:
          token_url: https://sts.example.com/token
          subject_token_file: {p}
"#,
        p = subj.display()
    ))
    .unwrap_err();
    assert!(both_err.to_string().contains("not both"));

    // 4. Mutual exclusion between client_secret_file and client_assertion_file
    let dup_client_auth = parse_config_str(&format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        sts:
          token_url: https://sts.example.com/token
          grant_type: client_credentials
          client_secret_file: {}
          client_assertion_file: {}
"#,
        secret.display(),
        assertion.display()
    ))
    .unwrap_err();
    assert!(dup_client_auth.to_string().contains("mutually exclusive"));

    // 5. Token exchange requires subject_token_file
    assert!(
        parse_config_str(
            r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        sts:
          token_url: https://sts.example.com/token
"#
        )
        .is_err()
    );

    // 6. --validate-config succeeds OFFLINE against an unreachable https://127.0.0.1:1/token URL
    //    (proving zero outbound network calls) while validating local files and redacting secrets!
    let valid_sts_yaml = format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_endpoint: http://127.0.0.1:4317
      default_auth:
        sts:
          token_url: https://127.0.0.1:1/token
          subject_token_file: {}
          audience: //iam.example.com/pools/p1
          tls:
            ca_file: {}
            server_name: sts.test.local
"#,
        subj.display(),
        pki.ca_cert_path.display()
    );
    let cfg_path = dir.path().join("sts-offline.yaml");
    std::fs::write(&cfg_path, &valid_sts_yaml).unwrap();
    let bin = env!("CARGO_BIN_EXE_otlp-mmap-collector");
    let out = Command::new(bin)
        .args(["--validate-config", "--config", cfg_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "expected offline --validate-config success:\nstderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("auth: sts(grant_type=token-exchange, header=authorization)"));
    assert!(!stdout.contains("super-secret-subject-jwt"));
}

#[tokio::test]
async fn sts_https_rfc8693_token_exchange_proactive_and_reactive_refresh_otlp_and_otap() {
    let pki = generate_sts_pki();
    let dir = tempdir().unwrap();
    let subj_path = dir.path().join("sa.jwt");
    std::fs::write(&subj_path, "k8s-sa-jwt-v1\n").unwrap();

    // 2s TTL with default 60s margin -> proactive refresh fires at 80% = 1.6s!
    let sts_state = MockStsState::new(2);
    let (sts_base, sts_handle) = spawn_https_mock_sts(&pki, Arc::clone(&sts_state)).await;

    let grpc_state = AuthMockState::new("Bearer sts-tok-1");
    let (grpc_endpoint, grpc_handle) = spawn_auth_mock_server(Arc::clone(&grpc_state)).await;

    let yaml = format!(
        r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    export:
      default_auth:
        sts:
          token_url: {sts_base}/token
          subject_token_file: {subj}
          subject_token_type: urn:ietf:params:oauth:token-type:jwt
          requested_token_type: urn:ietf:params:oauth:token-type:access_token
          audience: //iam.example.com/pools/test/providers/k8s
          scope: https://example.com/auth/telemetry.write
          tls:
            ca_file: {ca}
            server_name: sts.test.local
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: {grpc_endpoint}
tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: {grpc_endpoint}
"#,
        subj = subj_path.display(),
        ca = pki.ca_cert_path.display(),
    );
    let cfg = parse_config_str(&yaml).unwrap();
    // Share ONE AuthProvider across OTLP & OTAP (just like run_collector does!)
    let shared_auth = Arc::new(
        otlp_mmap_collector::AuthProvider::from_config(cfg.metrics_exporter.auth.clone().unwrap())
            .unwrap(),
    );
    let otlp = TelemetryExporter::from_spec_with_auth(
        &cfg.metrics_exporter,
        0,
        Some(Arc::clone(&shared_auth)),
    )
    .unwrap();
    let otap = TelemetryExporter::from_spec_with_auth(
        &cfg.traces_exporter,
        0,
        Some(Arc::clone(&shared_auth)),
    )
    .unwrap();

    // Phase 1: Initial RFC 8693 exchange -> both OTLP and OTAP share sts-tok-1
    otlp.export_metrics(sample_metrics_req("sts_m1"))
        .await
        .unwrap();
    otap.export_traces(sample_traces_req("sts_s1"))
        .await
        .unwrap();
    assert_eq!(sts_state.token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(grpc_state.otlp_metrics.lock().len(), 1);
    assert_eq!(grpc_state.otap_traces.lock().len(), 1);
    {
        let forms = sts_state.recorded_forms.lock();
        assert_eq!(
            forms[0].get("grant_type").map(String::as_str),
            Some("urn:ietf:params:oauth:grant-type:token-exchange")
        );
        assert_eq!(
            forms[0].get("subject_token").map(String::as_str),
            Some("k8s-sa-jwt-v1")
        );
        assert_eq!(
            forms[0].get("audience").map(String::as_str),
            Some("//iam.example.com/pools/test/providers/k8s")
        );
    }

    // Phase 2: Proactive expiry refresh before 2s TTL expires (at ~1.6s)
    grpc_state.set_accepted(vec![
        "Bearer sts-tok-1".to_owned(),
        "Bearer sts-tok-2".to_owned(),
    ]);
    let opens_before = grpc_state.otap_stream_opens.load(Ordering::Relaxed);
    tokio::time::sleep(std::time::Duration::from_millis(1750)).await;

    otlp.export_metrics(sample_metrics_req("sts_m2"))
        .await
        .unwrap();
    otap.export_traces(sample_traces_req("sts_s2"))
        .await
        .unwrap();
    assert_eq!(sts_state.token_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        grpc_state
            .unauthenticated_rejections
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        grpc_state.otap_stream_opens.load(Ordering::Relaxed) > opens_before,
        "expected OTAP to proactively rotate stream onto sts-tok-2"
    );
    assert!(
        grpc_state
            .seen_auth_headers
            .lock()
            .iter()
            .any(|h| h == "Bearer sts-tok-2")
    );

    // Phase 3: Rotate subject_token_file on disk + force reactive UNAUTHENTICATED refresh!
    let tmp_subj = dir.path().join("sa.jwt.tmp");
    std::fs::write(&tmp_subj, "k8s-sa-jwt-v2\n").unwrap();
    std::fs::rename(&tmp_subj, &subj_path).unwrap();
    grpc_state.set_accepted(vec!["Bearer sts-tok-3".to_owned()]);

    otlp.export_metrics(sample_metrics_req("sts_m3"))
        .await
        .unwrap();
    otap.export_traces(sample_traces_req("sts_s3"))
        .await
        .unwrap();

    assert_eq!(sts_state.token_calls.load(Ordering::SeqCst), 3);
    assert_eq!(grpc_state.otlp_metrics.lock().len(), 3);
    assert_eq!(grpc_state.otap_traces.lock().len(), 3);
    assert!(
        grpc_state
            .unauthenticated_rejections
            .load(Ordering::Relaxed)
            >= 1
    );
    {
        let forms = sts_state.recorded_forms.lock();
        assert_eq!(
            forms[2].get("subject_token").map(String::as_str),
            Some("k8s-sa-jwt-v2"),
            "reactive STS exchange must re-read rotated subject_token_file from disk"
        );
    }

    otap.shutdown().await.unwrap();
    grpc_handle.abort();
    sts_handle.abort();
}

#[tokio::test]
async fn sts_https_rfc7523_client_assertion_and_impersonation_e2e() {
    let pki = generate_sts_pki();
    let dir = tempdir().unwrap();
    let assertion_path = dir.path().join("client-assertion.jwt");
    std::fs::write(&assertion_path, "eyJ.rfc7523-client-assertion.sig\n").unwrap();

    let sts_state = MockStsState::new(3600);
    let (sts_base, sts_handle) = spawn_https_mock_sts(&pki, Arc::clone(&sts_state)).await;

    let grpc_state = AuthMockState::new("Bearer impersonated-tok-1");
    let (grpc_endpoint, grpc_handle) = spawn_auth_mock_server(Arc::clone(&grpc_state)).await;

    let yaml = format!(
        r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: {grpc_endpoint}
            auth:
              sts:
                token_url: {sts_base}/token
                grant_type: client_credentials
                client_id: collector-workload
                client_assertion_file: {assertion}
                scope: https://example.com/scope.a https://example.com/scope.b
                impersonation_url: {sts_base}/impersonate
                tls:
                  ca_file: {ca}
                  server_name: sts.test.local
"#,
        assertion = assertion_path.display(),
        ca = pki.ca_cert_path.display(),
    );
    let cfg = parse_config_str(&yaml).unwrap();
    let otlp = TelemetryExporter::from_spec(&cfg.metrics_exporter, 0).unwrap();

    otlp.export_metrics(sample_metrics_req("imp_m1"))
        .await
        .unwrap();

    assert_eq!(sts_state.token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sts_state.impersonation_calls.load(Ordering::SeqCst), 1);
    assert_eq!(grpc_state.otlp_metrics.lock().len(), 1);
    {
        let forms = sts_state.recorded_forms.lock();
        assert_eq!(
            forms[0].get("grant_type").map(String::as_str),
            Some("client_credentials")
        );
        assert_eq!(
            forms[0].get("client_id").map(String::as_str),
            Some("collector-workload")
        );
        assert_eq!(
            forms[0].get("client_assertion_type").map(String::as_str),
            Some("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
        );
        assert_eq!(
            forms[0].get("client_assertion").map(String::as_str),
            Some("eyJ.rfc7523-client-assertion.sig")
        );
    }
    {
        let imp_auth = sts_state.recorded_impersonation_auth.lock();
        assert_eq!(imp_auth.as_slice(), &["Bearer sts-tok-1"]);
        let imp_bodies = sts_state.recorded_impersonation_bodies.lock();
        assert_eq!(
            imp_bodies[0],
            serde_json::json!({
                "scope": [
                    "https://example.com/scope.a",
                    "https://example.com/scope.b"
                ]
            })
        );
    }

    grpc_handle.abort();
    sts_handle.abort();
}
