#![deny(unsafe_code)]

//! End-to-end loopback TLS, mTLS, SNI override, auth metadata header, Declarative Config `1.0`
//! YAML wiring, and fail-fast validation tests covering both `otlp_grpc` and `otap_grpc` (`R-16`).
//!
//! Ephemeral test PKI material is generated at runtime in `tempfile::tempdir()` via `openssl`
//! so zero private keys are committed to the repository.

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
use otlp_mmap_collector::transport::{parse_otel_header_pairs, validate_redacted_headers};
use otlp_mmap_collector::{
    ExportProtocol, GrpcTlsConfig, IpcCompression, OtapGrpcExporter, OtlpGrpcExporter,
    TelemetryExporter, parse_config_str,
};
use parking_lot::Mutex;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::metadata::MetadataMap;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status, Streaming};

struct EphemeralPki {
    _dir: TempDir,
    ca_cert_path: PathBuf,
    server_cert_path: PathBuf,
    server_key_path: PathBuf,
    client_cert_path: PathBuf,
    client_key_path: PathBuf,
    untrusted_client_cert_path: PathBuf,
    untrusted_client_key_path: PathBuf,
}

fn run_openssl(args: &[&str]) {
    let output = Command::new("openssl")
        .args(args)
        .output()
        .expect("openssl CLI must be installed to run TLS/mTLS integration tests");
    assert!(
        output.status.success(),
        "openssl {:?} failed:\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn generate_ephemeral_pki() -> EphemeralPki {
    let dir = tempdir().unwrap();
    let p = |name: &str| dir.path().join(name);

    let ca_key = p("ca.key");
    let ca_cert = p("ca.crt");
    let server_key = p("server.key");
    let server_csr = p("server.csr");
    let server_cert = p("server.crt");
    let server_ext = p("server.ext");
    let client_key = p("client.key");
    let client_csr = p("client.csr");
    let client_cert = p("client.crt");
    let client_ext = p("client.ext");

    let rogue_ca_key = p("rogue-ca.key");
    let rogue_ca_cert = p("rogue-ca.crt");
    let rogue_client_key = p("rogue-client.key");
    let rogue_client_csr = p("rogue-client.csr");
    let rogue_client_cert = p("rogue-client.crt");

    // Trusted root CA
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
        "/CN=OTLP-MMAP Test Root CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);

    // Server cert valid ONLY for DNS:otel.test.local (intentionally omitting IP:127.0.0.1 so
    // tests verify both hostname verification rejection and `tls.server_name` SNI override).
    std::fs::write(
        &server_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:otel.test.local\n",
    )
    .unwrap();
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        server_key.to_str().unwrap(),
        "-out",
        server_csr.to_str().unwrap(),
        "-subj",
        "/CN=otel.test.local",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        server_csr.to_str().unwrap(),
        "-CA",
        ca_cert.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        server_cert.to_str().unwrap(),
        "-days",
        "2",
        "-extfile",
        server_ext.to_str().unwrap(),
    ]);

    // Valid client cert signed by trusted CA
    std::fs::write(
        &client_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n",
    )
    .unwrap();
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        client_key.to_str().unwrap(),
        "-out",
        client_csr.to_str().unwrap(),
        "-subj",
        "/CN=otlp-mmap-collector",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        client_csr.to_str().unwrap(),
        "-CA",
        ca_cert.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        client_cert.to_str().unwrap(),
        "-days",
        "2",
        "-extfile",
        client_ext.to_str().unwrap(),
    ]);

    // Untrusted rogue CA + client cert (must be rejected by mTLS server)
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-keyout",
        rogue_ca_key.to_str().unwrap(),
        "-out",
        rogue_ca_cert.to_str().unwrap(),
        "-subj",
        "/CN=Rogue Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        rogue_client_key.to_str().unwrap(),
        "-out",
        rogue_client_csr.to_str().unwrap(),
        "-subj",
        "/CN=rogue-client",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        rogue_client_csr.to_str().unwrap(),
        "-CA",
        rogue_ca_cert.to_str().unwrap(),
        "-CAkey",
        rogue_ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        rogue_client_cert.to_str().unwrap(),
        "-days",
        "2",
        "-extfile",
        client_ext.to_str().unwrap(),
    ]);

    EphemeralPki {
        _dir: dir,
        ca_cert_path: ca_cert,
        server_cert_path: server_cert,
        server_key_path: server_key,
        client_cert_path: client_cert,
        client_key_path: client_key,
        untrusted_client_cert_path: rogue_client_cert,
        untrusted_client_key_path: rogue_client_key,
    }
}

fn server_tls_config(pki: &EphemeralPki, require_client_auth: bool) -> ServerTlsConfig {
    let cert = std::fs::read(&pki.server_cert_path).unwrap();
    let key = std::fs::read(&pki.server_key_path).unwrap();
    let mut cfg = ServerTlsConfig::new().identity(Identity::from_pem(cert, key));
    if require_client_auth {
        let ca = std::fs::read(&pki.ca_cert_path).unwrap();
        cfg = cfg.client_ca_root(Certificate::from_pem(ca));
    }
    cfg
}

fn check_expected_headers(meta: &MetadataMap) -> Result<(String, String), Status> {
    let auth = meta
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .ok_or_else(|| Status::unauthenticated("missing authorization metadata"))?;
    let tenant = meta
        .get("x-tenant-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .ok_or_else(|| Status::invalid_argument("missing x-tenant-id metadata"))?;
    Ok((auth, tenant))
}

type RecordedHeaders = Arc<Mutex<Vec<(&'static str, String, String)>>>;

#[derive(Default, Clone)]
struct RecordingSecureOtlpServer {
    seen_headers: RecordedHeaders,
}

#[tonic::async_trait]
impl MetricsService for RecordingSecureOtlpServer {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers.lock().push(("metrics", auth, tenant));
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for RecordingSecureOtlpServer {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers.lock().push(("traces", auth, tenant));
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for RecordingSecureOtlpServer {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers.lock().push(("logs", auth, tenant));
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[derive(Default, Clone)]
struct RecordingSecureOtapServer {
    seen_headers: RecordedHeaders,
    decoded_counts: Arc<Mutex<(usize, usize, usize)>>,
}

#[tonic::async_trait]
impl ArrowMetricsService for RecordingSecureOtapServer {
    type ArrowMetricsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers
            .lock()
            .push(("otap-metrics", auth, tenant));
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(8);
        let counts = Arc::clone(&self.decoded_counts);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(Ok(mut bar)) = inbound.next().await {
                let batch_id = bar.batch_id;
                let code = match decoder.decode_metrics(&mut bar) {
                    Ok(_) => {
                        counts.lock().0 += 1;
                        StatusCode::Ok as i32
                    }
                    Err(_) => StatusCode::InvalidArgument as i32,
                };
                let _ = tx
                    .send(Ok(BatchStatus {
                        batch_id,
                        status_code: code,
                        status_message: String::new(),
                    }))
                    .await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowTracesService for RecordingSecureOtapServer {
    type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_traces(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowTracesStream>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers.lock().push(("otap-traces", auth, tenant));
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(8);
        let counts = Arc::clone(&self.decoded_counts);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(Ok(mut bar)) = inbound.next().await {
                let batch_id = bar.batch_id;
                let code = match decoder.decode_traces(&mut bar) {
                    Ok(_) => {
                        counts.lock().1 += 1;
                        StatusCode::Ok as i32
                    }
                    Err(_) => StatusCode::InvalidArgument as i32,
                };
                let _ = tx
                    .send(Ok(BatchStatus {
                        batch_id,
                        status_code: code,
                        status_message: String::new(),
                    }))
                    .await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tonic::async_trait]
impl ArrowLogsService for RecordingSecureOtapServer {
    type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_logs(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowLogsStream>, Status> {
        let (auth, tenant) = check_expected_headers(request.metadata())?;
        self.seen_headers.lock().push(("otap-logs", auth, tenant));
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(8);
        let counts = Arc::clone(&self.decoded_counts);
        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(Ok(mut bar)) = inbound.next().await {
                let batch_id = bar.batch_id;
                let code = match decoder.decode_logs(&mut bar) {
                    Ok(_) => {
                        counts.lock().2 += 1;
                        StatusCode::Ok as i32
                    }
                    Err(_) => StatusCode::InvalidArgument as i32,
                };
                let _ = tx
                    .send(Ok(BatchStatus {
                        batch_id,
                        status_code: code,
                        status_message: String::new(),
                    }))
                    .await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

fn sample_metrics_req() -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_owned(),
                    key_strindex: 0,
                    value: Some(AnyValue {
                        value: Some(AnyVal::StringValue("tls-test".to_owned())),
                    }),
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "tls-scope".to_owned(),
                    ..Default::default()
                }),
                metrics: vec![Metric {
                    name: "tls.requests".to_owned(),
                    data: Some(Data::Sum(Sum {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: 1_700_000_000_000_000_000,
                            value: Some(number_data_point::Value::AsInt(7)),
                            ..Default::default()
                        }],
                        aggregation_temporality: AggregationTemporality::Cumulative as i32,
                        is_monotonic: true,
                    })),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn sample_traces_req() -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource::default()),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "tls-scope".to_owned(),
                    ..Default::default()
                }),
                spans: vec![Span {
                    trace_id: vec![0x11; 16],
                    span_id: vec![0x22; 8],
                    name: "secure-op".to_owned(),
                    start_time_unix_nano: 1_000,
                    end_time_unix_nano: 2_000,
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

fn sample_logs_req() -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource::default()),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "tls-scope".to_owned(),
                    ..Default::default()
                }),
                log_records: vec![LogRecord {
                    time_unix_nano: 1_700_000_000_000_000_000,
                    severity_number: 9,
                    body: Some(AnyValue {
                        value: Some(AnyVal::StringValue("secure-log".to_owned())),
                    }),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

#[tokio::test]
async fn otlp_tls_custom_ca_sni_override_and_auth_headers_e2e() {
    let pki = generate_ephemeral_pki();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = RecordingSecureOtlpServer::default();
    let srv_clone = srv.clone();
    let tls_cfg = server_tls_config(&pki, false);

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .tls_config(tls_cfg)
            .unwrap()
            .add_service(MetricsServiceServer::new(srv_clone.clone()))
            .add_service(TraceServiceServer::new(srv_clone.clone()))
            .add_service(LogsServiceServer::new(srv_clone))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let headers = validate_redacted_headers(
        parse_otel_header_pairs(
            "Authorization=Bearer%20top-secret+tok%3D%3D,X-Tenant-Id=tenant%2Cprod",
        )
        .unwrap(),
    )
    .unwrap();

    // 1. Connecting to https://127.0.0.1 without matching SNI fails hostname verification!
    let wrong_host_exp = OtlpGrpcExporter::new_with_tls(
        format!("https://{addr}"),
        0,
        &GrpcTlsConfig {
            ca_file: Some(pki.ca_cert_path.clone()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_headers(headers.clone());
    assert!(
        wrong_host_exp.export_logs(sample_logs_req()).await.is_err(),
        "TLS handshake must reject certificate SAN mismatch when server_name override is omitted"
    );

    // 2. Providing `tls.server_name: otel.test.local` succeeds across all 3 OTLP signals!
    let exp = OtlpGrpcExporter::new_with_tls(
        format!("https://{addr}"),
        0,
        &GrpcTlsConfig {
            ca_file: Some(pki.ca_cert_path.clone()),
            server_name: Some("otel.test.local".to_owned()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_headers(headers);

    exp.export_metrics(sample_metrics_req()).await.unwrap();
    exp.export_traces(sample_traces_req()).await.unwrap();
    exp.export_logs(sample_logs_req()).await.unwrap();

    let seen = srv.seen_headers.lock().clone();
    assert_eq!(seen.len(), 3);
    assert_eq!(
        seen,
        vec![
            (
                "metrics",
                "Bearer top-secret+tok==".to_owned(),
                "tenant,prod".to_owned()
            ),
            (
                "traces",
                "Bearer top-secret+tok==".to_owned(),
                "tenant,prod".to_owned()
            ),
            (
                "logs",
                "Bearer top-secret+tok==".to_owned(),
                "tenant,prod".to_owned()
            ),
        ]
    );

    server_handle.abort();
}

#[tokio::test]
async fn otlp_mtls_declarative_yaml_enforces_client_certificate_and_accepts_valid_identity() {
    let pki = generate_ephemeral_pki();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = RecordingSecureOtlpServer::default();
    let srv_clone = srv.clone();
    let tls_cfg = server_tls_config(&pki, true);

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .tls_config(tls_cfg)
            .unwrap()
            .add_service(LogsServiceServer::new(srv_clone))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let headers = validate_redacted_headers(
        parse_otel_header_pairs("Authorization=Bearer%20mtls-ok,X-Tenant-Id=mtls").unwrap(),
    )
    .unwrap();

    // 1. Missing client cert rejected by mTLS server.
    let no_cert_exp = OtlpGrpcExporter::new_with_tls(
        format!("https://{addr}"),
        0,
        &GrpcTlsConfig {
            ca_file: Some(pki.ca_cert_path.clone()),
            server_name: Some("otel.test.local".to_owned()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_headers(headers.clone());
    assert!(
        no_cert_exp.export_logs(sample_logs_req()).await.is_err(),
        "mTLS server must reject clients without a client certificate"
    );

    // 2. Client cert signed by untrusted rogue CA rejected by mTLS server.
    let rogue_exp = OtlpGrpcExporter::new_with_tls(
        format!("https://{addr}"),
        0,
        &GrpcTlsConfig {
            ca_file: Some(pki.ca_cert_path.clone()),
            cert_file: Some(pki.untrusted_client_cert_path.clone()),
            key_file: Some(pki.untrusted_client_key_path.clone()),
            server_name: Some("otel.test.local".to_owned()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_headers(headers);
    assert!(
        rogue_exp.export_logs(sample_logs_req()).await.is_err(),
        "mTLS server must reject client certificates signed by an untrusted CA"
    );

    // 3. Valid CA-signed client cert + key configured via Declarative Config `1.0` YAML succeeds!
    let yaml = format!(
        r#"
file_format: "1.0"
logger_provider:
  processors:
    - batch:
        exporter:
          otlp_grpc:
            endpoint: "https://{addr}"
            headers_list: "Authorization=Bearer%20yaml-ignored,X-Tenant-Id=mtls"
            headers:
              - name: Authorization
                value: "Bearer mtls-ok"
            tls:
              ca_file: "{}"
              cert_file: "{}"
              key_file: "{}"
              server_name: "otel.test.local"
"#,
        pki.ca_cert_path.display(),
        pki.client_cert_path.display(),
        pki.client_key_path.display(),
    );
    let cfg = parse_config_str(&yaml).unwrap();
    let log_spec = cfg.effective_logs_exporter();
    let valid_exp = TelemetryExporter::from_spec(&log_spec, 0).unwrap();
    valid_exp.export_logs(sample_logs_req()).await.unwrap();

    let seen = srv.seen_headers.lock().clone();
    assert_eq!(
        seen,
        vec![("logs", "Bearer mtls-ok".to_owned(), "mtls".to_owned())]
    );

    server_handle.abort();
}

#[tokio::test]
async fn otap_mtls_and_auth_headers_e2e_across_all_three_signals() {
    let pki = generate_ephemeral_pki();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = RecordingSecureOtapServer::default();
    let srv_clone = srv.clone();
    let tls_cfg = server_tls_config(&pki, true);

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .tls_config(tls_cfg)
            .unwrap()
            .add_service(ArrowMetricsServiceServer::new(srv_clone.clone()))
            .add_service(ArrowTracesServiceServer::new(srv_clone.clone()))
            .add_service(ArrowLogsServiceServer::new(srv_clone))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let headers = validate_redacted_headers(
        parse_otel_header_pairs("Authorization=Bearer%20otap-secret,X-Tenant-Id=arrow").unwrap(),
    )
    .unwrap();

    let exp = OtapGrpcExporter::new_with_tls(
        format!("https://{addr}"),
        0,
        IpcCompression::None,
        &GrpcTlsConfig {
            ca_file: Some(pki.ca_cert_path.clone()),
            cert_file: Some(pki.client_cert_path.clone()),
            key_file: Some(pki.client_key_path.clone()),
            server_name: Some("otel.test.local".to_owned()),
            ..Default::default()
        },
    )
    .unwrap()
    .with_headers(headers);

    exp.export_metrics(sample_metrics_req()).await.unwrap();
    exp.export_traces(sample_traces_req()).await.unwrap();
    exp.export_logs(sample_logs_req()).await.unwrap();
    exp.shutdown().await.unwrap();

    assert_eq!(*srv.decoded_counts.lock(), (1, 1, 1));
    let seen = srv.seen_headers.lock().clone();
    assert_eq!(
        seen,
        vec![
            (
                "otap-metrics",
                "Bearer otap-secret".to_owned(),
                "arrow".to_owned()
            ),
            (
                "otap-traces",
                "Bearer otap-secret".to_owned(),
                "arrow".to_owned()
            ),
            (
                "otap-logs",
                "Bearer otap-secret".to_owned(),
                "arrow".to_owned()
            ),
        ]
    );

    server_handle.abort();
}

#[test]
fn telemetry_exporter_fails_fast_on_invalid_tls_configs_for_both_protocols() {
    let dir = tempdir().unwrap();
    let bad_pem = dir.path().join("bad.pem");
    std::fs::write(&bad_pem, "not a valid pem").unwrap();
    let missing_pem = Path::new("/nonexistent/otlp-mmap-missing-ca.pem").to_path_buf();

    for protocol in [ExportProtocol::Otlp, ExportProtocol::Otap] {
        // Missing CA file
        assert!(
            TelemetryExporter::new_with_tls(
                protocol,
                "https://127.0.0.1:4317",
                0,
                IpcCompression::None,
                &GrpcTlsConfig {
                    ca_file: Some(missing_pem.clone()),
                    ..Default::default()
                },
            )
            .is_err()
        );

        // Corrupt CA PEM
        assert!(
            TelemetryExporter::new_with_tls(
                protocol,
                "https://127.0.0.1:4317",
                0,
                IpcCompression::None,
                &GrpcTlsConfig {
                    ca_file: Some(bad_pem.clone()),
                    ..Default::default()
                },
            )
            .is_err()
        );

        // https:// + insecure: true rejected
        assert!(
            TelemetryExporter::new_with_tls(
                protocol,
                "https://127.0.0.1:4317",
                0,
                IpcCompression::None,
                &GrpcTlsConfig {
                    insecure: Some(true),
                    ..Default::default()
                },
            )
            .is_err()
        );
    }
}
