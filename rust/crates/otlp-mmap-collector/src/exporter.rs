#![deny(unsafe_code)]

use crate::auth::{AuthProvider, CachedAuthHeader};
use crate::compact::{CompactLogsBatch, CompactTracesBatch};
use crate::config::{GrpcTlsConfig, RedactedHeaders, SignalExporterSpec};
use crate::observability::{CollectorMetrics, OtlpMmapExportProtocol, OtlpMmapSignal};
use crate::otap::{IpcCompression, OtapGrpcExporter};
use crate::transport::{apply_redacted_headers, build_tonic_endpoint};
use anyhow::Result;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, logs_service_client::LogsServiceClient,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest,
    metrics_service_client::MetricsServiceClient,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, trace_service_client::TraceServiceClient,
};
use prost::Message;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tonic::Request;
use tonic::codec::CompressionEncoding;
use tonic::transport::{Channel, Endpoint};

/// Canonical protobuf `Any.type_url` for `google.rpc.RetryInfo`.
const RETRY_INFO_TYPE_URL: &str = "type.googleapis.com/google.rpc.RetryInfo";

/// Default overall per-batch export timeout matching the OpenTelemetry OTLP exporter
/// specification (`OTEL_EXPORTER_OTLP_TIMEOUT = 10s`).
pub(crate) const DEFAULT_EXPORT_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound on exponential retry backoff when no server `RetryInfo` is present.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Maximum accepted server-supplied `google.rpc.RetryInfo.retry_delay` (`R-12` DoS bound).
pub(crate) const MAX_RETRY_INFO_DELAY: Duration = Duration::from_secs(30);

/// Maximum size of `grpc-status-details-bin` decoded for `google.rpc.Status` (DoS bound).
const MAX_STATUS_DETAILS_BYTES: usize = 64 * 1024;

#[derive(Clone, PartialEq, Message)]
struct GoogleRpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<GoogleProtobufAny>,
}

#[derive(Clone, PartialEq, Message)]
struct GoogleProtobufAny {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct GoogleRpcRetryInfo {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<GoogleProtobufDuration>,
}

#[derive(Clone, PartialEq, Message)]
struct GoogleProtobufDuration {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRetryInfo {
    /// Valid `google.rpc.RetryInfo` with a non-negative `retry_delay` (clamped to `<= 30s`).
    Delay(Duration),
    /// Valid `google.rpc.RetryInfo` present without an explicit `retry_delay` field.
    UnspecifiedDelay,
}

/// Classification of a gRPC status error for OTLP/OTAP retry policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetryDecision {
    /// Permanent error — MUST NOT retry.
    DoNotRetry,
    /// Transient error — retry after `retry_delay` (from `google.rpc.RetryInfo`) or jittered
    /// exponential backoff when `retry_delay` is `None`.
    Retry { retry_delay: Option<Duration> },
}

/// Wire-level gRPC compression applied to OTLP/gRPC exports (`--otlp-compression` /
/// `OTEL_EXPORTER_OTLP_COMPRESSION`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum OtlpCompression {
    /// Uncompressed OTLP/gRPC payloads (default).
    #[default]
    None,
    /// Standard OTLP gRPC gzip compression.
    Gzip,
    /// Zstandard gRPC compression.
    Zstd,
}

impl OtlpCompression {
    /// Converts into tonic's wire [`CompressionEncoding`].
    #[must_use]
    pub const fn to_tonic_encoding(self) -> Option<CompressionEncoding> {
        match self {
            Self::None => None,
            Self::Gzip => Some(CompressionEncoding::Gzip),
            Self::Zstd => Some(CompressionEncoding::Zstd),
        }
    }
}

impl fmt::Display for OtlpCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Gzip => f.write_str("gzip"),
            Self::Zstd => f.write_str("zstd"),
        }
    }
}

/// Downstream wire protocol used by `otlp-mmap-collector`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum ExportProtocol {
    /// Standard OTLP/gRPC unary export (`MetricsService`, `TraceService`, `LogsService`).
    #[default]
    Otlp,
    /// OpenTelemetry with Apache Arrow bidirectional streaming (`ArrowMetricsService`,
    /// `ArrowTracesService`, `ArrowLogsService`).
    Otap,
}

impl fmt::Display for ExportProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Otlp => f.write_str("otlp"),
            Self::Otap => f.write_str("otap"),
        }
    }
}

/// Protocol-agnostic telemetry exporter dispatching to either OTLP/gRPC or OTAP/Arrow.
pub enum TelemetryExporter {
    Otlp(OtlpGrpcExporter),
    Otap(Box<OtapGrpcExporter>),
}

impl TelemetryExporter {
    /// Creates a lazy-connecting exporter from a declarative [`SignalExporterSpec`].
    pub fn from_spec(spec: &SignalExporterSpec, max_retries: usize) -> Result<Self> {
        let auth = match &spec.auth {
            Some(cfg) => Some(Arc::new(AuthProvider::from_config(cfg.clone())?)),
            None => None,
        };
        Self::from_spec_with_auth(spec, max_retries, auth)
    }

    /// Creates a lazy-connecting exporter from a [`SignalExporterSpec`] using a pre-built shared
    /// [`AuthProvider`] (avoiding redundant token reloads across pooled HTTP/2 connections).
    pub fn from_spec_with_auth(
        spec: &SignalExporterSpec,
        max_retries: usize,
        auth: Option<Arc<AuthProvider>>,
    ) -> Result<Self> {
        let mut exp = Self::new_with_tls_and_timeout(
            spec.protocol,
            &spec.endpoint,
            max_retries,
            spec.otap_ipc_compression,
            &spec.tls,
            spec.timeout,
        )?
        .with_otlp_compression(spec.otlp_compression)
        .with_otap_grpc_compression(spec.otap_grpc_compression)
        .with_headers(spec.headers.clone());
        if let Some(provider) = auth {
            exp = exp.with_auth(provider);
        }
        Ok(exp)
    }

    /// Creates a lazy-connecting exporter for the selected `protocol`.
    pub fn new(
        protocol: ExportProtocol,
        endpoint: impl Into<String>,
        max_retries: usize,
        otap_ipc_compression: IpcCompression,
    ) -> Result<Self> {
        Self::new_with_tls(
            protocol,
            endpoint,
            max_retries,
            otap_ipc_compression,
            &GrpcTlsConfig::default(),
        )
    }

    /// Creates a lazy-connecting exporter for the selected `protocol` with explicit TLS/mTLS config (`R-16`).
    pub fn new_with_tls(
        protocol: ExportProtocol,
        endpoint: impl Into<String>,
        max_retries: usize,
        otap_ipc_compression: IpcCompression,
        tls: &GrpcTlsConfig,
    ) -> Result<Self> {
        Self::new_with_tls_and_timeout(
            protocol,
            endpoint,
            max_retries,
            otap_ipc_compression,
            tls,
            DEFAULT_EXPORT_TIMEOUT,
        )
    }

    /// Creates a lazy-connecting exporter for the selected `protocol` with explicit TLS/mTLS
    /// config (`R-16`) and configured overall per-batch export timeout (used for both transport
    /// `connect_timeout` and per-batch retry deadlines).
    pub fn new_with_tls_and_timeout(
        protocol: ExportProtocol,
        endpoint: impl Into<String>,
        max_retries: usize,
        otap_ipc_compression: IpcCompression,
        tls: &GrpcTlsConfig,
        timeout: Duration,
    ) -> Result<Self> {
        match protocol {
            ExportProtocol::Otlp => Ok(Self::Otlp(OtlpGrpcExporter::new_with_tls_and_timeout(
                endpoint,
                max_retries,
                tls,
                timeout,
            )?)),
            ExportProtocol::Otap => Ok(Self::Otap(Box::new(
                OtapGrpcExporter::new_with_tls_and_timeout(
                    endpoint,
                    max_retries,
                    otap_ipc_compression,
                    tls,
                    timeout,
                )?,
            ))),
        }
    }

    /// Configures overall per-batch export timeout across all retry attempts and waits
    /// (OpenTelemetry `specification/protocol/exporter.md`).
    #[must_use]
    pub fn with_timeout(self, timeout: Duration) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_timeout(timeout)),
            Self::Otap(e) => Self::Otap(Box::new(e.with_ack_timeout(timeout))),
        }
    }

    /// Configures gRPC request headers (values redacted in logs/Debug).
    #[must_use]
    pub fn with_headers(self, headers: RedactedHeaders) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_headers(headers)),
            Self::Otap(e) => Self::Otap(Box::new(e.with_headers(headers))),
        }
    }

    /// Configures a dynamic [`AuthProvider`] attached to outgoing requests / streams.
    #[must_use]
    pub fn with_auth(self, auth: Arc<AuthProvider>) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_auth(auth)),
            Self::Otap(e) => Self::Otap(Box::new(e.with_auth(auth))),
        }
    }

    /// Configures wire-level gRPC compression for OTLP/gRPC exports (no-op for OTAP).
    #[must_use]
    pub fn with_otlp_compression(self, compression: OtlpCompression) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_compression(compression)),
            Self::Otap(e) => Self::Otap(e),
        }
    }

    /// Configures wire-level gRPC stream compression for OTAP exports (no-op for OTLP).
    #[must_use]
    pub fn with_otap_grpc_compression(self, compression: OtlpCompression) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e),
            Self::Otap(e) => Self::Otap(Box::new(e.with_grpc_compression(compression))),
        }
    }

    /// Attaches a shutdown flag + wakeup notifier so retry backoff sleeps cancel immediately
    /// on graceful shutdown (`R-12`).
    pub fn with_shutdown(self, flag: Arc<AtomicBool>, notify: Arc<Notify>) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_shutdown(flag, notify)),
            Self::Otap(e) => Self::Otap(Box::new(e.with_shutdown(flag, notify))),
        }
    }

    /// Attaches a lock-free self-observability registry for recording export retries.
    #[must_use]
    pub fn with_metrics(self, metrics: Arc<CollectorMetrics>) -> Self {
        match self {
            Self::Otlp(e) => Self::Otlp(e.with_metrics(metrics)),
            Self::Otap(e) => Self::Otap(Box::new(e.with_metrics(metrics))),
        }
    }

    #[must_use]
    pub const fn protocol(&self) -> ExportProtocol {
        match self {
            Self::Otlp(_) => ExportProtocol::Otlp,
            Self::Otap(_) => ExportProtocol::Otap,
        }
    }

    #[must_use]
    pub fn endpoint(&self) -> &str {
        match self {
            Self::Otlp(e) => e.endpoint(),
            Self::Otap(e) => e.endpoint(),
        }
    }

    pub async fn export_metrics(&self, req: ExportMetricsServiceRequest) -> Result<()> {
        match self {
            Self::Otlp(e) => e.export_metrics(req).await,
            Self::Otap(e) => e.export_metrics(req).await,
        }
    }

    pub async fn export_traces(&self, req: ExportTraceServiceRequest) -> Result<()> {
        match self {
            Self::Otlp(e) => e.export_traces(req).await,
            Self::Otap(e) => e.export_traces(req).await,
        }
    }

    pub async fn export_traces_compact(&self, batch: CompactTracesBatch) -> Result<()> {
        match self {
            Self::Otlp(e) => e.export_traces(batch.into_proto()).await,
            Self::Otap(e) => e.export_traces_compact(batch).await,
        }
    }

    pub async fn export_logs(&self, req: ExportLogsServiceRequest) -> Result<()> {
        match self {
            Self::Otlp(e) => e.export_logs(req).await,
            Self::Otap(e) => e.export_logs(req).await,
        }
    }

    pub async fn export_logs_compact(&self, batch: CompactLogsBatch) -> Result<()> {
        match self {
            Self::Otlp(e) => e.export_logs(batch.into_proto()).await,
            Self::Otap(e) => e.export_logs_compact(batch).await,
        }
    }

    /// Gracefully closes any active streaming sessions (no-op for unary OTLP/gRPC).
    pub async fn shutdown(&self) -> Result<()> {
        match self {
            Self::Otlp(_) => Ok(()),
            Self::Otap(e) => e.shutdown().await,
        }
    }
}

/// Zero-clone OTLP/gRPC exporter with exponential retry backoff (ADR-004),
/// shutdown-cancellable retries (`R-12`), and non-loopback plaintext warning (`R-16`).
///
/// Moves the request directly without cloning when `max_retries == 0` or on the final attempt.
#[derive(Clone)]
pub struct OtlpGrpcExporter {
    endpoint: String,
    tonic_endpoint: Box<Endpoint>,
    channel: Channel,
    compression: OtlpCompression,
    timeout: Duration,
    headers: RedactedHeaders,
    auth: Option<Arc<AuthProvider>>,
    max_retries: usize,
    initial_backoff: Duration,
    shutdown: Option<(Arc<AtomicBool>, Arc<Notify>)>,
    metrics: Option<Arc<CollectorMetrics>>,
}

impl OtlpGrpcExporter {
    /// Creates a lazy-connecting OTLP/gRPC exporter targeting `endpoint` (e.g., `http://127.0.0.1:4317`).
    pub fn new(endpoint: impl Into<String>, max_retries: usize) -> Result<Self> {
        Self::new_with_tls(endpoint, max_retries, &GrpcTlsConfig::default())
    }

    /// Creates a lazy-connecting OTLP/gRPC exporter with explicit TLS/mTLS configuration (`R-16`).
    pub fn new_with_tls(
        endpoint: impl Into<String>,
        max_retries: usize,
        tls: &GrpcTlsConfig,
    ) -> Result<Self> {
        Self::new_with_tls_and_timeout(endpoint, max_retries, tls, DEFAULT_EXPORT_TIMEOUT)
    }

    /// Creates a lazy-connecting OTLP/gRPC exporter with explicit TLS/mTLS configuration (`R-16`)
    /// and configured overall per-batch export timeout (derived for transport `connect_timeout`
    /// as well as per-batch retry deadlines).
    pub fn new_with_tls_and_timeout(
        endpoint: impl Into<String>,
        max_retries: usize,
        tls: &GrpcTlsConfig,
        timeout: Duration,
    ) -> Result<Self> {
        // Do NOT set a static transport-level `.timeout(...)` on the Endpoint because
        // `OtlpGrpcExporter` enforces a single overall batch deadline across retries via
        // `tokio::time::timeout_at(deadline, ...)` and per-attempt `Request::set_timeout(remaining)`.
        // Derive `connect_timeout` directly from the configured export `timeout` so connection
        // establishment is neither prematurely capped below nor allowed to outlive the batch budget.
        let (endpoint, ep) = build_tonic_endpoint(endpoint, tls, "OTLP", Some(timeout), None)?;
        let channel = ep.connect_lazy();
        Ok(Self {
            endpoint,
            tonic_endpoint: Box::new(ep),
            channel,
            compression: OtlpCompression::None,
            timeout,
            headers: RedactedHeaders::default(),
            auth: None,
            max_retries,
            initial_backoff: Duration::from_millis(50),
            shutdown: None,
            metrics: None,
        })
    }

    /// Configures the overall per-batch export timeout across all retry attempts and waits
    /// (OpenTelemetry `specification/protocol/exporter.md`), updating the underlying lazy
    /// transport `connect_timeout` to match.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        let ep = (*self.tonic_endpoint).connect_timeout(timeout);
        self.channel = ep.connect_lazy();
        self.tonic_endpoint = Box::new(ep);
        self
    }

    /// Configures gRPC metadata headers attached to every export RPC.
    #[must_use]
    pub fn with_headers(mut self, headers: RedactedHeaders) -> Self {
        self.headers = headers;
        self
    }

    /// Configures a dynamic [`AuthProvider`] attached to every export RPC.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<AuthProvider>) -> Self {
        self.auth = Some(auth);
        self
    }

    fn build_request<T>(
        &self,
        payload: T,
        auth_header: Option<&CachedAuthHeader>,
        timeout: Duration,
    ) -> Request<T> {
        let mut req = Request::new(payload);
        req.set_timeout(timeout);
        apply_redacted_headers(&mut req, &self.headers);
        if let Some(hdr) = auth_header {
            req.metadata_mut()
                .insert(hdr.key.clone(), hdr.value.clone());
        }
        req
    }

    /// Configures wire-level gRPC compression (`none`, `gzip`, or `zstd`).
    #[must_use]
    pub const fn with_compression(mut self, compression: OtlpCompression) -> Self {
        self.compression = compression;
        self
    }

    /// Attaches a shutdown flag + wakeup notifier so retry backoff sleeps cancel immediately
    /// on graceful shutdown (`R-12`).
    pub fn with_shutdown(mut self, flag: Arc<AtomicBool>, notify: Arc<Notify>) -> Self {
        self.shutdown = Some((flag, notify));
        self
    }

    /// Attaches a lock-free self-observability registry for recording retry attempts.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<CollectorMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    fn is_shutdown(&self) -> bool {
        self.shutdown
            .as_ref()
            .is_some_and(|(flag, _)| flag.load(Ordering::Acquire))
    }

    async fn sleep_or_cancelled(&self, dur: Duration) -> bool {
        let Some((flag, notify)) = &self.shutdown else {
            tokio::time::sleep(dur).await;
            return false;
        };
        if flag.load(Ordering::Acquire) {
            return true;
        }
        let notified = notify.notified();
        if flag.load(Ordering::Acquire) {
            return true;
        }
        tokio::select! {
            _ = tokio::time::sleep(dur) => flag.load(Ordering::Acquire),
            _ = notified => true,
        }
    }

    async fn export_with_deadline<C: OtlpSignalClient>(
        &self,
        mut client: C,
        req: C::Req,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut auth_header = match &self.auth {
            Some(provider) => {
                if remaining_budget(deadline).is_none() {
                    return Err(anyhow::anyhow!(
                        "OTLP {} export deadline ({:?}) exceeded before auth header fetch",
                        C::LABEL,
                        self.timeout
                    ));
                }
                match tokio::time::timeout_at(deadline, provider.current_header()).await {
                    Ok(res) => Some(res?),
                    Err(_) => {
                        return Err(anyhow::anyhow!(
                            "OTLP {} export deadline ({:?}) exceeded while fetching auth header",
                            C::LABEL,
                            self.timeout
                        ));
                    }
                }
            }
            None => None,
        };
        let mut auth_refreshed = false;
        let mut backoff = self.initial_backoff;
        let mut attempt = 0usize;
        loop {
            let Some(remaining) = remaining_budget(deadline) else {
                return Err(anyhow::anyhow!(
                    "OTLP {} export deadline ({:?}) exceeded",
                    C::LABEL,
                    self.timeout
                ));
            };
            let can_move_zero_clone =
                attempt == self.max_retries && (self.auth.is_none() || auth_refreshed);
            let res = if can_move_zero_clone {
                // Zero-clone move on final attempt when no auth-refresh retry remains!
                return match tokio::time::timeout_at(
                    deadline,
                    client.send(self.build_request(req, auth_header.as_ref(), remaining)),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(anyhow::anyhow!("OTLP {} export failed: {e}", C::LABEL)),
                    Err(_) => Err(anyhow::anyhow!(
                        "OTLP {} export deadline ({:?}) exceeded",
                        C::LABEL,
                        self.timeout
                    )),
                };
            } else {
                match tokio::time::timeout_at(
                    deadline,
                    client.send(self.build_request(req.clone(), auth_header.as_ref(), remaining)),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => {
                        return Err(anyhow::anyhow!(
                            "OTLP {} export deadline ({:?}) exceeded",
                            C::LABEL,
                            self.timeout
                        ));
                    }
                }
            };
            match res {
                Ok(()) => return Ok(()),
                Err(status) => {
                    if status.code() == tonic::Code::Unauthenticated
                        && !auth_refreshed
                        && let Some(provider) = &self.auth
                    {
                        let failed_gen = auth_header.as_ref().map_or(0, |h| h.generation);
                        if remaining_budget(deadline).is_none() {
                            return Err(anyhow::anyhow!(
                                "OTLP {} export deadline ({:?}) exceeded before auth refresh: {status}",
                                C::LABEL,
                                self.timeout
                            ));
                        }
                        match tokio::time::timeout_at(
                            deadline,
                            provider.refresh_on_unauthenticated(failed_gen),
                        )
                        .await
                        {
                            Ok(Ok(Some(fresh))) => {
                                auth_header = Some(fresh);
                                auth_refreshed = true;
                                continue;
                            }
                            Ok(_) => {}
                            Err(_) => {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export deadline ({:?}) exceeded during auth refresh: {status}",
                                    C::LABEL,
                                    self.timeout
                                ));
                            }
                        }
                    }
                    if attempt == self.max_retries {
                        return Err(anyhow::anyhow!("OTLP {} export failed: {status}", C::LABEL));
                    }
                    match classify_grpc_status(&status) {
                        RetryDecision::Retry { retry_delay } => {
                            if self.is_shutdown() {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export cancelled during shutdown: {status}",
                                    C::LABEL
                                ));
                            }
                            let delay = retry_delay.unwrap_or_else(|| jittered_backoff(backoff));
                            let Some(remaining) = remaining_budget(deadline) else {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export deadline ({:?}) exceeded: {status}",
                                    C::LABEL,
                                    self.timeout
                                ));
                            };
                            if delay >= remaining {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export retry delay ({delay:?}) exceeds remaining deadline ({remaining:?}): {status}",
                                    C::LABEL
                                ));
                            }
                            if self.sleep_or_cancelled(delay).await {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export cancelled during shutdown: {status}",
                                    C::LABEL
                                ));
                            }
                            if remaining_budget(deadline).is_none() {
                                return Err(anyhow::anyhow!(
                                    "OTLP {} export deadline ({:?}) exceeded after retry wait: {status}",
                                    C::LABEL,
                                    self.timeout
                                ));
                            }
                            if let Some(ref m) = self.metrics {
                                m.export_retries
                                    .inc(OtlpMmapExportProtocol::Otlp, C::METRIC);
                            }
                            backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                            attempt += 1;
                        }
                        RetryDecision::DoNotRetry => {
                            return Err(anyhow::anyhow!(
                                "OTLP {} export failed: {status}",
                                C::LABEL
                            ));
                        }
                    }
                }
            }
        }
    }

    pub async fn export_metrics(&self, req: ExportMetricsServiceRequest) -> Result<()> {
        let mut client = MetricsServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        self.export_with_deadline(
            MetricsExportClient {
                endpoint: &self.endpoint,
                client,
            },
            req,
        )
        .await
    }

    pub async fn export_traces(&self, req: ExportTraceServiceRequest) -> Result<()> {
        let mut client = TraceServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        self.export_with_deadline(
            TracesExportClient {
                endpoint: &self.endpoint,
                client,
            },
            req,
        )
        .await
    }

    pub async fn export_logs(&self, req: ExportLogsServiceRequest) -> Result<()> {
        let mut client = LogsServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        self.export_with_deadline(
            LogsExportClient {
                endpoint: &self.endpoint,
                client,
            },
            req,
        )
        .await
    }
}

trait OtlpSignalClient {
    type Req: Clone;
    const LABEL: &'static str;
    const METRIC: OtlpMmapSignal;

    async fn send(&mut self, req: Request<Self::Req>) -> std::result::Result<(), tonic::Status>;
}

struct MetricsExportClient<'a> {
    endpoint: &'a str,
    client: MetricsServiceClient<Channel>,
}

impl OtlpSignalClient for MetricsExportClient<'_> {
    type Req = ExportMetricsServiceRequest;
    const LABEL: &'static str = "metrics";
    const METRIC: OtlpMmapSignal = OtlpMmapSignal::Metrics;

    async fn send(&mut self, req: Request<Self::Req>) -> std::result::Result<(), tonic::Status> {
        let resp = self.client.export(req).await?;
        log_metrics_partial_success(self.endpoint, resp.into_inner().partial_success);
        Ok(())
    }
}

struct TracesExportClient<'a> {
    endpoint: &'a str,
    client: TraceServiceClient<Channel>,
}

impl OtlpSignalClient for TracesExportClient<'_> {
    type Req = ExportTraceServiceRequest;
    const LABEL: &'static str = "traces";
    const METRIC: OtlpMmapSignal = OtlpMmapSignal::Traces;

    async fn send(&mut self, req: Request<Self::Req>) -> std::result::Result<(), tonic::Status> {
        let resp = self.client.export(req).await?;
        log_traces_partial_success(self.endpoint, resp.into_inner().partial_success);
        Ok(())
    }
}

struct LogsExportClient<'a> {
    endpoint: &'a str,
    client: LogsServiceClient<Channel>,
}

impl OtlpSignalClient for LogsExportClient<'_> {
    type Req = ExportLogsServiceRequest;
    const LABEL: &'static str = "logs";
    const METRIC: OtlpMmapSignal = OtlpMmapSignal::Logs;

    async fn send(&mut self, req: Request<Self::Req>) -> std::result::Result<(), tonic::Status> {
        let resp = self.client.export(req).await?;
        log_logs_partial_success(self.endpoint, resp.into_inner().partial_success);
        Ok(())
    }
}

/// Returns the non-zero time remaining before `deadline`, or `None` once `deadline` has been
/// reached or passed.
#[inline]
pub(crate) fn remaining_budget(deadline: tokio::time::Instant) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        None
    } else {
        Some(remaining)
    }
}

/// Returns `true` if an OTAP in-stream `BatchStatus::ResourceExhausted` message indicates an
/// oversized payload that should not be retried (`R-12`).
pub(crate) fn is_oversized_resource_exhausted_msg(msg: &str) -> bool {
    let msg = msg.to_ascii_lowercase();
    msg.contains("length")
        || msg.contains("size")
        || msg.contains("limit")
        || msg.contains("large")
        || msg.contains("exceed")
}

/// Returns `true` if `endpoint` uses plaintext `http://` targeting a non-loopback host (`R-16`).
pub fn is_plaintext_non_loopback(endpoint: &str) -> bool {
    let Some(rest) = endpoint.strip_prefix("http://") else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or("")
    } else {
        host_port.split(':').next().unwrap_or("")
    };
    let host_lc = host.to_ascii_lowercase();
    !matches!(host_lc.as_str(), "127.0.0.1" | "localhost" | "::1")
}

fn decode_proto_duration(d: &GoogleProtobufDuration) -> Option<Duration> {
    if d.seconds < 0 || d.nanos < 0 || d.nanos >= 1_000_000_000 {
        return None;
    }
    let secs = u64::try_from(d.seconds).ok()?;
    let nanos = u32::try_from(d.nanos).ok()?;
    if secs >= MAX_RETRY_INFO_DELAY.as_secs() {
        return Some(MAX_RETRY_INFO_DELAY);
    }
    Some(Duration::new(secs, nanos).min(MAX_RETRY_INFO_DELAY))
}

/// Decodes a `google.rpc.Status` payload from `tonic::Status::details()` and extracts the first
/// valid `google.rpc.RetryInfo` entry, clamping `retry_delay` to [`MAX_RETRY_INFO_DELAY`] and
/// rejecting negative or malformed durations.
fn parse_retry_info(details: &[u8]) -> Option<ParsedRetryInfo> {
    if details.is_empty() || details.len() > MAX_STATUS_DETAILS_BYTES {
        return None;
    }
    let rpc_status = GoogleRpcStatus::decode(details).ok()?;
    for any in &rpc_status.details {
        if any.type_url != RETRY_INFO_TYPE_URL {
            continue;
        }
        let Ok(info) = GoogleRpcRetryInfo::decode(any.value.as_slice()) else {
            continue;
        };
        match info.retry_delay {
            Some(ref dur) => {
                if let Some(clamped) = decode_proto_duration(dur) {
                    return Some(ParsedRetryInfo::Delay(clamped));
                }
            }
            None => return Some(ParsedRetryInfo::UnspecifiedDelay),
        }
    }
    None
}

/// Classifies a gRPC [`tonic::Status`] according to the OpenTelemetry OTLP/gRPC Exporter
/// Specification:
///
/// - Retryable: `Cancelled`, `DeadlineExceeded`, `Aborted`, `OutOfRange`, `Unavailable`,
///   `DataLoss`.
/// - `ResourceExhausted`: retryable **only** when a valid `google.rpc.RetryInfo` detail is
///   present in `status.details()`.
/// - All other codes (including `Internal`, `InvalidArgument`, `PermissionDenied`,
///   `Unimplemented`, `Unauthenticated`, etc.): NOT retryable.
pub(crate) fn classify_grpc_status(status: &tonic::Status) -> RetryDecision {
    match status.code() {
        tonic::Code::Cancelled
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Aborted
        | tonic::Code::OutOfRange
        | tonic::Code::Unavailable
        | tonic::Code::DataLoss => {
            let retry_delay = match parse_retry_info(status.details()) {
                Some(ParsedRetryInfo::Delay(d)) => Some(d),
                Some(ParsedRetryInfo::UnspecifiedDelay) | None => None,
            };
            RetryDecision::Retry { retry_delay }
        }
        tonic::Code::ResourceExhausted => match parse_retry_info(status.details()) {
            Some(ParsedRetryInfo::Delay(d)) => RetryDecision::Retry {
                retry_delay: Some(d),
            },
            Some(ParsedRetryInfo::UnspecifiedDelay) => RetryDecision::Retry { retry_delay: None },
            None => RetryDecision::DoNotRetry,
        },
        tonic::Code::Ok
        | tonic::Code::Unknown
        | tonic::Code::InvalidArgument
        | tonic::Code::NotFound
        | tonic::Code::AlreadyExists
        | tonic::Code::PermissionDenied
        | tonic::Code::FailedPrecondition
        | tonic::Code::Unimplemented
        | tonic::Code::Internal
        | tonic::Code::Unauthenticated => RetryDecision::DoNotRetry,
    }
}

/// Returns `true` if a gRPC status represents a transient error safe to retry per the
/// OpenTelemetry OTLP/gRPC Exporter Specification (`R-12`).
///
/// `ResourceExhausted` is retryable **only** when `google.rpc.RetryInfo` is present in
/// `status.details()`. `Internal` is NOT retryable.
pub fn is_status_retryable(status: &tonic::Status) -> bool {
    matches!(classify_grpc_status(status), RetryDecision::Retry { .. })
}

static JITTER_COUNTER: AtomicU64 = AtomicU64::new(0);
static JITTER_EPOCH: OnceLock<Instant> = OnceLock::new();

fn next_jitter_u64() -> u64 {
    let epoch = JITTER_EPOCH.get_or_init(Instant::now);
    let elapsed_ns = epoch.elapsed().as_nanos() as u64;
    let wall_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let seq = JITTER_COUNTER.fetch_add(1, Ordering::Relaxed);
    // SplitMix64 mixing of monotonic clock, wall clock, and atomic counter.
    let mut z = seq
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(elapsed_ns ^ wall_ns.rotate_left(17))
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn jittered_backoff_with_rand(base: Duration, rand: u64) -> Duration {
    let capped = base.min(MAX_BACKOFF);
    let total_nanos = capped.as_nanos() as u64;
    if total_nanos <= 1 {
        return capped;
    }
    let half = total_nanos / 2;
    let span = total_nanos - half;
    let jittered = half + (rand % (span + 1));
    Duration::from_nanos(jittered)
}

/// Applies randomized equal jitter in `[min(base, MAX_BACKOFF) / 2, min(base, MAX_BACKOFF)]`.
pub(crate) fn jittered_backoff(base: Duration) -> Duration {
    jittered_backoff_with_rand(base, next_jitter_u64())
}

#[inline]
pub(crate) fn has_partial_success_warning(rejected_count: i64, error_message: &str) -> bool {
    rejected_count > 0 || !error_message.is_empty()
}

fn log_metrics_partial_success(endpoint: &str, partial: Option<ExportMetricsPartialSuccess>) {
    if let Some(ps) = partial
        && has_partial_success_warning(ps.rejected_data_points, &ps.error_message)
    {
        tracing::warn!(
            signal = "metrics",
            endpoint = %endpoint,
            rejected_data_points = ps.rejected_data_points,
            error_message = %ps.error_message,
            "OTLP metrics export completed with partial_success; not retrying per OTLP spec"
        );
    }
}

fn log_traces_partial_success(endpoint: &str, partial: Option<ExportTracePartialSuccess>) {
    if let Some(ps) = partial
        && has_partial_success_warning(ps.rejected_spans, &ps.error_message)
    {
        tracing::warn!(
            signal = "traces",
            endpoint = %endpoint,
            rejected_spans = ps.rejected_spans,
            error_message = %ps.error_message,
            "OTLP traces export completed with partial_success; not retrying per OTLP spec"
        );
    }
}

fn log_logs_partial_success(endpoint: &str, partial: Option<ExportLogsPartialSuccess>) {
    if let Some(ps) = partial
        && has_partial_success_warning(ps.rejected_log_records, &ps.error_message)
    {
        tracing::warn!(
            signal = "logs",
            endpoint = %endpoint,
            rejected_log_records = ps.rejected_log_records,
            error_message = %ps.error_message,
            "OTLP logs export completed with partial_success; not retrying per OTLP spec"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::io;
    use std::sync::Mutex;

    fn encode_retry_info_status(
        code: tonic::Code,
        message: &str,
        retry_delay: Option<GoogleProtobufDuration>,
    ) -> tonic::Status {
        let info = GoogleRpcRetryInfo { retry_delay };
        let status_proto = GoogleRpcStatus {
            code: code as i32,
            message: message.to_owned(),
            details: vec![GoogleProtobufAny {
                type_url: RETRY_INFO_TYPE_URL.to_owned(),
                value: info.encode_to_vec(),
            }],
        };
        tonic::Status::with_details(code, message, status_proto.encode_to_vec().into())
    }

    #[test]
    fn grpc_status_retry_matrix_matches_otel_spec() {
        // Exact OTel OTLP/gRPC retryable status codes (without RetryInfo).
        for code in [
            tonic::Code::Cancelled,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Aborted,
            tonic::Code::OutOfRange,
            tonic::Code::Unavailable,
            tonic::Code::DataLoss,
        ] {
            let status = tonic::Status::new(code, "transient");
            assert!(
                is_status_retryable(&status),
                "{code:?} MUST be retryable per OTLP/gRPC spec"
            );
            assert_eq!(
                classify_grpc_status(&status),
                RetryDecision::Retry { retry_delay: None },
                "{code:?} without RetryInfo should have retry_delay = None"
            );
        }

        // Non-retryable status codes MUST NOT be retried, even if RetryInfo is attached.
        for code in [
            tonic::Code::Ok,
            tonic::Code::Unknown,
            tonic::Code::InvalidArgument,
            tonic::Code::NotFound,
            tonic::Code::AlreadyExists,
            tonic::Code::PermissionDenied,
            tonic::Code::FailedPrecondition,
            tonic::Code::Unimplemented,
            tonic::Code::Internal,
            tonic::Code::Unauthenticated,
        ] {
            let plain = tonic::Status::new(code, "permanent");
            assert!(
                !is_status_retryable(&plain),
                "{code:?} MUST NOT be retryable per OTLP/gRPC spec"
            );
            assert_eq!(classify_grpc_status(&plain), RetryDecision::DoNotRetry);

            let with_info = encode_retry_info_status(
                code,
                "permanent with retry info",
                Some(GoogleProtobufDuration {
                    seconds: 1,
                    nanos: 0,
                }),
            );
            assert!(
                !is_status_retryable(&with_info),
                "{code:?} MUST NOT be retryable even with RetryInfo"
            );
            assert_eq!(classify_grpc_status(&with_info), RetryDecision::DoNotRetry);
        }

        // ResourceExhausted without RetryInfo MUST NOT be retried (regardless of message text).
        let re_plain = tonic::Status::resource_exhausted("rate limited without retry info");
        assert!(!is_status_retryable(&re_plain));
        assert_eq!(classify_grpc_status(&re_plain), RetryDecision::DoNotRetry);

        // ResourceExhausted WITH valid RetryInfo MUST be retried with parsed delay.
        let re_with_delay = encode_retry_info_status(
            tonic::Code::ResourceExhausted,
            "throttled",
            Some(GoogleProtobufDuration {
                seconds: 1,
                nanos: 250_000_000,
            }),
        );
        assert!(is_status_retryable(&re_with_delay));
        assert_eq!(
            classify_grpc_status(&re_with_delay),
            RetryDecision::Retry {
                retry_delay: Some(Duration::from_millis(1250)),
            }
        );

        // ResourceExhausted with empty RetryInfo (retry_delay = None) is retryable with backoff.
        let re_unspecified =
            encode_retry_info_status(tonic::Code::ResourceExhausted, "throttled", None);
        assert!(is_status_retryable(&re_unspecified));
        assert_eq!(
            classify_grpc_status(&re_unspecified),
            RetryDecision::Retry { retry_delay: None }
        );

        // Retryable code with multiple Any details (DebugInfo + RetryInfo) extracts RetryInfo.
        let multi_details = GoogleRpcStatus {
            code: tonic::Code::Unavailable as i32,
            message: "overloaded".to_owned(),
            details: vec![
                GoogleProtobufAny {
                    type_url: "type.googleapis.com/google.rpc.DebugInfo".to_owned(),
                    value: vec![1, 2, 3],
                },
                GoogleProtobufAny {
                    type_url: RETRY_INFO_TYPE_URL.to_owned(),
                    value: GoogleRpcRetryInfo {
                        retry_delay: Some(GoogleProtobufDuration {
                            seconds: 0,
                            nanos: 150_000_000,
                        }),
                    }
                    .encode_to_vec(),
                },
            ],
        };
        let status = tonic::Status::with_details(
            tonic::Code::Unavailable,
            "overloaded",
            multi_details.encode_to_vec().into(),
        );
        assert_eq!(
            classify_grpc_status(&status),
            RetryDecision::Retry {
                retry_delay: Some(Duration::from_millis(150)),
            }
        );
    }

    #[test]
    fn retry_info_safety_bounds_and_malformed_inputs() {
        // Oversized delay (> 30s and i64::MAX) is clamped to MAX_RETRY_INFO_DELAY (30s).
        let huge = encode_retry_info_status(
            tonic::Code::ResourceExhausted,
            "huge backoff",
            Some(GoogleProtobufDuration {
                seconds: 3600,
                nanos: 500_000_000,
            }),
        );
        assert_eq!(
            classify_grpc_status(&huge),
            RetryDecision::Retry {
                retry_delay: Some(MAX_RETRY_INFO_DELAY),
            }
        );

        let max_i64 = encode_retry_info_status(
            tonic::Code::Unavailable,
            "max i64 backoff",
            Some(GoogleProtobufDuration {
                seconds: i64::MAX,
                nanos: 999_999_999,
            }),
        );
        assert_eq!(
            classify_grpc_status(&max_i64),
            RetryDecision::Retry {
                retry_delay: Some(MAX_RETRY_INFO_DELAY),
            }
        );

        let just_over_cap = encode_retry_info_status(
            tonic::Code::Unavailable,
            "30s + 1ns",
            Some(GoogleProtobufDuration {
                seconds: 30,
                nanos: 1,
            }),
        );
        assert_eq!(
            classify_grpc_status(&just_over_cap),
            RetryDecision::Retry {
                retry_delay: Some(MAX_RETRY_INFO_DELAY),
            }
        );

        // Negative seconds, negative nanos, or nanos >= 1_000_000_000 MUST be rejected.
        for bad_dur in [
            GoogleProtobufDuration {
                seconds: -1,
                nanos: 0,
            },
            GoogleProtobufDuration {
                seconds: 0,
                nanos: -500,
            },
            GoogleProtobufDuration {
                seconds: i64::MIN,
                nanos: i32::MIN,
            },
            GoogleProtobufDuration {
                seconds: 1,
                nanos: 1_000_000_000,
            },
        ] {
            let re_bad = encode_retry_info_status(
                tonic::Code::ResourceExhausted,
                "bad duration",
                Some(bad_dur.clone()),
            );
            assert_eq!(
                classify_grpc_status(&re_bad),
                RetryDecision::DoNotRetry,
                "invalid duration {bad_dur:?} must not satisfy ResourceExhausted RetryInfo"
            );

            let unavail_bad =
                encode_retry_info_status(tonic::Code::Unavailable, "bad duration", Some(bad_dur));
            assert_eq!(
                classify_grpc_status(&unavail_bad),
                RetryDecision::Retry { retry_delay: None },
                "Unavailable with invalid RetryInfo must ignore delay and fall back to backoff"
            );
        }

        // Malformed outer google.rpc.Status protobuf bytes.
        let malformed_outer = tonic::Status::with_details(
            tonic::Code::ResourceExhausted,
            "corrupt outer",
            vec![0xff, 0xff, 0xff, 0xff, 0xff].into(),
        );
        assert_eq!(
            classify_grpc_status(&malformed_outer),
            RetryDecision::DoNotRetry
        );

        // Malformed inner RetryInfo bytes inside valid google.rpc.Status + Any.
        let malformed_inner = GoogleRpcStatus {
            code: tonic::Code::ResourceExhausted as i32,
            message: "corrupt inner".to_owned(),
            details: vec![GoogleProtobufAny {
                type_url: RETRY_INFO_TYPE_URL.to_owned(),
                value: vec![0x0a, 0xff, 0xff],
            }],
        };
        let status_inner = tonic::Status::with_details(
            tonic::Code::ResourceExhausted,
            "corrupt inner",
            malformed_inner.encode_to_vec().into(),
        );
        assert_eq!(
            classify_grpc_status(&status_inner),
            RetryDecision::DoNotRetry
        );

        // Wrong type_url is ignored.
        let wrong_type = GoogleRpcStatus {
            code: tonic::Code::ResourceExhausted as i32,
            message: "quota".to_owned(),
            details: vec![GoogleProtobufAny {
                type_url: "type.googleapis.com/google.rpc.QuotaFailure".to_owned(),
                value: GoogleRpcRetryInfo {
                    retry_delay: Some(GoogleProtobufDuration {
                        seconds: 1,
                        nanos: 0,
                    }),
                }
                .encode_to_vec(),
            }],
        };
        let status_wrong_type = tonic::Status::with_details(
            tonic::Code::ResourceExhausted,
            "quota",
            wrong_type.encode_to_vec().into(),
        );
        assert_eq!(
            classify_grpc_status(&status_wrong_type),
            RetryDecision::DoNotRetry
        );

        // Oversized status.details() (> MAX_STATUS_DETAILS_BYTES) is rejected safely.
        let oversized = tonic::Status::with_details(
            tonic::Code::ResourceExhausted,
            "oversized details",
            vec![0u8; MAX_STATUS_DETAILS_BYTES + 1].into(),
        );
        assert_eq!(classify_grpc_status(&oversized), RetryDecision::DoNotRetry);
    }

    #[test]
    fn backoff_jitter_stays_within_bounds_and_varies() {
        let base = Duration::from_millis(200);
        assert_eq!(
            jittered_backoff_with_rand(base, 0),
            Duration::from_millis(100)
        );
        // span = 100_000_000 ns; rand = span yields exactly base.
        assert_eq!(
            jittered_backoff_with_rand(base, 100_000_000),
            Duration::from_millis(200)
        );
        // Base exceeding MAX_BACKOFF is clamped before jittering.
        let huge_base = Duration::from_secs(60);
        assert_eq!(jittered_backoff_with_rand(huge_base, 0), MAX_BACKOFF / 2);
        assert_eq!(
            jittered_backoff_with_rand(huge_base, (MAX_BACKOFF / 2).as_nanos() as u64),
            MAX_BACKOFF
        );
        assert_eq!(
            jittered_backoff_with_rand(Duration::ZERO, 42),
            Duration::ZERO
        );
        assert_eq!(
            jittered_backoff_with_rand(Duration::from_nanos(1), 42),
            Duration::from_nanos(1)
        );

        let mut distinct = HashSet::new();
        for _ in 0..64 {
            let d = jittered_backoff(base);
            assert!(
                d >= Duration::from_millis(100) && d <= Duration::from_millis(200),
                "jittered delay {d:?} out of expected [100ms, 200ms] bounds"
            );
            distinct.insert(d.as_nanos());
        }
        assert!(
            distinct.len() > 1,
            "expected randomized jitter to vary across samples, got {distinct:?}"
        );
    }

    #[test]
    fn partial_success_warning_logs_only_when_rejected_or_message_present() {
        #[derive(Clone, Default)]
        struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

        impl io::Write for CaptureWriter {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        assert!(!has_partial_success_warning(0, ""));
        assert!(!has_partial_success_warning(-1, ""));
        assert!(has_partial_success_warning(1, ""));
        assert!(has_partial_success_warning(0, "warning text"));
        assert!(has_partial_success_warning(5, "dropped 5"));

        let buf = Arc::new(Mutex::new(Vec::new()));
        let writer_buf = Arc::clone(&buf);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || CaptureWriter(Arc::clone(&writer_buf)))
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            // Full success (None or zero rejected + empty message): must NOT warn.
            log_metrics_partial_success("http://127.0.0.1:4317", None);
            log_metrics_partial_success(
                "http://127.0.0.1:4317",
                Some(ExportMetricsPartialSuccess {
                    rejected_data_points: 0,
                    error_message: String::new(),
                }),
            );
            assert!(buf.lock().unwrap().is_empty());

            // Non-zero rejected_data_points: must warn.
            log_metrics_partial_success(
                "http://127.0.0.1:4317",
                Some(ExportMetricsPartialSuccess {
                    rejected_data_points: 3,
                    error_message: "bad dp".to_owned(),
                }),
            );
            // Zero rejected_spans with non-empty error_message: must warn.
            log_traces_partial_success(
                "http://127.0.0.1:4317",
                Some(ExportTracePartialSuccess {
                    rejected_spans: 0,
                    error_message: "deprecated attr".to_owned(),
                }),
            );
            // Non-zero rejected_log_records with empty error_message: must warn.
            log_logs_partial_success(
                "http://127.0.0.1:4317",
                Some(ExportLogsPartialSuccess {
                    rejected_log_records: 7,
                    error_message: String::new(),
                }),
            );
        });

        let output = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("rejected_data_points=3"),
            "output: {output}"
        );
        assert!(output.contains("bad dp"), "output: {output}");
        assert!(output.contains("deprecated attr"), "output: {output}");
        assert!(
            output.contains("rejected_log_records=7"),
            "output: {output}"
        );
    }

    #[tokio::test]
    async fn connect_timeout_is_derived_from_configured_export_timeout() {
        let default_exp = OtlpGrpcExporter::new("http://127.0.0.1:4317", 3).unwrap();
        assert_eq!(default_exp.timeout, DEFAULT_EXPORT_TIMEOUT);
        assert_eq!(
            default_exp.tonic_endpoint.get_connect_timeout(),
            Some(DEFAULT_EXPORT_TIMEOUT)
        );

        let short_exp = default_exp.clone().with_timeout(Duration::from_millis(250));
        assert_eq!(short_exp.timeout, Duration::from_millis(250));
        assert_eq!(
            short_exp.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_millis(250))
        );

        let long_exp = default_exp.with_timeout(Duration::from_secs(30));
        assert_eq!(long_exp.timeout, Duration::from_secs(30));
        assert_eq!(
            long_exp.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_secs(30))
        );

        let spec = SignalExporterSpec {
            endpoint: "http://127.0.0.1:4317".to_owned(),
            protocol: ExportProtocol::Otlp,
            timeout: Duration::from_secs(25),
            ..SignalExporterSpec::default()
        };
        let TelemetryExporter::Otlp(from_spec) = TelemetryExporter::from_spec(&spec, 2).unwrap()
        else {
            panic!("expected OTLP exporter");
        };
        assert_eq!(from_spec.timeout, Duration::from_secs(25));
        assert_eq!(
            from_spec.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_secs(25))
        );
    }
}
