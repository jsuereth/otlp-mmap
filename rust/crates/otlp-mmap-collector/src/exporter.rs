#![deny(unsafe_code)]

use crate::compact::{CompactLogsBatch, CompactTracesBatch};
use crate::config::{RedactedHeaders, SignalExporterSpec};
use crate::otap::{IpcCompression, OtapGrpcExporter};
use anyhow::Result;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, logs_service_client::LogsServiceClient,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, metrics_service_client::MetricsServiceClient,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, trace_service_client::TraceServiceClient,
};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tonic::Request;
use tonic::codec::CompressionEncoding;
use tonic::metadata::{MetadataKey, MetadataValue};
use tonic::transport::{Channel, Endpoint};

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
        let exp = Self::new(
            spec.protocol,
            &spec.endpoint,
            max_retries,
            spec.otap_ipc_compression,
        )?
        .with_otlp_compression(spec.otlp_compression)
        .with_otap_grpc_compression(spec.otap_grpc_compression)
        .with_timeout(spec.timeout)
        .with_headers(spec.headers.clone());
        Ok(exp)
    }

    /// Creates a lazy-connecting exporter for the selected `protocol`.
    pub fn new(
        protocol: ExportProtocol,
        endpoint: impl Into<String>,
        max_retries: usize,
        otap_ipc_compression: IpcCompression,
    ) -> Result<Self> {
        match protocol {
            ExportProtocol::Otlp => Ok(Self::Otlp(OtlpGrpcExporter::new(endpoint, max_retries)?)),
            ExportProtocol::Otap => Ok(Self::Otap(Box::new(OtapGrpcExporter::new(
                endpoint,
                max_retries,
                otap_ipc_compression,
            )?))),
        }
    }

    /// Configures per-request / per-batch export timeout.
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
    channel: Channel,
    compression: OtlpCompression,
    timeout: Duration,
    headers: RedactedHeaders,
    max_retries: usize,
    initial_backoff: Duration,
    shutdown: Option<(Arc<AtomicBool>, Arc<Notify>)>,
}

impl OtlpGrpcExporter {
    /// Creates a lazy-connecting OTLP/gRPC exporter targeting `endpoint` (e.g., `http://127.0.0.1:4317`).
    pub fn new(endpoint: impl Into<String>, max_retries: usize) -> Result<Self> {
        let endpoint = normalize_endpoint(endpoint.into());
        if is_plaintext_non_loopback(&endpoint) {
            tracing::warn!(
                endpoint = %endpoint,
                "exporting OTLP telemetry over plaintext http:// to a non-loopback endpoint; configure TLS/https:// or a loopback sidecar"
            );
        }
        let ep = Endpoint::from_shared(endpoint.clone())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10));
        let channel = ep.connect_lazy();
        Ok(Self {
            endpoint,
            channel,
            compression: OtlpCompression::None,
            timeout: Duration::from_secs(10),
            headers: RedactedHeaders::default(),
            max_retries,
            initial_backoff: Duration::from_millis(50),
            shutdown: None,
        })
    }

    /// Configures per-request export timeout.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Configures gRPC metadata headers attached to every export RPC.
    #[must_use]
    pub fn with_headers(mut self, headers: RedactedHeaders) -> Self {
        self.headers = headers;
        self
    }

    fn build_request<T>(&self, payload: T) -> Request<T> {
        let mut req = Request::new(payload);
        req.set_timeout(self.timeout);
        apply_redacted_headers(&mut req, &self.headers);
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

    pub fn endpoint(&self) -> &str {
        &self.endpoint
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

    pub async fn export_metrics(&self, req: ExportMetricsServiceRequest) -> Result<()> {
        let mut client = MetricsServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            if is_last {
                // Zero-clone move on final attempt (or when max_retries == 0)!
                return client
                    .export(self.build_request(req))
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP metrics export failed: {e}"));
            }
            let payload = req.clone();
            match client.export(self.build_request(payload)).await {
                Ok(_) => return Ok(()),
                Err(status) if is_status_retryable(&status) => {
                    if self.sleep_or_cancelled(backoff).await {
                        return Err(anyhow::anyhow!(
                            "OTLP metrics export cancelled during shutdown: {status}"
                        ));
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
                Err(status) => {
                    return Err(anyhow::anyhow!("OTLP metrics export failed: {status}"));
                }
            }
        }
        Ok(())
    }

    pub async fn export_traces(&self, req: ExportTraceServiceRequest) -> Result<()> {
        let mut client = TraceServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            if is_last {
                return client
                    .export(self.build_request(req))
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP traces export failed: {e}"));
            }
            let payload = req.clone();
            match client.export(self.build_request(payload)).await {
                Ok(_) => return Ok(()),
                Err(status) if is_status_retryable(&status) => {
                    if self.sleep_or_cancelled(backoff).await {
                        return Err(anyhow::anyhow!(
                            "OTLP traces export cancelled during shutdown: {status}"
                        ));
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
                Err(status) => {
                    return Err(anyhow::anyhow!("OTLP traces export failed: {status}"));
                }
            }
        }
        Ok(())
    }

    pub async fn export_logs(&self, req: ExportLogsServiceRequest) -> Result<()> {
        let mut client = LogsServiceClient::new(self.channel.clone());
        if let Some(enc) = self.compression.to_tonic_encoding() {
            client = client.send_compressed(enc).accept_compressed(enc);
        }
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            if is_last {
                return client
                    .export(self.build_request(req))
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP logs export failed: {e}"));
            }
            let payload = req.clone();
            match client.export(self.build_request(payload)).await {
                Ok(_) => return Ok(()),
                Err(status) if is_status_retryable(&status) => {
                    if self.sleep_or_cancelled(backoff).await {
                        return Err(anyhow::anyhow!(
                            "OTLP logs export cancelled during shutdown: {status}"
                        ));
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                }
                Err(status) => {
                    return Err(anyhow::anyhow!("OTLP logs export failed: {status}"));
                }
            }
        }
        Ok(())
    }
}

/// Attaches configured ASCII gRPC headers from [`RedactedHeaders`] to a tonic request.
pub(crate) fn apply_redacted_headers<T>(req: &mut Request<T>, headers: &RedactedHeaders) {
    if headers.is_empty() {
        return;
    }
    let meta = req.metadata_mut();
    for (k, v) in headers.entries() {
        if let (Ok(key), Ok(val)) = (
            MetadataKey::from_bytes(k.as_bytes()),
            MetadataValue::try_from(v.as_str()),
        ) {
            meta.insert(key, val);
        }
    }
}

pub(crate) fn normalize_endpoint(ep: String) -> String {
    if ep.starts_with("http://") || ep.starts_with("https://") {
        ep
    } else {
        format!("http://{ep}")
    }
}

/// Returns `true` if a `ResourceExhausted` message indicates an oversized payload
/// that should not be retried (`R-12`).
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

/// Returns `true` if a gRPC status represents a transient error safe to retry (`R-12`).
/// Oversized `ResourceExhausted` payloads are NOT retried.
pub fn is_status_retryable(status: &tonic::Status) -> bool {
    match status.code() {
        tonic::Code::Unavailable
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Aborted
        | tonic::Code::Internal => true,
        tonic::Code::ResourceExhausted => !is_oversized_resource_exhausted_msg(status.message()),
        _ => false,
    }
}
