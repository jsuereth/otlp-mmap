#![deny(unsafe_code)]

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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tonic::transport::{Channel, Endpoint};

/// Zero-clone OTLP/gRPC exporter with exponential retry backoff (ADR-004),
/// shutdown-cancellable retries (`R-12`), and non-loopback plaintext warning (`R-16`).
///
/// Moves the request directly without cloning when `max_retries == 0` or on the final attempt.
#[derive(Clone)]
pub struct OtlpGrpcExporter {
    endpoint: String,
    channel: Channel,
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
            max_retries,
            initial_backoff: Duration::from_millis(50),
            shutdown: None,
        })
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
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            let payload = if is_last {
                // Zero-clone move on final attempt (or when max_retries == 0)!
                return client
                    .export(req)
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP metrics export failed: {e}"));
            } else {
                req.clone()
            };
            match client.export(payload).await {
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
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            let payload = if is_last {
                return client
                    .export(req)
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP traces export failed: {e}"));
            } else {
                req.clone()
            };
            match client.export(payload).await {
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
        let mut backoff = self.initial_backoff;
        for attempt in 0..=self.max_retries {
            let is_last = attempt == self.max_retries;
            let payload = if is_last {
                return client
                    .export(req)
                    .await
                    .map(|_| ())
                    .map_err(|e| anyhow::anyhow!("OTLP logs export failed: {e}"));
            } else {
                req.clone()
            };
            match client.export(payload).await {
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

fn normalize_endpoint(ep: String) -> String {
    if ep.starts_with("http://") || ep.starts_with("https://") {
        ep
    } else {
        format!("http://{ep}")
    }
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
        tonic::Code::ResourceExhausted => {
            let msg = status.message().to_ascii_lowercase();
            !(msg.contains("length")
                || msg.contains("size")
                || msg.contains("limit")
                || msg.contains("large")
                || msg.contains("exceed"))
        }
        _ => false,
    }
}
