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
use std::time::Duration;
use tonic::transport::{Channel, Endpoint};

/// Zero-clone OTLP/gRPC exporter with exponential retry backoff (ADR-004).
///
/// Moves the request directly without cloning when `max_retries == 0` or on the final attempt.
#[derive(Clone)]
pub struct OtlpGrpcExporter {
    endpoint: String,
    channel: Channel,
    max_retries: usize,
    initial_backoff: Duration,
}

impl OtlpGrpcExporter {
    /// Creates a lazy-connecting OTLP/gRPC exporter targeting `endpoint` (e.g., `http://127.0.0.1:4317`).
    pub fn new(endpoint: impl Into<String>, max_retries: usize) -> Result<Self> {
        let endpoint = normalize_endpoint(endpoint.into());
        let ep = Endpoint::from_shared(endpoint.clone())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10));
        let channel = ep.connect_lazy();
        Ok(Self {
            endpoint,
            channel,
            max_retries,
            initial_backoff: Duration::from_millis(50),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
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
                Err(status) if is_retryable(&status) => {
                    tokio::time::sleep(backoff).await;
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
                Err(status) if is_retryable(&status) => {
                    tokio::time::sleep(backoff).await;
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
                Err(status) if is_retryable(&status) => {
                    tokio::time::sleep(backoff).await;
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

fn is_retryable(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::ResourceExhausted
            | tonic::Code::Aborted
            | tonic::Code::Internal
    )
}
