//! Exporter traits and default OTLP/gRPC exporter implementation with retry backoff.

use std::future::Future;

use opentelemetry_proto::tonic::collector::{
    logs::v1::{ExportLogsServiceRequest, logs_service_client::LogsServiceClient},
    metrics::v1::{ExportMetricsServiceRequest, metrics_service_client::MetricsServiceClient},
    trace::v1::{ExportTraceServiceRequest, trace_service_client::TraceServiceClient},
};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};

use crate::{Error, RetryConfig};

/// Async exporter trait for OTLP trace batches.
#[allow(async_fn_in_trait)]
pub trait TraceExporter: Send + Sync {
    /// Exports a batch of OTLP spans.
    async fn export(&self, request: ExportTraceServiceRequest) -> Result<(), Error>;
}

/// Async exporter trait for OTLP metric batches.
#[allow(async_fn_in_trait)]
pub trait MetricExporter: Send + Sync {
    /// Exports a batch of OTLP metrics.
    async fn export(&self, request: ExportMetricsServiceRequest) -> Result<(), Error>;
}

/// Async exporter trait for OTLP log batches.
#[allow(async_fn_in_trait)]
pub trait LogExporter: Send + Sync {
    /// Exports a batch of OTLP logs.
    async fn export(&self, request: ExportLogsServiceRequest) -> Result<(), Error>;
}

/// Returns true if the given gRPC status represents a transient error that should be retried.
pub fn is_transient_grpc_error(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unavailable
            | Code::ResourceExhausted
            | Code::DeadlineExceeded
            | Code::Aborted
            | Code::Unknown
    )
}

/// Executes an async export operation with exponential backoff retry on transient gRPC errors.
pub async fn retry_with_backoff<F, Fut, T>(retry: &RetryConfig, mut op: F) -> Result<T, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Error>>,
{
    let mut attempt = 0usize;
    let mut delay = retry.initial_backoff;

    loop {
        match op().await {
            Ok(val) => return Ok(val),
            Err(Error::TonicError(status))
                if is_transient_grpc_error(&status) && attempt < retry.max_retries =>
            {
                attempt += 1;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                delay = delay.saturating_mul(2).min(retry.max_backoff);
            }
            Err(e) => return Err(e),
        }
    }
}

/// Default OTLP/gRPC exporter implementing [`TraceExporter`], [`MetricExporter`], and [`LogExporter`].
#[derive(Clone, Debug)]
pub struct OtlpGrpcExporter {
    channel: Channel,
    retry: RetryConfig,
}

impl OtlpGrpcExporter {
    /// Connects to an OTLP/gRPC endpoint with default retry configuration.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self, Error> {
        Self::connect_with_retry(endpoint, RetryConfig::default()).await
    }

    /// Connects to an OTLP/gRPC endpoint with custom retry configuration.
    pub async fn connect_with_retry(
        endpoint: impl Into<String>,
        retry: RetryConfig,
    ) -> Result<Self, Error> {
        let channel = Endpoint::from_shared(endpoint.into())?.connect().await?;
        Ok(Self { channel, retry })
    }

    /// Creates an exporter from an existing tonic [`Channel`] and retry configuration.
    pub fn from_channel(channel: Channel, retry: RetryConfig) -> Self {
        Self { channel, retry }
    }
}

impl TraceExporter for OtlpGrpcExporter {
    async fn export(&self, request: ExportTraceServiceRequest) -> Result<(), Error> {
        retry_with_backoff(&self.retry, || {
            let mut client = TraceServiceClient::new(self.channel.clone());
            let req = request.clone();
            async move {
                client.export(req).await?;
                Ok(())
            }
        })
        .await
    }
}

impl MetricExporter for OtlpGrpcExporter {
    async fn export(&self, request: ExportMetricsServiceRequest) -> Result<(), Error> {
        retry_with_backoff(&self.retry, || {
            let mut client = MetricsServiceClient::new(self.channel.clone());
            let req = request.clone();
            async move {
                client.export(req).await?;
                Ok(())
            }
        })
        .await
    }
}

impl LogExporter for OtlpGrpcExporter {
    async fn export(&self, request: ExportLogsServiceRequest) -> Result<(), Error> {
        retry_with_backoff(&self.retry, || {
            let mut client = LogsServiceClient::new(self.channel.clone());
            let req = request.clone();
            async move {
                client.export(req).await?;
                Ok(())
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::time::Duration;

    #[test]
    fn test_transient_grpc_error_classification() {
        assert!(is_transient_grpc_error(&Status::unavailable("temp")));
        assert!(is_transient_grpc_error(&Status::resource_exhausted(
            "throttled"
        )));
        assert!(is_transient_grpc_error(&Status::deadline_exceeded(
            "timeout"
        )));
        assert!(is_transient_grpc_error(&Status::aborted("aborted")));
        assert!(is_transient_grpc_error(&Status::unknown("unknown")));

        assert!(!is_transient_grpc_error(&Status::invalid_argument("bad")));
        assert!(!is_transient_grpc_error(&Status::internal("bug")));
        assert!(!is_transient_grpc_error(&Status::permission_denied(
            "denied"
        )));
        assert!(!is_transient_grpc_error(&Status::unauthenticated("auth")));
    }

    #[tokio::test]
    async fn test_retry_with_backoff_succeeds_after_transient_errors() {
        tokio::time::pause();
        let attempts = Arc::new(AtomicUsize::new(0));
        let retry = RetryConfig {
            max_retries: 3,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
        };

        let attempts_clone = attempts.clone();
        let result = retry_with_backoff(&retry, || {
            let count = attempts_clone.fetch_add(1, Ordering::SeqCst);
            async move {
                if count < 2 {
                    Err(Error::TonicError(Status::unavailable("try again")))
                } else {
                    Ok(42)
                }
            }
        })
        .await;

        assert_eq!(result.expect("should succeed on 3rd attempt"), 42);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_retry_with_backoff_does_not_retry_permanent_error() {
        tokio::time::pause();
        let attempts = Arc::new(AtomicUsize::new(0));
        let retry = RetryConfig {
            max_retries: 5,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(50),
        };

        let attempts_clone = attempts.clone();
        let result: Result<(), Error> = retry_with_backoff(&retry, || {
            attempts_clone.fetch_add(1, Ordering::SeqCst);
            async { Err(Error::TonicError(Status::invalid_argument("permanent"))) }
        })
        .await;

        assert!(result.is_err());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_retry_with_backoff_exhausts_max_retries() {
        tokio::time::pause();
        let attempts = Arc::new(AtomicUsize::new(0));
        let retry = RetryConfig {
            max_retries: 2,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(15),
        };

        let attempts_clone = attempts.clone();
        let result: Result<(), Error> = retry_with_backoff(&retry, || {
            attempts_clone.fetch_add(1, Ordering::SeqCst);
            async { Err(Error::TonicError(Status::deadline_exceeded("timeout"))) }
        })
        .await;

        assert!(result.is_err());
        // 1 initial attempt + 2 retries = 3 total attempts
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_otlp_grpc_exporter_retries_transient_server_error() {
        use opentelemetry_proto::tonic::collector::trace::v1::{
            ExportTraceServiceResponse,
            trace_service_server::{TraceService, TraceServiceServer},
        };
        use tonic::{Request, Response, transport::Server};

        struct FlakyTraceService {
            calls: Arc<AtomicUsize>,
        }

        #[tonic::async_trait]
        impl TraceService for FlakyTraceService {
            async fn export(
                &self,
                _request: Request<ExportTraceServiceRequest>,
            ) -> Result<Response<ExportTraceServiceResponse>, Status> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    Err(Status::unavailable("temporarily unavailable"))
                } else {
                    Ok(Response::new(ExportTraceServiceResponse {
                        partial_success: None,
                    }))
                }
            }
        }

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        drop(listener);

        let calls = Arc::new(AtomicUsize::new(0));
        let svc = FlakyTraceService {
            calls: calls.clone(),
        };
        let server_handle = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(TraceServiceServer::new(svc))
                .serve(addr)
                .await;
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        let exporter = OtlpGrpcExporter::connect_with_retry(
            format!("http://{addr}"),
            RetryConfig {
                max_retries: 3,
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(50),
            },
        )
        .await
        .expect("connect");

        TraceExporter::export(&exporter, ExportTraceServiceRequest::default())
            .await
            .expect("should succeed after retries");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        server_handle.abort();
    }
}
