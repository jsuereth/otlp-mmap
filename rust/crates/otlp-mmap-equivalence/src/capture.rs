#![deny(unsafe_code)]

//! Local OTLP/gRPC and OTAP/gRPC capture servers for differential equivalence testing.

use anyhow::{Context, Result};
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
use otlp_mmap_collector::otap::{
    BatchArrowRecords, BatchStatus, OtapDecoder, StatusCode,
    arrow_logs_service_server::{ArrowLogsService, ArrowLogsServiceServer},
    arrow_metrics_service_server::{ArrowMetricsService, ArrowMetricsServiceServer},
    arrow_traces_service_server::{ArrowTracesService, ArrowTracesServiceServer},
};
use parking_lot::Mutex;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Request, Response, Status, Streaming};

/// Ordered telemetry batches recorded by a local capture server.
#[derive(Debug, Default, Clone)]
pub struct CapturedTelemetry {
    pub traces: Vec<ExportTraceServiceRequest>,
    pub metrics: Vec<ExportMetricsServiceRequest>,
    pub logs: Vec<ExportLogsServiceRequest>,
}

impl CapturedTelemetry {
    /// Total spans across all captured trace export requests.
    pub fn total_spans(&self) -> usize {
        self.traces
            .iter()
            .flat_map(|r| &r.resource_spans)
            .flat_map(|rs| &rs.scope_spans)
            .map(|ss| ss.spans.len())
            .sum()
    }

    /// Total metric entries across all captured metric export requests.
    pub fn total_metrics(&self) -> usize {
        self.metrics
            .iter()
            .flat_map(|r| &r.resource_metrics)
            .flat_map(|rm| &rm.scope_metrics)
            .map(|sm| sm.metrics.len())
            .sum()
    }

    /// Total log records across all captured log export requests.
    pub fn total_logs(&self) -> usize {
        self.logs
            .iter()
            .flat_map(|r| &r.resource_logs)
            .flat_map(|rl| &rl.scope_logs)
            .map(|sl| sl.log_records.len())
            .sum()
    }

    /// Returns `true` if zero spans, metrics, and log records were captured.
    pub fn is_empty(&self) -> bool {
        self.total_spans() == 0 && self.total_metrics() == 0 && self.total_logs() == 0
    }
}

/// Wire protocol served by [`CaptureServer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureProtocol {
    /// Standard OpenTelemetry OTLP/gRPC (`TraceService`, `MetricsService`, `LogsService`).
    Otlp,
    /// OpenTelemetry Arrow Protocol (`ArrowTracesService`, `ArrowMetricsService`, `ArrowLogsService`),
    /// decoding inbound `BatchArrowRecords` back into OTLP protobuf requests via `OtapDecoder`.
    Otap,
}

#[derive(Default, Clone)]
struct SharedCaptureStore {
    traces: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    metrics: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
    logs: Arc<Mutex<Vec<ExportLogsServiceRequest>>>,
}

impl SharedCaptureStore {
    fn snapshot(&self) -> CapturedTelemetry {
        CapturedTelemetry {
            traces: self.traces.lock().clone(),
            metrics: self.metrics.lock().clone(),
            logs: self.logs.lock().clone(),
        }
    }
}

#[tonic::async_trait]
impl TraceService for SharedCaptureStore {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.traces.lock().push(request.into_inner());
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl MetricsService for SharedCaptureStore {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.metrics.lock().push(request.into_inner());
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for SharedCaptureStore {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.logs.lock().push(request.into_inner());
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl ArrowTracesService for SharedCaptureStore {
    type ArrowTracesStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_traces(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowTracesStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(64);
        let store = Arc::clone(&self.traces);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_traces(&mut bar) {
                            Ok(decoded) => {
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(err) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: err.to_string(),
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
impl ArrowMetricsService for SharedCaptureStore {
    type ArrowMetricsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_metrics(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowMetricsStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(64);
        let store = Arc::clone(&self.metrics);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_metrics(&mut bar) {
                            Ok(decoded) => {
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(err) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: err.to_string(),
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
impl ArrowLogsService for SharedCaptureStore {
    type ArrowLogsStream = ReceiverStream<Result<BatchStatus, Status>>;

    async fn arrow_logs(
        &self,
        request: Request<Streaming<BatchArrowRecords>>,
    ) -> Result<Response<Self::ArrowLogsStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(64);
        let store = Arc::clone(&self.logs);

        tokio::spawn(async move {
            let mut decoder = OtapDecoder::new();
            while let Some(item) = inbound.next().await {
                match item {
                    Ok(mut bar) => {
                        let batch_id = bar.batch_id;
                        match decoder.decode_logs(&mut bar) {
                            Ok(decoded) => {
                                store.lock().push(decoded);
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::Ok as i32,
                                        status_message: String::new(),
                                    }))
                                    .await;
                            }
                            Err(err) => {
                                let _ = tx
                                    .send(Ok(BatchStatus {
                                        batch_id,
                                        status_code: StatusCode::InvalidArgument as i32,
                                        status_message: err.to_string(),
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

/// Running local gRPC server capturing OTLP or OTAP telemetry batches.
pub struct CaptureServer {
    addr: SocketAddr,
    store: SharedCaptureStore,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: JoinHandle<()>,
}

impl CaptureServer {
    /// Starts a new capture server on an ephemeral loopback port (`127.0.0.1:0`).
    pub async fn start(protocol: CaptureProtocol) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("failed to bind local capture TCP listener")?;
        let addr = listener
            .local_addr()
            .context("failed to read local capture listener address")?;
        let store = SharedCaptureStore::default();
        let server_store = store.clone();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            let shutdown = async move {
                let _ = shutdown_rx.await;
            };
            let result = match protocol {
                CaptureProtocol::Otlp => {
                    tonic::transport::Server::builder()
                        .add_service(
                            TraceServiceServer::new(server_store.clone())
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .add_service(
                            MetricsServiceServer::new(server_store.clone())
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .add_service(
                            LogsServiceServer::new(server_store)
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
                        .await
                }
                CaptureProtocol::Otap => {
                    tonic::transport::Server::builder()
                        .add_service(
                            ArrowTracesServiceServer::new(server_store.clone())
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .add_service(
                            ArrowMetricsServiceServer::new(server_store.clone())
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .add_service(
                            ArrowLogsServiceServer::new(server_store)
                                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                                .accept_compressed(tonic::codec::CompressionEncoding::Zstd),
                        )
                        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
                        .await
                }
            };
            if let Err(err) = result {
                tracing::debug!(error = %err, "capture server exited with transport error");
            }
        });

        Ok(Self {
            addr,
            store,
            shutdown_tx: Some(shutdown_tx),
            handle,
        })
    }

    /// Bound socket address (`127.0.0.1:<port>`).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// HTTP endpoint URL (`http://127.0.0.1:<port>`).
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Returns a cloned snapshot of all telemetry received so far.
    pub fn snapshot(&self) -> CapturedTelemetry {
        self.store.snapshot()
    }

    /// Gracefully stops the capture server and returns all captured telemetry.
    pub async fn stop_and_drain(mut self) -> CapturedTelemetry {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), self.handle).await;
        self.store.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn capture_servers_bind_and_drain_cleanly_for_otlp_and_otap() {
        let otlp = CaptureServer::start(CaptureProtocol::Otlp).await.unwrap();
        assert!(otlp.endpoint().starts_with("http://127.0.0.1:"));
        let cap = otlp.stop_and_drain().await;
        assert!(cap.is_empty());

        let otap = CaptureServer::start(CaptureProtocol::Otap).await.unwrap();
        assert!(otap.endpoint().starts_with("http://127.0.0.1:"));
        let cap2 = otap.stop_and_drain().await;
        assert!(cap2.is_empty());
    }
}
