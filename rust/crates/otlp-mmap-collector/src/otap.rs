#![deny(unsafe_code)]

//! OpenTelemetry with Apache Arrow (OTAP) codec and bidirectional gRPC streaming exporter.
//!
//! # Conversion Path
//!
//! `otlp-mmap-collector`'s hot ingestion path reads shared-memory frames with zero heap
//! allocations into [`crate::MetricStorage`], [`crate::ActiveSpans`], and
//! [`crate::EventCollector`]. On periodic export flushes, [`crate::FileProcessor`] emits
//! standard OTLP service requests (`ExportMetricsServiceRequest`, `ExportTraceServiceRequest`,
//! `ExportLogsServiceRequest`).
//!
//! When OTAP export is enabled, [`OtapEncoder`] converts telemetry directly into columnar
//! [`OtapArrowRecords`] through zero-copy `otel-arrow-dfe-pdata-views` trait adapters
//! ([`crate::otap_views`]) — supporting both native compact mmap batches
//! ([`crate::CompactTracesBatch`], [`crate::CompactLogsBatch`]) and standard OTLP requests
//! without intermediate protobuf serialization or wire re-parsing — and serializes them through
//! a stateful `Producer` into [`BatchArrowRecords`]. Keeping one [`OtapEncoder`] per
//! bidirectional gRPC stream preserves Arrow IPC schemas and delta-encoded dictionaries across
//! batches.

use crate::auth::{AuthProvider, CachedAuthHeader};
use crate::compact::{CompactLogsBatch, CompactTracesBatch};
use crate::config::{GrpcTlsConfig, RedactedHeaders};
use crate::exporter::{
    DEFAULT_EXPORT_TIMEOUT, MAX_BACKOFF, OtlpCompression, RetryDecision, classify_grpc_status,
    is_oversized_resource_exhausted_msg, is_status_retryable, jittered_backoff, remaining_budget,
};
use crate::observability::{CollectorMetrics, OtlpMmapExportProtocol, OtlpMmapSignal};
use crate::otap_views::{ProtoLogsView, ProtoMetricsView, ProtoTracesView};
use crate::transport::{apply_redacted_headers, build_tonic_endpoint};
use anyhow::Result;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use otel_arrow_dfe_pdata::{
    Consumer, Producer,
    arrow::ipc::CompressionType,
    encode::{
        encode_logs_otap_batch, encode_metrics_otap_batch, encode_spans_otap_batch,
        producer::ProducerOptions,
    },
    otap::{Logs, Metrics, Traces, from_record_messages},
    otlp::{
        ProtoBuffer, ProtoBytesEncoder, logs::LogsProtoBytesEncoder,
        metrics::MetricsProtoBytesEncoder, traces::TracesProtoBytesEncoder,
    },
    proto::opentelemetry::arrow::v1::{
        arrow_logs_service_client::ArrowLogsServiceClient,
        arrow_metrics_service_client::ArrowMetricsServiceClient,
        arrow_traces_service_client::ArrowTracesServiceClient,
    },
};
use otel_arrow_dfe_pdata_views::views::{
    logs::LogsDataView, metrics::MetricsView, trace::TracesView,
};
use prost::Message;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Endpoint};

pub use otel_arrow_dfe_pdata::OtapArrowRecords;
pub use otel_arrow_dfe_pdata::proto::opentelemetry::arrow::v1::{
    BatchArrowRecords, BatchStatus, StatusCode, arrow_logs_service_server,
    arrow_metrics_service_server, arrow_traces_service_server,
};

const STREAM_CHANNEL_CAPACITY: usize = 16;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Arrow IPC compression algorithm applied to OTAP [`BatchArrowRecords`] payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum IpcCompression {
    /// Zstandard compression (OTAP default).
    #[default]
    Zstd,
    /// LZ4 frame compression.
    Lz4,
    /// Uncompressed Arrow IPC payloads.
    None,
}

impl IpcCompression {
    /// Converts into the underlying Arrow IPC [`CompressionType`].
    #[must_use]
    pub const fn to_arrow_compression(self) -> Option<CompressionType> {
        match self {
            Self::Zstd => Some(CompressionType::ZSTD),
            Self::Lz4 => Some(CompressionType::LZ4_FRAME),
            Self::None => None,
        }
    }
}

impl fmt::Display for IpcCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zstd => f.write_str("zstd"),
            Self::Lz4 => f.write_str("lz4"),
            Self::None => f.write_str("none"),
        }
    }
}

/// Errors produced during OTAP encoding, decoding, or bidirectional gRPC streaming.
#[derive(Debug, Error)]
pub enum OtapError {
    /// Failed to serialize an OTLP request to protobuf bytes.
    #[error("failed to encode OTLP protobuf message: {0}")]
    OtlpEncode(#[from] prost::EncodeError),

    /// Failed to decode OTLP protobuf bytes.
    #[error("failed to decode OTLP protobuf message: {0}")]
    OtlpDecode(#[from] prost::DecodeError),

    /// Failed to convert OTLP bytes into columnar OTAP Arrow records.
    #[error("failed to encode OTLP payload as OTAP Arrow records: {0}")]
    OtapEncode(#[from] otel_arrow_dfe_pdata::encode::Error),

    /// Failed inside `otel-arrow-dfe-pdata` Arrow IPC producer/consumer pipeline.
    #[error("OTAP pdata error: {0}")]
    OtapPdata(#[from] otel_arrow_dfe_pdata::error::Error),

    /// Failed to establish a gRPC transport connection.
    #[error("OTAP gRPC transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// gRPC returned a non-OK status.
    #[error("OTAP gRPC status error: {0}")]
    GrpcStatus(#[from] tonic::Status),

    /// Outbound stream closed before batch could be sent.
    #[error("OTAP outbound stream closed while sending batch {batch_id}")]
    OutboundStreamClosed { batch_id: i64 },

    /// Inbound `BatchStatus` stream closed before acknowledging the batch.
    #[error("OTAP inbound status stream closed before acknowledging batch {batch_id}")]
    InboundStreamClosed { batch_id: i64 },

    /// Receiver rejected the batch with a non-OK `BatchStatus`.
    #[error("OTAP batch {batch_id} rejected with {status_code:?}: {status_message}")]
    BatchRejected {
        batch_id: i64,
        status_code: StatusCode,
        status_message: String,
    },

    /// Receiver returned an unrecognized numeric status code in `BatchStatus`.
    #[error("OTAP batch {batch_id} returned unknown status code {raw_code}: {status_message}")]
    UnknownBatchStatusCode {
        batch_id: i64,
        raw_code: i32,
        status_message: String,
    },

    /// Receiver acknowledged a different `batch_id` than the one sent.
    #[error(
        "OTAP batch status mismatch: expected batch_id {expected_batch_id}, got {received_batch_id}"
    )]
    BatchIdMismatch {
        expected_batch_id: i64,
        received_batch_id: i64,
    },

    /// Timed out waiting for a server `BatchStatus` acknowledgment.
    #[error("timed out waiting for OTAP acknowledgment of batch {batch_id}")]
    AckTimeout { batch_id: i64 },

    /// Overall batch export deadline elapsed (or the next retry delay would exceed it).
    #[error("OTAP {signal} export deadline ({timeout:?}) exceeded: {cause}")]
    DeadlineExceeded {
        signal: &'static str,
        timeout: Duration,
        cause: String,
    },

    /// Export retry was cancelled because the collector is shutting down.
    #[error("OTAP {signal} export cancelled during shutdown: {cause}")]
    Cancelled { signal: &'static str, cause: String },
}

/// Returns `true` if an [`OtapError`] represents a transient failure safe to retry
/// by reopening the bidirectional Arrow stream (`R-12`).
///
/// Permanent rejections (such as `InvalidArgument`, `Internal`, `Unimplemented`,
/// `PermissionDenied`, encoding errors, and `ResourceExhausted` gRPC errors without
/// `google.rpc.RetryInfo`) are NOT retried.
pub fn is_otap_error_retryable(err: &OtapError) -> bool {
    match err {
        OtapError::Transport(_)
        | OtapError::OutboundStreamClosed { .. }
        | OtapError::InboundStreamClosed { .. }
        | OtapError::AckTimeout { .. }
        | OtapError::BatchIdMismatch { .. } => true,
        OtapError::GrpcStatus(status) => is_status_retryable(status),
        OtapError::BatchRejected {
            status_code,
            status_message,
            ..
        } => match status_code {
            StatusCode::Unavailable
            | StatusCode::DeadlineExceeded
            | StatusCode::Aborted
            | StatusCode::Canceled => true,
            // OTAP's `BatchStatus` protobuf message carries no `google.rpc.Status` details or
            // `RetryInfo`, so retain the oversized-payload guard for in-stream rejections.
            StatusCode::ResourceExhausted => !is_oversized_resource_exhausted_msg(status_message),
            StatusCode::Ok
            | StatusCode::InvalidArgument
            | StatusCode::PermissionDenied
            | StatusCode::Internal
            | StatusCode::Unauthenticated => false,
        },
        OtapError::OtlpEncode(_)
        | OtapError::OtlpDecode(_)
        | OtapError::OtapEncode(_)
        | OtapError::OtapPdata(_)
        | OtapError::UnknownBatchStatusCode { .. }
        | OtapError::DeadlineExceeded { .. }
        | OtapError::Cancelled { .. } => false,
    }
}

/// Stateful OTAP encoder wrapping [`otel_arrow_dfe_pdata::Producer`].
///
/// Converts native mmap batches or OTLP requests directly into columnar Arrow batches via
/// zero-copy `otel-arrow-dfe-pdata-views` traits (no protobuf serialize/re-parse round-trip)
/// and keeps Arrow IPC schemas and delta-encoded dictionaries alive across sequential batches
/// on a stream.
pub struct OtapEncoder {
    producer: Producer,
    batches_encoded: u64,
}

impl Default for OtapEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl OtapEncoder {
    /// Creates an encoder using the default ZSTD Arrow IPC compression.
    #[must_use]
    pub fn new() -> Self {
        Self::with_compression(IpcCompression::default())
    }

    /// Creates an encoder with the requested Arrow IPC compression algorithm.
    #[must_use]
    pub fn with_compression(ipc_compression: IpcCompression) -> Self {
        let producer = Producer::new_with_options(ProducerOptions {
            ipc_compression: ipc_compression.to_arrow_compression(),
        });
        Self {
            producer,
            batches_encoded: 0,
        }
    }

    /// Directly encodes any [`MetricsView`] into a wire-ready [`BatchArrowRecords`] without
    /// intermediate protobuf serialization.
    pub fn encode_metrics_view<T: MetricsView>(
        &mut self,
        view: &T,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        let mut otap = encode_metrics_otap_batch(view)?;
        self.produce_bar(&mut otap)
    }

    /// Directly encodes any [`TracesView`] (including [`CompactTracesBatch`]) into a wire-ready
    /// [`BatchArrowRecords`] without intermediate protobuf serialization.
    pub fn encode_traces_view<T: TracesView>(
        &mut self,
        view: &T,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        let mut otap = encode_spans_otap_batch(view)?;
        self.produce_bar(&mut otap)
    }

    /// Directly encodes any [`LogsDataView`] (including [`CompactLogsBatch`]) into a wire-ready
    /// [`BatchArrowRecords`] without intermediate protobuf serialization.
    pub fn encode_logs_view<T: LogsDataView>(
        &mut self,
        view: &T,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        let mut otap = encode_logs_otap_batch(view)?;
        self.produce_bar(&mut otap)
    }

    /// Encodes an OTLP [`ExportMetricsServiceRequest`] directly into a wire-ready
    /// [`BatchArrowRecords`] via zero-copy [`ProtoMetricsView`].
    pub fn encode_metrics(
        &mut self,
        req: &ExportMetricsServiceRequest,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        self.encode_metrics_view(&ProtoMetricsView(req))
    }

    /// Encodes an OTLP [`ExportTraceServiceRequest`] directly into a wire-ready
    /// [`BatchArrowRecords`] via zero-copy [`ProtoTracesView`].
    pub fn encode_traces(
        &mut self,
        req: &ExportTraceServiceRequest,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        self.encode_traces_view(&ProtoTracesView(req))
    }

    /// Encodes an OTLP [`ExportLogsServiceRequest`] directly into a wire-ready
    /// [`BatchArrowRecords`] via zero-copy [`ProtoLogsView`].
    pub fn encode_logs(
        &mut self,
        req: &ExportLogsServiceRequest,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        self.encode_logs_view(&ProtoLogsView(req))
    }

    fn produce_bar(
        &mut self,
        records: &mut OtapArrowRecords,
    ) -> std::result::Result<BatchArrowRecords, OtapError> {
        let bar = self.producer.produce_bar(records)?;
        self.batches_encoded = self.batches_encoded.saturating_add(1);
        Ok(bar)
    }

    /// Resets underlying Arrow IPC stream schemas and delta dictionaries.
    pub fn reset_streams(&mut self) -> std::result::Result<(), OtapError> {
        self.producer.reset_streams()?;
        Ok(())
    }

    /// Number of batches encoded by this encoder instance.
    #[must_use]
    pub const fn batches_encoded(&self) -> u64 {
        self.batches_encoded
    }
}

/// Stateful OTAP decoder wrapping [`otel_arrow_dfe_pdata::Consumer`].
///
/// Tracks Arrow IPC stream schemas and delta dictionaries across batches on a stream
/// and decodes incoming [`BatchArrowRecords`] back into standard OTLP requests.
#[derive(Default)]
pub struct OtapDecoder {
    consumer: Consumer,
    metrics_encoder: MetricsProtoBytesEncoder,
    traces_encoder: TracesProtoBytesEncoder,
    logs_encoder: LogsProtoBytesEncoder,
    proto_buffer: ProtoBuffer,
    batches_decoded: u64,
}

impl OtapDecoder {
    /// Creates a new stateful OTAP decoder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Decodes a metrics [`BatchArrowRecords`] into an OTLP [`ExportMetricsServiceRequest`].
    pub fn decode_metrics(
        &mut self,
        bar: &mut BatchArrowRecords,
    ) -> std::result::Result<ExportMetricsServiceRequest, OtapError> {
        let messages = self.consumer.consume_bar(bar)?;
        let metrics: Metrics = from_record_messages(messages)?;
        let mut otap = OtapArrowRecords::Metrics(metrics);
        self.proto_buffer.clear();
        self.metrics_encoder
            .encode(&mut otap, &mut self.proto_buffer)?;
        self.batches_decoded = self.batches_decoded.saturating_add(1);
        Ok(ExportMetricsServiceRequest::decode(
            self.proto_buffer.as_ref(),
        )?)
    }

    /// Decodes a traces [`BatchArrowRecords`] into an OTLP [`ExportTraceServiceRequest`].
    pub fn decode_traces(
        &mut self,
        bar: &mut BatchArrowRecords,
    ) -> std::result::Result<ExportTraceServiceRequest, OtapError> {
        let messages = self.consumer.consume_bar(bar)?;
        let traces: Traces = from_record_messages(messages)?;
        let mut otap = OtapArrowRecords::Traces(traces);
        self.proto_buffer.clear();
        self.traces_encoder
            .encode(&mut otap, &mut self.proto_buffer)?;
        self.batches_decoded = self.batches_decoded.saturating_add(1);
        Ok(ExportTraceServiceRequest::decode(
            self.proto_buffer.as_ref(),
        )?)
    }

    /// Decodes a logs [`BatchArrowRecords`] into an OTLP [`ExportLogsServiceRequest`].
    pub fn decode_logs(
        &mut self,
        bar: &mut BatchArrowRecords,
    ) -> std::result::Result<ExportLogsServiceRequest, OtapError> {
        let messages = self.consumer.consume_bar(bar)?;
        let logs: Logs = from_record_messages(messages)?;
        let mut otap = OtapArrowRecords::Logs(logs);
        self.proto_buffer.clear();
        self.logs_encoder
            .encode(&mut otap, &mut self.proto_buffer)?;
        self.batches_decoded = self.batches_decoded.saturating_add(1);
        Ok(ExportLogsServiceRequest::decode(
            self.proto_buffer.as_ref(),
        )?)
    }

    /// Number of batches decoded by this decoder instance.
    #[must_use]
    pub const fn batches_decoded(&self) -> u64 {
        self.batches_decoded
    }
}

#[derive(Debug, Clone, Copy)]
enum OtapSignal {
    Metrics,
    Traces,
    Logs,
}

impl OtapSignal {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Metrics => "metrics",
            Self::Traces => "traces",
            Self::Logs => "logs",
        }
    }

    const fn as_metric(self) -> OtlpMmapSignal {
        match self {
            Self::Metrics => OtlpMmapSignal::Metrics,
            Self::Traces => OtlpMmapSignal::Traces,
            Self::Logs => OtlpMmapSignal::Logs,
        }
    }
}

struct OtapStreamSession {
    encoder: OtapEncoder,
    tx: mpsc::Sender<BatchArrowRecords>,
    responses: tonic::Streaming<BatchStatus>,
    auth_generation: u64,
}

impl OtapStreamSession {
    #[allow(clippy::too_many_arguments)]
    async fn open_with_first_batch(
        signal: OtapSignal,
        channel: Channel,
        grpc_compression: OtlpCompression,
        headers: &RedactedHeaders,
        auth_header: Option<&CachedAuthHeader>,
        encoder: OtapEncoder,
        first_bar: BatchArrowRecords,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(Self, BatchStatus), OtapError> {
        let first_batch_id = first_bar.batch_id;
        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);
        // Enqueue the first BatchArrowRecords BEFORE awaiting the RPC response headers.
        // Go gRPC servers (including upstream otel-collector-contrib's otelarrowreceiver)
        // defer sending HTTP/2 response headers until they write the first BatchStatus,
        // which only happens after receiving the first BatchArrowRecords frame.
        tx.send(first_bar)
            .await
            .map_err(|_| OtapError::OutboundStreamClosed {
                batch_id: first_batch_id,
            })?;
        let mut req = tonic::Request::new(ReceiverStream::new(rx));
        apply_redacted_headers(&mut req, headers);
        let auth_generation = if let Some(hdr) = auth_header {
            req.metadata_mut()
                .insert(hdr.key.clone(), hdr.value.clone());
            hdr.generation
        } else {
            0
        };
        let open_fut = async {
            let responses = match signal {
                OtapSignal::Metrics => {
                    let mut client = ArrowMetricsServiceClient::new(channel);
                    if let Some(enc) = grpc_compression.to_tonic_encoding() {
                        client = client.send_compressed(enc);
                    }
                    client.arrow_metrics(req).await?.into_inner()
                }
                OtapSignal::Traces => {
                    let mut client = ArrowTracesServiceClient::new(channel);
                    if let Some(enc) = grpc_compression.to_tonic_encoding() {
                        client = client.send_compressed(enc);
                    }
                    client.arrow_traces(req).await?.into_inner()
                }
                OtapSignal::Logs => {
                    let mut client = ArrowLogsServiceClient::new(channel);
                    if let Some(enc) = grpc_compression.to_tonic_encoding() {
                        client = client.send_compressed(enc);
                    }
                    client.arrow_logs(req).await?.into_inner()
                }
            };
            Ok::<_, OtapError>(responses)
        };
        let Some(remaining) = remaining_budget(deadline) else {
            return Err(OtapError::GrpcStatus(tonic::Status::deadline_exceeded(
                format!(
                    "OTAP {} export deadline exceeded before opening stream",
                    signal.as_str()
                ),
            )));
        };
        let responses = tokio::time::timeout(remaining, open_fut)
            .await
            .map_err(|_| {
                OtapError::GrpcStatus(tonic::Status::deadline_exceeded(format!(
                    "timed out opening OTAP {} stream",
                    signal.as_str()
                )))
            })??;
        let mut session = Self {
            encoder,
            tx,
            responses,
            auth_generation,
        };
        let status = session.await_ack(first_batch_id, deadline).await?;
        Ok((session, status))
    }

    async fn send_and_ack(
        &mut self,
        bar: BatchArrowRecords,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<BatchStatus, OtapError> {
        let batch_id = bar.batch_id;
        let Some(remaining) = remaining_budget(deadline) else {
            return Err(OtapError::AckTimeout { batch_id });
        };
        tokio::time::timeout(remaining, self.tx.send(bar))
            .await
            .map_err(|_| OtapError::AckTimeout { batch_id })?
            .map_err(|_| OtapError::OutboundStreamClosed { batch_id })?;

        self.await_ack(batch_id, deadline).await
    }

    async fn await_ack(
        &mut self,
        batch_id: i64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<BatchStatus, OtapError> {
        let Some(remaining) = remaining_budget(deadline) else {
            return Err(OtapError::AckTimeout { batch_id });
        };
        let next_msg = tokio::time::timeout(remaining, self.responses.message())
            .await
            .map_err(|_| OtapError::AckTimeout { batch_id })?;

        let status = match next_msg {
            Ok(Some(status)) => status,
            Ok(None) => return Err(OtapError::InboundStreamClosed { batch_id }),
            Err(grpc_err) => return Err(OtapError::GrpcStatus(grpc_err)),
        };

        if status.batch_id != batch_id {
            return Err(OtapError::BatchIdMismatch {
                expected_batch_id: batch_id,
                received_batch_id: status.batch_id,
            });
        }

        match StatusCode::try_from(status.status_code) {
            Ok(StatusCode::Ok) => Ok(status),
            Ok(status_code) => Err(OtapError::BatchRejected {
                batch_id,
                status_code,
                status_message: status.status_message,
            }),
            Err(_) => Err(OtapError::UnknownBatchStatusCode {
                batch_id,
                raw_code: status.status_code,
                status_message: status.status_message,
            }),
        }
    }

    async fn close(mut self) -> std::result::Result<(), OtapError> {
        drop(self.tx);
        let drain = async {
            while let Some(_status) = self.responses.message().await? {}
            Ok::<(), OtapError>(())
        };
        match tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, drain).await {
            Ok(res) => res,
            Err(_) => Ok(()),
        }
    }
}

/// OTAP (OpenTelemetry with Apache Arrow) bidirectional gRPC streaming exporter.
///
/// Maintains one lazy bidirectional stream per signal (`ArrowMetricsService`,
/// `ArrowTracesService`, `ArrowLogsService`) multiplexed over a shared HTTP/2 [`Channel`].
/// Provides exponential-backoff retry with automatic stream reconnection on transient failures,
/// shutdown-cancellable retry sleeps (`R-12`), and non-loopback plaintext warnings (`R-16`).
pub struct OtapGrpcExporter {
    endpoint: String,
    tonic_endpoint: Box<Endpoint>,
    channel: Channel,
    ipc_compression: IpcCompression,
    grpc_compression: OtlpCompression,
    headers: RedactedHeaders,
    auth: Option<Arc<AuthProvider>>,
    max_retries: usize,
    initial_backoff: Duration,
    ack_timeout: Duration,
    shutdown: Option<(Arc<AtomicBool>, Arc<Notify>)>,
    metrics: Option<Arc<CollectorMetrics>>,
    metrics_stream: Mutex<Option<OtapStreamSession>>,
    traces: Mutex<Option<OtapStreamSession>>,
    logs: Mutex<Option<OtapStreamSession>>,
}

impl OtapGrpcExporter {
    /// Creates a lazy-connecting OTAP/gRPC streaming exporter targeting `endpoint`.
    pub fn new(
        endpoint: impl Into<String>,
        max_retries: usize,
        ipc_compression: IpcCompression,
    ) -> Result<Self> {
        Self::new_with_tls(
            endpoint,
            max_retries,
            ipc_compression,
            &GrpcTlsConfig::default(),
        )
    }

    /// Creates a lazy-connecting OTAP/gRPC streaming exporter with explicit TLS/mTLS configuration (`R-16`).
    pub fn new_with_tls(
        endpoint: impl Into<String>,
        max_retries: usize,
        ipc_compression: IpcCompression,
        tls: &GrpcTlsConfig,
    ) -> Result<Self> {
        Self::new_with_tls_and_timeout(
            endpoint,
            max_retries,
            ipc_compression,
            tls,
            DEFAULT_EXPORT_TIMEOUT,
        )
    }

    /// Creates a lazy-connecting OTAP/gRPC streaming exporter with explicit TLS/mTLS configuration
    /// (`R-16`) and configured overall per-batch export timeout (used for both transport
    /// `connect_timeout` and per-batch stream open/ack/retry deadlines).
    pub fn new_with_tls_and_timeout(
        endpoint: impl Into<String>,
        max_retries: usize,
        ipc_compression: IpcCompression,
        tls: &GrpcTlsConfig,
        timeout: Duration,
    ) -> Result<Self> {
        // Do NOT set a unary `.timeout(...)` on the transport Endpoint because OTAP keeps
        // bidirectional streams open across batches; derive `connect_timeout` directly from the
        // configured batch `timeout` so connection establishment matches the batch budget.
        let (endpoint, ep) = build_tonic_endpoint(endpoint, tls, "OTAP", Some(timeout), None)?;
        let channel = ep.connect_lazy();
        Ok(Self {
            endpoint,
            tonic_endpoint: Box::new(ep),
            channel,
            ipc_compression,
            grpc_compression: OtlpCompression::None,
            headers: RedactedHeaders::default(),
            auth: None,
            max_retries,
            initial_backoff: Duration::from_millis(50),
            ack_timeout: timeout,
            shutdown: None,
            metrics: None,
            metrics_stream: Mutex::new(None),
            traces: Mutex::new(None),
            logs: Mutex::new(None),
        })
    }

    /// Configures wire-level gRPC stream compression (`none`, `gzip`, or `zstd`).
    #[must_use]
    pub const fn with_grpc_compression(mut self, compression: OtlpCompression) -> Self {
        self.grpc_compression = compression;
        self
    }

    /// Configures gRPC metadata headers sent when opening OTAP streams.
    #[must_use]
    pub fn with_headers(mut self, headers: RedactedHeaders) -> Self {
        self.headers = headers;
        self
    }

    /// Configures a dynamic [`AuthProvider`] used when opening and rotating OTAP streams.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<AuthProvider>) -> Self {
        self.auth = Some(auth);
        self
    }

    /// Attaches a shutdown flag + wakeup notifier so retry backoff sleeps cancel immediately
    /// on graceful shutdown (`R-12`).
    pub fn with_shutdown(mut self, flag: Arc<AtomicBool>, notify: Arc<Notify>) -> Self {
        self.shutdown = Some((flag, notify));
        self
    }

    /// Attaches a lock-free self-observability registry for recording OTAP retry attempts.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<CollectorMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Overrides the overall per-batch export timeout (including connection establishment,
    /// stream open, acknowledgment, and all retry attempts/waits per OpenTelemetry
    /// `specification/protocol/exporter.md`), updating the underlying lazy transport
    /// `connect_timeout` to match.
    pub fn with_ack_timeout(mut self, timeout: Duration) -> Self {
        self.ack_timeout = timeout;
        let ep = (*self.tonic_endpoint).connect_timeout(timeout);
        self.channel = ep.connect_lazy();
        self.tonic_endpoint = Box::new(ep);
        self
    }

    /// Returns the normalized target endpoint URL.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Returns the configured Arrow IPC compression algorithm.
    #[must_use]
    pub const fn ipc_compression(&self) -> IpcCompression {
        self.ipc_compression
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

    async fn export_signal<F>(
        &self,
        signal: OtapSignal,
        slot: &Mutex<Option<OtapStreamSession>>,
        mut encode: F,
    ) -> Result<()>
    where
        F: FnMut(&mut OtapEncoder) -> std::result::Result<BatchArrowRecords, OtapError>,
    {
        let batch_timeout = self.ack_timeout;
        let deadline = tokio::time::Instant::now() + batch_timeout;

        let mut guard = match tokio::time::timeout_at(deadline, slot.lock()).await {
            Ok(guard) => guard,
            Err(_) => {
                return Err(OtapError::DeadlineExceeded {
                    signal: signal.as_str(),
                    timeout: batch_timeout,
                    cause: "timed out waiting for OTAP stream lock".to_owned(),
                }
                .into());
            }
        };
        let mut auth_header = match &self.auth {
            Some(provider) => {
                if remaining_budget(deadline).is_none() {
                    return Err(OtapError::DeadlineExceeded {
                        signal: signal.as_str(),
                        timeout: batch_timeout,
                        cause: "deadline exceeded before auth header fetch".to_owned(),
                    }
                    .into());
                }
                match tokio::time::timeout_at(deadline, provider.current_header()).await {
                    Ok(res) => Some(res?),
                    Err(_) => {
                        return Err(OtapError::DeadlineExceeded {
                            signal: signal.as_str(),
                            timeout: batch_timeout,
                            cause: "timed out fetching auth header".to_owned(),
                        }
                        .into());
                    }
                }
            }
            None => None,
        };
        let mut auth_refreshed = false;
        let mut backoff = self.initial_backoff;
        let mut attempt = 0usize;

        loop {
            // Proactively reconnect the stream if the dynamic auth token rotated to a newer generation.
            if let Some(ref hdr) = auth_header
                && guard
                    .as_ref()
                    .is_some_and(|session| session.auth_generation != hdr.generation)
                && let Some(old_session) = guard.take()
            {
                let _ = tokio::time::timeout_at(deadline, old_session.close()).await;
            }

            if remaining_budget(deadline).is_none() {
                return Err(OtapError::DeadlineExceeded {
                    signal: signal.as_str(),
                    timeout: batch_timeout,
                    cause: "batch export deadline reached before send attempt".to_owned(),
                }
                .into());
            }

            let send_res = if let Some(session) = guard.as_mut() {
                match encode(&mut session.encoder) {
                    Ok(bar) => session.send_and_ack(bar, deadline).await,
                    Err(err) => Err(err),
                }
            } else {
                let mut encoder = OtapEncoder::with_compression(self.ipc_compression);
                match encode(&mut encoder) {
                    Ok(first_bar) => {
                        match OtapStreamSession::open_with_first_batch(
                            signal,
                            self.channel.clone(),
                            self.grpc_compression,
                            &self.headers,
                            auth_header.as_ref(),
                            encoder,
                            first_bar,
                            deadline,
                        )
                        .await
                        {
                            Ok((session, status)) => {
                                *guard = Some(session);
                                Ok(status)
                            }
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err),
                }
            };

            match send_res {
                Ok(_status) => return Ok(()),
                Err(err) => {
                    // Always reset the stream after any send/ack error so the next attempt opens
                    // a fresh stream with synchronized Arrow IPC schemas and delta dictionaries.
                    *guard = None;

                    if let OtapError::GrpcStatus(ref status) = err
                        && status.code() == tonic::Code::Unauthenticated
                        && !auth_refreshed
                        && let Some(provider) = &self.auth
                    {
                        let failed_gen = auth_header.as_ref().map_or(0, |h| h.generation);
                        if remaining_budget(deadline).is_none() {
                            return Err(OtapError::DeadlineExceeded {
                                signal: signal.as_str(),
                                timeout: batch_timeout,
                                cause: err.to_string(),
                            }
                            .into());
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
                                return Err(OtapError::DeadlineExceeded {
                                    signal: signal.as_str(),
                                    timeout: batch_timeout,
                                    cause: format!("timed out refreshing auth after {err}"),
                                }
                                .into());
                            }
                        }
                    }

                    if attempt < self.max_retries && is_otap_error_retryable(&err) {
                        if self.is_shutdown() {
                            return Err(OtapError::Cancelled {
                                signal: signal.as_str(),
                                cause: err.to_string(),
                            }
                            .into());
                        }
                        let retry_delay = match &err {
                            OtapError::GrpcStatus(status) => match classify_grpc_status(status) {
                                RetryDecision::Retry { retry_delay } => retry_delay,
                                RetryDecision::DoNotRetry => None,
                            },
                            _ => None,
                        };
                        let delay = retry_delay.unwrap_or_else(|| jittered_backoff(backoff));
                        let Some(remaining) = remaining_budget(deadline) else {
                            return Err(OtapError::DeadlineExceeded {
                                signal: signal.as_str(),
                                timeout: batch_timeout,
                                cause: err.to_string(),
                            }
                            .into());
                        };
                        if delay >= remaining {
                            return Err(OtapError::DeadlineExceeded {
                                signal: signal.as_str(),
                                timeout: batch_timeout,
                                cause: format!(
                                    "retry delay ({delay:?}) exceeds remaining deadline ({remaining:?}): {err}"
                                ),
                            }
                            .into());
                        }
                        if self.sleep_or_cancelled(delay).await {
                            return Err(OtapError::Cancelled {
                                signal: signal.as_str(),
                                cause: err.to_string(),
                            }
                            .into());
                        }
                        if remaining_budget(deadline).is_none() {
                            return Err(OtapError::DeadlineExceeded {
                                signal: signal.as_str(),
                                timeout: batch_timeout,
                                cause: err.to_string(),
                            }
                            .into());
                        }
                        if let Some(ref m) = self.metrics {
                            m.export_retries
                                .inc(OtlpMmapExportProtocol::Otap, signal.as_metric());
                        }
                        backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                        attempt += 1;
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }

    /// Exports an OTLP metrics batch over `ArrowMetricsService`.
    pub async fn export_metrics(&self, req: ExportMetricsServiceRequest) -> Result<()> {
        self.export_signal(OtapSignal::Metrics, &self.metrics_stream, |enc| {
            enc.encode_metrics(&req)
        })
        .await
    }

    /// Exports an OTLP traces batch over `ArrowTracesService`.
    pub async fn export_traces(&self, req: ExportTraceServiceRequest) -> Result<()> {
        self.export_signal(OtapSignal::Traces, &self.traces, |enc| {
            enc.encode_traces(&req)
        })
        .await
    }

    /// Directly exports a native [`CompactTracesBatch`] over `ArrowTracesService` without
    /// intermediate `prost` struct allocation or protobuf serialization.
    pub async fn export_traces_compact(&self, batch: CompactTracesBatch) -> Result<()> {
        self.export_signal(OtapSignal::Traces, &self.traces, |enc| {
            enc.encode_traces_view(&batch)
        })
        .await
    }

    /// Exports an OTLP logs batch over `ArrowLogsService`.
    pub async fn export_logs(&self, req: ExportLogsServiceRequest) -> Result<()> {
        self.export_signal(OtapSignal::Logs, &self.logs, |enc| enc.encode_logs(&req))
            .await
    }

    /// Directly exports a native [`CompactLogsBatch`] over `ArrowLogsService` without
    /// intermediate `prost` struct allocation or protobuf serialization.
    pub async fn export_logs_compact(&self, batch: CompactLogsBatch) -> Result<()> {
        self.export_signal(OtapSignal::Logs, &self.logs, |enc| {
            enc.encode_logs_view(&batch)
        })
        .await
    }

    /// Gracefully closes all open bidirectional OTAP streams.
    pub async fn shutdown(&self) -> Result<()> {
        let mut first_err: Option<OtapError> = None;
        for slot in [&self.metrics_stream, &self.traces, &self.logs] {
            if let Some(session) = slot.lock().await.take()
                && let Err(e) = session.close().await
                && first_err.is_none()
            {
                first_err = Some(e);
            }
        }
        if let Some(err) = first_err {
            return Err(err.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{
        AnyValue, InstrumentationScope, KeyValue, any_value::Value as AnyVal,
    };
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint,
        Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics,
        ScopeMetrics, Sum, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
        number_data_point,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{
        ResourceSpans, ScopeSpans, Span, Status,
        span::{Event, Link},
    };

    fn kv_str(k: &str, v: &str) -> KeyValue {
        KeyValue {
            key: k.to_owned(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(AnyVal::StringValue(v.to_owned())),
            }),
        }
    }

    fn kv_int(k: &str, v: i64) -> KeyValue {
        KeyValue {
            key: k.to_owned(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(AnyVal::IntValue(v)),
            }),
        }
    }

    fn kv_bool(k: &str, v: bool) -> KeyValue {
        KeyValue {
            key: k.to_owned(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(AnyVal::BoolValue(v)),
            }),
        }
    }

    #[test]
    fn roundtrip_metrics_all_compression_modes_exact_fidelity() {
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "otap-unit-test")],
                    dropped_attributes_count: 1,
                    entity_refs: vec![],
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "test.meter".to_owned(),
                        version: "1.2.3".to_owned(),
                        attributes: vec![kv_bool("scope.flag", true)],
                        dropped_attributes_count: 0,
                    }),
                    metrics: vec![
                        Metric {
                            name: "http.requests".to_owned(),
                            description: "total requests".to_owned(),
                            unit: "{req}".to_owned(),
                            metadata: vec![],
                            data: Some(Data::Sum(Sum {
                                data_points: vec![NumberDataPoint {
                                    attributes: vec![kv_str("http.method", "GET")],
                                    start_time_unix_nano: 1_700_000_000_000_000_000,
                                    time_unix_nano: 1_700_000_001_000_000_000,
                                    value: Some(number_data_point::Value::AsInt(42)),
                                    exemplars: vec![Exemplar {
                                        filtered_attributes: vec![],
                                        time_unix_nano: 1_700_000_000_500_000_000,
                                        span_id: vec![0x22; 8],
                                        trace_id: vec![0x11; 16],
                                        value: Some(exemplar::Value::AsInt(1)),
                                    }],
                                    flags: 0,
                                }],
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                                is_monotonic: true,
                            })),
                        },
                        Metric {
                            name: "cpu.usage".to_owned(),
                            description: "cpu ratio".to_owned(),
                            unit: "1".to_owned(),
                            metadata: vec![],
                            data: Some(Data::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    attributes: vec![kv_int("core", 0)],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 1_700_000_001_000_000_000,
                                    value: Some(number_data_point::Value::AsDouble(0.75)),
                                    exemplars: vec![],
                                    flags: 0,
                                }],
                            })),
                        },
                        Metric {
                            name: "http.latency".to_owned(),
                            description: "request latency".to_owned(),
                            unit: "ms".to_owned(),
                            metadata: vec![],
                            data: Some(Data::Histogram(Histogram {
                                data_points: vec![HistogramDataPoint {
                                    attributes: vec![kv_str("route", "/checkout")],
                                    start_time_unix_nano: 1_700_000_000_000_000_000,
                                    time_unix_nano: 1_700_000_001_000_000_000,
                                    count: 3,
                                    sum: Some(60.0),
                                    bucket_counts: vec![1, 1, 1, 0],
                                    explicit_bounds: vec![10.0, 25.0, 50.0],
                                    exemplars: vec![],
                                    flags: 0,
                                    min: Some(5.0),
                                    max: Some(35.0),
                                }],
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                            })),
                        },
                        Metric {
                            name: "rpc.exp_latency".to_owned(),
                            description: "exp hist".to_owned(),
                            unit: "ms".to_owned(),
                            metadata: vec![],
                            data: Some(Data::ExponentialHistogram(ExponentialHistogram {
                                data_points: vec![ExponentialHistogramDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 1_700_000_000_000_000_000,
                                    time_unix_nano: 1_700_000_001_000_000_000,
                                    count: 2,
                                    sum: Some(12.5),
                                    scale: 1,
                                    zero_count: 1,
                                    positive: Some(Buckets {
                                        offset: 2,
                                        bucket_counts: vec![1],
                                    }),
                                    negative: None,
                                    flags: 0,
                                    exemplars: vec![],
                                    min: Some(0.0),
                                    max: Some(12.5),
                                    zero_threshold: 0.0,
                                }],
                                aggregation_temporality: AggregationTemporality::Delta as i32,
                            })),
                        },
                    ],
                    schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
                }],
                schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
            }],
        };

        for compression in [
            IpcCompression::Zstd,
            IpcCompression::Lz4,
            IpcCompression::None,
        ] {
            let mut encoder = OtapEncoder::with_compression(compression);
            let mut decoder = OtapDecoder::new();

            // Encode two consecutive batches on the same stateful encoder/decoder to verify
            // delta-dictionary / schema state stays intact across batches.
            for batch_idx in 0..2 {
                let mut bar = encoder.encode_metrics(&req).unwrap();
                assert_eq!(encoder.batches_encoded(), batch_idx + 1);
                let decoded = decoder.decode_metrics(&mut bar).unwrap();
                assert_eq!(decoder.batches_decoded(), batch_idx + 1);

                assert_eq!(decoded.resource_metrics.len(), 1);
                let rm = &decoded.resource_metrics[0];
                assert_eq!(rm.schema_url, "https://opentelemetry.io/schemas/1.26.0");
                let res = rm.resource.as_ref().unwrap();
                assert_eq!(res.dropped_attributes_count, 1);
                assert_eq!(
                    res.attributes,
                    vec![kv_str("service.name", "otap-unit-test")]
                );

                assert_eq!(rm.scope_metrics.len(), 1);
                let sm = &rm.scope_metrics[0];
                let scope = sm.scope.as_ref().unwrap();
                assert_eq!(scope.name, "test.meter");
                assert_eq!(scope.version, "1.2.3");
                assert_eq!(sm.metrics.len(), 4);

                let sum_m = sm
                    .metrics
                    .iter()
                    .find(|m| m.name == "http.requests")
                    .unwrap();
                assert_eq!(sum_m.description, "total requests");
                assert_eq!(sum_m.unit, "{req}");
                let Some(Data::Sum(ref s)) = sum_m.data else {
                    panic!("expected Sum metric");
                };
                assert!(s.is_monotonic);
                assert_eq!(
                    s.aggregation_temporality,
                    AggregationTemporality::Cumulative as i32
                );
                assert_eq!(s.data_points.len(), 1);
                assert_eq!(
                    s.data_points[0].value,
                    Some(number_data_point::Value::AsInt(42))
                );
                assert_eq!(
                    s.data_points[0].attributes,
                    vec![kv_str("http.method", "GET")]
                );
                assert_eq!(s.data_points[0].exemplars.len(), 1);
                assert_eq!(s.data_points[0].exemplars[0].trace_id, vec![0x11; 16]);
                assert_eq!(s.data_points[0].exemplars[0].span_id, vec![0x22; 8]);

                let gauge_m = sm.metrics.iter().find(|m| m.name == "cpu.usage").unwrap();
                let Some(Data::Gauge(ref g)) = gauge_m.data else {
                    panic!("expected Gauge metric");
                };
                assert_eq!(
                    g.data_points[0].value,
                    Some(number_data_point::Value::AsDouble(0.75))
                );
                assert_eq!(g.data_points[0].attributes, vec![kv_int("core", 0)]);

                let hist_m = sm
                    .metrics
                    .iter()
                    .find(|m| m.name == "http.latency")
                    .unwrap();
                let Some(Data::Histogram(ref h)) = hist_m.data else {
                    panic!("expected Histogram metric");
                };
                assert_eq!(h.data_points[0].count, 3);
                assert_eq!(h.data_points[0].sum, Some(60.0));
                assert_eq!(h.data_points[0].bucket_counts, vec![1, 1, 1, 0]);
                assert_eq!(h.data_points[0].explicit_bounds, vec![10.0, 25.0, 50.0]);
                assert_eq!(h.data_points[0].min, Some(5.0));
                assert_eq!(h.data_points[0].max, Some(35.0));

                let exp_m = sm
                    .metrics
                    .iter()
                    .find(|m| m.name == "rpc.exp_latency")
                    .unwrap();
                let Some(Data::ExponentialHistogram(ref eh)) = exp_m.data else {
                    panic!("expected ExponentialHistogram metric");
                };
                assert_eq!(
                    eh.aggregation_temporality,
                    AggregationTemporality::Delta as i32
                );
                assert_eq!(eh.data_points[0].count, 2);
                assert_eq!(eh.data_points[0].zero_count, 1);
                assert_eq!(eh.data_points[0].scale, 1);
                assert_eq!(eh.data_points[0].positive.as_ref().unwrap().offset, 2);
                assert_eq!(
                    eh.data_points[0].positive.as_ref().unwrap().bucket_counts,
                    vec![1]
                );
            }
        }
    }

    #[test]
    fn roundtrip_traces_exact_fidelity() {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "trace-svc")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "test.tracer".to_owned(),
                        version: "0.2.0".to_owned(),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                    }),
                    spans: vec![Span {
                        trace_id: vec![0xAA; 16],
                        span_id: vec![0xBB; 8],
                        trace_state: "vendor=1".to_owned(),
                        parent_span_id: vec![0xCC; 8],
                        flags: 1,
                        name: "POST /orders".to_owned(),
                        kind: 2,
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_010_000_000,
                        attributes: vec![kv_str("http.method", "POST"), kv_int("http.status", 201)],
                        dropped_attributes_count: 2,
                        events: vec![Event {
                            time_unix_nano: 1_700_000_000_005_000_000,
                            name: "order.persisted".to_owned(),
                            attributes: vec![kv_str("db.system", "postgres")],
                            dropped_attributes_count: 0,
                        }],
                        dropped_events_count: 0,
                        links: vec![Link {
                            trace_id: vec![0x12; 16],
                            span_id: vec![0x34; 8],
                            trace_state: String::new(),
                            attributes: vec![kv_bool("async", true)],
                            dropped_attributes_count: 0,
                            flags: 1,
                        }],
                        dropped_links_count: 0,
                        status: Some(Status {
                            message: "created".to_owned(),
                            code: 1,
                        }),
                    }],
                    schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
                }],
                schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
            }],
        };

        let mut encoder = OtapEncoder::new();
        let mut decoder = OtapDecoder::new();
        for _ in 0..2 {
            let mut bar = encoder.encode_traces(&req).unwrap();
            let decoded = decoder.decode_traces(&mut bar).unwrap();

            assert_eq!(decoded.resource_spans.len(), 1);
            let rs = &decoded.resource_spans[0];
            assert_eq!(
                rs.resource.as_ref().unwrap().attributes,
                vec![kv_str("service.name", "trace-svc")]
            );
            let span = &rs.scope_spans[0].spans[0];
            assert_eq!(span.trace_id, vec![0xAA; 16]);
            assert_eq!(span.span_id, vec![0xBB; 8]);
            assert_eq!(span.parent_span_id, vec![0xCC; 8]);
            assert_eq!(span.trace_state, "vendor=1");
            assert_eq!(span.flags, 1);
            assert_eq!(span.name, "POST /orders");
            assert_eq!(span.kind, 2);
            assert_eq!(span.start_time_unix_nano, 1_700_000_000_000_000_000);
            assert_eq!(span.end_time_unix_nano, 1_700_000_000_010_000_000);
            assert_eq!(span.dropped_attributes_count, 2);
            assert_eq!(span.attributes.len(), 2);
            assert_eq!(span.events.len(), 1);
            assert_eq!(span.events[0].name, "order.persisted");
            assert_eq!(
                span.events[0].attributes,
                vec![kv_str("db.system", "postgres")]
            );
            assert_eq!(span.links.len(), 1);
            assert_eq!(span.links[0].trace_id, vec![0x12; 16]);
            assert_eq!(span.links[0].span_id, vec![0x34; 8]);
            assert_eq!(span.links[0].attributes, vec![kv_bool("async", true)]);
            let status = span.status.as_ref().unwrap();
            assert_eq!(status.code, 1);
            assert_eq!(status.message, "created");
        }
    }

    #[test]
    fn roundtrip_logs_exact_fidelity() {
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "log-svc")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "test.logger".to_owned(),
                        version: "0.2.0".to_owned(),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                    }),
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_100,
                        observed_time_unix_nano: 1_700_000_000_000_000_200,
                        severity_number: 17,
                        severity_text: "ERROR".to_owned(),
                        body: Some(AnyValue {
                            value: Some(AnyVal::StringValue("payment failed".to_owned())),
                        }),
                        attributes: vec![kv_str("order.id", "ord-99"), kv_int("attempt", 3)],
                        dropped_attributes_count: 1,
                        flags: 1,
                        trace_id: vec![0xDE; 16],
                        span_id: vec![0xAD; 8],
                        event_name: "payment.error".to_owned(),
                    }],
                    schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
                }],
                schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
            }],
        };

        let mut encoder = OtapEncoder::new();
        let mut decoder = OtapDecoder::new();
        for _ in 0..2 {
            let mut bar = encoder.encode_logs(&req).unwrap();
            let decoded = decoder.decode_logs(&mut bar).unwrap();

            assert_eq!(decoded.resource_logs.len(), 1);
            let rl = &decoded.resource_logs[0];
            assert_eq!(
                rl.resource.as_ref().unwrap().attributes,
                vec![kv_str("service.name", "log-svc")]
            );
            let lr = &rl.scope_logs[0].log_records[0];
            assert_eq!(lr.time_unix_nano, 1_700_000_000_000_000_100);
            assert_eq!(lr.observed_time_unix_nano, 1_700_000_000_000_000_200);
            assert_eq!(lr.severity_number, 17);
            assert_eq!(lr.severity_text, "ERROR");
            assert_eq!(
                lr.body.as_ref().and_then(|b| b.value.as_ref()),
                Some(&AnyVal::StringValue("payment failed".to_owned()))
            );
            assert_eq!(lr.event_name, "payment.error");
            assert_eq!(lr.dropped_attributes_count, 1);
            assert_eq!(lr.flags, 1);
            assert_eq!(lr.trace_id, vec![0xDE; 16]);
            assert_eq!(lr.span_id, vec![0xAD; 8]);
            assert_eq!(lr.attributes.len(), 2);
        }
    }

    #[test]
    fn otap_retry_classification_matches_security_policy() {
        assert!(is_otap_error_retryable(&OtapError::AckTimeout {
            batch_id: 1
        }));
        assert!(!is_otap_error_retryable(&OtapError::DeadlineExceeded {
            signal: "metrics",
            timeout: Duration::from_millis(200),
            cause: "deadline reached".to_owned(),
        }));
        assert!(is_otap_error_retryable(&OtapError::InboundStreamClosed {
            batch_id: 1
        }));
        assert!(is_otap_error_retryable(&OtapError::OutboundStreamClosed {
            batch_id: 1
        }));
        for code in [
            StatusCode::Unavailable,
            StatusCode::DeadlineExceeded,
            StatusCode::Aborted,
            StatusCode::Canceled,
        ] {
            assert!(
                is_otap_error_retryable(&OtapError::BatchRejected {
                    batch_id: 1,
                    status_code: code,
                    status_message: "transient".to_owned(),
                }),
                "BatchRejected({code:?}) should be retryable"
            );
        }
        assert!(!is_otap_error_retryable(&OtapError::BatchRejected {
            batch_id: 1,
            status_code: StatusCode::ResourceExhausted,
            status_message: "message size exceeds limit".to_owned(),
        }));
        assert!(is_otap_error_retryable(&OtapError::BatchRejected {
            batch_id: 1,
            status_code: StatusCode::ResourceExhausted,
            status_message: "queue backpressure".to_owned(),
        }));
        for code in [
            StatusCode::InvalidArgument,
            StatusCode::PermissionDenied,
            StatusCode::Internal,
            StatusCode::Unauthenticated,
        ] {
            assert!(
                !is_otap_error_retryable(&OtapError::BatchRejected {
                    batch_id: 1,
                    status_code: code,
                    status_message: "permanent".to_owned(),
                }),
                "BatchRejected({code:?}) must NOT be retryable"
            );
        }

        // gRPC stream-level statuses align with the exact OTel OTLP/gRPC retry matrix.
        for code in [
            tonic::Code::Cancelled,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Aborted,
            tonic::Code::OutOfRange,
            tonic::Code::Unavailable,
            tonic::Code::DataLoss,
        ] {
            assert!(
                is_otap_error_retryable(&OtapError::GrpcStatus(tonic::Status::new(
                    code,
                    "transient",
                ))),
                "GrpcStatus({code:?}) should be retryable"
            );
        }
        for code in [
            tonic::Code::Internal,
            tonic::Code::InvalidArgument,
            tonic::Code::Unimplemented,
            tonic::Code::PermissionDenied,
            tonic::Code::Unauthenticated,
            tonic::Code::ResourceExhausted,
        ] {
            assert!(
                !is_otap_error_retryable(&OtapError::GrpcStatus(tonic::Status::new(
                    code,
                    "permanent or missing retry info",
                ))),
                "GrpcStatus({code:?}) without RetryInfo must NOT be retryable"
            );
        }
    }

    #[test]
    fn direct_compact_traces_and_logs_views_exact_fidelity() {
        use crate::compact::{
            CompactAnyValue, CompactAttr, CompactAttrVec, CompactEvent, CompactLink,
            CompactLogRecord, CompactLogsBatch, CompactResource, CompactResourceLogs,
            CompactResourceSpans, CompactScope, CompactScopeLogs, CompactScopeSpans, CompactSpan,
            CompactStr, CompactTracesBatch,
        };
        use smallvec::smallvec;

        let k = |s: &str| Arc::new(s.to_owned());
        let attr_str = |key: &str, val: &str| CompactAttr {
            key: k(key),
            value: CompactAnyValue::DictStr(Arc::new(val.to_owned())),
        };
        let attr_int = |key: &str, val: i64| CompactAttr {
            key: k(key),
            value: CompactAnyValue::Int(val),
        };

        let trace_batch = CompactTracesBatch {
            resource_spans: vec![CompactResourceSpans {
                resource: Some(CompactResource {
                    attributes: vec![attr_str("service.name", "direct-arrow-svc")],
                    dropped_attributes_count: 1,
                    entity_refs: vec![],
                }),
                schema_url: CompactStr::from_str_opt("https://opentelemetry.io/schemas/1.26.0"),
                scope_spans: vec![CompactScopeSpans {
                    scope: Some(CompactScope {
                        name: CompactStr::from_str_opt("direct.tracer"),
                        version: CompactStr::from_str_opt("0.2.0"),
                        attributes: vec![attr_str("scope.k", "scope.v")],
                        dropped_attributes_count: 0,
                    }),
                    schema_url: CompactStr::from_str_opt("https://opentelemetry.io/schemas/1.26.0"),
                    spans: vec![CompactSpan {
                        trace_id: [0x11; 16],
                        span_id: [0x22; 8],
                        parent_span_id: Some([0x33; 8]),
                        trace_state: CompactStr::from_str_opt("vendor=1"),
                        flags: 1,
                        name: "GET /direct".to_owned(),
                        kind: 2,
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_005_000_000,
                        attributes: smallvec![
                            attr_str("http.method", "GET"),
                            attr_int("http.status_code", 200),
                            CompactAttr {
                                key: k("nested.arr"),
                                value: CompactAnyValue::Array(vec![
                                    CompactAnyValue::String("a".to_owned()),
                                    CompactAnyValue::Bool(true),
                                ]),
                            },
                            CompactAttr {
                                key: k("raw.bytes"),
                                value: CompactAnyValue::Bytes(vec![1, 2, 3]),
                            },
                        ],
                        dropped_attributes_count: 2,
                        events: vec![CompactEvent {
                            time_unix_nano: 1_700_000_000_001_000_000,
                            name: "cache.hit".to_owned(),
                            attributes: smallvec![attr_str("cache.key", "k1")],
                            dropped_attributes_count: 0,
                        }],
                        dropped_events_count: 0,
                        links: vec![CompactLink {
                            trace_id: [0x44; 16],
                            span_id: [0x55; 8],
                            trace_state: CompactStr::from_str_opt("l=2"),
                            attributes: CompactAttrVec::new(),
                            dropped_attributes_count: 1,
                            flags: 1,
                        }],
                        dropped_links_count: 0,
                        status_code: 1,
                        status_message: CompactStr::from_str_opt("ok"),
                        has_status: true,
                    }],
                }],
            }],
        };

        let mut enc = OtapEncoder::with_compression(IpcCompression::None);
        let mut dec = OtapDecoder::new();
        let mut bar = enc.encode_traces_view(&trace_batch).unwrap();
        let decoded_traces = dec.decode_traces(&mut bar).unwrap();
        assert_eq!(decoded_traces.resource_spans.len(), 1);
        let sp = &decoded_traces.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(sp.name, "GET /direct");
        assert_eq!(sp.trace_id, vec![0x11; 16]);
        assert_eq!(sp.span_id, vec![0x22; 8]);
        assert_eq!(sp.parent_span_id, vec![0x33; 8]);
        assert_eq!(sp.trace_state, "vendor=1");
        assert_eq!(sp.attributes.len(), 4);
        assert_eq!(sp.events.len(), 1);
        assert_eq!(sp.events[0].name, "cache.hit");
        assert_eq!(sp.links.len(), 1);
        assert_eq!(sp.links[0].trace_id, vec![0x44; 16]);
        assert_eq!(sp.status.as_ref().unwrap().code, 1);
        assert_eq!(sp.status.as_ref().unwrap().message, "ok");

        let log_batch = CompactLogsBatch {
            resource_logs: vec![CompactResourceLogs {
                resource: Some(CompactResource {
                    attributes: vec![attr_str("service.name", "direct-arrow-logs")],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                schema_url: CompactStr::Empty,
                scope_logs: vec![CompactScopeLogs {
                    scope: Some(CompactScope {
                        name: CompactStr::from_str_opt("direct.logger"),
                        version: CompactStr::from_str_opt("0.2.0"),
                        attributes: vec![],
                        dropped_attributes_count: 0,
                    }),
                    schema_url: CompactStr::Empty,
                    log_records: vec![CompactLogRecord {
                        time_unix_nano: 1_700_000_000_100_000_000,
                        observed_time_unix_nano: 1_700_000_000_100_000_500,
                        severity_number: 9,
                        severity_text: CompactStr::from_severity_text("INFO"),
                        body: Some(CompactAnyValue::String("handled request".to_owned())),
                        attributes: smallvec![
                            attr_str("http.route", "/hello"),
                            attr_int("http.status_code", 200),
                        ],
                        dropped_attributes_count: 0,
                        flags: 1,
                        trace_id: Some([0xAA; 16]),
                        span_id: Some([0xBB; 8]),
                        event_name: CompactStr::from_str_opt("http.access"),
                    }],
                }],
            }],
        };

        let mut bar_l = enc.encode_logs_view(&log_batch).unwrap();
        let decoded_logs = dec.decode_logs(&mut bar_l).unwrap();
        assert_eq!(decoded_logs.resource_logs.len(), 1);
        let lr = &decoded_logs.resource_logs[0].scope_logs[0].log_records[0];
        assert_eq!(lr.severity_number, 9);
        assert_eq!(lr.severity_text, "INFO");
        assert_eq!(
            lr.body.as_ref().and_then(|b| b.value.as_ref()),
            Some(&AnyVal::StringValue("handled request".to_owned()))
        );
        assert_eq!(lr.trace_id, vec![0xAA; 16]);
        assert_eq!(lr.span_id, vec![0xBB; 8]);
        assert_eq!(lr.event_name, "http.access");
        assert_eq!(lr.attributes.len(), 2);
    }

    #[tokio::test]
    async fn otap_connect_timeout_is_derived_from_configured_export_timeout() {
        use crate::config::SignalExporterSpec;
        use crate::exporter::{ExportProtocol, TelemetryExporter};

        let default_exp =
            OtapGrpcExporter::new("http://127.0.0.1:4317", 3, IpcCompression::Zstd).unwrap();
        assert_eq!(default_exp.ack_timeout, DEFAULT_EXPORT_TIMEOUT);
        assert_eq!(
            default_exp.tonic_endpoint.get_connect_timeout(),
            Some(DEFAULT_EXPORT_TIMEOUT)
        );

        let short_exp = default_exp.with_ack_timeout(Duration::from_millis(250));
        assert_eq!(short_exp.ack_timeout, Duration::from_millis(250));
        assert_eq!(
            short_exp.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_millis(250))
        );

        let long_exp = short_exp.with_ack_timeout(Duration::from_secs(30));
        assert_eq!(long_exp.ack_timeout, Duration::from_secs(30));
        assert_eq!(
            long_exp.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_secs(30))
        );

        let spec = SignalExporterSpec {
            endpoint: "http://127.0.0.1:4317".to_owned(),
            protocol: ExportProtocol::Otap,
            timeout: Duration::from_secs(25),
            ..SignalExporterSpec::default()
        };
        let TelemetryExporter::Otap(from_spec) = TelemetryExporter::from_spec(&spec, 2).unwrap()
        else {
            panic!("expected OTAP exporter");
        };
        assert_eq!(from_spec.ack_timeout, Duration::from_secs(25));
        assert_eq!(
            from_spec.tonic_endpoint.get_connect_timeout(),
            Some(Duration::from_secs(25))
        );
    }
}
