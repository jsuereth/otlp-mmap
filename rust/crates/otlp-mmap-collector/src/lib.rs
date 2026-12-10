#![deny(unsafe_code)]

//! `otlp-mmap-collector`: Zero-allocation OTLP-MMAP v2 collector daemon with OTLP/gRPC and
//! OTAP (OpenTelemetry with Apache Arrow) exporters.

pub mod convert;
pub mod exporter;
pub mod logs;
pub mod metrics;
pub mod otap;
pub mod pipeline;
pub mod traces;

pub use exporter::{ExportProtocol, OtlpCompression, OtlpGrpcExporter, TelemetryExporter};
pub use logs::EventCollector;
pub use metrics::MetricStorage;
pub use otap::{IpcCompression, OtapDecoder, OtapEncoder, OtapError, OtapGrpcExporter};
pub use pipeline::{
    CollectorConfig, ExportMessage, FileProcessor, SYNC_DRAIN_BURST, run_collector,
};
pub use traces::ActiveSpans;
