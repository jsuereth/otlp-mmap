#![deny(unsafe_code)]

//! `otlp-mmap-collector`: Zero-allocation OTLP-MMAP v2 collector daemon and OTLP/gRPC exporter.

pub mod convert;
pub mod exporter;
pub mod logs;
pub mod metrics;
pub mod pipeline;
pub mod traces;

pub use exporter::OtlpGrpcExporter;
pub use logs::EventCollector;
pub use metrics::MetricStorage;
pub use pipeline::{
    CollectorConfig, ExportMessage, FileProcessor, SYNC_DRAIN_BURST, run_collector,
};
pub use traces::ActiveSpans;
