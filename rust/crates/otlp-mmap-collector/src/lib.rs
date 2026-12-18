#![deny(unsafe_code)]

//! `otlp-mmap-collector`: Zero-allocation OTLP-MMAP v2 collector daemon with OTLP/gRPC and
//! OTAP (OpenTelemetry with Apache Arrow) exporters.

pub mod auth;
pub mod compact;
pub mod config;
pub mod convert;
pub mod exporter;
pub mod logs;
pub mod metrics;
pub mod observability;
pub mod observability_generated;
pub mod otap;
pub mod otap_views;
pub mod pipeline;
pub mod traces;
pub mod transport;

pub use auth::{AuthProvider, CachedAuthHeader};
pub use compact::{CompactLogsBatch, CompactTracesBatch};
pub use config::{
    BearerTokenFileAuthConfig, DEFAULT_CONFIG_YAML, ExporterAuthConfig, GrpcTlsConfig,
    RedactedHeaders, SignalExporterSpec, StsAuthConfig, StsGrantType, load_config_from_path,
    load_default_config, parse_config_str,
};
pub use exporter::{ExportProtocol, OtlpCompression, OtlpGrpcExporter, TelemetryExporter};
pub use logs::EventCollector;
pub use metrics::MetricStorage;
pub use observability::{
    AdminRoutes, AdminServerHandle, CollectorMetrics, CollectorObservability,
    DEFAULT_LIVENESS_TIMEOUT, HealthState, OtlpMmapExportProtocol, OtlpMmapExportStatus,
    OtlpMmapQuarantineReason, OtlpMmapSignal, parse_optional_socket_addr, spawn_admin_server,
};
pub use otap::{IpcCompression, OtapDecoder, OtapEncoder, OtapError, OtapGrpcExporter};
pub use pipeline::{
    CollectorConfig, DEFAULT_MAX_ACTIVE_FILES, DEFAULT_MAX_FILES_PER_SUBDIR,
    DEFAULT_PER_FILE_EXPORT_QUEUE_CAP, ExportBackpressure, ExportMessage, ExportSink,
    FilePriorityScope, FileProcessor, PrioritySignals, SYNC_DRAIN_BURST, discover_candidate_paths,
    run_collector, run_collector_with_observability,
};
pub use traces::ActiveSpans;
pub use transport::PemKind;
