#![deny(unsafe_code)]

//! OpenTelemetry Declarative Configuration (`file_format: "1.0"`) loader, validator,
//! and pre-compiled policy engine for `otlp-mmap-collector`.

pub mod compiled;
pub mod generated_schema;
pub mod glob;
pub mod loader;
pub mod schema;

use crate::pipeline::CollectorConfig;
use anyhow::Result;
use loader::{EnvLookup, ProcessEnv, parse_yaml_with_env, read_config_file_hardened};
use schema::OtelConfigSchema;
use std::path::Path;

pub use compiled::{
    BearerTokenFileAuthConfig, CardinalityLimits, CompiledEntitySpec, CompiledKeyFilter,
    CompiledLanePolicy, CompiledLoggerConfigurator, CompiledLoggerRule, CompiledNamedPolicy,
    CompiledPolicyEngine, CompiledPolicyRule, CompiledView, CompiledViewSelector, CompiledViewSet,
    DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT, DefaultHistogramAggregation, EffectiveFilePolicy,
    EntityResourceMerger, ExemplarContext, ExemplarFilter, ExporterAuthConfig, GrpcTlsConfig,
    HeaderPriorityPrecedence, InstrumentFamily, LaneBackpressureMode, LogLimits,
    MAX_SAFE_ACTIVE_FILES, MAX_SAFE_ATTR_COUNT, MAX_SAFE_ATTR_VALUE_BYTES, MAX_SAFE_BATCH_SIZE,
    MAX_SAFE_EVENTS_PER_SPAN, MAX_SAFE_LINKS_PER_SPAN, MAX_SAFE_QUEUE_CAP,
    MAX_SAFE_SERIES_PER_METRIC, OversizedBytesPolicy, RedactedHeaders, ResolvedLoggerConfig,
    ResolvedMetricStream, ResourceMergeMode, SignalExporterSpec, SpanLimits, StsAuthConfig,
    StsGrantType, TemporalityPreference, TraceSamplerPolicy, ViewAggregationOverride,
    deterministic_trace_keep, truncate_chars, truncate_utf8,
};
pub use glob::GlobPattern;

/// Embedded default OpenTelemetry Declarative Configuration (`file_format: "1.0"`).
///
/// Environment variables (such as `OTLP_MMAP_DIR` and `OTEL_EXPORTER_OTLP_ENDPOINT`)
/// are resolved through `${ENV_VAR:-default}` substitution in this document.
pub const DEFAULT_CONFIG_YAML: &str = include_str!("../default_config.yaml");

/// Loads and validates `CollectorConfig` from a YAML file on disk using process environment variables.
pub fn load_config_from_path(path: &Path) -> Result<CollectorConfig> {
    let raw = read_config_file_hardened(path)?;
    parse_config_str(&raw)
}

/// Loads and validates the embedded default configuration using process environment variables.
pub fn load_default_config() -> Result<CollectorConfig> {
    parse_config_str(DEFAULT_CONFIG_YAML)
}

/// Parses and validates a YAML configuration string using process environment variables.
pub fn parse_config_str(yaml: &str) -> Result<CollectorConfig> {
    parse_config_str_with_env(yaml, &ProcessEnv)
}

/// Parses and validates a YAML configuration string using a custom [`EnvLookup`] (ideal for tests).
pub fn parse_config_str_with_env<E: EnvLookup>(yaml: &str, env: &E) -> Result<CollectorConfig> {
    let schema: OtelConfigSchema = parse_yaml_with_env(yaml, env)?;
    compiled::compile_config(schema)
}
