#![deny(unsafe_code)]

//! Serde schema structs matching OpenTelemetry Declarative Configuration (`file_format: "1.0"`)
//! plus the `distribution.otlp_mmap` and `otap_grpc` extensions.

use super::loader::YamlNode;
use serde::Deserialize;
use std::collections::BTreeMap;

/// Root OpenTelemetry Declarative Configuration document (`file_format: "1.0"`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtelConfigSchema {
    pub file_format: String,
    #[serde(default)]
    pub disabled: Option<bool>,
    #[serde(default)]
    pub log_level: Option<String>,
    #[serde(default)]
    pub resource: Option<ResourceSchema>,
    #[serde(default)]
    pub attribute_limits: Option<AttributeLimitsSchema>,
    #[serde(default)]
    pub meter_provider: Option<MeterProviderSchema>,
    #[serde(default)]
    pub tracer_provider: Option<TracerProviderSchema>,
    #[serde(default)]
    pub logger_provider: Option<LoggerProviderSchema>,
    #[serde(default)]
    pub propagator: Option<YamlNode>,
    #[serde(default, rename = "instrumentation/development")]
    pub instrumentation_development: Option<YamlNode>,
    #[serde(default)]
    pub distribution: Option<DistributionSchema>,
}

// ---------------------------------------------------------------------------
// Resource & Entities
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceSchema {
    #[serde(default)]
    pub attributes: Vec<AttributeEntrySchema>,
    #[serde(default)]
    pub attributes_list: Option<String>,
    #[serde(default)]
    pub schema_url: Option<String>,
    /// Optional collector-declared OpenTelemetry Entities (e.g., `k8s.cluster`, `k8s.node`).
    #[serde(default)]
    pub entities: Vec<EntitySchema>,
    #[serde(default, rename = "detection/development")]
    pub detection_development: Option<YamlNode>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributeEntrySchema {
    pub name: String,
    pub value: YamlNode,
    #[serde(default, rename = "type")]
    pub value_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntitySchema {
    #[serde(rename = "type")]
    pub entity_type: String,
    #[serde(default)]
    pub schema_url: Option<String>,
    #[serde(default)]
    pub identifying_attributes: Vec<AttributeEntrySchema>,
    #[serde(default)]
    pub descriptive_attributes: Vec<AttributeEntrySchema>,
}

// ---------------------------------------------------------------------------
// Attribute Limits
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributeLimitsSchema {
    #[serde(default)]
    pub attribute_value_length_limit: Option<usize>,
    #[serde(default)]
    pub attribute_count_limit: Option<usize>,
}

// ---------------------------------------------------------------------------
// Common Exporter Types (OTLP gRPC + OTAP gRPC)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderEntrySchema {
    pub name: String,
    #[serde(default)]
    pub value: Option<String>,
}

/// Standard OpenTelemetry Declarative Configuration `1.0` gRPC TLS block (`otlp_grpc.tls` / `otap_grpc.tls`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcTlsSchema {
    #[serde(default)]
    pub insecure: Option<bool>,
    #[serde(default)]
    pub ca_file: Option<String>,
    #[serde(default)]
    pub cert_file: Option<String>,
    #[serde(default)]
    pub key_file: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpGrpcExporterSchema {
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub headers: Vec<HeaderEntrySchema>,
    #[serde(default)]
    pub headers_list: Option<String>,
    #[serde(default)]
    pub insecure: Option<bool>,
    #[serde(default)]
    pub tls: Option<GrpcTlsSchema>,
    #[serde(default)]
    pub temporality_preference: Option<String>,
    #[serde(default)]
    pub default_histogram_aggregation: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtapGrpcExporterSchema {
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub ipc_compression: Option<String>,
    #[serde(default)]
    pub grpc_compression: Option<String>,
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub headers: Vec<HeaderEntrySchema>,
    #[serde(default)]
    pub headers_list: Option<String>,
    #[serde(default)]
    pub tls: Option<GrpcTlsSchema>,
    #[serde(default)]
    pub temporality_preference: Option<String>,
    #[serde(default)]
    pub default_histogram_aggregation: Option<String>,
}

/// Exporter map union: accepts `otlp_grpc` or `otap_grpc`, while capturing unknown keys
/// so validation emits clear error messages for unsupported exporters (e.g., `otlp_http`, `console`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ExporterUnionSchema {
    #[serde(default)]
    pub otlp_grpc: Option<OtlpGrpcExporterSchema>,
    #[serde(default)]
    pub otap_grpc: Option<OtapGrpcExporterSchema>,
    #[serde(flatten)]
    pub unknown: BTreeMap<String, YamlNode>,
}

// ---------------------------------------------------------------------------
// Meter Provider
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeterProviderSchema {
    #[serde(default)]
    pub readers: Vec<MetricReaderUnionSchema>,
    #[serde(default)]
    pub views: Vec<ViewSchema>,
    #[serde(default)]
    pub exemplar_filter: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MetricReaderUnionSchema {
    #[serde(default)]
    pub periodic: Option<PeriodicMetricReaderSchema>,
    #[serde(flatten)]
    pub unknown: BTreeMap<String, YamlNode>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicMetricReaderSchema {
    #[serde(default)]
    pub interval: Option<u64>,
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub exporter: Option<ExporterUnionSchema>,
    #[serde(default)]
    pub cardinality_limits: Option<CardinalityLimitsSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CardinalityLimitsSchema {
    #[serde(default)]
    pub default: Option<usize>,
    #[serde(default)]
    pub counter: Option<usize>,
    #[serde(default)]
    pub up_down_counter: Option<usize>,
    #[serde(default)]
    pub histogram: Option<usize>,
    #[serde(default)]
    pub gauge: Option<usize>,
    #[serde(default)]
    pub observable_counter: Option<usize>,
    #[serde(default)]
    pub observable_up_down_counter: Option<usize>,
    #[serde(default)]
    pub observable_gauge: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSchema {
    pub selector: ViewSelectorSchema,
    #[serde(default)]
    pub stream: ViewStreamSchema,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSelectorSchema {
    #[serde(default)]
    pub instrument_name: Option<String>,
    #[serde(default)]
    pub instrument_type: Option<String>,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub meter_name: Option<String>,
    #[serde(default)]
    pub meter_version: Option<String>,
    #[serde(default)]
    pub meter_schema_url: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewStreamSchema {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub aggregation: Option<ViewAggregationUnionSchema>,
    #[serde(default)]
    pub aggregation_cardinality_limit: Option<usize>,
    #[serde(default)]
    pub attribute_keys: Option<IncludeExcludeSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncludeExcludeSchema {
    #[serde(default)]
    pub included: Vec<String>,
    #[serde(default)]
    pub excluded: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewAggregationUnionSchema {
    #[serde(default)]
    pub default: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub drop: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub sum: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub last_value: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub explicit_bucket_histogram: Option<ExplicitBucketHistogramSchema>,
    #[serde(default)]
    pub base2_exponential_bucket_histogram: Option<Base2ExponentialHistogramSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyObjectSchema {}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExplicitBucketHistogramSchema {
    #[serde(default)]
    pub boundaries: Option<Vec<f64>>,
    #[serde(default)]
    pub record_min_max: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Base2ExponentialHistogramSchema {
    #[serde(default)]
    pub max_size: Option<u32>,
    #[serde(default)]
    pub max_scale: Option<i32>,
    #[serde(default)]
    pub record_min_max: Option<bool>,
}

// ---------------------------------------------------------------------------
// Tracer Provider
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracerProviderSchema {
    #[serde(default)]
    pub limits: Option<SpanLimitsSchema>,
    #[serde(default)]
    pub sampler: Option<SamplerUnionSchema>,
    #[serde(default)]
    pub processors: Vec<ProcessorUnionSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanLimitsSchema {
    #[serde(default)]
    pub attribute_value_length_limit: Option<usize>,
    #[serde(default)]
    pub attribute_count_limit: Option<usize>,
    #[serde(default)]
    pub event_count_limit: Option<usize>,
    #[serde(default)]
    pub link_count_limit: Option<usize>,
    #[serde(default)]
    pub event_attribute_count_limit: Option<usize>,
    #[serde(default)]
    pub link_attribute_count_limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SamplerUnionSchema {
    #[serde(default)]
    pub always_on: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub always_off: Option<EmptyObjectSchema>,
    #[serde(default)]
    pub trace_id_ratio_based: Option<TraceIdRatioSamplerSchema>,
    #[serde(default)]
    pub parent_based: Option<ParentBasedSamplerSchema>,
    #[serde(flatten)]
    pub unknown: BTreeMap<String, YamlNode>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceIdRatioSamplerSchema {
    #[serde(default)]
    pub ratio: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentBasedSamplerSchema {
    #[serde(default)]
    pub root: Option<Box<SamplerUnionSchema>>,
    #[serde(default)]
    pub remote_parent_sampled: Option<Box<SamplerUnionSchema>>,
    #[serde(default)]
    pub remote_parent_not_sampled: Option<Box<SamplerUnionSchema>>,
    #[serde(default)]
    pub local_parent_sampled: Option<Box<SamplerUnionSchema>>,
    #[serde(default)]
    pub local_parent_not_sampled: Option<Box<SamplerUnionSchema>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProcessorUnionSchema {
    #[serde(default)]
    pub batch: Option<BatchProcessorSchema>,
    #[serde(default)]
    pub simple: Option<SimpleProcessorSchema>,
    #[serde(flatten)]
    pub unknown: BTreeMap<String, YamlNode>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchProcessorSchema {
    #[serde(default)]
    pub schedule_delay: Option<u64>,
    #[serde(default)]
    pub export_timeout: Option<u64>,
    #[serde(default)]
    pub max_queue_size: Option<usize>,
    #[serde(default)]
    pub max_export_batch_size: Option<usize>,
    #[serde(default)]
    pub exporter: Option<ExporterUnionSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimpleProcessorSchema {
    #[serde(default)]
    pub exporter: Option<ExporterUnionSchema>,
}

// ---------------------------------------------------------------------------
// Logger Provider
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggerProviderSchema {
    #[serde(default)]
    pub limits: Option<LogLimitsSchema>,
    #[serde(default)]
    pub processors: Vec<ProcessorUnionSchema>,
    #[serde(default, rename = "logger_configurator/development")]
    pub logger_configurator_development: Option<LoggerConfiguratorSchema>,
    #[serde(default)]
    pub logger_configurator: Option<LoggerConfiguratorSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogLimitsSchema {
    #[serde(default)]
    pub attribute_value_length_limit: Option<usize>,
    #[serde(default)]
    pub attribute_count_limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggerConfiguratorSchema {
    #[serde(default)]
    pub default_config: Option<LoggerConfigRuleSchema>,
    #[serde(default)]
    pub loggers: Vec<NamedLoggerRuleSchema>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedLoggerRuleSchema {
    pub name: String,
    pub config: LoggerConfigRuleSchema,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggerConfigRuleSchema {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub minimum_severity: Option<YamlNode>,
    #[serde(default)]
    pub trace_based: Option<bool>,
}

// ---------------------------------------------------------------------------
// Distribution Extension (`distribution.otlp_mmap`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Deserialize)]
pub struct DistributionSchema {
    #[serde(default)]
    pub otlp_mmap: Option<OtlpMmapDistributionSchema>,
    #[serde(flatten)]
    pub _other: BTreeMap<String, YamlNode>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpMmapDistributionSchema {
    #[serde(default)]
    pub shared_sdk_config: Option<bool>,
    #[serde(default)]
    pub resource_merge_mode: Option<String>,
    #[serde(default)]
    pub allow_collector_post_sampling: Option<bool>,
    #[serde(default)]
    pub shutdown_drain_grace_ms: Option<u64>,
    #[serde(default)]
    pub input: Option<OtlpMmapInputSchema>,
    #[serde(default)]
    pub export: Option<OtlpMmapExportSchema>,
    #[serde(default)]
    pub policies: BTreeMap<String, NamedPolicySchema>,
    #[serde(default)]
    pub sdk: Option<YamlNode>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpMmapInputSchema {
    #[serde(default)]
    pub file: Option<String>,
    #[serde(default)]
    pub dir: Option<String>,
    #[serde(default)]
    pub watch_subdirs: Option<bool>,
    #[serde(default)]
    pub max_files_per_subdir: Option<usize>,
    #[serde(default)]
    pub max_active_files: Option<usize>,
    #[serde(default)]
    pub sigbus_guard: Option<bool>,
    #[serde(default)]
    pub max_inflight_spans: Option<usize>,
    #[serde(default)]
    pub span_stale_timeout_ms: Option<u64>,
    #[serde(default)]
    pub default_policy: Option<String>,
    #[serde(default)]
    pub policy_rules: Vec<PolicyRuleSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpMmapExportSchema {
    #[serde(default)]
    pub default_protocol: Option<String>,
    #[serde(default)]
    pub default_endpoint: Option<String>,
    #[serde(default)]
    pub default_compression: Option<String>,
    #[serde(default)]
    pub otap_ipc_compression: Option<String>,
    #[serde(default)]
    pub otap_grpc_compression: Option<String>,
    #[serde(default)]
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub connections: Option<usize>,
    #[serde(default)]
    pub file_priority_scope: Option<String>,
    #[serde(default)]
    pub max_retries: Option<usize>,
}

/// Accepts either a YAML list of strings (`[metrics, logs]`) or a comma-separated string (`"metrics,logs"`).
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum StringOrList {
    List(Vec<String>),
    Csv(String),
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedPolicySchema {
    #[serde(default)]
    pub priority: Option<String>,
    #[serde(default)]
    pub export_backpressure: Option<String>,
    #[serde(default)]
    pub queue_cap: Option<usize>,
    #[serde(default)]
    pub priority_signals: Option<StringOrList>,
    #[serde(default)]
    pub lanes: Option<PolicyLanesSchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyLanesSchema {
    #[serde(default)]
    pub metrics: Option<LanePolicySchema>,
    #[serde(default)]
    pub traces: Option<LanePolicySchema>,
    #[serde(default)]
    pub logs: Option<LanePolicySchema>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LanePolicySchema {
    #[serde(default)]
    pub backpressure: Option<String>,
    #[serde(default)]
    pub shed_watermark_pct: Option<u8>,
    #[serde(default)]
    pub min_severity: Option<YamlNode>,
    #[serde(default)]
    pub trace_sample_rate: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyRuleSchema {
    #[serde(default)]
    pub file_starts_with: Option<String>,
    #[serde(default)]
    pub subdir_starts_with: Option<String>,
    #[serde(default)]
    pub file_glob: Option<String>,
    #[serde(default)]
    pub file_regex: Option<String>,
    #[serde(default)]
    pub subdir_regex: Option<String>,
    #[serde(default)]
    pub service_name: Option<String>,
    pub policy: String,
    #[serde(default)]
    pub header_priority_precedence: Option<String>,
}
