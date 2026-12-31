#![deny(unsafe_code)]

//! Validated, pre-compiled runtime configuration objects derived from OpenTelemetry
//! Declarative Configuration (`file_format: "1.0"`) + `distribution.otlp_mmap`.
//!
//! All regexes, globs, entity specs, header redactions, security clamps, and View selectors
//! are validated and compiled **once at startup**, keeping steady-state telemetry ingestion
//! completely allocation-free.

use super::glob::GlobPattern;
use super::loader::{YamlNode, parse_yaml12_i64};
use super::schema;
use crate::compact::{CompactAnyValue, CompactAttr, CompactEntityRef, CompactResource, CompactStr};
use crate::exporter::{ExportProtocol, OtlpCompression};
use crate::observability::{DEFAULT_LIVENESS_TIMEOUT, parse_optional_socket_addr};
use crate::otap::IpcCompression;
use crate::pipeline::{
    CollectorConfig, DEFAULT_MAX_ACTIVE_FILES, DEFAULT_MAX_FILES_PER_SUBDIR,
    DEFAULT_PER_FILE_EXPORT_QUEUE_CAP, ExportBackpressure, FilePriorityScope, PrioritySignals,
};
use anyhow::{Context, Result, bail};
use opentelemetry_proto::tonic::common::v1::EntityRef as ProtoEntityRef;
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{
    AggregationConfig, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::layout::{FilePriority, MAX_HISTOGRAM_BOUNDARIES};
use otlp_mmap_core::tlv::SpanContext;
use regex::{Regex, RegexBuilder};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

// Hard collector safety ceilings (`THREAT_MODEL.md` R-06, R-07, R-11)
pub const MAX_SAFE_ATTR_COUNT: usize = 1024;
pub const MAX_SAFE_ATTR_VALUE_BYTES: usize = 65_536;
pub const MAX_SAFE_EVENTS_PER_SPAN: usize = 1024;
pub const MAX_SAFE_LINKS_PER_SPAN: usize = 1024;
pub const MAX_SAFE_SERIES_PER_METRIC: usize = 50_000;
pub const MAX_SAFE_QUEUE_CAP: usize = 4096;
pub const MAX_SAFE_BATCH_SIZE: usize = 65_536;
pub const MAX_SAFE_ACTIVE_FILES: usize = 1024;
pub const MAX_SAFE_VIEWS: usize = 256;
pub const MAX_SAFE_LOGGER_RULES: usize = 256;
pub const MAX_SAFE_POLICY_RULES: usize = 256;
pub const MAX_SAFE_PATTERNS_PER_VIEW: usize = 256;
const MAX_REGEX_BYTES: usize = 64 * 1024;

// ---------------------------------------------------------------------------
// Redacted Headers
// ---------------------------------------------------------------------------

/// Exporter metadata headers whose values are always redacted in `Debug` / `Display` output.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct RedactedHeaders(Vec<(String, String)>);

impl RedactedHeaders {
    pub fn new(entries: Vec<(String, String)>) -> Self {
        Self(entries)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[inline]
    pub fn entries(&self) -> &[(String, String)] {
        &self.0
    }

    pub fn key_names(&self) -> Vec<&str> {
        self.0.iter().map(|(k, _)| k.as_str()).collect()
    }
}

impl fmt::Debug for RedactedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut list = f.debug_list();
        for (k, _) in &self.0 {
            list.entry(&format!("{k}=<REDACTED>"));
        }
        list.finish()
    }
}

impl fmt::Display for RedactedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Compiled gRPC TLS / mTLS settings for OTLP/gRPC and OTAP/gRPC exporters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GrpcTlsConfig {
    pub insecure: Option<bool>,
    pub ca_file: Option<PathBuf>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub server_name: Option<String>,
}

impl GrpcTlsConfig {
    /// Returns `true` if any TLS-specific setting (custom CA, mTLS identity, or SNI override) is set.
    #[must_use]
    pub fn has_tls_options(&self) -> bool {
        self.ca_file.is_some()
            || self.cert_file.is_some()
            || self.key_file.is_some()
            || self.server_name.is_some()
    }

    /// Returns `true` if both client certificate and client private key paths are configured.
    #[must_use]
    pub fn is_mtls(&self) -> bool {
        self.cert_file.is_some() && self.key_file.is_some()
    }

    /// Returns `true` if this TLS configuration combined with `endpoint` uses `https://`.
    #[must_use]
    pub fn uses_tls(&self, endpoint: &str) -> bool {
        crate::transport::normalize_endpoint_with_tls(endpoint.to_owned(), self)
            .is_ok_and(|ep| ep.starts_with("https://"))
    }
}

/// Compiled reloadable bearer token file authentication configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BearerTokenFileAuthConfig {
    pub path: PathBuf,
    pub scheme: String,
    pub header: String,
    pub refresh_interval: Duration,
}

/// Supported OAuth 2.0 / RFC 8693 STS grant types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StsGrantType {
    /// RFC 8693 OAuth 2.0 Token Exchange (`urn:ietf:params:oauth:grant-type:token-exchange`).
    TokenExchange,
    /// RFC 6749 / RFC 7523 OAuth 2.0 Client Credentials (`client_credentials`).
    ClientCredentials,
}

impl StsGrantType {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TokenExchange => "urn:ietf:params:oauth:grant-type:token-exchange",
            Self::ClientCredentials => "client_credentials",
        }
    }

    #[must_use]
    pub const fn short_label(self) -> &'static str {
        match self {
            Self::TokenExchange => "token-exchange",
            Self::ClientCredentials => "client_credentials",
        }
    }
}

/// Compiled OAuth 2.0 / RFC 8693 STS token exchange authentication configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StsAuthConfig {
    pub token_url: String,
    pub grant_type: StsGrantType,
    pub subject_token_file: Option<PathBuf>,
    pub subject_token_type: String,
    pub requested_token_type: Option<String>,
    pub audience: Option<String>,
    pub scope: Option<String>,
    pub resource: Option<String>,
    pub client_id: Option<String>,
    pub client_secret_file: Option<PathBuf>,
    pub client_assertion_file: Option<PathBuf>,
    pub client_assertion_type: Option<String>,
    pub impersonation_url: Option<String>,
    pub tls: GrpcTlsConfig,
    pub scheme: String,
    pub header: String,
    pub timeout: Duration,
    pub refresh_margin: Duration,
}

/// Compiled dynamic authentication configuration for a downstream exporter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExporterAuthConfig {
    BearerTokenFile(BearerTokenFileAuthConfig),
    Sts(Box<StsAuthConfig>),
}

impl ExporterAuthConfig {
    /// Returns the normalized lowercase HTTP/2 metadata header name managed by this auth provider.
    #[must_use]
    pub fn header_name(&self) -> &str {
        match self {
            Self::BearerTokenFile(cfg) => &cfg.header,
            Self::Sts(cfg) => &cfg.header,
        }
    }
}

impl fmt::Display for ExporterAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BearerTokenFile(cfg) => {
                write!(f, "bearer_token_file(header={})", cfg.header)
            }
            Self::Sts(cfg) => {
                write!(
                    f,
                    "sts(grant_type={}, header={})",
                    cfg.grant_type.short_label(),
                    cfg.header
                )
            }
        }
    }
}

/// Per-signal resolved exporter specification (`otlp_grpc` or `otap_grpc`).
#[derive(Debug, Clone)]
pub struct SignalExporterSpec {
    pub protocol: ExportProtocol,
    pub endpoint: String,
    pub timeout: Duration,
    pub otlp_compression: OtlpCompression,
    pub otap_ipc_compression: IpcCompression,
    pub otap_grpc_compression: OtlpCompression,
    pub headers: RedactedHeaders,
    pub tls: GrpcTlsConfig,
    pub auth: Option<ExporterAuthConfig>,
}

impl Default for SignalExporterSpec {
    fn default() -> Self {
        Self {
            protocol: ExportProtocol::Otlp,
            endpoint: "http://127.0.0.1:4317".to_owned(),
            timeout: Duration::from_secs(10),
            otlp_compression: OtlpCompression::None,
            otap_ipc_compression: IpcCompression::Zstd,
            otap_grpc_compression: OtlpCompression::Zstd,
            headers: RedactedHeaders::default(),
            tls: GrpcTlsConfig::default(),
            auth: None,
        }
    }
}

// ---------------------------------------------------------------------------
// UTF-8 Safe Attribute Truncation & Signal Limits
// ---------------------------------------------------------------------------

/// Default maximum nesting depth for `Array` / `KvList` attribute values per OTel `common/README.md`.
pub const DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT: usize = 64;

/// Policy for handling `AnyValue::Bytes` attributes whose byte length exceeds
/// `attribute_value_length_limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OversizedBytesPolicy {
    /// Replace oversized byte blobs with `Empty` to prevent emitting corrupted binary
    /// payloads (such as truncated protobufs or ciphertexts) and emit a warning.
    #[default]
    Redact,
    /// Truncate byte slices to `attribute_value_length_limit` bytes (literal OTel
    /// `common/README.md` byte-array truncation).
    Truncate,
}

/// Truncates `s` to at most `max_bytes` UTF-8 bytes without splitting a multi-byte character.
#[inline]
pub fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Truncates `s` to at most `max_chars` Unicode scalar values (`char`s), preserving valid
/// UTF-8 code-point boundaries per OTel `common/README.md#attribute`.
#[inline]
pub fn truncate_chars(s: &str, max_chars: usize) -> &str {
    if s.len() <= max_chars {
        return s;
    }
    match s.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => &s[..byte_idx],
        None => s,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanLimits {
    pub attribute_value_length_limit: Option<usize>,
    pub attribute_value_depth_limit: usize,
    pub oversized_bytes_policy: OversizedBytesPolicy,
    pub attribute_count_limit: usize,
    pub event_count_limit: usize,
    pub link_count_limit: usize,
    pub event_attribute_count_limit: usize,
    pub link_attribute_count_limit: usize,
}

impl Default for SpanLimits {
    fn default() -> Self {
        Self {
            attribute_value_length_limit: None,
            attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
            oversized_bytes_policy: OversizedBytesPolicy::Redact,
            attribute_count_limit: 128,
            event_count_limit: 128,
            link_count_limit: 128,
            event_attribute_count_limit: 128,
            link_attribute_count_limit: 128,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogLimits {
    pub attribute_value_length_limit: Option<usize>,
    pub attribute_value_depth_limit: usize,
    pub oversized_bytes_policy: OversizedBytesPolicy,
    pub attribute_count_limit: usize,
}

impl Default for LogLimits {
    fn default() -> Self {
        Self {
            attribute_value_length_limit: None,
            attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
            oversized_bytes_policy: OversizedBytesPolicy::Redact,
            attribute_count_limit: 128,
        }
    }
}

// ---------------------------------------------------------------------------
// Exemplar Filter, Temporality, Cardinality, Views
// ---------------------------------------------------------------------------

/// Outcome of applying [`ExemplarFilter`] to a measurement's optional [`SpanContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExemplarContext {
    /// Measurement recorded with a valid `SpanContext` (non-zero `trace_id` and `span_id`).
    WithSpan(SpanContext),
    /// Measurement recorded without an active/valid `SpanContext` under [`ExemplarFilter::AlwaysOn`].
    /// Exported with empty `trace_id: []` and `span_id: []`.
    Traceless,
}

#[inline]
fn has_valid_span_ids(sc: &SpanContext) -> bool {
    sc.trace_id != [0u8; 16] && sc.span_id != [0u8; 8]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExemplarFilter {
    #[default]
    TraceBased,
    AlwaysOn,
    AlwaysOff,
}

impl ExemplarFilter {
    #[inline]
    pub fn filter(self, ctx: Option<SpanContext>) -> Option<ExemplarContext> {
        match self {
            Self::AlwaysOff => None,
            Self::AlwaysOn => Some(match ctx.filter(has_valid_span_ids) {
                Some(sc) => ExemplarContext::WithSpan(sc),
                None => ExemplarContext::Traceless,
            }),
            Self::TraceBased => ctx
                .filter(|c| (c.flags & 0x01) != 0 && has_valid_span_ids(c))
                .map(ExemplarContext::WithSpan),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TemporalityPreference {
    /// Preserve SDK-declared temporality (defaulting Unspecified -> Cumulative).
    #[default]
    SdkDefault,
    Cumulative,
    Delta,
    LowMemory,
}

impl TemporalityPreference {
    #[inline]
    pub fn resolve(
        self,
        sdk_temporality: Temporality,
        agg: &AggregationConfig,
        is_async: bool,
    ) -> Temporality {
        match self {
            Self::SdkDefault => match sdk_temporality {
                Temporality::Unspecified => Temporality::Cumulative,
                other => other,
            },
            Self::Cumulative => Temporality::Cumulative,
            Self::Delta => match agg {
                AggregationConfig::Sum {
                    is_monotonic: false,
                } => Temporality::Cumulative,
                _ => Temporality::Delta,
            },
            Self::LowMemory => match agg {
                AggregationConfig::Sum { is_monotonic: true } if !is_async => Temporality::Delta,
                AggregationConfig::ExplicitHistogram { .. }
                | AggregationConfig::ExponentialHistogram { .. }
                    if !is_async =>
                {
                    Temporality::Delta
                }
                _ => Temporality::Cumulative,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DefaultHistogramAggregation {
    #[default]
    ExplicitBucketHistogram,
    Base2ExponentialBucketHistogram,
}

/// Instrument kind inferred from Dictionary v2 `MetricRef` (`aggregation` + `is_async`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstrumentFamily {
    Counter,
    ObservableCounter,
    UpDownCounter,
    ObservableUpDownCounter,
    Histogram,
    Gauge,
    ObservableGauge,
    Summary,
}

impl InstrumentFamily {
    #[inline]
    pub fn from_aggregation(agg: &AggregationConfig) -> Self {
        Self::from_metric_ref(agg, false)
    }

    #[inline]
    pub fn from_metric_ref(agg: &AggregationConfig, is_async: bool) -> Self {
        match (agg, is_async) {
            (AggregationConfig::Gauge, false) => Self::Gauge,
            (AggregationConfig::Gauge, true) => Self::ObservableGauge,
            (AggregationConfig::Sum { is_monotonic: true }, false) => Self::Counter,
            (AggregationConfig::Sum { is_monotonic: true }, true) => Self::ObservableCounter,
            (
                AggregationConfig::Sum {
                    is_monotonic: false,
                },
                false,
            ) => Self::UpDownCounter,
            (
                AggregationConfig::Sum {
                    is_monotonic: false,
                },
                true,
            ) => Self::ObservableUpDownCounter,
            (
                AggregationConfig::ExplicitHistogram { .. }
                | AggregationConfig::ExponentialHistogram { .. },
                _,
            ) => Self::Histogram,
            (AggregationConfig::Summary { .. }, _) => Self::Summary,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CardinalityLimits {
    pub default: usize,
    pub counter: Option<usize>,
    pub observable_counter: Option<usize>,
    pub up_down_counter: Option<usize>,
    pub observable_up_down_counter: Option<usize>,
    pub histogram: Option<usize>,
    pub gauge: Option<usize>,
    pub observable_gauge: Option<usize>,
}

impl Default for CardinalityLimits {
    fn default() -> Self {
        Self {
            default: crate::metrics::DEFAULT_MAX_SERIES_PER_METRIC,
            counter: None,
            observable_counter: None,
            up_down_counter: None,
            observable_up_down_counter: None,
            histogram: None,
            gauge: None,
            observable_gauge: None,
        }
    }
}

impl CardinalityLimits {
    #[inline]
    pub fn limit_for(&self, family: InstrumentFamily) -> usize {
        match family {
            InstrumentFamily::Counter => self.counter.unwrap_or(self.default),
            InstrumentFamily::ObservableCounter => self.observable_counter.unwrap_or(self.default),
            InstrumentFamily::UpDownCounter => self.up_down_counter.unwrap_or(self.default),
            InstrumentFamily::ObservableUpDownCounter => {
                self.observable_up_down_counter.unwrap_or(self.default)
            }
            InstrumentFamily::Histogram => self.histogram.unwrap_or(self.default),
            InstrumentFamily::Gauge | InstrumentFamily::Summary => {
                self.gauge.unwrap_or(self.default)
            }
            InstrumentFamily::ObservableGauge => self.observable_gauge.unwrap_or(self.default),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledKeyFilter {
    pub included: Vec<GlobPattern>,
    pub excluded: Vec<GlobPattern>,
}

impl CompiledKeyFilter {
    /// Evaluates OpenTelemetry `attribute_keys` semantics:
    /// - If `included` is non-empty, key must match at least one `included` pattern.
    /// - If key matches any `excluded` pattern, it is dropped (`excluded` overrides `included`).
    pub fn allows_key_str(&self, key: &str) -> bool {
        if !self.included.is_empty() && !self.included.iter().any(|p| p.is_match(key)) {
            return false;
        }
        if self.excluded.iter().any(|p| p.is_match(key)) {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone)]
pub enum ViewAggregationOverride {
    Default,
    Drop,
    Sum,
    LastValue,
    ExplicitBucketHistogram {
        boundaries: Arc<[f64]>,
        record_min_max: bool,
    },
    Base2ExponentialBucketHistogram {
        max_size: u32,
        max_scale: i32,
        record_min_max: bool,
    },
}

#[derive(Debug, Clone)]
pub struct CompiledViewSelector {
    pub instrument_name: Option<GlobPattern>,
    pub instrument_family: Option<InstrumentFamily>,
    pub unit: Option<String>,
    pub meter_name: Option<String>,
    pub meter_version: Option<String>,
    pub meter_schema_url: Option<String>,
}

impl CompiledViewSelector {
    fn matches(
        &self,
        meta: &MetricRefEntry,
        inst_name: &str,
        inst_unit: &str,
        scope_name: &str,
        scope_version: &str,
        scope_schema_url: &str,
    ) -> bool {
        if let Some(ref pat) = self.instrument_name
            && !pat.is_match(inst_name)
        {
            return false;
        }
        if let Some(expected_fam) = self.instrument_family
            && InstrumentFamily::from_metric_ref(&meta.aggregation, meta.is_async) != expected_fam
        {
            return false;
        }
        if let Some(ref u) = self.unit
            && inst_unit != u
        {
            return false;
        }
        if let Some(ref mn) = self.meter_name
            && scope_name != mn
        {
            return false;
        }
        if let Some(ref mv) = self.meter_version
            && scope_version != mv
        {
            return false;
        }
        if let Some(ref ms) = self.meter_schema_url
            && scope_schema_url != ms
        {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone)]
pub struct CompiledView {
    pub selector: CompiledViewSelector,
    pub stream_name: Option<Arc<str>>,
    pub stream_description: Option<Arc<str>>,
    pub aggregation: ViewAggregationOverride,
    pub cardinality_limit: Option<usize>,
    pub attribute_keys: Option<CompiledKeyFilter>,
}

/// Resolved output stream configuration produced once per `MetricRef` registration.
#[derive(Debug, Clone)]
pub struct ResolvedMetricStream {
    pub name_override: Option<Arc<str>>,
    pub description_override: Option<Arc<str>>,
    pub aggregation: AggregationConfig,
    pub temporality: Temporality,
    pub max_series: usize,
    pub key_filter: Option<CompiledKeyFilter>,
}

/// Pre-compiled list of OpenTelemetry Metric Views evaluated strictly on cold `MetricRef` registration.
#[derive(Debug, Clone, Default)]
pub struct CompiledViewSet {
    pub views: Vec<CompiledView>,
}

impl CompiledViewSet {
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.views.is_empty()
    }

    /// Resolves a `MetricRefEntry` against all compiled Views and reader defaults.
    ///
    /// Returns:
    /// - Empty `Vec` if every matching View drops the instrument (`MetricDispatchPlan::Drop`).
    /// - 1 entry in the common case (no matching view or 1 matching view).
    /// - `K` entries if multiple Views match the same instrument (multi-view fan-out).
    pub fn resolve(
        &self,
        meta: &MetricRefEntry,
        scope: Option<&ScopeEntry>,
        dict: &DictionaryReader,
        temporality_pref: TemporalityPreference,
        default_hist_agg: DefaultHistogramAggregation,
        cardinality_limits: &CardinalityLimits,
    ) -> Vec<ResolvedMetricStream> {
        let family = InstrumentFamily::from_metric_ref(&meta.aggregation, meta.is_async);
        let default_agg = apply_default_histogram_agg(&meta.aggregation, default_hist_agg);
        let default_max_series = cardinality_limits.limit_for(family);

        if self.views.is_empty() {
            let temporality =
                temporality_pref.resolve(meta.temporality, &default_agg, meta.is_async);
            return vec![ResolvedMetricStream {
                name_override: None,
                description_override: None,
                aggregation: default_agg,
                temporality,
                max_series: default_max_series,
                key_filter: None,
            }];
        }

        let inst_name = dict
            .get_string(meta.name_ref)
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default();
        let inst_unit = if meta.unit_ref != 0 {
            dict.get_string(meta.unit_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default()
        } else {
            String::new()
        };
        let (scope_name, scope_version, scope_schema_url) = match scope {
            Some(s) => (
                dict.get_string(s.name_ref)
                    .map(|a| a.as_str().to_owned())
                    .unwrap_or_default(),
                dict.get_string(s.version_ref)
                    .map(|a| a.as_str().to_owned())
                    .unwrap_or_default(),
                dict.get_string(s.schema_url_ref)
                    .map(|a| a.as_str().to_owned())
                    .unwrap_or_default(),
            ),
            None => (String::new(), String::new(), String::new()),
        };

        let mut matched_any = false;
        let mut streams = Vec::new();
        for view in &self.views {
            if !view.selector.matches(
                meta,
                &inst_name,
                &inst_unit,
                &scope_name,
                &scope_version,
                &scope_schema_url,
            ) {
                continue;
            }
            matched_any = true;
            let agg = match &view.aggregation {
                ViewAggregationOverride::Drop => continue,
                ViewAggregationOverride::Default => default_agg.clone(),
                ViewAggregationOverride::Sum => AggregationConfig::Sum {
                    is_monotonic: match meta.aggregation {
                        AggregationConfig::Sum { is_monotonic } => is_monotonic,
                        AggregationConfig::Gauge => false,
                        _ => true,
                    },
                },
                ViewAggregationOverride::LastValue => AggregationConfig::Gauge,
                ViewAggregationOverride::ExplicitBucketHistogram {
                    boundaries,
                    record_min_max,
                } => AggregationConfig::ExplicitHistogram {
                    no_min_max: !*record_min_max,
                    boundaries: boundaries.to_vec(),
                },
                ViewAggregationOverride::Base2ExponentialBucketHistogram {
                    max_size,
                    max_scale,
                    record_min_max,
                } => AggregationConfig::ExponentialHistogram {
                    no_min_max: !*record_min_max,
                    max_buckets: *max_size,
                    max_scale: *max_scale,
                    zero_threshold: 0.0,
                },
            };
            let temporality = temporality_pref.resolve(meta.temporality, &agg, meta.is_async);
            streams.push(ResolvedMetricStream {
                name_override: view.stream_name.clone(),
                description_override: view.stream_description.clone(),
                aggregation: agg,
                temporality,
                max_series: view.cardinality_limit.unwrap_or(default_max_series),
                key_filter: view.attribute_keys.clone(),
            });
        }

        if !matched_any {
            let temporality =
                temporality_pref.resolve(meta.temporality, &default_agg, meta.is_async);
            streams.push(ResolvedMetricStream {
                name_override: None,
                description_override: None,
                aggregation: default_agg,
                temporality,
                max_series: default_max_series,
                key_filter: None,
            });
        }

        streams
    }
}

fn apply_default_histogram_agg(
    sdk_agg: &AggregationConfig,
    pref: DefaultHistogramAggregation,
) -> AggregationConfig {
    match (sdk_agg, pref) {
        (
            AggregationConfig::ExplicitHistogram { no_min_max, .. },
            DefaultHistogramAggregation::Base2ExponentialBucketHistogram,
        ) => AggregationConfig::ExponentialHistogram {
            no_min_max: *no_min_max,
            max_buckets: 160,
            max_scale: 20,
            zero_threshold: 0.0,
        },
        _ => sdk_agg.clone(),
    }
}

// ---------------------------------------------------------------------------
// Trace Sampler Policy
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum TraceSamplerPolicy {
    #[default]
    AlwaysOn,
    AlwaysOff,
    /// Opt-in collector-side deterministic `trace_id` post-filtering (`0.0..=1.0`).
    PostSampleRatio(f64),
}

impl TraceSamplerPolicy {
    #[inline]
    pub fn should_keep(&self, trace_id: &[u8; 16]) -> bool {
        match *self {
            Self::AlwaysOn => true,
            Self::AlwaysOff => false,
            Self::PostSampleRatio(ratio) => {
                if ratio >= 1.0 {
                    return true;
                }
                if ratio <= 0.0 {
                    return false;
                }
                deterministic_trace_keep(trace_id, ratio)
            }
        }
    }
}

/// Deterministic `trace_id` sampling check implementing OpenTelemetry's 56-bit big-endian
/// `TraceIdRatioBased` / W3C Trace Context Level 2 randomness threshold (`trace/sdk.md`):
///
/// Extracts the lower 56 bits (`trace_id[9..16]`) as a big-endian unsigned integer `R in [0, 2^56)`
/// and compares `R >= T` where rejection threshold `T = round((1.0 - rate) * 2^56)`.
/// Guarantees monotonic nested sampling (`p1 <= p2 => kept(p1) subset of kept(p2)`).
#[inline]
pub fn deterministic_trace_keep(trace_id: &[u8; 16], rate: f64) -> bool {
    const MAX_THRESHOLD: u64 = 1u64 << 56;
    if !rate.is_finite() || rate <= 0.0 {
        return false;
    }
    if rate >= 1.0 {
        return true;
    }
    let randomness = u64::from_be_bytes([
        0,
        trace_id[9],
        trace_id[10],
        trace_id[11],
        trace_id[12],
        trace_id[13],
        trace_id[14],
        trace_id[15],
    ]);
    let threshold = (((1.0 - rate) * (MAX_THRESHOLD as f64)).round() as u64).min(MAX_THRESHOLD);
    randomness >= threshold
}

// ---------------------------------------------------------------------------
// Logger Configurator (Per-Scope Cached, Zero-Alloc Filtering)
// ---------------------------------------------------------------------------

/// Compact 4-byte `Copy` decision cached once per `scope_ref` inside `EventCollector`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedLoggerConfig {
    pub enabled: bool,
    pub min_severity: u8,
    pub trace_based: bool,
}

impl Default for ResolvedLoggerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_severity: 0,
            trace_based: false,
        }
    }
}

impl ResolvedLoggerConfig {
    #[inline]
    pub fn should_keep(self, severity_number: u8, span_context: Option<SpanContext>) -> bool {
        if !self.enabled {
            return false;
        }
        if self.min_severity > 0 && severity_number > 0 && severity_number < self.min_severity {
            return false;
        }
        if self.trace_based
            && let Some(ctx) = span_context
            && is_valid_span_context(&ctx)
            && (ctx.flags & 0x01) == 0
        {
            return false;
        }
        true
    }
}

/// Returns `true` iff `ctx` is a valid W3C/OTel `SpanContext` (non-zero `trace_id` and `span_id`).
#[inline]
fn is_valid_span_context(ctx: &SpanContext) -> bool {
    ctx.trace_id != [0u8; 16] && ctx.span_id != [0u8; 8]
}

#[derive(Debug, Clone)]
pub struct CompiledLoggerRule {
    pub name_glob: GlobPattern,
    pub config: ResolvedLoggerConfig,
}

#[derive(Debug, Clone, Default)]
pub struct CompiledLoggerConfigurator {
    pub default_config: ResolvedLoggerConfig,
    pub rules: Vec<CompiledLoggerRule>,
}

impl CompiledLoggerConfigurator {
    #[inline]
    pub fn is_passthrough(&self) -> bool {
        self.rules.is_empty()
            && self.default_config.enabled
            && self.default_config.min_severity == 0
            && !self.default_config.trace_based
    }

    pub fn resolve_scope_name(&self, scope_name: &str) -> ResolvedLoggerConfig {
        for rule in &self.rules {
            if rule.name_glob.is_match(scope_name) {
                return rule.config;
            }
        }
        self.default_config
    }
}

// ---------------------------------------------------------------------------
// Entity-Friendly Resource Merging
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResourceMergeMode {
    /// Default: preserve SDK Resource attributes & Entity identities; fill missing keys/entities.
    #[default]
    FillMissing,
    /// Collector entities atomically replace matching-type SDK entities; plain attributes override
    /// non-identifying SDK attributes without partially clobbering unreplaced Entity `id_keys`.
    Override,
    /// Ignore collector-level resource attributes/entities completely.
    SdkOnly,
}

#[derive(Debug, Clone)]
pub struct CompiledEntitySpec {
    pub entity_type: Arc<String>,
    pub schema_url: CompactStr,
    pub identifying_attrs: Vec<CompactAttr>,
    pub descriptive_attrs: Vec<CompactAttr>,
}

#[derive(Debug, Clone, Default)]
pub struct EntityResourceMerger {
    pub mode: ResourceMergeMode,
    pub schema_url: CompactStr,
    pub attributes: Vec<CompactAttr>,
    pub entities: Vec<CompiledEntitySpec>,
}

impl EntityResourceMerger {
    #[inline]
    pub fn is_noop(&self) -> bool {
        self.mode == ResourceMergeMode::SdkOnly
            || (self.attributes.is_empty()
                && self.entities.is_empty()
                && self.schema_url.is_empty())
    }

    /// Merges collector resource configuration with an SDK Dictionary v2 `ResourceEntry`
    /// into a `CompactResource` + `schema_url`, preserving OpenTelemetry Entity integrity.
    pub fn merge_compact(
        &self,
        sdk_entry: Option<&ResourceEntry>,
        dict: &DictionaryReader,
    ) -> (Option<CompactResource>, CompactStr) {
        let (mut base_res, mut base_schema) = match sdk_entry {
            Some(entry) => {
                let (r, u) = CompactResource::from_entry(entry, dict);
                (r, u)
            }
            None => (
                CompactResource {
                    attributes: Default::default(),
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                },
                CompactStr::Empty,
            ),
        };

        if self.is_noop() {
            let has_data = sdk_entry.is_some();
            return (has_data.then_some(base_res), base_schema);
        }

        // Index existing SDK attributes by key for O(1) lookup.
        let mut attr_idx: HashMap<String, usize> =
            HashMap::with_capacity(base_res.attributes.len() + self.attributes.len());
        for (i, a) in base_res.attributes.iter().enumerate() {
            attr_idx.insert(a.key.as_str().to_owned(), i);
        }

        // Collect all identifying keys owned by SDK entities so partial clobbering never happens.
        let mut sdk_entity_by_type: HashMap<String, usize> =
            HashMap::with_capacity(base_res.entity_refs.len());
        let mut protected_id_keys: HashSet<String> = HashSet::new();
        for (i, er) in base_res.entity_refs.iter().enumerate() {
            sdk_entity_by_type.insert(er.entity_type.as_str().to_owned(), i);
            for k in &er.id_keys {
                protected_id_keys.insert(k.as_str().to_owned());
            }
        }

        // 1. Merge Entities first (preserving Entity atomicity).
        match self.mode {
            ResourceMergeMode::FillMissing => {
                for ent in &self.entities {
                    if let Some(&existing_idx) = sdk_entity_by_type.get(ent.entity_type.as_str()) {
                        // SDK already owns this Entity type: NEVER touch `id_keys`;
                        // fill only missing `descriptive_attrs` and append to `description_keys`.
                        for attr in &ent.descriptive_attrs {
                            let k = attr.key.as_str();
                            if !attr_idx.contains_key(k) {
                                let idx = base_res.attributes.len();
                                base_res.attributes.push(attr.clone());
                                attr_idx.insert(k.to_owned(), idx);
                                let er = &mut base_res.entity_refs[existing_idx];
                                if !er.description_keys.iter().any(|dk| dk.as_str() == k) {
                                    er.description_keys.push(Arc::clone(&attr.key));
                                }
                            }
                        }
                    } else {
                        // Entity type absent from SDK: add atomically ONLY if none of its
                        // identifying keys conflict with a different SDK value.
                        let conflicts = ent.identifying_attrs.iter().any(|attr| {
                            attr_idx
                                .get(attr.key.as_str())
                                .is_some_and(|&i| base_res.attributes[i].value != attr.value)
                        });
                        if conflicts {
                            tracing::warn!(
                                entity_type = %ent.entity_type,
                                "skipping collector entity in fill_missing mode due to conflicting identifying attribute in SDK resource"
                            );
                            continue;
                        }
                        let mut id_keys = Vec::with_capacity(ent.identifying_attrs.len());
                        for attr in &ent.identifying_attrs {
                            let k = attr.key.as_str();
                            if !attr_idx.contains_key(k) {
                                let idx = base_res.attributes.len();
                                base_res.attributes.push(attr.clone());
                                attr_idx.insert(k.to_owned(), idx);
                            }
                            id_keys.push(Arc::clone(&attr.key));
                            protected_id_keys.insert(k.to_owned());
                        }
                        let mut description_keys = Vec::with_capacity(ent.descriptive_attrs.len());
                        for attr in &ent.descriptive_attrs {
                            let k = attr.key.as_str();
                            if !attr_idx.contains_key(k) {
                                let idx = base_res.attributes.len();
                                base_res.attributes.push(attr.clone());
                                attr_idx.insert(k.to_owned(), idx);
                                description_keys.push(Arc::clone(&attr.key));
                            }
                        }
                        let new_idx = base_res.entity_refs.len();
                        base_res.entity_refs.push(CompactEntityRef {
                            schema_url: ent.schema_url.clone(),
                            entity_type: Arc::clone(&ent.entity_type),
                            id_keys,
                            description_keys,
                        });
                        sdk_entity_by_type.insert(ent.entity_type.as_str().to_owned(), new_idx);
                    }
                }
            }
            ResourceMergeMode::Override => {
                // Track which SDK entity types were atomically replaced by collector entities.
                let mut replaced_types: HashSet<&str> = HashSet::new();
                for ent in &self.entities {
                    replaced_types.insert(ent.entity_type.as_str());
                }
                // Recompute protected_id_keys for UNREPLACED SDK entities only.
                protected_id_keys.clear();
                for er in &base_res.entity_refs {
                    if !replaced_types.contains(er.entity_type.as_str()) {
                        for k in &er.id_keys {
                            protected_id_keys.insert(k.as_str().to_owned());
                        }
                    }
                }

                for ent in &self.entities {
                    let mut id_keys = Vec::with_capacity(ent.identifying_attrs.len());
                    for attr in &ent.identifying_attrs {
                        let k = attr.key.as_str();
                        if let Some(&idx) = attr_idx.get(k) {
                            base_res.attributes[idx].value = attr.value.clone();
                        } else {
                            let idx = base_res.attributes.len();
                            base_res.attributes.push(attr.clone());
                            attr_idx.insert(k.to_owned(), idx);
                        }
                        id_keys.push(Arc::clone(&attr.key));
                        protected_id_keys.insert(k.to_owned());
                    }
                    let mut description_keys = Vec::with_capacity(ent.descriptive_attrs.len());
                    for attr in &ent.descriptive_attrs {
                        let k = attr.key.as_str();
                        if let Some(&idx) = attr_idx.get(k) {
                            base_res.attributes[idx].value = attr.value.clone();
                        } else {
                            let idx = base_res.attributes.len();
                            base_res.attributes.push(attr.clone());
                            attr_idx.insert(k.to_owned(), idx);
                        }
                        description_keys.push(Arc::clone(&attr.key));
                    }
                    let new_ref = CompactEntityRef {
                        schema_url: ent.schema_url.clone(),
                        entity_type: Arc::clone(&ent.entity_type),
                        id_keys,
                        description_keys,
                    };
                    if let Some(&existing_idx) = sdk_entity_by_type.get(ent.entity_type.as_str()) {
                        base_res.entity_refs[existing_idx] = new_ref;
                    } else {
                        let idx = base_res.entity_refs.len();
                        base_res.entity_refs.push(new_ref);
                        sdk_entity_by_type.insert(ent.entity_type.as_str().to_owned(), idx);
                    }
                }
            }
            ResourceMergeMode::SdkOnly => unreachable!(),
        }

        // 2. Merge plain resource attributes.
        for attr in &self.attributes {
            let k = attr.key.as_str();
            match self.mode {
                ResourceMergeMode::FillMissing => {
                    if !attr_idx.contains_key(k) {
                        let idx = base_res.attributes.len();
                        base_res.attributes.push(attr.clone());
                        attr_idx.insert(k.to_owned(), idx);
                    }
                }
                ResourceMergeMode::Override => {
                    // Never partially mutate an unreplaced SDK Entity's identifying attribute!
                    if protected_id_keys.contains(k) {
                        continue;
                    }
                    if let Some(&idx) = attr_idx.get(k) {
                        base_res.attributes[idx].value = attr.value.clone();
                    } else {
                        let idx = base_res.attributes.len();
                        base_res.attributes.push(attr.clone());
                        attr_idx.insert(k.to_owned(), idx);
                    }
                }
                ResourceMergeMode::SdkOnly => unreachable!(),
            }
        }

        // 3. Merge schema_url per OTel Resource Merge specification:
        //    - empty + non-empty => non-empty
        //    - equal => shared URL
        //    - both non-empty and unequal => empty + warning
        if !self.schema_url.is_empty() {
            if base_schema.is_empty() {
                base_schema = self.schema_url.clone();
            } else if base_schema.as_str() != self.schema_url.as_str() {
                tracing::warn!(
                    sdk_schema_url = %base_schema.as_str(),
                    config_schema_url = %self.schema_url.as_str(),
                    "conflicting non-empty Resource schema_url during merge; clearing merged schema_url per OTel Resource Merge specification"
                );
                base_schema = CompactStr::Empty;
            }
        }

        let has_any = sdk_entry.is_some()
            || !base_res.attributes.is_empty()
            || !base_res.entity_refs.is_empty();
        (has_any.then_some(base_res), base_schema)
    }

    /// Merges collector resource configuration with an SDK `ResourceEntry` directly into an
    /// OTLP protobuf `Resource` + `schema_url` (including `entity_refs`).
    pub fn merge_proto(
        &self,
        sdk_entry: Option<&ResourceEntry>,
        dict: &DictionaryReader,
    ) -> (Option<ProtoResource>, String) {
        let (res_opt, schema) = self.merge_compact(sdk_entry, dict);
        let proto = res_opt.map(|cr| ProtoResource {
            attributes: cr
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: cr.dropped_attributes_count,
            entity_refs: cr
                .entity_refs
                .into_iter()
                .map(|e| ProtoEntityRef {
                    schema_url: e.schema_url.into_string(),
                    r#type: e.entity_type.as_str().to_owned(),
                    id_keys: e
                        .id_keys
                        .into_iter()
                        .map(|k| k.as_str().to_owned())
                        .collect(),
                    description_keys: e
                        .description_keys
                        .into_iter()
                        .map(|k| k.as_str().to_owned())
                        .collect(),
                })
                .collect(),
        });
        (proto, schema.into_string())
    }
}

// ---------------------------------------------------------------------------
// Named Policies & File/Lane Policy Rules (`distribution.otlp_mmap`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LaneBackpressureMode {
    #[default]
    Drop,
    Shed,
    Block,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompiledLanePolicy {
    pub backpressure: LaneBackpressureMode,
    /// Queue fill percentage (`50..=95`) at which collector-side shedding activates in `Shed` mode.
    pub shed_watermark_pct: u8,
    /// Minimum log severity retained when shedding on the Logs lane (`1..=24`, default `13` = WARN).
    pub min_severity: u8,
    /// Deterministic `trace_id` keep fraction (`0.0..=1.0`, default `0.0`) when shedding on Traces.
    pub trace_sample_rate: f64,
}

impl Default for CompiledLanePolicy {
    fn default() -> Self {
        Self {
            backpressure: LaneBackpressureMode::Drop,
            shed_watermark_pct: 75,
            min_severity: 13,
            trace_sample_rate: 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HeaderPriorityPrecedence {
    /// Default: operator YAML policy takes precedence over SDK `HAS_FILE_PRIORITY` header hints.
    #[default]
    PolicyOverridesHeader,
    /// Allow SDK `HAS_FILE_PRIORITY` / `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` header hints to win.
    HeaderOverridesPolicy,
}

#[derive(Debug, Clone)]
pub struct CompiledNamedPolicy {
    pub name: String,
    pub priority: FilePriority,
    pub export_backpressure: ExportBackpressure,
    pub queue_cap: usize,
    pub priority_signals: PrioritySignals,
    pub metrics_lane: CompiledLanePolicy,
    pub traces_lane: CompiledLanePolicy,
    pub logs_lane: CompiledLanePolicy,
}

impl Default for CompiledNamedPolicy {
    fn default() -> Self {
        Self {
            name: "default".to_owned(),
            priority: FilePriority::Normal,
            export_backpressure: ExportBackpressure::Drop,
            queue_cap: DEFAULT_PER_FILE_EXPORT_QUEUE_CAP,
            priority_signals: PrioritySignals::default(),
            metrics_lane: CompiledLanePolicy::default(),
            traces_lane: CompiledLanePolicy::default(),
            logs_lane: CompiledLanePolicy::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledPolicyRule {
    pub file_starts_with: Option<String>,
    pub subdir_starts_with: Option<String>,
    pub file_glob: Option<GlobPattern>,
    pub file_regex: Option<Regex>,
    pub subdir_regex: Option<Regex>,
    pub service_name: Option<GlobPattern>,
    pub policy_name: String,
    pub header_priority_precedence: HeaderPriorityPrecedence,
}

impl CompiledPolicyRule {
    fn matches(&self, file_name: &str, subdir: &str, service_name: Option<&str>) -> bool {
        if let Some(ref prefix) = self.file_starts_with
            && !file_name.starts_with(prefix.as_str())
        {
            return false;
        }
        if let Some(ref prefix) = self.subdir_starts_with
            && !subdir.starts_with(prefix.as_str())
        {
            return false;
        }
        if let Some(ref glob) = self.file_glob
            && !glob.is_match(file_name)
        {
            return false;
        }
        if let Some(ref re) = self.file_regex
            && !re.is_match(file_name)
        {
            return false;
        }
        if let Some(ref re) = self.subdir_regex
            && !re.is_match(subdir)
        {
            return false;
        }
        if let Some(ref svc_pat) = self.service_name {
            match service_name {
                Some(svc) if svc_pat.is_match(svc) => {}
                _ => return false,
            }
        }
        true
    }
}

/// Resolved file-level & lane-level policy applied to one attached `.otlp` file.
#[derive(Debug, Clone)]
pub struct EffectiveFilePolicy {
    pub policy_name: String,
    pub priority: FilePriority,
    pub export_backpressure: ExportBackpressure,
    pub queue_cap: usize,
    pub priority_signals: PrioritySignals,
    pub metrics_lane: CompiledLanePolicy,
    pub traces_lane: CompiledLanePolicy,
    pub logs_lane: CompiledLanePolicy,
    pub header_priority_precedence: HeaderPriorityPrecedence,
}

impl EffectiveFilePolicy {
    /// Combines this resolved YAML policy with the `.otlp` file header's `HAS_FILE_PRIORITY`
    /// and `REQUEST_COLLECTOR_BACKPRESSURE_BLOCK` hints according to `header_priority_precedence`.
    pub fn apply_header_hints(
        &mut self,
        header_priority: FilePriority,
        header_requests_block: bool,
    ) {
        if self.header_priority_precedence == HeaderPriorityPrecedence::HeaderOverridesPolicy {
            if header_priority != FilePriority::Normal {
                self.priority = header_priority;
            }
            if header_requests_block {
                self.export_backpressure = ExportBackpressure::Block;
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompiledPolicyEngine {
    pub policies: BTreeMap<String, CompiledNamedPolicy>,
    pub default_policy_name: String,
    pub default_header_precedence: HeaderPriorityPrecedence,
    pub rules: Vec<CompiledPolicyRule>,
}

impl Default for CompiledPolicyEngine {
    fn default() -> Self {
        let mut policies = BTreeMap::new();
        policies.insert("default".to_owned(), CompiledNamedPolicy::default());
        Self {
            policies,
            default_policy_name: "default".to_owned(),
            default_header_precedence: HeaderPriorityPrecedence::HeaderOverridesPolicy,
            rules: Vec::new(),
        }
    }
}

impl CompiledPolicyEngine {
    /// Returns `true` if any policy rule matches on SDK `Resource` `service.name`.
    #[inline]
    pub fn has_service_name_rules(&self) -> bool {
        self.rules.iter().any(|r| r.service_name.is_some())
    }

    /// Resolves the effective policy for a discovered `.otlp` file by evaluating `policy_rules`
    /// top-to-bottom (first match wins) and falling back to `default_policy`.
    pub fn resolve(
        &self,
        file_name: &str,
        subdir: &str,
        service_name: Option<&str>,
    ) -> EffectiveFilePolicy {
        for rule in &self.rules {
            if rule.matches(file_name, subdir, service_name)
                && let Some(p) = self.policies.get(&rule.policy_name)
            {
                return EffectiveFilePolicy {
                    policy_name: p.name.clone(),
                    priority: p.priority,
                    export_backpressure: p.export_backpressure,
                    queue_cap: p.queue_cap,
                    priority_signals: p.priority_signals,
                    metrics_lane: p.metrics_lane,
                    traces_lane: p.traces_lane,
                    logs_lane: p.logs_lane,
                    header_priority_precedence: rule.header_priority_precedence,
                };
            }
        }
        let p = self
            .policies
            .get(&self.default_policy_name)
            .cloned()
            .unwrap_or_default();
        EffectiveFilePolicy {
            policy_name: p.name,
            priority: p.priority,
            export_backpressure: p.export_backpressure,
            queue_cap: p.queue_cap,
            priority_signals: p.priority_signals,
            metrics_lane: p.metrics_lane,
            traces_lane: p.traces_lane,
            logs_lane: p.logs_lane,
            header_priority_precedence: self.default_header_precedence,
        }
    }
}

// ---------------------------------------------------------------------------
// Schema -> Compiled CollectorConfig Validation & Compilation
// ---------------------------------------------------------------------------

/// Validates and compiles an `OtelConfigSchema` into a ready-to-run `CollectorConfig`.
pub fn compile_config(schema: schema::OtelConfigSchema) -> Result<CollectorConfig> {
    validate_file_format(&schema.file_format)?;
    let log_level = parse_log_level_node(schema.log_level.as_ref())?;

    let dist = schema
        .distribution
        .and_then(|d| d.otlp_mmap)
        .unwrap_or_default();
    let shared_sdk_config = dist.shared_sdk_config.unwrap_or(false);
    let allow_post_sampling = dist.allow_collector_post_sampling.unwrap_or(false);
    let oversized_bytes_policy = match dist
        .oversized_bytes_policy
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("redact") => OversizedBytesPolicy::Redact,
        Some("truncate") => OversizedBytesPolicy::Truncate,
        Some(other) => bail!(
            "invalid distribution.otlp_mmap.oversized_bytes_policy '{other}' (expected 'redact' or 'truncate')"
        ),
    };
    let shutdown_drain_grace = Duration::from_millis(dist.shutdown_drain_grace_ms.unwrap_or(0));

    let unknown_root_keys: Vec<&str> = schema
        .additional_properties
        .keys()
        .map(String::as_str)
        .filter(|k| !k.starts_with('.'))
        .collect();
    if !unknown_root_keys.is_empty() {
        if shared_sdk_config {
            tracing::warn!(
                keys = %unknown_root_keys.join(", "),
                "ignoring unknown top-level configuration key(s) under shared_sdk_config: true"
            );
        } else {
            bail!(
                "unknown top-level configuration key(s): {} (set distribution.otlp_mmap.shared_sdk_config: true when sharing SDK extensions)",
                unknown_root_keys.join(", ")
            );
        }
    }

    let admin_cfg = dist.admin.unwrap_or_default();
    let unified_admin_addr = parse_optional_socket_addr(admin_cfg.listen_addr.as_deref())
        .context("invalid distribution.otlp_mmap.admin.listen_addr")?;
    let health_addr = parse_optional_socket_addr(admin_cfg.health_addr.as_deref())
        .context("invalid distribution.otlp_mmap.admin.health_addr")?
        .or(unified_admin_addr);
    let metrics_addr = parse_optional_socket_addr(admin_cfg.metrics_addr.as_deref())
        .context("invalid distribution.otlp_mmap.admin.metrics_addr")?
        .or(unified_admin_addr);
    let liveness_timeout = admin_cfg
        .liveness_timeout_ms
        .map(|ms| Duration::from_millis(ms.max(50)))
        .unwrap_or(DEFAULT_LIVENESS_TIMEOUT);

    if schema.disabled == Some(true) {
        tracing::warn!("config sets disabled: true; collector will not ingest or export telemetry");
    }

    if !shared_sdk_config {
        if schema.propagator.is_some() {
            tracing::warn!(
                "top-level `propagator` is an in-process SDK setting and is ignored by otlp-mmap-collector (set distribution.otlp_mmap.shared_sdk_config: true to silence)"
            );
        }
        if schema.instrumentation_development.is_some() {
            tracing::warn!(
                "`instrumentation/development` is an in-process SDK setting and is ignored by otlp-mmap-collector (set distribution.otlp_mmap.shared_sdk_config: true to silence)"
            );
        }
        if schema
            .resource
            .as_ref()
            .is_some_and(|r| r.detection_development.is_some())
        {
            tracing::warn!(
                section = "resource.detection/development",
                "`resource.detection/development` configures process-local resource detectors that are not executed by otlp-mmap-collector (set distribution.otlp_mmap.shared_sdk_config: true when sharing this config with in-process SDKs)"
            );
        }
    }

    // Export defaults from `distribution.otlp_mmap.export`
    let exp_dist = dist.export.unwrap_or_default();
    let default_protocol = match exp_dist
        .default_protocol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("otlp") => ExportProtocol::Otlp,
        Some("otap") => ExportProtocol::Otap,
        Some(other) => bail!(
            "invalid distribution.otlp_mmap.export.default_protocol '{other}' (expected 'otlp' or 'otap')"
        ),
    };
    let default_otap_ipc = parse_ipc_compression(
        exp_dist.otap_ipc_compression.as_deref(),
        IpcCompression::Zstd,
    )?;
    let default_otap_grpc = parse_otlp_compression(
        exp_dist.otap_grpc_compression.as_deref(),
        OtlpCompression::Zstd,
    )?;
    let default_endpoint = exp_dist
        .default_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| "http://127.0.0.1:4317".to_owned());
    let default_tls = compile_grpc_tls(
        "distribution.otlp_mmap.export.default_tls",
        &default_endpoint,
        None,
        exp_dist.default_tls,
    )?;
    let default_headers = compile_headers(Vec::new(), exp_dist.default_headers_list)?;
    let default_auth = match exp_dist.default_auth {
        Some(a) => Some(compile_exporter_auth(
            "distribution.otlp_mmap.export.default_auth",
            a,
        )?),
        None => None,
    };
    validate_auth_header_conflict(
        "distribution.otlp_mmap.export",
        &default_headers,
        default_auth.as_ref(),
    )?;
    let default_otlp_compression = parse_otlp_compression(
        exp_dist.default_compression.as_deref(),
        OtlpCompression::None,
    )?;
    let default_exporter_spec = SignalExporterSpec {
        protocol: default_protocol,
        endpoint: default_endpoint,
        timeout: Duration::from_secs(10),
        otlp_compression: default_otlp_compression,
        otap_ipc_compression: default_otap_ipc,
        otap_grpc_compression: default_otap_grpc,
        headers: default_headers,
        tls: default_tls,
        auth: default_auth,
    };
    let export_concurrency = exp_dist
        .concurrency
        .map(u64_to_usize_clamped)
        .unwrap_or(1)
        .clamp(1, 16);
    let export_connections = exp_dist
        .connections
        .map(u64_to_usize_clamped)
        .unwrap_or(0)
        .min(16);
    let max_retries = exp_dist
        .max_retries
        .map(u64_to_usize_clamped)
        .unwrap_or(3)
        .min(32);
    let file_priority_scope = match exp_dist
        .file_priority_scope
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("pod") => FilePriorityScope::Pod,
        Some("global") => FilePriorityScope::Global,
        Some(other) => bail!(
            "invalid distribution.otlp_mmap.export.file_priority_scope '{other}' (expected 'pod' or 'global')"
        ),
    };

    // Global attribute limits
    let global_attr_limits = schema.attribute_limits.unwrap_or_default();
    let global_val_len = clamp_opt_limit(
        "attribute_limits.attribute_value_length_limit",
        global_attr_limits
            .attribute_value_length_limit
            .map(u64_to_usize_clamped),
        MAX_SAFE_ATTR_VALUE_BYTES,
    );
    let global_attr_count = clamp_limit(
        "attribute_limits.attribute_count_limit",
        global_attr_limits
            .attribute_count_limit
            .map(u64_to_usize_clamped)
            .unwrap_or(128),
        0,
        MAX_SAFE_ATTR_COUNT,
    );

    // Resource & Entities
    let resource_merge_mode = match dist
        .resource_merge_mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("fill_missing") => ResourceMergeMode::FillMissing,
        Some("override") => ResourceMergeMode::Override,
        Some("sdk_only") => ResourceMergeMode::SdkOnly,
        Some(other) => bail!(
            "invalid distribution.otlp_mmap.resource_merge_mode '{other}' (expected 'fill_missing', 'override', or 'sdk_only')"
        ),
    };
    let resource_merger = compile_resource_merger(schema.resource, resource_merge_mode)?;

    // Meter Provider (STRICT: at most 1 reader, only otlp_grpc or otap_grpc!)
    let mut metric_interval = Duration::from_millis(60_000);
    let mut metrics_exporter = default_exporter_spec.clone();
    let mut temporality_preference = TemporalityPreference::SdkDefault;
    let mut default_histogram_aggregation = DefaultHistogramAggregation::ExplicitBucketHistogram;
    let mut cardinality_limits = CardinalityLimits::default();
    let mut exemplar_filter = ExemplarFilter::TraceBased;
    let mut compiled_views = CompiledViewSet::default();

    if let Some(mp) = schema.meter_provider {
        if mp.readers.len() > 1 {
            bail!(
                "meter_provider.readers has {} readers, but at most 1 periodic reader is currently supported (multi-reader support is pending future work)",
                mp.readers.len()
            );
        }
        if let Some(reader_union) = mp.readers.into_iter().next() {
            if reader_union.pull.is_some() {
                bail!(
                    "unsupported meter_provider reader type(s): pull (only `periodic` with `otlp_grpc` or `otap_grpc` exporter is supported)"
                );
            }
            let periodic = reader_union.periodic.ok_or_else(|| {
                anyhow::anyhow!(
                    "meter_provider.readers[0] must specify a `periodic` reader with `otlp_grpc` or `otap_grpc` exporter"
                )
            })?;
            metric_interval = Duration::from_millis(periodic.interval.unwrap_or(60_000).max(10));
            let reader_timeout = periodic
                .timeout
                .map(|ms| Duration::from_millis(ms.max(100)));
            if let Some(cl) = periodic.cardinality_limits {
                cardinality_limits = compile_cardinality_limits(cl);
            }
            if let Some(exporter_union) = periodic.exporter {
                let (spec, temp_pref, hist_pref) = compile_push_metric_exporter(
                    "meter_provider.readers[0].periodic.exporter",
                    exporter_union,
                    default_exporter_spec.auth.as_ref(),
                    default_otap_ipc,
                    default_otap_grpc,
                    reader_timeout,
                )?;
                metrics_exporter = spec;
                if let Some(tp) = temp_pref {
                    temporality_preference = tp;
                }
                if let Some(hp) = hist_pref {
                    default_histogram_aggregation = hp;
                }
            } else {
                let mut spec = default_exporter_spec.clone();
                if let Some(to) = reader_timeout {
                    spec.timeout = to;
                }
                metrics_exporter = spec;
            }
        }

        if let Some(ef) = mp.exemplar_filter {
            exemplar_filter = match ef {
                schema::ExemplarFilter::TraceBased => ExemplarFilter::TraceBased,
                schema::ExemplarFilter::AlwaysOn => ExemplarFilter::AlwaysOn,
                schema::ExemplarFilter::AlwaysOff => ExemplarFilter::AlwaysOff,
            };
        }

        compiled_views = compile_views(mp.views)?;
    }

    // Tracer Provider
    let mut trace_limits = SpanLimits {
        attribute_value_length_limit: global_val_len,
        attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
        oversized_bytes_policy,
        attribute_count_limit: global_attr_count,
        ..SpanLimits::default()
    };
    let mut trace_sampler = TraceSamplerPolicy::AlwaysOn;
    let mut trace_flush_interval = Duration::from_millis(1000);
    let mut max_completed_spans = crate::traces::DEFAULT_MAX_COMPLETED_SPANS;
    let mut trace_max_queue_size: Option<usize> = None;
    let mut traces_exporter = default_exporter_spec.clone();

    if let Some(tp) = schema.tracer_provider {
        if let Some(lim) = tp.limits {
            trace_limits = SpanLimits {
                attribute_value_length_limit: clamp_opt_limit(
                    "tracer_provider.limits.attribute_value_length_limit",
                    lim.attribute_value_length_limit
                        .map(u64_to_usize_clamped)
                        .or(global_val_len),
                    MAX_SAFE_ATTR_VALUE_BYTES,
                ),
                attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
                oversized_bytes_policy,
                attribute_count_limit: clamp_limit(
                    "tracer_provider.limits.attribute_count_limit",
                    lim.attribute_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(global_attr_count),
                    0,
                    MAX_SAFE_ATTR_COUNT,
                ),
                event_count_limit: clamp_limit(
                    "tracer_provider.limits.event_count_limit",
                    lim.event_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(128),
                    0,
                    MAX_SAFE_EVENTS_PER_SPAN,
                ),
                link_count_limit: clamp_limit(
                    "tracer_provider.limits.link_count_limit",
                    lim.link_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(128),
                    0,
                    MAX_SAFE_LINKS_PER_SPAN,
                ),
                event_attribute_count_limit: clamp_limit(
                    "tracer_provider.limits.event_attribute_count_limit",
                    lim.event_attribute_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(128),
                    0,
                    MAX_SAFE_ATTR_COUNT,
                ),
                link_attribute_count_limit: clamp_limit(
                    "tracer_provider.limits.link_attribute_count_limit",
                    lim.link_attribute_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(128),
                    0,
                    MAX_SAFE_ATTR_COUNT,
                ),
            };
        }
        if let Some(sampler) = tp.sampler {
            trace_sampler = compile_sampler(sampler, shared_sdk_config, allow_post_sampling)?;
        }
        if tp.processors.len() > 1 {
            bail!(
                "tracer_provider.processors has {} processors; at most 1 processor is currently supported",
                tp.processors.len()
            );
        }
        if let Some(proc_union) = tp.processors.into_iter().next() {
            let (flush_iv, batch_sz, queue_sz, exp) = compile_span_processor(
                "tracer_provider.processors[0]",
                proc_union,
                Duration::from_millis(5000),
                crate::traces::DEFAULT_MAX_COMPLETED_SPANS,
                &default_exporter_spec,
                default_otap_ipc,
                default_otap_grpc,
            )?;
            trace_flush_interval = flush_iv;
            max_completed_spans = batch_sz;
            trace_max_queue_size = queue_sz;
            traces_exporter = exp;
        }
    }

    // Logger Provider
    let mut log_limits = LogLimits {
        attribute_value_length_limit: global_val_len,
        attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
        oversized_bytes_policy,
        attribute_count_limit: global_attr_count,
    };
    let mut logger_configurator = CompiledLoggerConfigurator::default();
    let mut log_flush_interval = Duration::from_millis(1000);
    let mut max_log_batch_size = 2048usize;
    let mut log_max_queue_size: Option<usize> = None;
    let mut logs_exporter = default_exporter_spec.clone();

    if let Some(lp) = schema.logger_provider {
        if let Some(lim) = lp.limits {
            log_limits = LogLimits {
                attribute_value_length_limit: clamp_opt_limit(
                    "logger_provider.limits.attribute_value_length_limit",
                    lim.attribute_value_length_limit
                        .map(u64_to_usize_clamped)
                        .or(global_val_len),
                    MAX_SAFE_ATTR_VALUE_BYTES,
                ),
                attribute_value_depth_limit: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
                oversized_bytes_policy,
                attribute_count_limit: clamp_limit(
                    "logger_provider.limits.attribute_count_limit",
                    lim.attribute_count_limit
                        .map(u64_to_usize_clamped)
                        .unwrap_or(global_attr_count),
                    0,
                    MAX_SAFE_ATTR_COUNT,
                ),
            };
        }
        match (lp.logger_configurator, lp.logger_configurator_development) {
            (Some(_), Some(_)) => {
                bail!(
                    "logger_provider cannot specify both `logger_configurator` and `logger_configurator/development`; specify only one"
                );
            }
            (Some(lc), None) | (None, Some(lc)) => {
                logger_configurator = compile_logger_configurator(lc)?;
            }
            (None, None) => {}
        }
        if lp.processors.len() > 1 {
            bail!(
                "logger_provider.processors has {} processors; at most 1 processor is currently supported",
                lp.processors.len()
            );
        }
        if let Some(proc_union) = lp.processors.into_iter().next() {
            let (flush_iv, batch_sz, queue_sz, exp) = compile_log_processor(
                "logger_provider.processors[0]",
                proc_union,
                Duration::from_millis(1000),
                2048,
                &default_exporter_spec,
                default_otap_ipc,
                default_otap_grpc,
            )?;
            log_flush_interval = flush_iv;
            max_log_batch_size = batch_sz;
            log_max_queue_size = queue_sz;
            logs_exporter = exp;
        }
    }

    // Input + Named Policies + Policy Rules
    let input = dist.input.unwrap_or_default();
    let mmap_file = input
        .file
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let mmap_dir = if mmap_file.is_some() {
        None
    } else {
        Some(
            input
                .dir
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/otlp/export")),
        )
    };
    let watch_subdirs = input.watch_subdirs.unwrap_or(false);
    let max_files_per_subdir = input
        .max_files_per_subdir
        .map(u64_to_usize_clamped)
        .unwrap_or(DEFAULT_MAX_FILES_PER_SUBDIR)
        .clamp(1, 64);
    let max_active_files = clamp_limit(
        "distribution.otlp_mmap.input.max_active_files",
        input
            .max_active_files
            .map(u64_to_usize_clamped)
            .unwrap_or(DEFAULT_MAX_ACTIVE_FILES),
        1,
        MAX_SAFE_ACTIVE_FILES,
    );
    let enable_sigbus_guard = input.sigbus_guard.unwrap_or(true);
    let max_inflight_spans = input
        .max_inflight_spans
        .map(u64_to_usize_clamped)
        .unwrap_or(16_384)
        .clamp(64, 262_144);
    let span_stale_timeout =
        Duration::from_millis(input.span_stale_timeout_ms.unwrap_or(60_000).max(1000));

    let default_queue_cap = match (trace_max_queue_size, log_max_queue_size) {
        (Some(a), Some(b)) => a.max(b),
        (Some(a), None) | (None, Some(a)) => a,
        (None, None) => DEFAULT_PER_FILE_EXPORT_QUEUE_CAP,
    };
    let policy_engine = compile_policy_engine(
        dist.policies,
        input.default_policy,
        input.policy_rules,
        default_queue_cap,
    )?;
    let default_policy = policy_engine.resolve("", "", None);

    Ok(CollectorConfig {
        mmap_file,
        mmap_dir,
        watch_subdirs,
        max_files_per_subdir,
        otlp_endpoint: metrics_exporter.endpoint.clone(),
        export_protocol: metrics_exporter.protocol,
        otlp_compression: metrics_exporter.otlp_compression,
        otap_ipc_compression: metrics_exporter.otap_ipc_compression,
        otap_grpc_compression: metrics_exporter.otap_grpc_compression,
        metrics_exporter,
        traces_exporter,
        logs_exporter,
        flush_interval: trace_flush_interval.min(log_flush_interval),
        trace_flush_interval,
        log_flush_interval,
        metric_interval,
        max_log_batch_size,
        max_completed_spans,
        max_inflight_spans,
        span_stale_timeout,
        max_retries,
        max_active_files,
        export_concurrency,
        export_connections,
        per_file_export_queue_cap: default_policy.queue_cap,
        export_backpressure: default_policy.export_backpressure,
        priority_signals: default_policy.priority_signals,
        file_priority_scope,
        enable_sigbus_guard,
        shutdown_drain_grace,
        health_addr,
        metrics_addr,
        liveness_timeout,
        disabled: schema.disabled.unwrap_or(false),
        log_level,
        resource_merger: Arc::new(resource_merger),
        views: Arc::new(compiled_views),
        exemplar_filter,
        temporality_preference,
        default_histogram_aggregation,
        cardinality_limits,
        trace_limits,
        trace_sampler,
        log_limits,
        logger_configurator: Arc::new(logger_configurator),
        policy_engine: Arc::new(policy_engine),
    })
}

// ---------------------------------------------------------------------------
// Compilation Helpers
// ---------------------------------------------------------------------------

fn validate_file_format(raw: &str) -> Result<()> {
    let trimmed = raw.trim();
    let major = trimmed
        .split('.')
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "invalid `file_format` '{trimmed}': expected OpenTelemetry Declarative Configuration version '1.0' (major version 1)"
            )
        })?;
    if major != 1 {
        bail!(
            "unsupported `file_format` '{trimmed}': only major version 1 (e.g. '1.0') is supported"
        );
    }
    if trimmed != "1.0" && trimmed != "1.0.0" {
        tracing::warn!(
            file_format = trimmed,
            "loading OpenTelemetry Declarative Configuration minor revision {trimmed} with 1.0 schema"
        );
    }
    Ok(())
}

fn clamp_limit(name: &str, val: usize, min: usize, max: usize) -> usize {
    if val < min {
        tracing::warn!(
            field = name,
            configured = val,
            clamped = min,
            "limit below minimum; clamping"
        );
        min
    } else if val > max {
        tracing::warn!(
            field = name,
            configured = val,
            clamped = max,
            "limit exceeds collector safety ceiling; clamping"
        );
        max
    } else {
        val
    }
}

#[inline]
fn u64_to_usize_clamped(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn parse_log_level_node(raw: Option<&YamlNode>) -> Result<Option<String>> {
    match raw {
        None | Some(YamlNode::Null) => Ok(None),
        // YAML 1.1 parsers decode unquoted `off` / `OFF` as boolean `false`.
        Some(YamlNode::Bool(false)) => Ok(Some("off".to_owned())),
        Some(YamlNode::Str(s)) => parse_log_level(Some(s.as_str())),
        Some(other) => bail!(
            "invalid root `log_level` '{other:?}' (expected 'trace', 'debug', 'info', 'warn', 'error', or 'off')"
        ),
    }
}

fn parse_log_level(raw: Option<&str>) -> Result<Option<String>> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "trace" | "debug" | "info" | "warn" | "error" | "off" => Ok(Some(lower)),
        // YAML 1.1 parsers decode unquoted `off` / `OFF` as boolean `false`, which
        // `YamlNodeDeserializer::deserialize_string` renders as `"false"`.
        "false" => Ok(Some("off".to_owned())),
        _ => bail!(
            "invalid root `log_level` '{trimmed}' (expected 'trace', 'debug', 'info', 'warn', 'error', or 'off')"
        ),
    }
}

fn clamp_opt_limit(name: &str, val: Option<usize>, max: usize) -> Option<usize> {
    val.map(|v| clamp_limit(name, v, 0, max))
}

fn parse_otlp_compression(raw: Option<&str>, default: OtlpCompression) -> Result<OtlpCompression> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(default),
        Some("none") => Ok(OtlpCompression::None),
        Some("gzip") => Ok(OtlpCompression::Gzip),
        Some("zstd") => Ok(OtlpCompression::Zstd),
        Some(other) => bail!("invalid compression '{other}' (expected 'none', 'gzip', or 'zstd')"),
    }
}

fn parse_ipc_compression(raw: Option<&str>, default: IpcCompression) -> Result<IpcCompression> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(default),
        Some("zstd") => Ok(IpcCompression::Zstd),
        Some("lz4") => Ok(IpcCompression::Lz4),
        Some("none") => Ok(IpcCompression::None),
        Some(other) => {
            bail!("invalid OTAP IPC compression '{other}' (expected 'zstd', 'lz4', or 'none')")
        }
    }
}

fn compile_temporality_preference(
    pref: Option<schema::ExporterTemporalityPreference>,
) -> Option<TemporalityPreference> {
    pref.map(|p| match p {
        schema::ExporterTemporalityPreference::Cumulative => TemporalityPreference::Cumulative,
        schema::ExporterTemporalityPreference::Delta => TemporalityPreference::Delta,
        schema::ExporterTemporalityPreference::LowMemory => TemporalityPreference::LowMemory,
    })
}

fn compile_default_histogram_agg(
    pref: Option<schema::ExporterDefaultHistogramAggregation>,
) -> Option<DefaultHistogramAggregation> {
    pref.map(|p| match p {
        schema::ExporterDefaultHistogramAggregation::ExplicitBucketHistogram => {
            DefaultHistogramAggregation::ExplicitBucketHistogram
        }
        schema::ExporterDefaultHistogramAggregation::Base2ExponentialBucketHistogram => {
            DefaultHistogramAggregation::Base2ExponentialBucketHistogram
        }
    })
}

fn compile_headers(
    entries: Vec<schema::NameStringValuePair>,
    headers_list: Option<String>,
) -> Result<RedactedHeaders> {
    let mut pairs: Vec<(String, String)> = Vec::new();
    if let Some(list) = headers_list
        && !list.trim().is_empty()
    {
        pairs.extend(crate::transport::parse_otel_header_pairs(&list)?);
    }
    // `headers` list has higher precedence than `headers_list` (validated last-one-wins).
    for h in entries {
        let val = h.value.unwrap_or_default();
        pairs.push((h.name, val));
    }
    crate::transport::validate_redacted_headers(pairs)
}

fn compile_grpc_tls(
    path: &str,
    endpoint: &str,
    top_level_insecure: Option<bool>,
    tls: Option<schema::GrpcTls>,
) -> Result<GrpcTlsConfig> {
    let tls = tls.unwrap_or_default();
    if let (Some(top), Some(nested)) = (top_level_insecure, tls.insecure)
        && top != nested
    {
        bail!("{path}: conflicting `insecure: {top}` and `tls.insecure: {nested}`");
    }
    let insecure = tls.insecure.or(top_level_insecure);
    let trim_opt = |v: Option<String>| -> Option<String> {
        v.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
    };
    let ca_file = trim_opt(tls.ca_file);
    let cert_file = trim_opt(tls.cert_file);
    let key_file = trim_opt(tls.key_file);
    let server_name = trim_opt(tls.server_name);

    if cert_file.is_some() != key_file.is_some() {
        bail!(
            "{path}.tls: `cert_file` and `key_file` must both be specified together for client mTLS"
        );
    }

    let cfg = GrpcTlsConfig {
        insecure,
        ca_file: ca_file.map(PathBuf::from),
        cert_file: cert_file.map(PathBuf::from),
        key_file: key_file.map(PathBuf::from),
        server_name,
    };

    let ep_trimmed = endpoint.trim();
    if let Some((scheme, _)) = ep_trimmed.split_once("://") {
        let scheme_lc = scheme.to_ascii_lowercase();
        if scheme_lc != "http" && scheme_lc != "https" {
            bail!(
                "{path}: unsupported endpoint scheme '{scheme}' in '{endpoint}' (expected 'http://' or 'https://')"
            );
        }
    }

    let ep_lc = ep_trimmed.to_ascii_lowercase();
    let is_https = ep_lc.starts_with("https://");
    let is_http = ep_lc.starts_with("http://");
    let has_tls_options = cfg.has_tls_options();

    if insecure == Some(true) {
        if is_https {
            bail!("{path}: `tls.insecure: true` conflicts with `https://` endpoint '{endpoint}'");
        }
        if has_tls_options {
            bail!(
                "{path}.tls: `insecure: true` cannot be combined with `ca_file`, `cert_file`, `key_file`, or `server_name`"
            );
        }
    }
    if insecure == Some(false) && is_http {
        bail!(
            "{path}: `tls.insecure: false` conflicts with plaintext `http://` endpoint '{endpoint}'; use an `https://` endpoint or set `tls.insecure: true`"
        );
    }
    if is_http && has_tls_options {
        bail!(
            "{path}: TLS options (`ca_file`, `cert_file`, `key_file`, `server_name`) require an `https://` endpoint, got '{endpoint}'"
        );
    }

    Ok(cfg)
}

fn validate_sts_endpoint_url(
    field_path: &str,
    raw_url: &str,
    tls: &GrpcTlsConfig,
) -> Result<String> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        bail!("{field_path}: URL must not be empty");
    }
    let parsed = url::Url::parse(trimmed)
        .with_context(|| format!("{field_path}: invalid URL {trimmed:?}"))?;
    let scheme = parsed.scheme();
    if scheme != "https" && scheme != "http" {
        bail!(
            "{field_path}: unsupported URL scheme {scheme:?} in {trimmed:?} (expected \"https\" or explicit insecure \"http\")"
        );
    }
    if parsed.host_str().is_none() {
        bail!("{field_path}: URL {trimmed:?} must include a host");
    }
    if scheme == "http" && tls.insecure != Some(true) {
        bail!(
            "{field_path}: plaintext http:// URL {trimmed:?} is rejected by default; use https:// or set `tls.insecure: true` explicitly"
        );
    }
    if scheme == "https" && tls.insecure == Some(true) {
        bail!("{field_path}: `tls.insecure: true` conflicts with https:// URL {trimmed:?}");
    }
    Ok(trimmed.to_owned())
}

fn compile_exporter_auth(
    path: &str,
    auth: schema::OtlpMmapExporterAuth,
) -> Result<ExporterAuthConfig> {
    match (auth.bearer_token_file, auth.sts) {
        (Some(_), Some(_)) => {
            bail!("{path}: specify either `bearer_token_file` or `sts`, not both");
        }
        (None, None) => {
            bail!(
                "{path}: must specify a supported authentication mechanism (`bearer_token_file` or `sts`)"
            );
        }
        (Some(btf), None) => {
            let token_path = btf.path.trim();
            if token_path.is_empty() {
                bail!("{path}.bearer_token_file.path: path must not be empty");
            }
            let header = match btf.header.as_deref() {
                Some(raw) => crate::auth::validate_auth_header_name(
                    raw,
                    &format!("{path}.bearer_token_file.header"),
                )?,
                None => "authorization".to_owned(),
            };
            let scheme = crate::auth::validate_auth_scheme(
                btf.scheme,
                &format!("{path}.bearer_token_file.scheme"),
            )?;
            let refresh_ms = btf
                .refresh_interval_ms
                .unwrap_or(crate::auth::DEFAULT_BEARER_REFRESH_INTERVAL.as_millis() as u64);
            if refresh_ms < crate::auth::MIN_BEARER_REFRESH_INTERVAL.as_millis() as u64 {
                bail!(
                    "{path}.bearer_token_file.refresh_interval_ms: must be at least {} ms, got {refresh_ms}",
                    crate::auth::MIN_BEARER_REFRESH_INTERVAL.as_millis()
                );
            }
            Ok(ExporterAuthConfig::BearerTokenFile(
                BearerTokenFileAuthConfig {
                    path: PathBuf::from(token_path),
                    scheme,
                    header,
                    refresh_interval: Duration::from_millis(refresh_ms),
                },
            ))
        }
        (None, Some(sts)) => {
            let trim_opt = |v: Option<String>| -> Option<String> {
                v.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
            };
            let token_url_raw = sts.token_url.trim().to_owned();
            let tls = compile_grpc_tls(&format!("{path}.sts"), &token_url_raw, None, sts.tls)?;
            let token_url =
                validate_sts_endpoint_url(&format!("{path}.sts.token_url"), &token_url_raw, &tls)?;
            let impersonation_url = match trim_opt(sts.impersonation_url) {
                Some(raw) => Some(validate_sts_endpoint_url(
                    &format!("{path}.sts.impersonation_url"),
                    &raw,
                    &tls,
                )?),
                None => None,
            };

            let grant_type = match trim_opt(sts.grant_type).as_deref() {
                None | Some("urn:ietf:params:oauth:grant-type:token-exchange") => {
                    StsGrantType::TokenExchange
                }
                Some("client_credentials") => StsGrantType::ClientCredentials,
                Some(other) => bail!(
                    "{path}.sts.grant_type: unsupported grant_type {other:?} (expected \"urn:ietf:params:oauth:grant-type:token-exchange\" or \"client_credentials\")"
                ),
            };

            let subject_token_file = trim_opt(sts.subject_token_file).map(PathBuf::from);
            let client_secret_file = trim_opt(sts.client_secret_file).map(PathBuf::from);
            let client_assertion_file = trim_opt(sts.client_assertion_file).map(PathBuf::from);

            if client_secret_file.is_some() && client_assertion_file.is_some() {
                bail!(
                    "{path}.sts: `client_secret_file` and `client_assertion_file` are mutually exclusive"
                );
            }

            match grant_type {
                StsGrantType::TokenExchange => {
                    if subject_token_file.is_none() {
                        bail!(
                            "{path}.sts.subject_token_file: required for RFC 8693 token-exchange grant_type"
                        );
                    }
                }
                StsGrantType::ClientCredentials => {
                    if client_secret_file.is_none()
                        && client_assertion_file.is_none()
                        && !tls.is_mtls()
                    {
                        bail!(
                            "{path}.sts: `client_credentials` grant_type requires `client_secret_file`, `client_assertion_file`, or mTLS (`tls.cert_file` + `tls.key_file`)"
                        );
                    }
                }
            }

            let subject_token_type = trim_opt(sts.subject_token_type)
                .unwrap_or_else(|| "urn:ietf:params:oauth:token-type:jwt".to_owned());
            let client_assertion_type = if client_assertion_file.is_some() {
                Some(trim_opt(sts.client_assertion_type).unwrap_or_else(|| {
                    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".to_owned()
                }))
            } else {
                trim_opt(sts.client_assertion_type)
            };

            let header = match sts.header.as_deref() {
                Some(raw) => {
                    crate::auth::validate_auth_header_name(raw, &format!("{path}.sts.header"))?
                }
                None => "authorization".to_owned(),
            };
            let scheme =
                crate::auth::validate_auth_scheme(sts.scheme, &format!("{path}.sts.scheme"))?;

            let timeout_ms = sts.timeout_ms.unwrap_or(10_000);
            if timeout_ms < 100 {
                bail!("{path}.sts.timeout_ms: must be at least 100 ms, got {timeout_ms}");
            }
            let timeout = Duration::from_millis(timeout_ms.min(120_000));
            let refresh_margin =
                Duration::from_secs(sts.refresh_margin_secs.unwrap_or(60).min(86_400));

            Ok(ExporterAuthConfig::Sts(Box::new(StsAuthConfig {
                token_url,
                grant_type,
                subject_token_file,
                subject_token_type,
                requested_token_type: trim_opt(sts.requested_token_type),
                audience: trim_opt(sts.audience),
                scope: trim_opt(sts.scope),
                resource: trim_opt(sts.resource),
                client_id: trim_opt(sts.client_id),
                client_secret_file,
                client_assertion_file,
                client_assertion_type,
                impersonation_url,
                tls,
                scheme,
                header,
                timeout,
                refresh_margin,
            })))
        }
    }
}

fn validate_auth_header_conflict(
    path: &str,
    headers: &RedactedHeaders,
    auth: Option<&ExporterAuthConfig>,
) -> Result<()> {
    let Some(auth) = auth else {
        return Ok(());
    };
    let target = auth.header_name();
    if headers.entries().iter().any(|(k, _)| k == target) {
        bail!(
            "{path}: conflicting authentication configuration: static header {target:?} in `headers`/`headers_list` cannot be combined with dynamic `auth` targeting the same header"
        );
    }
    Ok(())
}

struct OtlpGrpcCommon {
    endpoint: Option<String>,
    insecure: Option<bool>,
    tls: Option<schema::GrpcTls>,
    auth: Option<schema::OtlpMmapExporterAuth>,
    timeout: Option<u64>,
    compression: Option<String>,
    headers: Vec<schema::NameStringValuePair>,
    headers_list: Option<String>,
}

fn compile_otlp_grpc_parts(
    path: &str,
    otlp: OtlpGrpcCommon,
    default_auth: Option<&ExporterAuthConfig>,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
    fallback_timeout: Option<Duration>,
) -> Result<SignalExporterSpec> {
    let endpoint = otlp
        .endpoint
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "http://127.0.0.1:4317".to_owned());
    let tls = compile_grpc_tls(
        &format!("{path}.otlp_grpc"),
        &endpoint,
        otlp.insecure,
        otlp.tls,
    )?;
    let timeout = otlp
        .timeout
        .map(|ms| Duration::from_millis(ms.max(100)))
        .or(fallback_timeout)
        .unwrap_or_else(|| Duration::from_secs(10));
    let compression = parse_otlp_compression(otlp.compression.as_deref(), OtlpCompression::None)?;
    let headers = compile_headers(otlp.headers, otlp.headers_list)?;
    let auth = match otlp.auth {
        Some(a) => Some(compile_exporter_auth(&format!("{path}.otlp_grpc.auth"), a)?),
        None => default_auth.cloned(),
    };
    validate_auth_header_conflict(&format!("{path}.otlp_grpc"), &headers, auth.as_ref())?;
    Ok(SignalExporterSpec {
        protocol: ExportProtocol::Otlp,
        endpoint,
        timeout,
        otlp_compression: compression,
        otap_ipc_compression: default_otap_ipc,
        otap_grpc_compression: default_otap_grpc,
        headers,
        tls,
        auth,
    })
}

struct OtapGrpcCommon {
    endpoint: Option<String>,
    ipc_compression: Option<String>,
    grpc_compression: Option<String>,
    timeout: Option<u64>,
    headers: Vec<schema::NameStringValuePair>,
    headers_list: Option<String>,
    tls: Option<schema::GrpcTls>,
    auth: Option<schema::OtlpMmapExporterAuth>,
}

fn compile_otap_grpc_parts(
    path: &str,
    otap: OtapGrpcCommon,
    default_auth: Option<&ExporterAuthConfig>,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
    fallback_timeout: Option<Duration>,
) -> Result<SignalExporterSpec> {
    let endpoint = otap
        .endpoint
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "http://127.0.0.1:4317".to_owned());
    let tls = compile_grpc_tls(&format!("{path}.otap_grpc"), &endpoint, None, otap.tls)?;
    let timeout = otap
        .timeout
        .map(|ms| Duration::from_millis(ms.max(100)))
        .or(fallback_timeout)
        .unwrap_or_else(|| Duration::from_secs(10));
    let ipc_compression = parse_ipc_compression(otap.ipc_compression.as_deref(), default_otap_ipc)?;
    let grpc_compression =
        parse_otlp_compression(otap.grpc_compression.as_deref(), default_otap_grpc)?;
    let headers = compile_headers(otap.headers, otap.headers_list)?;
    let auth = match otap.auth {
        Some(a) => Some(compile_exporter_auth(&format!("{path}.otap_grpc.auth"), a)?),
        None => default_auth.cloned(),
    };
    validate_auth_header_conflict(&format!("{path}.otap_grpc"), &headers, auth.as_ref())?;
    Ok(SignalExporterSpec {
        protocol: ExportProtocol::Otap,
        endpoint,
        timeout,
        otlp_compression: OtlpCompression::None,
        otap_ipc_compression: ipc_compression,
        otap_grpc_compression: grpc_compression,
        headers,
        tls,
        auth,
    })
}

fn reject_unsupported_exporters(
    path: &str,
    has_otlp_http: bool,
    has_console: bool,
    has_otlp_file: bool,
    remaining: &BTreeMap<String, YamlNode>,
) -> Result<()> {
    let mut unsupported: Vec<&str> = Vec::new();
    if has_otlp_http {
        unsupported.push("otlp_http");
    }
    if has_console {
        unsupported.push("console");
    }
    if has_otlp_file {
        unsupported.push("otlp_file/development");
    }
    for k in remaining.keys() {
        unsupported.push(k.as_str());
    }
    if !unsupported.is_empty() {
        bail!(
            "{path}: unsupported exporter type(s): {} (only `otlp_grpc` and `otap_grpc` are supported)",
            unsupported.join(", ")
        );
    }
    Ok(())
}

fn compile_push_metric_exporter(
    path: &str,
    union: schema::PushMetricExporter,
    default_auth: Option<&ExporterAuthConfig>,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
    fallback_timeout: Option<Duration>,
) -> Result<(
    SignalExporterSpec,
    Option<TemporalityPreference>,
    Option<DefaultHistogramAggregation>,
)> {
    reject_unsupported_exporters(
        path,
        union.otlp_http.is_some(),
        union.console.is_some(),
        union.otlp_file_development.is_some(),
        &union.additional_properties,
    )?;
    match (union.otlp_grpc, union.otap_grpc) {
        (Some(_), Some(_)) => bail!("{path}: specify either `otlp_grpc` or `otap_grpc`, not both"),
        (None, None) => bail!("{path}: must specify either `otlp_grpc` or `otap_grpc`"),
        (Some(otlp), None) => {
            let temp = compile_temporality_preference(otlp.temporality_preference);
            let hist = compile_default_histogram_agg(otlp.default_histogram_aggregation);
            let spec = compile_otlp_grpc_parts(
                path,
                OtlpGrpcCommon {
                    endpoint: otlp.endpoint,
                    insecure: otlp.insecure,
                    tls: otlp.tls,
                    auth: otlp.auth,
                    timeout: otlp.timeout,
                    compression: otlp.compression,
                    headers: otlp.headers,
                    headers_list: otlp.headers_list,
                },
                default_auth,
                default_otap_ipc,
                default_otap_grpc,
                fallback_timeout,
            )?;
            Ok((spec, temp, hist))
        }
        (None, Some(otap)) => {
            let temp = compile_temporality_preference(otap.temporality_preference);
            let hist = compile_default_histogram_agg(otap.default_histogram_aggregation);
            let spec = compile_otap_grpc_parts(
                path,
                OtapGrpcCommon {
                    endpoint: otap.endpoint,
                    ipc_compression: otap.ipc_compression,
                    grpc_compression: otap.grpc_compression,
                    timeout: otap.timeout,
                    headers: otap.headers,
                    headers_list: otap.headers_list,
                    tls: otap.tls,
                    auth: otap.auth,
                },
                default_auth,
                default_otap_ipc,
                default_otap_grpc,
                fallback_timeout,
            )?;
            Ok((spec, temp, hist))
        }
    }
}

struct SignalExporterParts {
    otlp_grpc: Option<schema::OtlpGrpcExporter>,
    otap_grpc: Option<schema::OtapGrpcExporter>,
    has_otlp_http: bool,
    has_console: bool,
    has_otlp_file: bool,
    additional_properties: BTreeMap<String, YamlNode>,
}

fn compile_signal_exporter(
    path: &str,
    parts: SignalExporterParts,
    default_auth: Option<&ExporterAuthConfig>,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
    fallback_timeout: Option<Duration>,
) -> Result<SignalExporterSpec> {
    reject_unsupported_exporters(
        path,
        parts.has_otlp_http,
        parts.has_console,
        parts.has_otlp_file,
        &parts.additional_properties,
    )?;
    match (parts.otlp_grpc, parts.otap_grpc) {
        (Some(_), Some(_)) => bail!("{path}: specify either `otlp_grpc` or `otap_grpc`, not both"),
        (None, None) => bail!("{path}: must specify either `otlp_grpc` or `otap_grpc`"),
        (Some(otlp), None) => compile_otlp_grpc_parts(
            path,
            OtlpGrpcCommon {
                endpoint: otlp.endpoint,
                insecure: otlp.insecure,
                tls: otlp.tls,
                auth: otlp.auth,
                timeout: otlp.timeout,
                compression: otlp.compression,
                headers: otlp.headers,
                headers_list: otlp.headers_list,
            },
            default_auth,
            default_otap_ipc,
            default_otap_grpc,
            fallback_timeout,
        ),
        (None, Some(otap)) => compile_otap_grpc_parts(
            path,
            OtapGrpcCommon {
                endpoint: otap.endpoint,
                ipc_compression: otap.ipc_compression,
                grpc_compression: otap.grpc_compression,
                timeout: otap.timeout,
                headers: otap.headers,
                headers_list: otap.headers_list,
                tls: otap.tls,
                auth: otap.auth,
            },
            default_auth,
            default_otap_ipc,
            default_otap_grpc,
            fallback_timeout,
        ),
    }
}

fn compile_span_processor(
    path: &str,
    union: schema::SpanProcessor,
    default_flush: Duration,
    default_batch: usize,
    default_exporter_spec: &SignalExporterSpec,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
) -> Result<(Duration, usize, Option<usize>, SignalExporterSpec)> {
    if !union.additional_properties.is_empty() {
        let keys: Vec<&str> = union
            .additional_properties
            .keys()
            .map(String::as_str)
            .collect();
        bail!(
            "{path}: unsupported processor type(s): {} (only `batch` and `simple` are supported)",
            keys.join(", ")
        );
    }
    match (union.batch, union.simple) {
        (Some(_), Some(_)) => bail!("{path}: specify either `batch` or `simple`, not both"),
        (None, None) => bail!("{path}: must specify either `batch` or `simple`"),
        (Some(batch), None) => {
            let flush_iv = batch
                .schedule_delay
                .map(|ms| Duration::from_millis(ms.max(10)))
                .unwrap_or(default_flush);
            let batch_sz = clamp_limit(
                &format!("{path}.batch.max_export_batch_size"),
                batch
                    .max_export_batch_size
                    .map(u64_to_usize_clamped)
                    .unwrap_or(default_batch),
                1,
                MAX_SAFE_BATCH_SIZE,
            );
            let queue_sz = batch.max_queue_size.map(|q| {
                clamp_limit(
                    &format!("{path}.batch.max_queue_size"),
                    u64_to_usize_clamped(q),
                    1,
                    MAX_SAFE_QUEUE_CAP,
                )
            });
            let timeout = batch
                .export_timeout
                .map(|ms| Duration::from_millis(ms.max(100)));
            let spec = if let Some(exp_union) = batch.exporter {
                compile_signal_exporter(
                    &format!("{path}.batch.exporter"),
                    SignalExporterParts {
                        otlp_grpc: exp_union.otlp_grpc,
                        otap_grpc: exp_union.otap_grpc,
                        has_otlp_http: exp_union.otlp_http.is_some(),
                        has_console: exp_union.console.is_some(),
                        has_otlp_file: exp_union.otlp_file_development.is_some(),
                        additional_properties: exp_union.additional_properties,
                    },
                    default_exporter_spec.auth.as_ref(),
                    default_otap_ipc,
                    default_otap_grpc,
                    timeout,
                )?
            } else {
                let mut spec = default_exporter_spec.clone();
                if let Some(to) = timeout {
                    spec.timeout = to;
                }
                spec
            };
            Ok((flush_iv, batch_sz, queue_sz, spec))
        }
        (None, Some(simple)) => {
            let spec = if let Some(exp_union) = simple.exporter {
                compile_signal_exporter(
                    &format!("{path}.simple.exporter"),
                    SignalExporterParts {
                        otlp_grpc: exp_union.otlp_grpc,
                        otap_grpc: exp_union.otap_grpc,
                        has_otlp_http: exp_union.otlp_http.is_some(),
                        has_console: exp_union.console.is_some(),
                        has_otlp_file: exp_union.otlp_file_development.is_some(),
                        additional_properties: exp_union.additional_properties,
                    },
                    default_exporter_spec.auth.as_ref(),
                    default_otap_ipc,
                    default_otap_grpc,
                    None,
                )?
            } else {
                default_exporter_spec.clone()
            };
            Ok((Duration::from_millis(10), 1, None, spec))
        }
    }
}

fn compile_log_processor(
    path: &str,
    union: schema::LogRecordProcessor,
    default_flush: Duration,
    default_batch: usize,
    default_exporter_spec: &SignalExporterSpec,
    default_otap_ipc: IpcCompression,
    default_otap_grpc: OtlpCompression,
) -> Result<(Duration, usize, Option<usize>, SignalExporterSpec)> {
    if !union.additional_properties.is_empty() {
        let keys: Vec<&str> = union
            .additional_properties
            .keys()
            .map(String::as_str)
            .collect();
        bail!(
            "{path}: unsupported processor type(s): {} (only `batch` and `simple` are supported)",
            keys.join(", ")
        );
    }
    match (union.batch, union.simple) {
        (Some(_), Some(_)) => bail!("{path}: specify either `batch` or `simple`, not both"),
        (None, None) => bail!("{path}: must specify either `batch` or `simple`"),
        (Some(batch), None) => {
            let flush_iv = batch
                .schedule_delay
                .map(|ms| Duration::from_millis(ms.max(10)))
                .unwrap_or(default_flush);
            let batch_sz = clamp_limit(
                &format!("{path}.batch.max_export_batch_size"),
                batch
                    .max_export_batch_size
                    .map(u64_to_usize_clamped)
                    .unwrap_or(default_batch),
                1,
                MAX_SAFE_BATCH_SIZE,
            );
            let queue_sz = batch.max_queue_size.map(|q| {
                clamp_limit(
                    &format!("{path}.batch.max_queue_size"),
                    u64_to_usize_clamped(q),
                    1,
                    MAX_SAFE_QUEUE_CAP,
                )
            });
            let timeout = batch
                .export_timeout
                .map(|ms| Duration::from_millis(ms.max(100)));
            let spec = if let Some(exp_union) = batch.exporter {
                compile_signal_exporter(
                    &format!("{path}.batch.exporter"),
                    SignalExporterParts {
                        otlp_grpc: exp_union.otlp_grpc,
                        otap_grpc: exp_union.otap_grpc,
                        has_otlp_http: exp_union.otlp_http.is_some(),
                        has_console: exp_union.console.is_some(),
                        has_otlp_file: exp_union.otlp_file_development.is_some(),
                        additional_properties: exp_union.additional_properties,
                    },
                    default_exporter_spec.auth.as_ref(),
                    default_otap_ipc,
                    default_otap_grpc,
                    timeout,
                )?
            } else {
                let mut spec = default_exporter_spec.clone();
                if let Some(to) = timeout {
                    spec.timeout = to;
                }
                spec
            };
            Ok((flush_iv, batch_sz, queue_sz, spec))
        }
        (None, Some(simple)) => {
            let spec = if let Some(exp_union) = simple.exporter {
                compile_signal_exporter(
                    &format!("{path}.simple.exporter"),
                    SignalExporterParts {
                        otlp_grpc: exp_union.otlp_grpc,
                        otap_grpc: exp_union.otap_grpc,
                        has_otlp_http: exp_union.otlp_http.is_some(),
                        has_console: exp_union.console.is_some(),
                        has_otlp_file: exp_union.otlp_file_development.is_some(),
                        additional_properties: exp_union.additional_properties,
                    },
                    default_exporter_spec.auth.as_ref(),
                    default_otap_ipc,
                    default_otap_grpc,
                    None,
                )?
            } else {
                default_exporter_spec.clone()
            };
            Ok((Duration::from_millis(10), 1, None, spec))
        }
    }
}

fn compile_cardinality_limits(cl: schema::CardinalityLimits) -> CardinalityLimits {
    let default = clamp_limit(
        "meter_provider.readers[0].periodic.cardinality_limits.default",
        cl.default
            .map(u64_to_usize_clamped)
            .unwrap_or(crate::metrics::DEFAULT_MAX_SERIES_PER_METRIC),
        1,
        MAX_SAFE_SERIES_PER_METRIC,
    );
    let clamp_one = |name: &str, v: Option<u64>| {
        v.map(|n| clamp_limit(name, u64_to_usize_clamped(n), 1, MAX_SAFE_SERIES_PER_METRIC))
    };
    CardinalityLimits {
        default,
        counter: clamp_one("cardinality_limits.counter", cl.counter),
        observable_counter: clamp_one(
            "cardinality_limits.observable_counter",
            cl.observable_counter,
        ),
        up_down_counter: clamp_one("cardinality_limits.up_down_counter", cl.up_down_counter),
        observable_up_down_counter: clamp_one(
            "cardinality_limits.observable_up_down_counter",
            cl.observable_up_down_counter,
        ),
        histogram: clamp_one("cardinality_limits.histogram", cl.histogram),
        gauge: clamp_one("cardinality_limits.gauge", cl.gauge),
        observable_gauge: clamp_one("cardinality_limits.observable_gauge", cl.observable_gauge),
    }
}

fn compile_views(views: Vec<schema::View>) -> Result<CompiledViewSet> {
    if views.len() > MAX_SAFE_VIEWS {
        bail!(
            "meter_provider.views has {} entries, exceeding safety ceiling of {MAX_SAFE_VIEWS}",
            views.len()
        );
    }
    let mut compiled = Vec::with_capacity(views.len());
    for (idx, v) in views.into_iter().enumerate() {
        let stream = v.stream.unwrap_or_default();
        let inst_name = match v.selector.instrument_name {
            Some(ref s) if !s.is_empty() => Some(
                GlobPattern::compile_ascii_case_insensitive(s).with_context(|| {
                    format!("meter_provider.views[{idx}].selector.instrument_name")
                })?,
            ),
            _ => None,
        };
        let inst_family = v.selector.instrument_type.map(|it| match it {
            schema::InstrumentType::Counter => InstrumentFamily::Counter,
            schema::InstrumentType::ObservableCounter => InstrumentFamily::ObservableCounter,
            schema::InstrumentType::UpDownCounter => InstrumentFamily::UpDownCounter,
            schema::InstrumentType::ObservableUpDownCounter => {
                InstrumentFamily::ObservableUpDownCounter
            }
            schema::InstrumentType::Histogram => InstrumentFamily::Histogram,
            schema::InstrumentType::Gauge => InstrumentFamily::Gauge,
            schema::InstrumentType::ObservableGauge => InstrumentFamily::ObservableGauge,
        });
        if inst_name.is_none()
            && inst_family.is_none()
            && v.selector.unit.is_none()
            && v.selector.meter_name.is_none()
            && v.selector.meter_version.is_none()
            && v.selector.meter_schema_url.is_none()
        {
            bail!(
                "meter_provider.views[{idx}].selector must specify at least one selection criterion"
            );
        }

        if stream.name.is_some() && inst_name.as_ref().is_some_and(GlobPattern::has_wildcard) {
            tracing::warn!(
                view_index = idx,
                "view renames stream while selecting instruments via wildcard; multiple instruments may merge into one stream name"
            );
        }

        let aggregation = match stream.aggregation {
            None => ViewAggregationOverride::Default,
            Some(agg) => compile_view_aggregation(idx, agg)?,
        };

        let attribute_keys = match stream.attribute_keys {
            None => None,
            Some(ak) => {
                if ak.included.len() > MAX_SAFE_PATTERNS_PER_VIEW
                    || ak.excluded.len() > MAX_SAFE_PATTERNS_PER_VIEW
                {
                    bail!(
                        "meter_provider.views[{idx}].stream.attribute_keys exceeds {MAX_SAFE_PATTERNS_PER_VIEW} patterns"
                    );
                }
                let included = ak
                    .included
                    .iter()
                    .map(|p| GlobPattern::compile(p))
                    .collect::<Result<Vec<_>>>()?;
                let excluded = ak
                    .excluded
                    .iter()
                    .map(|p| GlobPattern::compile(p))
                    .collect::<Result<Vec<_>>>()?;
                Some(CompiledKeyFilter { included, excluded })
            }
        };

        let cardinality_limit = stream.aggregation_cardinality_limit.map(|n| {
            clamp_limit(
                &format!("meter_provider.views[{idx}].stream.aggregation_cardinality_limit"),
                u64_to_usize_clamped(n),
                1,
                MAX_SAFE_SERIES_PER_METRIC,
            )
        });

        compiled.push(CompiledView {
            selector: CompiledViewSelector {
                instrument_name: inst_name,
                instrument_family: inst_family,
                unit: v.selector.unit,
                meter_name: v.selector.meter_name,
                meter_version: v.selector.meter_version,
                meter_schema_url: v.selector.meter_schema_url,
            },
            stream_name: stream.name.map(Arc::<str>::from),
            stream_description: stream.description.map(Arc::<str>::from),
            aggregation,
            cardinality_limit,
            attribute_keys,
        });
    }
    Ok(CompiledViewSet { views: compiled })
}

fn compile_view_aggregation(
    idx: usize,
    agg: schema::Aggregation,
) -> Result<ViewAggregationOverride> {
    let set_count = usize::from(agg.default.is_some())
        + usize::from(agg.drop.is_some())
        + usize::from(agg.sum.is_some())
        + usize::from(agg.last_value.is_some())
        + usize::from(agg.explicit_bucket_histogram.is_some())
        + usize::from(agg.base2_exponential_bucket_histogram.is_some());
    if set_count > 1 {
        bail!(
            "meter_provider.views[{idx}].stream.aggregation must specify at most one aggregation type"
        );
    }
    if agg.drop.is_some() {
        Ok(ViewAggregationOverride::Drop)
    } else if agg.sum.is_some() {
        Ok(ViewAggregationOverride::Sum)
    } else if agg.last_value.is_some() {
        Ok(ViewAggregationOverride::LastValue)
    } else if let Some(eh) = agg.explicit_bucket_histogram {
        let boundaries = eh.boundaries.unwrap_or_else(|| {
            vec![
                0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0,
                5000.0, 7500.0, 10000.0,
            ]
        });
        if boundaries.len() > MAX_HISTOGRAM_BOUNDARIES {
            bail!(
                "meter_provider.views[{idx}]: explicit_bucket_histogram has {} boundaries (max {MAX_HISTOGRAM_BOUNDARIES})",
                boundaries.len()
            );
        }
        for (i, &b) in boundaries.iter().enumerate() {
            if !b.is_finite() {
                bail!("meter_provider.views[{idx}]: histogram boundary must be finite");
            }
            if i > 0 && b <= boundaries[i - 1] {
                bail!(
                    "meter_provider.views[{idx}]: histogram boundaries must be strictly increasing"
                );
            }
        }
        Ok(ViewAggregationOverride::ExplicitBucketHistogram {
            boundaries: Arc::from(boundaries.as_slice()),
            record_min_max: eh.record_min_max.unwrap_or(true),
        })
    } else if let Some(exp) = agg.base2_exponential_bucket_histogram {
        let max_size = exp
            .max_size
            .map(|v| u32::try_from(v).unwrap_or(u32::MAX))
            .unwrap_or(160)
            .clamp(2, 1024);
        let max_scale = exp
            .max_scale
            .map(|v| i32::try_from(v).unwrap_or(if v < 0 { i32::MIN } else { i32::MAX }))
            .unwrap_or(20)
            .clamp(-10, 20);
        Ok(ViewAggregationOverride::Base2ExponentialBucketHistogram {
            max_size,
            max_scale,
            record_min_max: exp.record_min_max.unwrap_or(true),
        })
    } else {
        Ok(ViewAggregationOverride::Default)
    }
}

fn compile_sampler(
    sampler: schema::Sampler,
    shared_sdk_config: bool,
    allow_post_sampling: bool,
) -> Result<TraceSamplerPolicy> {
    let mut unsupported: Vec<&str> = sampler
        .additional_properties
        .keys()
        .map(String::as_str)
        .collect();
    if sampler.composite_development.is_some() {
        unsupported.push("composite/development");
    }
    if sampler.jaeger_remote_development.is_some() {
        unsupported.push("jaeger_remote/development");
    }
    if sampler.probability_development.is_some() {
        unsupported.push("probability/development");
    }
    if !unsupported.is_empty() {
        if shared_sdk_config {
            return Ok(TraceSamplerPolicy::AlwaysOn);
        }
        bail!(
            "tracer_provider.sampler: unsupported custom sampler(s): {} (head sampling requires SDK cooperation; set distribution.otlp_mmap.shared_sdk_config: true when shared with SDKs)",
            unsupported.join(", ")
        );
    }
    if sampler.always_on.is_some() {
        return Ok(TraceSamplerPolicy::AlwaysOn);
    }
    if sampler.always_off.is_some() {
        if shared_sdk_config && !allow_post_sampling {
            return Ok(TraceSamplerPolicy::AlwaysOn);
        }
        tracing::warn!(
            "tracer_provider.sampler is always_off: collector will drop all spans (note: in-process SDKs still propagate W3C sampled flags unless also configured)"
        );
        return Ok(TraceSamplerPolicy::AlwaysOff);
    }
    if let Some(ratio_cfg) = sampler.trace_id_ratio_based {
        let ratio = ratio_cfg.ratio.unwrap_or(1.0);
        if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
            bail!("tracer_provider.sampler.trace_id_ratio_based.ratio must be in [0.0, 1.0]");
        }
        if shared_sdk_config {
            return Ok(TraceSamplerPolicy::AlwaysOn);
        }
        if allow_post_sampling {
            tracing::warn!(
                ratio,
                "enabling opt-in deterministic collector-side trace_id post-sampling (does not mutate outbound W3C traceparent flags)"
            );
            return Ok(TraceSamplerPolicy::PostSampleRatio(ratio));
        }
        bail!(
            "tracer_provider.sampler.trace_id_ratio_based requires in-process SDK head sampling so W3C traceparent flags stay consistent; set distribution.otlp_mmap.shared_sdk_config: true (when SDKs share this config) or distribution.otlp_mmap.allow_collector_post_sampling: true for deterministic post-filtering"
        );
    }
    if let Some(pb) = sampler.parent_based {
        if shared_sdk_config {
            return Ok(TraceSamplerPolicy::AlwaysOn);
        }
        if allow_post_sampling {
            return match pb.root {
                Some(root) => compile_sampler(*root, shared_sdk_config, allow_post_sampling),
                None => Ok(TraceSamplerPolicy::AlwaysOn),
            };
        }
        bail!(
            "tracer_provider.sampler.parent_based requires in-process SDK head sampling; set distribution.otlp_mmap.shared_sdk_config: true or distribution.otlp_mmap.allow_collector_post_sampling: true"
        );
    }
    Ok(TraceSamplerPolicy::AlwaysOn)
}

fn compile_logger_configurator(
    lc: schema::ExperimentalLoggerConfigurator,
) -> Result<CompiledLoggerConfigurator> {
    if lc.loggers.len() > MAX_SAFE_LOGGER_RULES {
        bail!(
            "logger_configurator.loggers has {} entries (max {MAX_SAFE_LOGGER_RULES})",
            lc.loggers.len()
        );
    }
    let default_config = match lc.default_config {
        Some(dc) => compile_logger_rule_cfg(dc, ResolvedLoggerConfig::default())?,
        None => ResolvedLoggerConfig::default(),
    };
    let mut rules = Vec::with_capacity(lc.loggers.len());
    for (idx, r) in lc.loggers.into_iter().enumerate() {
        let name_glob = GlobPattern::compile(&r.name)
            .with_context(|| format!("logger_configurator.loggers[{idx}].name"))?;
        let config = compile_logger_rule_cfg(r.config, default_config)?;
        rules.push(CompiledLoggerRule { name_glob, config });
    }
    Ok(CompiledLoggerConfigurator {
        default_config,
        rules,
    })
}

fn compile_logger_rule_cfg(
    r: schema::ExperimentalLoggerConfig,
    fallback: ResolvedLoggerConfig,
) -> Result<ResolvedLoggerConfig> {
    let min_severity = match r.minimum_severity {
        Some(node) => parse_severity_node(&node)?,
        None => fallback.min_severity,
    };
    Ok(ResolvedLoggerConfig {
        enabled: r.enabled.unwrap_or(fallback.enabled),
        min_severity,
        trace_based: r.trace_based.unwrap_or(fallback.trace_based),
    })
}

/// Parses an OTel severity specification (either integer `0..=24` or name like `info`, `warn`, `error2`).
pub fn parse_severity_node(node: &YamlNode) -> Result<u8> {
    match node {
        YamlNode::Null => Ok(0),
        YamlNode::Int(i) if (0..=24).contains(i) => Ok(*i as u8),
        YamlNode::UInt(u) if *u <= 24 => Ok(*u as u8),
        YamlNode::Str(s) => parse_severity_str(s),
        other => bail!("invalid severity value {other:?} (expected 0..=24 or OTel severity name)"),
    }
}

pub fn parse_severity_str(s: &str) -> Result<u8> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(0);
    }
    if let Ok(n) = trimmed.parse::<u8>()
        && n <= 24
    {
        return Ok(n);
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "unspecified" => Ok(0),
        "trace" => Ok(1),
        "trace2" => Ok(2),
        "trace3" => Ok(3),
        "trace4" => Ok(4),
        "debug" => Ok(5),
        "debug2" => Ok(6),
        "debug3" => Ok(7),
        "debug4" => Ok(8),
        "info" => Ok(9),
        "info2" => Ok(10),
        "info3" => Ok(11),
        "info4" => Ok(12),
        "warn" | "warning" => Ok(13),
        "warn2" => Ok(14),
        "warn3" => Ok(15),
        "warn4" => Ok(16),
        "error" => Ok(17),
        "error2" => Ok(18),
        "error3" => Ok(19),
        "error4" => Ok(20),
        "fatal" => Ok(21),
        "fatal2" => Ok(22),
        "fatal3" => Ok(23),
        "fatal4" => Ok(24),
        other => bail!("unknown OpenTelemetry severity '{other}'"),
    }
}

fn compile_resource_merger(
    resource: Option<schema::Resource>,
    mode: ResourceMergeMode,
) -> Result<EntityResourceMerger> {
    let Some(res) = resource else {
        return Ok(EntityResourceMerger {
            mode,
            ..EntityResourceMerger::default()
        });
    };

    let mut attributes: Vec<CompactAttr> = Vec::new();
    // `attributes_list` has lower precedence than `attributes`.
    if let Some(list) = res.attributes_list {
        for pair in list.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            if let Some((k, v)) = pair.split_once('=') {
                let key = k.trim();
                if !key.is_empty() {
                    let decoded = crate::transport::percent_decode_utf8(v.trim()).map_err(
                        |reason| {
                            anyhow::anyhow!(
                                "invalid percent-encoding in resource.attributes_list value for key {key:?}: {reason}"
                            )
                        },
                    )?;
                    if let Some(existing) = attributes.iter_mut().find(|a| a.key.as_str() == key) {
                        existing.value = CompactAnyValue::String(decoded);
                    } else {
                        attributes.push(CompactAttr {
                            key: Arc::new(key.to_owned()),
                            value: CompactAnyValue::String(decoded),
                        });
                    }
                }
            }
        }
    }
    for attr in res.attributes {
        let converted = compile_attr_entry(attr)?;
        if let Some(existing) = attributes
            .iter_mut()
            .find(|a| a.key.as_str() == converted.key.as_str())
        {
            existing.value = converted.value;
        } else {
            attributes.push(converted);
        }
    }

    let mut entities = Vec::with_capacity(res.entities.len());
    for (idx, ent) in res.entities.into_iter().enumerate() {
        let etype = ent.r#type.trim();
        if etype.is_empty() {
            bail!("resource.entities[{idx}].type must not be empty");
        }
        if ent.identifying_attributes.is_empty() {
            bail!(
                "resource.entities[{idx}] ('{etype}') must define at least one identifying_attributes entry"
            );
        }
        let identifying_attrs = ent
            .identifying_attributes
            .into_iter()
            .map(compile_attr_entry)
            .collect::<Result<Vec<_>>>()?;
        let descriptive_attrs = ent
            .descriptive_attributes
            .into_iter()
            .map(compile_attr_entry)
            .collect::<Result<Vec<_>>>()?;
        entities.push(CompiledEntitySpec {
            entity_type: Arc::new(etype.to_owned()),
            schema_url: ent
                .schema_url
                .as_deref()
                .map(CompactStr::from_str_opt)
                .unwrap_or(CompactStr::Empty),
            identifying_attrs,
            descriptive_attrs,
        });
    }

    let schema_url = res
        .schema_url
        .as_deref()
        .map(CompactStr::from_str_opt)
        .unwrap_or(CompactStr::Empty);

    Ok(EntityResourceMerger {
        mode,
        schema_url,
        attributes,
        entities,
    })
}

fn compile_attr_entry(entry: schema::AttributeNameValue) -> Result<CompactAttr> {
    let key = Arc::new(entry.name);
    let value = match entry.r#type {
        Some(schema::AttributeType::String) => {
            CompactAnyValue::String(parse_attr_string(&key, &entry.value)?)
        }
        Some(schema::AttributeType::Bool) => {
            CompactAnyValue::Bool(parse_attr_bool(&key, &entry.value)?)
        }
        Some(schema::AttributeType::Int) => {
            CompactAnyValue::Int(parse_attr_i64(&key, &entry.value)?)
        }
        Some(schema::AttributeType::Double) => {
            CompactAnyValue::Double(parse_attr_f64(&key, &entry.value)?)
        }
        Some(schema::AttributeType::StringArray) => {
            let items = expect_attr_seq(&key, "string_array", &entry.value)?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(CompactAnyValue::String(parse_attr_string(&key, item)?));
            }
            CompactAnyValue::Array(out)
        }
        Some(schema::AttributeType::BoolArray) => {
            let items = expect_attr_seq(&key, "bool_array", &entry.value)?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(CompactAnyValue::Bool(parse_attr_bool(&key, item)?));
            }
            CompactAnyValue::Array(out)
        }
        Some(schema::AttributeType::IntArray) => {
            let items = expect_attr_seq(&key, "int_array", &entry.value)?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(CompactAnyValue::Int(parse_attr_i64(&key, item)?));
            }
            CompactAnyValue::Array(out)
        }
        Some(schema::AttributeType::DoubleArray) => {
            let items = expect_attr_seq(&key, "double_array", &entry.value)?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(CompactAnyValue::Double(parse_attr_f64(&key, item)?));
            }
            CompactAnyValue::Array(out)
        }
        None => yaml_node_to_compact_value(&entry.value),
    };
    Ok(CompactAttr { key, value })
}

fn expect_attr_seq<'a>(
    key: &str,
    expected_type: &str,
    node: &'a YamlNode,
) -> Result<&'a [YamlNode]> {
    match node {
        YamlNode::Seq(items) => Ok(items.as_slice()),
        other => bail!("attribute '{key}' expects {expected_type} sequence, got {other:?}"),
    }
}

fn parse_attr_string(key: &str, node: &YamlNode) -> Result<String> {
    match node {
        YamlNode::Null => Ok(String::new()),
        YamlNode::Bool(b) => Ok(b.to_string()),
        YamlNode::Int(i) => Ok(i.to_string()),
        YamlNode::UInt(u) => Ok(u.to_string()),
        YamlNode::Float(f) => Ok(f.to_string()),
        YamlNode::Str(s) => Ok(s.clone()),
        other => bail!("attribute '{key}' expects string scalar, got {other:?}"),
    }
}

fn parse_attr_bool(key: &str, node: &YamlNode) -> Result<bool> {
    match node {
        YamlNode::Bool(b) => Ok(*b),
        YamlNode::Str(s) => match s.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => bail!(
                "attribute '{key}' expects bool (YAML boolean or exact \"true\"/\"false\"), got string {s:?}"
            ),
        },
        other => bail!("attribute '{key}' expects bool, got {other:?}"),
    }
}

fn parse_attr_i64(key: &str, node: &YamlNode) -> Result<i64> {
    match node {
        YamlNode::Int(i) => Ok(*i),
        YamlNode::UInt(u) => i64::try_from(*u)
            .map_err(|_| anyhow::anyhow!("attribute '{key}' int value {u} overflows i64")),
        YamlNode::Str(s) => parse_yaml12_i64(s.trim())
            .ok_or_else(|| anyhow::anyhow!("attribute '{key}' expects int, got string {s:?}")),
        other => bail!("attribute '{key}' expects int, got {other:?}"),
    }
}

fn parse_attr_f64(key: &str, node: &YamlNode) -> Result<f64> {
    let d = match node {
        YamlNode::Float(f) => *f,
        YamlNode::Int(i) => *i as f64,
        YamlNode::UInt(u) => *u as f64,
        YamlNode::Str(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| anyhow::anyhow!("attribute '{key}' expects double, got string {s:?}"))?,
        other => bail!("attribute '{key}' expects double, got {other:?}"),
    };
    if !d.is_finite() {
        bail!("attribute '{key}' double value must be finite");
    }
    Ok(d)
}

fn yaml_node_to_compact_value(node: &YamlNode) -> CompactAnyValue {
    match node {
        YamlNode::Null => CompactAnyValue::Empty,
        YamlNode::Bool(b) => CompactAnyValue::Bool(*b),
        YamlNode::Int(i) => CompactAnyValue::Int(*i),
        YamlNode::UInt(u) => i64::try_from(*u)
            .map(CompactAnyValue::Int)
            .unwrap_or_else(|_| CompactAnyValue::String(u.to_string())),
        YamlNode::Float(f) => CompactAnyValue::Double(*f),
        YamlNode::Str(s) => CompactAnyValue::String(s.clone()),
        YamlNode::Seq(items) => {
            CompactAnyValue::Array(items.iter().map(yaml_node_to_compact_value).collect())
        }
        YamlNode::Map(entries) => CompactAnyValue::KvList(
            entries
                .iter()
                .map(|(k, v)| CompactAttr {
                    key: Arc::new(k.clone()),
                    value: yaml_node_to_compact_value(v),
                })
                .collect(),
        ),
    }
}

fn compile_policy_engine(
    raw_policies: BTreeMap<String, schema::OtlpMmapPolicy>,
    default_policy: Option<String>,
    raw_rules: Vec<schema::OtlpMmapPolicyRule>,
    default_queue_cap: usize,
) -> Result<CompiledPolicyEngine> {
    if raw_rules.len() > MAX_SAFE_POLICY_RULES {
        bail!(
            "distribution.otlp_mmap.input.policy_rules has {} rules (max {MAX_SAFE_POLICY_RULES})",
            raw_rules.len()
        );
    }

    let mut policies = BTreeMap::new();
    for (name, p) in raw_policies {
        let priority = match p
            .priority
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None | Some("normal") => FilePriority::Normal,
            Some("critical") => FilePriority::Critical,
            Some("high") => FilePriority::High,
            Some("best_effort") => FilePriority::BestEffort,
            Some(other) => bail!(
                "distribution.otlp_mmap.policies.{name}.priority: invalid value '{other}' (expected 'critical', 'high', 'normal', or 'best_effort')"
            ),
        };
        let export_backpressure = match p
            .export_backpressure
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None | Some("drop") => ExportBackpressure::Drop,
            Some("block") => ExportBackpressure::Block,
            Some(other) => bail!(
                "distribution.otlp_mmap.policies.{name}.export_backpressure: invalid value '{other}' (expected 'drop' or 'block')"
            ),
        };
        let queue_cap = clamp_limit(
            &format!("distribution.otlp_mmap.policies.{name}.queue_cap"),
            p.queue_cap
                .map(u64_to_usize_clamped)
                .unwrap_or(default_queue_cap),
            1,
            MAX_SAFE_QUEUE_CAP,
        );
        let priority_signals = match p.priority_signals {
            None => PrioritySignals::default(),
            Some(schema::StringOrStringList::Str(csv)) => PrioritySignals::parse_csv(&csv),
            Some(schema::StringOrStringList::List(items)) => {
                PrioritySignals::parse_csv(&items.join(","))
            }
        };
        let lanes = p.lanes.unwrap_or_default();
        let metrics_lane = compile_lane_policy(&name, "metrics", lanes.metrics)?;
        let traces_lane = compile_lane_policy(&name, "traces", lanes.traces)?;
        let logs_lane = compile_lane_policy(&name, "logs", lanes.logs)?;

        policies.insert(
            name.clone(),
            CompiledNamedPolicy {
                name,
                priority,
                export_backpressure,
                queue_cap,
                priority_signals,
                metrics_lane,
                traces_lane,
                logs_lane,
            },
        );
    }

    let default_policy_name = match default_policy.filter(|s| !s.trim().is_empty()) {
        Some(name) => {
            if !policies.contains_key(&name) {
                bail!(
                    "distribution.otlp_mmap.input.default_policy references unknown policy '{name}'"
                );
            }
            name
        }
        None => {
            if !policies.contains_key("default") {
                policies.insert(
                    "default".to_owned(),
                    CompiledNamedPolicy {
                        queue_cap: default_queue_cap.clamp(1, MAX_SAFE_QUEUE_CAP),
                        ..CompiledNamedPolicy::default()
                    },
                );
            }
            "default".to_owned()
        }
    };

    let mut rules = Vec::with_capacity(raw_rules.len());
    for (idx, r) in raw_rules.into_iter().enumerate() {
        if !policies.contains_key(&r.policy) {
            bail!(
                "distribution.otlp_mmap.input.policy_rules[{idx}] references unknown policy '{}'",
                r.policy
            );
        }
        if r.file_starts_with.is_none()
            && r.subdir_starts_with.is_none()
            && r.file_glob.is_none()
            && r.file_regex.is_none()
            && r.subdir_regex.is_none()
            && r.service_name.is_none()
        {
            bail!(
                "distribution.otlp_mmap.input.policy_rules[{idx}] must specify at least one match predicate"
            );
        }
        let file_glob = r
            .file_glob
            .as_deref()
            .map(GlobPattern::compile)
            .transpose()
            .with_context(|| format!("policy_rules[{idx}].file_glob"))?;
        let file_regex = r
            .file_regex
            .as_deref()
            .map(compile_bounded_regex)
            .transpose()
            .with_context(|| format!("policy_rules[{idx}].file_regex"))?;
        let subdir_regex = r
            .subdir_regex
            .as_deref()
            .map(compile_bounded_regex)
            .transpose()
            .with_context(|| format!("policy_rules[{idx}].subdir_regex"))?;
        let service_name = r
            .service_name
            .as_deref()
            .map(GlobPattern::compile)
            .transpose()
            .with_context(|| format!("policy_rules[{idx}].service_name"))?;
        let header_priority_precedence = match r
            .header_priority_precedence
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None | Some("policy_overrides_header") => {
                HeaderPriorityPrecedence::PolicyOverridesHeader
            }
            Some("header_overrides_policy") => HeaderPriorityPrecedence::HeaderOverridesPolicy,
            Some(other) => bail!(
                "policy_rules[{idx}].header_priority_precedence: invalid value '{other}' (expected 'policy_overrides_header' or 'header_overrides_policy')"
            ),
        };
        rules.push(CompiledPolicyRule {
            file_starts_with: r.file_starts_with,
            subdir_starts_with: r.subdir_starts_with,
            file_glob,
            file_regex,
            subdir_regex,
            service_name,
            policy_name: r.policy,
            header_priority_precedence,
        });
    }

    // Default fallback honors SDK header hints unless an explicit rule matched with PolicyOverridesHeader.
    let default_header_precedence = if rules.is_empty() {
        HeaderPriorityPrecedence::HeaderOverridesPolicy
    } else {
        HeaderPriorityPrecedence::PolicyOverridesHeader
    };

    Ok(CompiledPolicyEngine {
        policies,
        default_policy_name,
        default_header_precedence,
        rules,
    })
}

fn compile_lane_policy(
    policy_name: &str,
    lane_name: &str,
    raw: Option<schema::OtlpMmapLanePolicy>,
) -> Result<CompiledLanePolicy> {
    let Some(lane) = raw else {
        return Ok(CompiledLanePolicy::default());
    };
    let backpressure = match lane
        .backpressure
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None | Some("drop") => LaneBackpressureMode::Drop,
        Some("shed") => LaneBackpressureMode::Shed,
        Some("block") => LaneBackpressureMode::Block,
        Some(other) => bail!(
            "distribution.otlp_mmap.policies.{policy_name}.lanes.{lane_name}.backpressure: invalid value '{other}' (expected 'drop', 'shed', or 'block')"
        ),
    };
    let shed_watermark_pct_raw = lane.shed_watermark_pct.unwrap_or(75);
    if !(50..=95).contains(&shed_watermark_pct_raw) {
        bail!(
            "distribution.otlp_mmap.policies.{policy_name}.lanes.{lane_name}.shed_watermark_pct must be in 50..=95"
        );
    }
    let shed_watermark_pct = shed_watermark_pct_raw as u8;
    let min_severity = match lane.min_severity {
        Some(node) => parse_severity_node(&node)?,
        None => 13,
    };
    let trace_sample_rate = lane.trace_sample_rate.unwrap_or(0.0);
    if !trace_sample_rate.is_finite() || !(0.0..=1.0).contains(&trace_sample_rate) {
        bail!(
            "distribution.otlp_mmap.policies.{policy_name}.lanes.{lane_name}.trace_sample_rate must be in [0.0, 1.0]"
        );
    }
    Ok(CompiledLanePolicy {
        backpressure,
        shed_watermark_pct,
        min_severity,
        trace_sample_rate,
    })
}

fn compile_bounded_regex(pattern: &str) -> Result<Regex> {
    RegexBuilder::new(pattern)
        .size_limit(MAX_REGEX_BYTES)
        .dfa_size_limit(MAX_REGEX_BYTES)
        .build()
        .map_err(|e| anyhow::anyhow!("invalid regex '{pattern}': {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::parse_config_str;

    #[test]
    fn sampler_always_off_deferred_to_sdk_when_shared_sdk_config_enabled() {
        // Under shared_sdk_config: true (without allow_collector_post_sampling), collector defers
        // head sampling to the SDK and passes through emitted spans.
        let shared = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    always_off: {}
distribution:
  otlp_mmap:
    shared_sdk_config: true
"#;
        let cfg_shared = parse_config_str(shared).unwrap();
        assert_eq!(cfg_shared.trace_sampler, TraceSamplerPolicy::AlwaysOn);

        // When allow_collector_post_sampling is explicitly true, collector enforces AlwaysOff.
        let shared_post = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    always_off: {}
distribution:
  otlp_mmap:
    shared_sdk_config: true
    allow_collector_post_sampling: true
"#;
        let cfg_shared_post = parse_config_str(shared_post).unwrap();
        assert_eq!(cfg_shared_post.trace_sampler, TraceSamplerPolicy::AlwaysOff);

        // Without shared_sdk_config, always_off drops spans at the collector.
        let collector_only = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    always_off: {}
"#;
        let cfg_only = parse_config_str(collector_only).unwrap();
        assert_eq!(cfg_only.trace_sampler, TraceSamplerPolicy::AlwaysOff);
    }

    #[test]
    fn low_memory_temporality_maps_async_sums_to_cumulative_and_sync_counter_hist_to_delta() {
        let sum_mono = AggregationConfig::Sum { is_monotonic: true };
        let sum_nonmono = AggregationConfig::Sum {
            is_monotonic: false,
        };
        let hist = AggregationConfig::ExplicitHistogram {
            no_min_max: false,
            boundaries: vec![1.0, 10.0],
        };
        let exp_hist = AggregationConfig::ExponentialHistogram {
            no_min_max: false,
            max_buckets: 160,
            max_scale: 20,
            zero_threshold: 0.0,
        };
        let gauge = AggregationConfig::Gauge;

        // LowMemory: sync Counter & Histograms -> Delta; sync UpDownCounter + all async -> Cumulative
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &sum_mono, false),
            Temporality::Delta
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &sum_mono, true),
            Temporality::Cumulative
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &sum_nonmono, false),
            Temporality::Cumulative
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &sum_nonmono, true),
            Temporality::Cumulative
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &hist, false),
            Temporality::Delta
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Cumulative, &exp_hist, false),
            Temporality::Delta
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Unspecified, &gauge, false),
            Temporality::Cumulative
        );
        assert_eq!(
            TemporalityPreference::LowMemory.resolve(Temporality::Unspecified, &gauge, true),
            Temporality::Cumulative
        );

        // Delta preference: monotonic sums (both sync & async) -> Delta; non-monotonic sums -> Cumulative
        assert_eq!(
            TemporalityPreference::Delta.resolve(Temporality::Cumulative, &sum_mono, false),
            Temporality::Delta
        );
        assert_eq!(
            TemporalityPreference::Delta.resolve(Temporality::Cumulative, &sum_mono, true),
            Temporality::Delta
        );
        assert_eq!(
            TemporalityPreference::Delta.resolve(Temporality::Cumulative, &sum_nonmono, true),
            Temporality::Cumulative
        );
    }

    #[test]
    fn cardinality_limits_and_view_instrument_types_distinguish_sync_and_async() {
        let yaml = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        cardinality_limits:
          default: 100
          counter: 10
          observable_counter: 20
          up_down_counter: 30
          observable_up_down_counter: 40
          histogram: 50
          gauge: 60
          observable_gauge: 70
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            temporality_preference: low_memory
  views:
    - selector:
        instrument_type: counter
      stream:
        name: "renamed.sync.counter"
    - selector:
        instrument_type: observable_counter
      stream:
        name: "renamed.async.counter"
    - selector:
        instrument_type: up_down_counter
      stream:
        name: "renamed.sync.updown"
    - selector:
        instrument_type: observable_up_down_counter
      stream:
        name: "renamed.async.updown"
    - selector:
        instrument_type: gauge
      stream:
        name: "renamed.sync.gauge"
    - selector:
        instrument_type: observable_gauge
      stream:
        name: "renamed.async.gauge"
"#;
        let cfg = parse_config_str(yaml).unwrap();
        assert_eq!(
            cfg.cardinality_limits.limit_for(InstrumentFamily::Counter),
            10
        );
        assert_eq!(
            cfg.cardinality_limits
                .limit_for(InstrumentFamily::ObservableCounter),
            20
        );
        assert_eq!(
            cfg.cardinality_limits
                .limit_for(InstrumentFamily::UpDownCounter),
            30
        );
        assert_eq!(
            cfg.cardinality_limits
                .limit_for(InstrumentFamily::ObservableUpDownCounter),
            40
        );
        assert_eq!(
            cfg.cardinality_limits
                .limit_for(InstrumentFamily::Histogram),
            50
        );
        assert_eq!(
            cfg.cardinality_limits.limit_for(InstrumentFamily::Gauge),
            60
        );
        assert_eq!(
            cfg.cardinality_limits
                .limit_for(InstrumentFamily::ObservableGauge),
            70
        );

        let make_meta = |agg: AggregationConfig, is_async: bool| MetricRefEntry {
            scope_ref: 0,
            name_ref: 0,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: agg,
            is_async,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        };

        let cases = [
            (
                AggregationConfig::Sum { is_monotonic: true },
                false,
                "renamed.sync.counter",
                10,
                Temporality::Delta,
            ),
            (
                AggregationConfig::Sum { is_monotonic: true },
                true,
                "renamed.async.counter",
                20,
                Temporality::Cumulative,
            ),
            (
                AggregationConfig::Sum {
                    is_monotonic: false,
                },
                false,
                "renamed.sync.updown",
                30,
                Temporality::Cumulative,
            ),
            (
                AggregationConfig::Sum {
                    is_monotonic: false,
                },
                true,
                "renamed.async.updown",
                40,
                Temporality::Cumulative,
            ),
            (
                AggregationConfig::Gauge,
                false,
                "renamed.sync.gauge",
                60,
                Temporality::Cumulative,
            ),
            (
                AggregationConfig::Gauge,
                true,
                "renamed.async.gauge",
                70,
                Temporality::Cumulative,
            ),
        ];

        // Verify CompiledViewSelector::matches directly for each pair (sync vs async must never cross-match).
        for (idx, (agg, is_async, expected_name, expected_limit, expected_temp)) in
            cases.iter().enumerate()
        {
            let meta = make_meta(agg.clone(), *is_async);
            let matching_views: Vec<&CompiledView> = cfg
                .views
                .views
                .iter()
                .filter(|v| v.selector.matches(&meta, "x", "", "", "", ""))
                .collect();
            assert_eq!(
                matching_views.len(),
                1,
                "case {idx} should match exactly 1 view"
            );
            assert_eq!(
                matching_views[0].stream_name.as_deref(),
                Some(*expected_name)
            );
            assert_eq!(
                cfg.cardinality_limits
                    .limit_for(InstrumentFamily::from_metric_ref(
                        &meta.aggregation,
                        meta.is_async
                    )),
                *expected_limit
            );
            assert_eq!(
                cfg.temporality_preference.resolve(
                    meta.temporality,
                    &meta.aggregation,
                    meta.is_async
                ),
                *expected_temp
            );
        }
    }

    fn resource_attr_map(cfg: &CollectorConfig) -> HashMap<&str, &CompactAnyValue> {
        cfg.resource_merger
            .attributes
            .iter()
            .map(|a| (a.key.as_str(), &a.value))
            .collect()
    }

    #[test]
    fn resource_attributes_list_percent_decodes_values_and_preserves_precedence() {
        let yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: deployment.environment.name
      value: staging
    - name: service.name
      value: yaml-svc
  attributes_list: " deployment.environment.name = from_list , cloud.region = us%20east%2C1 , expr = a%3Db+c%20%25%20d , padded = %20edge%20 , utf8.label = %E6%97%A5%E6%9C%AC%E8%AA%9E%20%F0%9F%9A%80 , dup.key = first , dup.key = second%2Cfinal , , "
"#;
        let cfg = parse_config_str(yaml).unwrap();
        let attrs = resource_attr_map(&cfg);

        // `resource.attributes` takes precedence over `resource.attributes_list`.
        assert_eq!(
            attrs.get("deployment.environment.name"),
            Some(&&CompactAnyValue::String("staging".to_owned()))
        );
        assert_eq!(
            attrs.get("service.name"),
            Some(&&CompactAnyValue::String("yaml-svc".to_owned()))
        );
        // Spaces (%20) and commas (%2C) decoded.
        assert_eq!(
            attrs.get("cloud.region"),
            Some(&&CompactAnyValue::String("us east,1".to_owned()))
        );
        // Equals (%3D), literal '+', spaces (%20), and literal percent (%25) decoded properly.
        assert_eq!(
            attrs.get("expr"),
            Some(&&CompactAnyValue::String("a=b+c % d".to_owned()))
        );
        // OWS around '=' and ',' is trimmed before decoding, preserving percent-encoded spaces.
        assert_eq!(
            attrs.get("padded"),
            Some(&&CompactAnyValue::String(" edge ".to_owned()))
        );
        // Multi-byte UTF-8 percent-encoded sequences decoded.
        assert_eq!(
            attrs.get("utf8.label"),
            Some(&&CompactAnyValue::String("日本語 🚀".to_owned()))
        );
        // Duplicate keys within attributes_list resolve last-write-wins without duplicates.
        assert_eq!(
            attrs.get("dup.key"),
            Some(&&CompactAnyValue::String("second,final".to_owned()))
        );
        assert_eq!(
            cfg.resource_merger
                .attributes
                .iter()
                .filter(|a| a.key.as_str() == "dup.key")
                .count(),
            1
        );
    }

    #[test]
    fn resource_attributes_list_rejects_invalid_percent_escapes() {
        for bad_list in [
            "bad.truncated=abc%",
            "bad.short=abc%2",
            "bad.hex=abc%ZZ",
            "bad.utf8=%FF%FE",
        ] {
            let yaml = format!(
                r#"
file_format: "1.0"
resource:
  attributes_list: "{bad_list}"
"#
            );
            let err = parse_config_str(&yaml).unwrap_err();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("invalid percent-encoding in resource.attributes_list"),
                "expected clear percent-encoding error for {bad_list:?}, got: {msg}"
            );
        }
    }
}
