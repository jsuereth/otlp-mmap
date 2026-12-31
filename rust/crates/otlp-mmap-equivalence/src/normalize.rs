#![deny(unsafe_code)]

//! Canonical OTLP normalizer for semantic equivalence comparison.
//!
//! Produces deterministic, `serde_json`-serializable structures:
//! - Strips allowlisted `telemetry.sdk.*` resource attributes.
//! - Merges export envelopes by `(Resource, Scope)` for single-cycle tests, or preserves
//!   ordered per-cycle metric snapshots for multi-cycle tests.
//! - Isomorphically relabels randomly generated `trace_id` / `span_id` values while preserving
//!   explicitly injected deterministic test IDs verbatim across spans, links, logs, and exemplars.
//! - Normalizes dynamic wall-clock timestamps while preserving explicit test timestamps verbatim
//!   and retaining raw timestamps for structural invariant checks.

use crate::capture::CapturedTelemetry;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, EntityRef, InstrumentationScope, KeyValue, any_value::Value as ProtoAnyVal,
};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint, Metric,
    NumberDataPoint, SummaryDataPoint, exemplar::Value as ExemplarVal, metric::Data as MetricData,
    number_data_point::Value as NumberVal,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{
    Span, Status as SpanStatus, span::Event as SpanEvent, span::Link as SpanLink,
    span::SpanKind as ProtoSpanKind, status::StatusCode as ProtoStatusCode,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// Wall-clock threshold separating explicitly injected test timestamps (e.g. `1_700_000_000_000_000_000`)
/// from live wall-clock timestamps (`>= 2025-06-15T00:00:00Z`).
const DYNAMIC_TIMESTAMP_THRESHOLD_NS: u64 = 1_750_000_000_000_000_000;

/// Allowlisted `telemetry.sdk.*` resource attribute keys stripped before diffing.
const STRIPPED_SDK_RESOURCE_KEYS: &[&str] = &[
    "telemetry.sdk.name",
    "telemetry.sdk.version",
    "telemetry.sdk.language",
];

/// Returns `true` for upstream OpenTelemetry SDK internal self-telemetry scopes
/// (e.g. Java OTel SDK's `io.opentelemetry.sdk.metrics`) stripped for apples-to-apples comparison.
fn is_sdk_self_telemetry_scope(name: &str) -> bool {
    name.starts_with("io.opentelemetry.sdk")
}

/// Normalizes a non-empty `exception.stacktrace` attribute value inside a span event to
/// `<non-empty stacktrace: first_line>` so harness stack frames (`runReference` vs `runMmap`)
/// do not cause false diffs while still asserting non-empty stacktrace and exception header match.
fn normalize_span_event_attrs(attrs: &mut [NormalizedAttr]) {
    for attr in attrs {
        if attr.key == "exception.stacktrace"
            && let NormalizedAnyValue::String(ref s) = attr.value
        {
            let first_line = s
                .lines()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .unwrap_or("");
            if !first_line.is_empty() {
                attr.value =
                    NormalizedAnyValue::String(format!("<non-empty stacktrace: {first_line}>"));
            }
        }
    }
}

/// `telemetry.sdk.*` attributes stripped from a single emitted OTLP `Resource` envelope.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StrippedSdkResourceAttrs {
    pub name: Option<String>,
    pub language: Option<String>,
    pub version: Option<String>,
}

impl StrippedSdkResourceAttrs {
    /// Returns `true` iff all three standard `telemetry.sdk.*` attributes are present and non-empty.
    pub fn is_complete(&self) -> bool {
        self.name.as_deref().is_some_and(|s| !s.is_empty())
            && self.language.as_deref().is_some_and(|s| !s.is_empty())
            && self.version.as_deref().is_some_and(|s| !s.is_empty())
    }
}

/// Canonical normalized view of captured OTLP telemetry.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NormalizedTelemetry {
    pub traces: Vec<NormalizedResourceSpans>,
    pub metrics: Vec<NormalizedResourceMetrics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metric_cycles: Vec<Vec<NormalizedResourceMetrics>>,
    pub logs: Vec<NormalizedResourceLogs>,
    #[serde(skip)]
    pub sdk_resource_attrs: Vec<StrippedSdkResourceAttrs>,
    #[serde(skip)]
    pub had_sdk_resource_attrs: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedAttr {
    pub key: String,
    pub value: NormalizedAnyValue,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum NormalizedAnyValue {
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(String),
    Array(Vec<NormalizedAnyValue>),
    KvList(Vec<NormalizedAttr>),
    Empty,
}

impl NormalizedAnyValue {
    /// Canonical string key used for deterministic sorting.
    pub fn sort_key(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NormalizedEntityRef {
    pub entity_type: String,
    pub schema_url: String,
    pub id_keys: Vec<String>,
    pub description_keys: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NormalizedResource {
    pub schema_url: String,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entity_refs: Vec<NormalizedEntityRef>,
}

impl NormalizedResource {
    pub fn identity_key(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn get_attr(&self, key: &str) -> Option<&NormalizedAnyValue> {
        self.attributes
            .iter()
            .find(|a| a.key == key)
            .map(|a| &a.value)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NormalizedScope {
    pub name: String,
    pub version: String,
    pub schema_url: String,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
}

impl NormalizedScope {
    pub fn identity_key(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// Normalized timestamp representation: explicit test timestamps are preserved verbatim,
/// while live wall-clock timestamps normalize to `Dynamic`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "ns")]
pub enum TimestampRepr {
    Zero,
    Explicit(u64),
    Dynamic,
}

impl TimestampRepr {
    pub fn from_raw(ns: u64) -> Self {
        if ns == 0 {
            Self::Zero
        } else if ns < DYNAMIC_TIMESTAMP_THRESHOLD_NS {
            Self::Explicit(ns)
        } else {
            Self::Dynamic
        }
    }
}

// ---------------------------------------------------------------------------
// Traces
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedResourceSpans {
    pub resource: NormalizedResource,
    pub scope_spans: Vec<NormalizedScopeSpans>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedScopeSpans {
    pub scope: NormalizedScope,
    pub spans: Vec<NormalizedSpan>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub trace_state: String,
    pub flags: u32,
    pub name: String,
    pub kind: String,
    pub start_time: TimestampRepr,
    pub end_time: TimestampRepr,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
    pub events: Vec<NormalizedSpanEvent>,
    pub dropped_events_count: u32,
    pub links: Vec<NormalizedSpanLink>,
    pub dropped_links_count: u32,
    pub status_code: String,
    pub status_message: String,
    #[serde(skip)]
    pub raw_start_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_end_time_unix_nano: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSpanEvent {
    pub name: String,
    pub time: TimestampRepr,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSpanLink {
    pub trace_id: String,
    pub span_id: String,
    pub trace_state: String,
    pub flags: u32,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedResourceMetrics {
    pub resource: NormalizedResource,
    pub scope_metrics: Vec<NormalizedScopeMetrics>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedScopeMetrics {
    pub scope: NormalizedScope,
    pub metrics: Vec<NormalizedMetric>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedMetric {
    pub name: String,
    pub description: String,
    pub unit: String,
    pub data: NormalizedMetricData,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum NormalizedMetricData {
    Sum {
        aggregation_temporality: String,
        is_monotonic: bool,
        data_points: Vec<NormalizedNumberDataPoint>,
    },
    Gauge {
        data_points: Vec<NormalizedNumberDataPoint>,
    },
    Histogram {
        aggregation_temporality: String,
        data_points: Vec<NormalizedHistogramDataPoint>,
    },
    ExponentialHistogram {
        aggregation_temporality: String,
        data_points: Vec<NormalizedExpHistogramDataPoint>,
    },
    Summary {
        data_points: Vec<NormalizedSummaryDataPoint>,
    },
    Empty,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum NormalizedNumber {
    Int(i64),
    Double(f64),
    None,
}

impl NormalizedNumber {
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            Self::Int(v) => Some(v as f64),
            Self::Double(v) => Some(v),
            Self::None => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedExemplar {
    pub filtered_attributes: Vec<NormalizedAttr>,
    pub time: TimestampRepr,
    pub value: NormalizedNumber,
    pub trace_id: String,
    pub span_id: String,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedNumberDataPoint {
    pub attributes: Vec<NormalizedAttr>,
    pub start_time: TimestampRepr,
    pub time: TimestampRepr,
    pub value: NormalizedNumber,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exemplars: Vec<NormalizedExemplar>,
    #[serde(skip)]
    pub raw_start_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedHistogramDataPoint {
    pub attributes: Vec<NormalizedAttr>,
    pub start_time: TimestampRepr,
    pub time: TimestampRepr,
    pub count: u64,
    pub sum: Option<f64>,
    pub bucket_counts: Vec<u64>,
    pub explicit_bounds: Vec<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exemplars: Vec<NormalizedExemplar>,
    #[serde(skip)]
    pub raw_start_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedExpBuckets {
    pub offset: i32,
    pub bucket_counts: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedExpHistogramDataPoint {
    pub attributes: Vec<NormalizedAttr>,
    pub start_time: TimestampRepr,
    pub time: TimestampRepr,
    pub count: u64,
    pub sum: Option<f64>,
    pub scale: i32,
    pub zero_count: u64,
    pub zero_threshold: f64,
    pub positive: NormalizedExpBuckets,
    pub negative: NormalizedExpBuckets,
    pub min: Option<f64>,
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exemplars: Vec<NormalizedExemplar>,
    #[serde(skip)]
    pub raw_start_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedSummaryDataPoint {
    pub attributes: Vec<NormalizedAttr>,
    pub start_time: TimestampRepr,
    pub time: TimestampRepr,
    pub count: u64,
    pub sum: f64,
    pub quantiles: Vec<(f64, f64)>,
    #[serde(skip)]
    pub raw_start_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
}

// ---------------------------------------------------------------------------
// Logs
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedResourceLogs {
    pub resource: NormalizedResource,
    pub scope_logs: Vec<NormalizedScopeLogs>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedScopeLogs {
    pub scope: NormalizedScope,
    pub log_records: Vec<NormalizedLogRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedLogRecord {
    pub time: TimestampRepr,
    pub observed_time: TimestampRepr,
    pub severity_number: i32,
    pub severity_text: String,
    pub event_name: String,
    pub trace_id: String,
    pub span_id: String,
    pub flags: u32,
    pub body: NormalizedAnyValue,
    pub attributes: Vec<NormalizedAttr>,
    pub dropped_attributes_count: u32,
    #[serde(skip)]
    pub raw_time_unix_nano: u64,
    #[serde(skip)]
    pub raw_observed_time_unix_nano: u64,
}

// ---------------------------------------------------------------------------
// Isomorphic ID Relabeler
// ---------------------------------------------------------------------------

#[derive(Default)]
struct IdRelabeler {
    trace_map: HashMap<Vec<u8>, String>,
    span_map: HashMap<Vec<u8>, String>,
    next_trace: usize,
    next_span: usize,
}

struct SpanSeed {
    scope_and_name: String,
    kind: i32,
    is_child: bool,
    events_len: usize,
    links_len: usize,
    trace_id: Vec<u8>,
    span_id: Vec<u8>,
}

type ResourceGroupMap<T> =
    BTreeMap<String, (NormalizedResource, BTreeMap<String, (NormalizedScope, T)>)>;

impl IdRelabeler {
    /// Returns `true` if the byte slice represents an explicitly injected deterministic test ID
    /// rather than a randomly generated 64-bit / 128-bit identifier.
    fn is_deterministic_id(bytes: &[u8]) -> bool {
        if bytes.is_empty() || bytes.iter().all(|&b| b == 0) {
            return true;
        }
        // Repeated single byte (e.g., 0x09 repeated, 0xaa repeated, 0x11 repeated).
        if bytes.iter().all(|&b| b == bytes[0]) {
            return true;
        }
        // Sequential ascending/descending bytes (e.g., 01 02 03 04 ...).
        if bytes.len() >= 4
            && bytes
                .windows(2)
                .all(|w| w[1] == w[0].wrapping_add(1) || w[1] == w[0].wrapping_sub(1))
        {
            return true;
        }
        // Mostly leading zeros (e.g., small integer test IDs like 00..0001).
        let leading_zeros = bytes.iter().take_while(|&&b| b == 0).count();
        leading_zeros >= bytes.len().saturating_sub(2)
    }

    fn seed_from_spans(&mut self, captured: &CapturedTelemetry) {
        // Collect all spans with deterministic topological sort keys before assigning IDs.
        let mut span_refs: Vec<SpanSeed> = Vec::new();
        for req in &captured.traces {
            for rs in &req.resource_spans {
                for ss in &rs.scope_spans {
                    let scope_name = ss
                        .scope
                        .as_ref()
                        .map(|s| s.name.clone())
                        .unwrap_or_default();
                    for sp in &ss.spans {
                        let is_root = sp.parent_span_id.is_empty()
                            || sp.parent_span_id.iter().all(|&b| b == 0);
                        span_refs.push(SpanSeed {
                            scope_and_name: format!("{scope_name}::{}", sp.name),
                            kind: sp.kind,
                            is_child: !is_root,
                            events_len: sp.events.len(),
                            links_len: sp.links.len(),
                            trace_id: sp.trace_id.clone(),
                            span_id: sp.span_id.clone(),
                        });
                    }
                }
            }
        }
        span_refs.sort_by(|a, b| {
            (
                &a.scope_and_name,
                a.kind,
                a.is_child,
                a.events_len,
                a.links_len,
            )
                .cmp(&(
                    &b.scope_and_name,
                    b.kind,
                    b.is_child,
                    b.events_len,
                    b.links_len,
                ))
        });

        for seed in span_refs {
            let _ = self.relabel_trace_id(&seed.trace_id);
            let _ = self.relabel_span_id(&seed.span_id);
        }
    }

    fn relabel_trace_id(&mut self, bytes: &[u8]) -> String {
        if bytes.is_empty() || bytes.iter().all(|&b| b == 0) {
            return String::new();
        }
        if Self::is_deterministic_id(bytes) {
            return hex_encode(bytes);
        }
        if let Some(alias) = self.trace_map.get(bytes) {
            return alias.clone();
        }
        self.next_trace += 1;
        let alias = format!("T{}", self.next_trace);
        self.trace_map.insert(bytes.to_vec(), alias.clone());
        alias
    }

    fn relabel_span_id(&mut self, bytes: &[u8]) -> String {
        if bytes.is_empty() || bytes.iter().all(|&b| b == 0) {
            return String::new();
        }
        if Self::is_deterministic_id(bytes) {
            return hex_encode(bytes);
        }
        if let Some(alias) = self.span_map.get(bytes) {
            return alias.clone();
        }
        self.next_span += 1;
        let alias = format!("S{}", self.next_span);
        self.span_map.insert(bytes.to_vec(), alias.clone());
        alias
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

// ---------------------------------------------------------------------------
// Conversion Helpers
// ---------------------------------------------------------------------------

fn normalize_any_value(val: Option<&AnyValue>) -> NormalizedAnyValue {
    let Some(av) = val else {
        return NormalizedAnyValue::Empty;
    };
    match av.value.as_ref() {
        None => NormalizedAnyValue::Empty,
        Some(ProtoAnyVal::StringValue(s)) => NormalizedAnyValue::String(s.clone()),
        Some(ProtoAnyVal::BoolValue(b)) => NormalizedAnyValue::Bool(*b),
        Some(ProtoAnyVal::IntValue(i)) => NormalizedAnyValue::Int(*i),
        Some(ProtoAnyVal::DoubleValue(d)) => NormalizedAnyValue::Double(*d),
        Some(ProtoAnyVal::BytesValue(b)) => NormalizedAnyValue::Bytes(hex_encode(b)),
        Some(ProtoAnyVal::ArrayValue(arr)) => NormalizedAnyValue::Array(
            arr.values
                .iter()
                .map(|v| normalize_any_value(Some(v)))
                .collect(),
        ),
        Some(ProtoAnyVal::KvlistValue(kv)) => {
            NormalizedAnyValue::KvList(normalize_attrs(&kv.values, false, None))
        }
        Some(ProtoAnyVal::StringValueStrindex(idx)) => {
            NormalizedAnyValue::String(format!("<strindex:{idx}>"))
        }
    }
}

fn normalize_attrs(
    kvs: &[KeyValue],
    strip_sdk: bool,
    mut stripped_sdk: Option<&mut StrippedSdkResourceAttrs>,
) -> Vec<NormalizedAttr> {
    let mut out = Vec::with_capacity(kvs.len());
    for kv in kvs {
        if strip_sdk && STRIPPED_SDK_RESOURCE_KEYS.contains(&kv.key.as_str()) {
            if let Some(ref mut sdk_attrs) = stripped_sdk
                && let NormalizedAnyValue::String(val) = normalize_any_value(kv.value.as_ref())
            {
                match kv.key.as_str() {
                    "telemetry.sdk.name" => sdk_attrs.name = Some(val),
                    "telemetry.sdk.language" => sdk_attrs.language = Some(val),
                    "telemetry.sdk.version" => sdk_attrs.version = Some(val),
                    _ => {}
                }
            }
            continue;
        }
        out.push(NormalizedAttr {
            key: kv.key.clone(),
            value: normalize_any_value(kv.value.as_ref()),
        });
    }
    out.sort_by(|a, b| {
        a.key
            .cmp(&b.key)
            .then_with(|| a.value.sort_key().cmp(&b.value.sort_key()))
    });
    out
}

fn normalize_entity_ref(er: &EntityRef) -> NormalizedEntityRef {
    let mut id_keys = er.id_keys.clone();
    id_keys.sort();
    let mut description_keys = er.description_keys.clone();
    description_keys.sort();
    NormalizedEntityRef {
        entity_type: er.r#type.clone(),
        schema_url: er.schema_url.clone(),
        id_keys,
        description_keys,
    }
}

fn normalize_resource(
    res: Option<&Resource>,
    schema_url: &str,
) -> (NormalizedResource, StrippedSdkResourceAttrs) {
    let mut stripped_sdk = StrippedSdkResourceAttrs::default();
    let Some(r) = res else {
        return (
            NormalizedResource {
                schema_url: schema_url.to_owned(),
                ..NormalizedResource::default()
            },
            stripped_sdk,
        );
    };
    let attributes = normalize_attrs(&r.attributes, true, Some(&mut stripped_sdk));
    let mut entity_refs: Vec<NormalizedEntityRef> =
        r.entity_refs.iter().map(normalize_entity_ref).collect();
    entity_refs.sort();
    (
        NormalizedResource {
            schema_url: schema_url.to_owned(),
            attributes,
            dropped_attributes_count: r.dropped_attributes_count,
            entity_refs,
        },
        stripped_sdk,
    )
}

fn normalize_scope(scope: Option<&InstrumentationScope>, schema_url: &str) -> NormalizedScope {
    let Some(s) = scope else {
        return NormalizedScope {
            schema_url: schema_url.to_owned(),
            ..NormalizedScope::default()
        };
    };
    NormalizedScope {
        name: s.name.clone(),
        version: s.version.clone(),
        schema_url: schema_url.to_owned(),
        attributes: normalize_attrs(&s.attributes, false, None),
        dropped_attributes_count: s.dropped_attributes_count,
    }
}

fn span_kind_name(kind: i32) -> String {
    match ProtoSpanKind::try_from(kind) {
        Ok(ProtoSpanKind::Internal) => "SPAN_KIND_INTERNAL".to_owned(),
        Ok(ProtoSpanKind::Server) => "SPAN_KIND_SERVER".to_owned(),
        Ok(ProtoSpanKind::Client) => "SPAN_KIND_CLIENT".to_owned(),
        Ok(ProtoSpanKind::Producer) => "SPAN_KIND_PRODUCER".to_owned(),
        Ok(ProtoSpanKind::Consumer) => "SPAN_KIND_CONSUMER".to_owned(),
        _ => "SPAN_KIND_UNSPECIFIED".to_owned(),
    }
}

fn status_code_name(code: i32) -> String {
    match ProtoStatusCode::try_from(code) {
        Ok(ProtoStatusCode::Ok) => "STATUS_CODE_OK".to_owned(),
        Ok(ProtoStatusCode::Error) => "STATUS_CODE_ERROR".to_owned(),
        _ => "STATUS_CODE_UNSET".to_owned(),
    }
}

fn temporality_name(t: i32) -> String {
    match AggregationTemporality::try_from(t) {
        Ok(AggregationTemporality::Delta) => "DELTA".to_owned(),
        Ok(AggregationTemporality::Cumulative) => "CUMULATIVE".to_owned(),
        _ => "UNSPECIFIED".to_owned(),
    }
}

fn normalize_span(sp: &Span, ids: &mut IdRelabeler) -> NormalizedSpan {
    let trace_id = ids.relabel_trace_id(&sp.trace_id);
    let span_id = ids.relabel_span_id(&sp.span_id);
    let parent_span_id = ids.relabel_span_id(&sp.parent_span_id);
    let events: Vec<NormalizedSpanEvent> = sp
        .events
        .iter()
        .map(|ev: &SpanEvent| {
            let mut attrs = normalize_attrs(&ev.attributes, false, None);
            normalize_span_event_attrs(&mut attrs);
            NormalizedSpanEvent {
                name: ev.name.clone(),
                time: TimestampRepr::from_raw(ev.time_unix_nano),
                attributes: attrs,
                dropped_attributes_count: ev.dropped_attributes_count,
                raw_time_unix_nano: ev.time_unix_nano,
            }
        })
        .collect();
    let links: Vec<NormalizedSpanLink> = sp
        .links
        .iter()
        .map(|lk: &SpanLink| NormalizedSpanLink {
            trace_id: ids.relabel_trace_id(&lk.trace_id),
            span_id: ids.relabel_span_id(&lk.span_id),
            trace_state: lk.trace_state.clone(),
            flags: lk.flags,
            attributes: normalize_attrs(&lk.attributes, false, None),
            dropped_attributes_count: lk.dropped_attributes_count,
        })
        .collect();
    let (status_code, status_message) = match sp.status.as_ref() {
        Some(SpanStatus { code, message }) => (status_code_name(*code), message.clone()),
        None => ("STATUS_CODE_UNSET".to_owned(), String::new()),
    };

    NormalizedSpan {
        trace_id,
        span_id,
        parent_span_id,
        trace_state: sp.trace_state.clone(),
        flags: sp.flags,
        name: sp.name.clone(),
        kind: span_kind_name(sp.kind),
        start_time: TimestampRepr::from_raw(sp.start_time_unix_nano),
        end_time: TimestampRepr::from_raw(sp.end_time_unix_nano),
        attributes: normalize_attrs(&sp.attributes, false, None),
        dropped_attributes_count: sp.dropped_attributes_count,
        events,
        dropped_events_count: sp.dropped_events_count,
        links,
        dropped_links_count: sp.dropped_links_count,
        status_code,
        status_message,
        raw_start_time_unix_nano: sp.start_time_unix_nano,
        raw_end_time_unix_nano: sp.end_time_unix_nano,
    }
}

fn normalize_exemplar(ex: &Exemplar, ids: &mut IdRelabeler) -> NormalizedExemplar {
    let value = match ex.value.as_ref() {
        Some(ExemplarVal::AsInt(v)) => NormalizedNumber::Int(*v),
        Some(ExemplarVal::AsDouble(v)) => NormalizedNumber::Double(*v),
        None => NormalizedNumber::None,
    };
    NormalizedExemplar {
        filtered_attributes: normalize_attrs(&ex.filtered_attributes, false, None),
        time: TimestampRepr::from_raw(ex.time_unix_nano),
        value,
        trace_id: ids.relabel_trace_id(&ex.trace_id),
        span_id: ids.relabel_span_id(&ex.span_id),
        raw_time_unix_nano: ex.time_unix_nano,
    }
}

fn sort_exemplars(exs: &mut [NormalizedExemplar]) {
    exs.sort_by(|a, b| {
        a.trace_id
            .cmp(&b.trace_id)
            .then_with(|| a.span_id.cmp(&b.span_id))
            .then_with(|| {
                serde_json::to_string(&a.filtered_attributes)
                    .unwrap_or_default()
                    .cmp(&serde_json::to_string(&b.filtered_attributes).unwrap_or_default())
            })
            .then_with(|| {
                serde_json::to_string(&a.value)
                    .unwrap_or_default()
                    .cmp(&serde_json::to_string(&b.value).unwrap_or_default())
            })
    });
}

fn attrs_sort_key(attrs: &[NormalizedAttr]) -> String {
    serde_json::to_string(attrs).unwrap_or_default()
}

fn normalize_number_dp(dp: &NumberDataPoint, ids: &mut IdRelabeler) -> NormalizedNumberDataPoint {
    let value = match dp.value.as_ref() {
        Some(NumberVal::AsInt(v)) => NormalizedNumber::Int(*v),
        Some(NumberVal::AsDouble(v)) => NormalizedNumber::Double(*v),
        None => NormalizedNumber::None,
    };
    let mut exemplars: Vec<NormalizedExemplar> = dp
        .exemplars
        .iter()
        .map(|e| normalize_exemplar(e, ids))
        .collect();
    sort_exemplars(&mut exemplars);
    NormalizedNumberDataPoint {
        attributes: normalize_attrs(&dp.attributes, false, None),
        start_time: TimestampRepr::from_raw(dp.start_time_unix_nano),
        time: TimestampRepr::from_raw(dp.time_unix_nano),
        value,
        exemplars,
        raw_start_time_unix_nano: dp.start_time_unix_nano,
        raw_time_unix_nano: dp.time_unix_nano,
    }
}

fn normalize_hist_dp(
    dp: &HistogramDataPoint,
    ids: &mut IdRelabeler,
) -> NormalizedHistogramDataPoint {
    let mut exemplars: Vec<NormalizedExemplar> = dp
        .exemplars
        .iter()
        .map(|e| normalize_exemplar(e, ids))
        .collect();
    sort_exemplars(&mut exemplars);
    NormalizedHistogramDataPoint {
        attributes: normalize_attrs(&dp.attributes, false, None),
        start_time: TimestampRepr::from_raw(dp.start_time_unix_nano),
        time: TimestampRepr::from_raw(dp.time_unix_nano),
        count: dp.count,
        sum: dp.sum,
        bucket_counts: dp.bucket_counts.clone(),
        explicit_bounds: dp.explicit_bounds.clone(),
        min: dp.min,
        max: dp.max,
        exemplars,
        raw_start_time_unix_nano: dp.start_time_unix_nano,
        raw_time_unix_nano: dp.time_unix_nano,
    }
}

fn normalize_exp_hist_dp(
    dp: &ExponentialHistogramDataPoint,
    ids: &mut IdRelabeler,
) -> NormalizedExpHistogramDataPoint {
    let mut exemplars: Vec<NormalizedExemplar> = dp
        .exemplars
        .iter()
        .map(|e| normalize_exemplar(e, ids))
        .collect();
    sort_exemplars(&mut exemplars);
    let positive = dp
        .positive
        .as_ref()
        .map(|b| NormalizedExpBuckets {
            offset: b.offset,
            bucket_counts: b.bucket_counts.clone(),
        })
        .unwrap_or_default();
    let negative = dp
        .negative
        .as_ref()
        .map(|b| NormalizedExpBuckets {
            offset: b.offset,
            bucket_counts: b.bucket_counts.clone(),
        })
        .unwrap_or_default();
    NormalizedExpHistogramDataPoint {
        attributes: normalize_attrs(&dp.attributes, false, None),
        start_time: TimestampRepr::from_raw(dp.start_time_unix_nano),
        time: TimestampRepr::from_raw(dp.time_unix_nano),
        count: dp.count,
        sum: dp.sum,
        scale: dp.scale,
        zero_count: dp.zero_count,
        zero_threshold: dp.zero_threshold,
        positive,
        negative,
        min: dp.min,
        max: dp.max,
        exemplars,
        raw_start_time_unix_nano: dp.start_time_unix_nano,
        raw_time_unix_nano: dp.time_unix_nano,
    }
}

fn normalize_summary_dp(dp: &SummaryDataPoint) -> NormalizedSummaryDataPoint {
    NormalizedSummaryDataPoint {
        attributes: normalize_attrs(&dp.attributes, false, None),
        start_time: TimestampRepr::from_raw(dp.start_time_unix_nano),
        time: TimestampRepr::from_raw(dp.time_unix_nano),
        count: dp.count,
        sum: dp.sum,
        quantiles: dp
            .quantile_values
            .iter()
            .map(|q| (q.quantile, q.value))
            .collect(),
        raw_start_time_unix_nano: dp.start_time_unix_nano,
        raw_time_unix_nano: dp.time_unix_nano,
    }
}

fn normalize_metric(m: &Metric, ids: &mut IdRelabeler) -> NormalizedMetric {
    let data = match m.data.as_ref() {
        Some(MetricData::Sum(s)) => {
            let mut dps: Vec<NormalizedNumberDataPoint> = s
                .data_points
                .iter()
                .map(|dp| normalize_number_dp(dp, ids))
                .collect();
            dps.sort_by_key(|a| attrs_sort_key(&a.attributes));
            NormalizedMetricData::Sum {
                aggregation_temporality: temporality_name(s.aggregation_temporality),
                is_monotonic: s.is_monotonic,
                data_points: dps,
            }
        }
        Some(MetricData::Gauge(g)) => {
            let mut dps: Vec<NormalizedNumberDataPoint> = g
                .data_points
                .iter()
                .map(|dp| normalize_number_dp(dp, ids))
                .collect();
            dps.sort_by_key(|a| attrs_sort_key(&a.attributes));
            NormalizedMetricData::Gauge { data_points: dps }
        }
        Some(MetricData::Histogram(h)) => {
            let mut dps: Vec<NormalizedHistogramDataPoint> = h
                .data_points
                .iter()
                .map(|dp| normalize_hist_dp(dp, ids))
                .collect();
            dps.sort_by_key(|a| attrs_sort_key(&a.attributes));
            NormalizedMetricData::Histogram {
                aggregation_temporality: temporality_name(h.aggregation_temporality),
                data_points: dps,
            }
        }
        Some(MetricData::ExponentialHistogram(eh)) => {
            let mut dps: Vec<NormalizedExpHistogramDataPoint> = eh
                .data_points
                .iter()
                .map(|dp| normalize_exp_hist_dp(dp, ids))
                .collect();
            dps.sort_by_key(|a| attrs_sort_key(&a.attributes));
            NormalizedMetricData::ExponentialHistogram {
                aggregation_temporality: temporality_name(eh.aggregation_temporality),
                data_points: dps,
            }
        }
        Some(MetricData::Summary(s)) => {
            let mut dps: Vec<NormalizedSummaryDataPoint> =
                s.data_points.iter().map(normalize_summary_dp).collect();
            dps.sort_by_key(|a| attrs_sort_key(&a.attributes));
            NormalizedMetricData::Summary { data_points: dps }
        }
        None => NormalizedMetricData::Empty,
    };

    NormalizedMetric {
        name: m.name.clone(),
        description: m.description.clone(),
        unit: m.unit.clone(),
        data,
    }
}

fn merge_single_cycle_metric(
    prev: NormalizedMetric,
    mut next: NormalizedMetric,
) -> NormalizedMetric {
    // When a single-cycle scenario spans a periodic metric flush followed by a shutdown flush of
    // unchanged cumulative state, the collector's unconditional exemplar reset leaves the second
    // batch with empty exemplars. Preserve the earlier non-empty exemplars per matching series so
    // single-cycle comparisons do not lose the exemplars exported on the first flush.
    // (Multi-cycle scenarios like F4 normalize each batch independently via `metric_cycles`.)
    match (&prev.data, &mut next.data) {
        (
            NormalizedMetricData::Sum {
                data_points: prev_dps,
                ..
            },
            NormalizedMetricData::Sum {
                data_points: next_dps,
                ..
            },
        )
        | (
            NormalizedMetricData::Gauge {
                data_points: prev_dps,
            },
            NormalizedMetricData::Gauge {
                data_points: next_dps,
            },
        ) => {
            for ndp in next_dps.iter_mut() {
                if ndp.exemplars.is_empty()
                    && let Some(pdp) = prev_dps.iter().find(|p| p.attributes == ndp.attributes)
                    && !pdp.exemplars.is_empty()
                {
                    ndp.exemplars = pdp.exemplars.clone();
                }
            }
        }
        (
            NormalizedMetricData::Histogram {
                data_points: prev_dps,
                ..
            },
            NormalizedMetricData::Histogram {
                data_points: next_dps,
                ..
            },
        ) => {
            for ndp in next_dps.iter_mut() {
                if ndp.exemplars.is_empty()
                    && let Some(pdp) = prev_dps.iter().find(|p| p.attributes == ndp.attributes)
                    && !pdp.exemplars.is_empty()
                {
                    ndp.exemplars = pdp.exemplars.clone();
                }
            }
        }
        (
            NormalizedMetricData::ExponentialHistogram {
                data_points: prev_dps,
                ..
            },
            NormalizedMetricData::ExponentialHistogram {
                data_points: next_dps,
                ..
            },
        ) => {
            for ndp in next_dps.iter_mut() {
                if ndp.exemplars.is_empty()
                    && let Some(pdp) = prev_dps.iter().find(|p| p.attributes == ndp.attributes)
                    && !pdp.exemplars.is_empty()
                {
                    ndp.exemplars = pdp.exemplars.clone();
                }
            }
        }
        _ => {}
    }
    next
}

fn normalize_metrics_slice(
    reqs: &[ExportMetricsServiceRequest],
    ids: &mut IdRelabeler,
    mut sdk_resource_attrs: Option<&mut Vec<StrippedSdkResourceAttrs>>,
    preserve_exemplars: bool,
) -> Vec<NormalizedResourceMetrics> {
    // Merge by (Resource identity, Scope identity).
    // If the same metric appears in multiple batches in a single-cycle scenario (e.g., periodic flush
    // followed by shutdown flush of cumulative state), keep the latest batch snapshot per metric name,
    // preserving earlier non-empty exemplars when `preserve_exemplars` is true (single-cycle mode).
    let mut by_res: ResourceGroupMap<BTreeMap<String, NormalizedMetric>> = BTreeMap::new();

    for req in reqs {
        for rm in &req.resource_metrics {
            let (nres, stripped_sdk) = normalize_resource(rm.resource.as_ref(), &rm.schema_url);
            let mut emitted_any = false;
            let res_key = nres.identity_key();
            for sm in &rm.scope_metrics {
                let nscope = normalize_scope(sm.scope.as_ref(), &sm.schema_url);
                if is_sdk_self_telemetry_scope(&nscope.name) || sm.metrics.is_empty() {
                    continue;
                }
                emitted_any = true;
                let (_, scopes) = by_res
                    .entry(res_key.clone())
                    .or_insert_with(|| (nres.clone(), BTreeMap::new()));
                let scope_key = nscope.identity_key();
                let (_, metrics_map) = scopes
                    .entry(scope_key)
                    .or_insert_with(|| (nscope, BTreeMap::new()));
                for m in &sm.metrics {
                    let nm = normalize_metric(m, ids);
                    let name = nm.name.clone();
                    if preserve_exemplars && let Some(prev) = metrics_map.remove(&name) {
                        metrics_map.insert(name, merge_single_cycle_metric(prev, nm));
                    } else {
                        metrics_map.insert(name, nm);
                    }
                }
            }
            if emitted_any && let Some(ref mut list) = sdk_resource_attrs {
                list.push(stripped_sdk);
            }
        }
    }

    by_res
        .into_values()
        .map(|(resource, scopes)| NormalizedResourceMetrics {
            resource,
            scope_metrics: scopes
                .into_values()
                .map(|(scope, metrics_map)| NormalizedScopeMetrics {
                    scope,
                    metrics: metrics_map.into_values().collect(),
                })
                .filter(|sm| !sm.metrics.is_empty())
                .collect(),
        })
        .filter(|rm| !rm.scope_metrics.is_empty())
        .collect()
}

fn normalize_log(rec: &LogRecord, ids: &mut IdRelabeler) -> NormalizedLogRecord {
    NormalizedLogRecord {
        time: TimestampRepr::from_raw(rec.time_unix_nano),
        observed_time: TimestampRepr::from_raw(rec.observed_time_unix_nano),
        severity_number: rec.severity_number,
        severity_text: rec.severity_text.clone(),
        event_name: rec.event_name.clone(),
        trace_id: ids.relabel_trace_id(&rec.trace_id),
        span_id: ids.relabel_span_id(&rec.span_id),
        flags: rec.flags,
        body: normalize_any_value(rec.body.as_ref()),
        attributes: normalize_attrs(&rec.attributes, false, None),
        dropped_attributes_count: rec.dropped_attributes_count,
        raw_time_unix_nano: rec.time_unix_nano,
        raw_observed_time_unix_nano: rec.observed_time_unix_nano,
    }
}

/// Normalizes raw captured OTLP batches into a canonical comparable structure.
pub fn normalize(captured: &CapturedTelemetry, multi_cycle: bool) -> NormalizedTelemetry {
    let mut ids = IdRelabeler::default();
    ids.seed_from_spans(captured);

    let mut sdk_resource_attrs: Vec<StrippedSdkResourceAttrs> = Vec::new();

    // 1. Traces: merge by (Resource, Scope) and canonically sort spans.
    let mut traces_by_res: ResourceGroupMap<Vec<NormalizedSpan>> = BTreeMap::new();

    for req in &captured.traces {
        for rs in &req.resource_spans {
            let (nres, stripped_sdk) = normalize_resource(rs.resource.as_ref(), &rs.schema_url);
            let mut emitted_any = false;
            let res_key = nres.identity_key();
            for ss in &rs.scope_spans {
                let nscope = normalize_scope(ss.scope.as_ref(), &ss.schema_url);
                if is_sdk_self_telemetry_scope(&nscope.name) || ss.spans.is_empty() {
                    continue;
                }
                emitted_any = true;
                let (_, scopes) = traces_by_res
                    .entry(res_key.clone())
                    .or_insert_with(|| (nres.clone(), BTreeMap::new()));
                let scope_key = nscope.identity_key();
                let (_, spans) = scopes
                    .entry(scope_key)
                    .or_insert_with(|| (nscope, Vec::new()));
                for sp in &ss.spans {
                    spans.push(normalize_span(sp, &mut ids));
                }
            }
            if emitted_any {
                sdk_resource_attrs.push(stripped_sdk);
            }
        }
    }

    let traces: Vec<NormalizedResourceSpans> = traces_by_res
        .into_values()
        .map(|(resource, scopes)| NormalizedResourceSpans {
            resource,
            scope_spans: scopes
                .into_values()
                .map(|(scope, mut spans)| {
                    spans.sort_by(|a, b| {
                        a.name
                            .cmp(&b.name)
                            .then_with(|| a.kind.cmp(&b.kind))
                            .then_with(|| a.parent_span_id.cmp(&b.parent_span_id))
                            .then_with(|| a.trace_id.cmp(&b.trace_id))
                            .then_with(|| a.span_id.cmp(&b.span_id))
                    });
                    NormalizedScopeSpans { scope, spans }
                })
                .filter(|ss| !ss.spans.is_empty())
                .collect(),
        })
        .filter(|rs| !rs.scope_spans.is_empty())
        .collect();

    // 2. Metrics: merged view + optional ordered per-cycle snapshots.
    let metrics = normalize_metrics_slice(
        &captured.metrics,
        &mut ids,
        Some(&mut sdk_resource_attrs),
        !multi_cycle,
    );
    let metric_cycles = if multi_cycle {
        captured
            .metrics
            .iter()
            .map(|req| normalize_metrics_slice(std::slice::from_ref(req), &mut ids, None, false))
            .filter(|cycle| !cycle.is_empty())
            .collect()
    } else {
        Vec::new()
    };

    // 3. Logs: merge by (Resource, Scope) and canonically sort records.
    let mut logs_by_res: ResourceGroupMap<Vec<NormalizedLogRecord>> = BTreeMap::new();

    for req in &captured.logs {
        for rl in &req.resource_logs {
            let (nres, stripped_sdk) = normalize_resource(rl.resource.as_ref(), &rl.schema_url);
            let mut emitted_any = false;
            let res_key = nres.identity_key();
            for sl in &rl.scope_logs {
                let nscope = normalize_scope(sl.scope.as_ref(), &sl.schema_url);
                if is_sdk_self_telemetry_scope(&nscope.name) || sl.log_records.is_empty() {
                    continue;
                }
                emitted_any = true;
                let (_, scopes) = logs_by_res
                    .entry(res_key.clone())
                    .or_insert_with(|| (nres.clone(), BTreeMap::new()));
                let scope_key = nscope.identity_key();
                let (_, records) = scopes
                    .entry(scope_key)
                    .or_insert_with(|| (nscope, Vec::new()));
                for rec in &sl.log_records {
                    records.push(normalize_log(rec, &mut ids));
                }
            }
            if emitted_any {
                sdk_resource_attrs.push(stripped_sdk);
            }
        }
    }

    let logs: Vec<NormalizedResourceLogs> = logs_by_res
        .into_values()
        .map(|(resource, scopes)| NormalizedResourceLogs {
            resource,
            scope_logs: scopes
                .into_values()
                .map(|(scope, mut log_records)| {
                    log_records.sort_by(|a, b| {
                        a.event_name
                            .cmp(&b.event_name)
                            .then_with(|| a.severity_number.cmp(&b.severity_number))
                            .then_with(|| a.body.sort_key().cmp(&b.body.sort_key()))
                            .then_with(|| {
                                attrs_sort_key(&a.attributes).cmp(&attrs_sort_key(&b.attributes))
                            })
                    });
                    NormalizedScopeLogs { scope, log_records }
                })
                .filter(|sl| !sl.log_records.is_empty())
                .collect(),
        })
        .filter(|rl| !rl.scope_logs.is_empty())
        .collect();

    let had_sdk_resource_attrs = !sdk_resource_attrs.is_empty()
        && sdk_resource_attrs
            .iter()
            .all(StrippedSdkResourceAttrs::is_complete);

    NormalizedTelemetry {
        traces,
        metrics,
        metric_cycles,
        logs,
        sdk_resource_attrs,
        had_sdk_resource_attrs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};

    fn kv_str(k: &str, v: &str) -> KeyValue {
        KeyValue {
            key: k.to_owned(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(ProtoAnyVal::StringValue(v.to_owned())),
            }),
        }
    }

    #[test]
    fn normalizer_relabels_random_ids_and_preserves_explicit_ids() {
        let random_tid = vec![
            0xa7, 0x3b, 0x91, 0x4c, 0xd2, 0x8e, 0x55, 0x19, 0xf0, 0x62, 0x34, 0x77, 0xbc, 0x21,
            0x9e, 0x05,
        ];
        let random_sid = vec![0x4d, 0x9a, 0x12, 0xe8, 0x71, 0x3c, 0x5f, 0x80];
        let explicit_tid = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let explicit_sid = vec![1, 2, 3, 4, 5, 6, 7, 8];

        let captured = CapturedTelemetry {
            traces: vec![ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    resource: Some(Resource {
                        attributes: vec![
                            kv_str("telemetry.sdk.name", "opentelemetry"),
                            kv_str("telemetry.sdk.language", "rust"),
                            kv_str("telemetry.sdk.version", "0.33.1"),
                            kv_str("service.name", "conformance-svc"),
                            kv_str("z.key", "z"),
                            kv_str("a.key", "a"),
                        ],
                        dropped_attributes_count: 0,
                        entity_refs: vec![],
                    }),
                    scope_spans: vec![ScopeSpans {
                        scope: Some(InstrumentationScope {
                            name: "test.scope".to_owned(),
                            version: "1.0.0".to_owned(),
                            attributes: vec![],
                            dropped_attributes_count: 0,
                        }),
                        spans: vec![
                            Span {
                                trace_id: random_tid.clone(),
                                span_id: random_sid.clone(),
                                name: "root".to_owned(),
                                kind: ProtoSpanKind::Server as i32,
                                start_time_unix_nano: 1_770_000_000_000_000_000,
                                end_time_unix_nano: 1_770_000_000_001_000_000,
                                ..Default::default()
                            },
                            Span {
                                trace_id: explicit_tid.clone(),
                                span_id: explicit_sid.clone(),
                                parent_span_id: random_sid.clone(),
                                name: "explicit".to_owned(),
                                kind: ProtoSpanKind::Client as i32,
                                start_time_unix_nano: 1_700_000_000_000_000_000,
                                end_time_unix_nano: 1_700_000_000_000_500_000,
                                ..Default::default()
                            },
                        ],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
            metrics: vec![],
            logs: vec![ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: Some(Resource {
                        attributes: vec![
                            kv_str("telemetry.sdk.name", "opentelemetry"),
                            kv_str("telemetry.sdk.language", "rust"),
                            kv_str("telemetry.sdk.version", "0.33.1"),
                            kv_str("service.name", "conformance-svc"),
                        ],
                        ..Default::default()
                    }),
                    scope_logs: vec![ScopeLogs {
                        scope: Some(InstrumentationScope {
                            name: "test.scope".to_owned(),
                            ..Default::default()
                        }),
                        log_records: vec![LogRecord {
                            trace_id: random_tid,
                            span_id: random_sid,
                            time_unix_nano: 1_700_000_000_000_000_000,
                            observed_time_unix_nano: 1_700_000_000_000_500_000,
                            body: Some(AnyValue {
                                value: Some(ProtoAnyVal::StringValue("hello".to_owned())),
                            }),
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
        };

        let norm = normalize(&captured, false);
        assert!(norm.had_sdk_resource_attrs);
        let res = &norm.traces[0].resource;
        // telemetry.sdk.name stripped, remaining sorted alphabetically
        let keys: Vec<&str> = res.attributes.iter().map(|a| a.key.as_str()).collect();
        assert_eq!(keys, vec!["a.key", "service.name", "z.key"]);

        let spans = &norm.traces[0].scope_spans[0].spans;
        assert_eq!(spans.len(), 2);
        // Sorted by name: "explicit", "root"
        assert_eq!(spans[0].name, "explicit");
        assert_eq!(spans[0].trace_id, "0102030405060708090a0b0c0d0e0f10");
        assert_eq!(spans[0].span_id, "0102030405060708");
        assert_eq!(spans[0].parent_span_id, "S1");
        assert_eq!(
            spans[0].start_time,
            TimestampRepr::Explicit(1_700_000_000_000_000_000)
        );

        assert_eq!(spans[1].name, "root");
        assert_eq!(spans[1].trace_id, "T1");
        assert_eq!(spans[1].span_id, "S1");
        assert_eq!(spans[1].start_time, TimestampRepr::Dynamic);

        // Log correlates to exact same relabeled T1/S1
        let log = &norm.logs[0].scope_logs[0].log_records[0];
        assert_eq!(log.trace_id, "T1");
        assert_eq!(log.span_id, "S1");
        assert_eq!(log.time, TimestampRepr::Explicit(1_700_000_000_000_000_000));
    }

    #[test]
    fn normalizer_strips_sdk_self_telemetry_scopes_and_drops_empty_envelopes() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData, number_data_point::Value as NumberVal,
        };

        let captured = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(Resource {
                        attributes: vec![kv_str("service.name", "conformance-svc")],
                        ..Default::default()
                    }),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(InstrumentationScope {
                            name: "io.opentelemetry.sdk.metrics".to_owned(),
                            ..Default::default()
                        }),
                        metrics: vec![Metric {
                            name: "otel.sdk.metric_reader.collection.duration".to_owned(),
                            data: Some(MetricData::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    value: Some(NumberVal::AsDouble(0.001)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
        };

        let norm = normalize(&captured, false);
        assert!(
            norm.metrics.is_empty(),
            "ResourceMetrics containing only io.opentelemetry.sdk.* self-telemetry must be dropped"
        );
    }

    #[test]
    fn normalizer_normalizes_exception_stacktrace_header_in_span_events() {
        let make_cap = |frame: &str| CapturedTelemetry {
            traces: vec![ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    resource: Some(Resource {
                        attributes: vec![kv_str("service.name", "conformance-svc")],
                        ..Default::default()
                    }),
                    scope_spans: vec![ScopeSpans {
                        scope: Some(InstrumentationScope {
                            name: "conformance.b2".to_owned(),
                            ..Default::default()
                        }),
                        spans: vec![Span {
                            trace_id: vec![1; 16],
                            span_id: vec![2; 8],
                            name: "b2.final.name".to_owned(),
                            kind: ProtoSpanKind::Internal as i32,
                            events: vec![SpanEvent {
                                name: "exception".to_owned(),
                                time_unix_nano: 1_700_000_000_200_000_000,
                                attributes: vec![
                                    kv_str("exception.message", "disk full"),
                                    kv_str(
                                        "exception.stacktrace",
                                        &format!("Error: disk full\n    at {frame} (file.mjs:42)"),
                                    ),
                                ],
                                dropped_attributes_count: 0,
                            }],
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
            metrics: vec![],
            logs: vec![],
        };

        let norm_ref = normalize(&make_cap("runReference"), false);
        let norm_mmap = normalize(&make_cap("runMmap"), false);
        let st_ref = &norm_ref.traces[0].scope_spans[0].spans[0].events[0].attributes[1];
        let st_mmap = &norm_mmap.traces[0].scope_spans[0].spans[0].events[0].attributes[1];
        assert_eq!(st_ref.key, "exception.stacktrace");
        assert_eq!(
            st_ref.value,
            NormalizedAnyValue::String("<non-empty stacktrace: Error: disk full>".to_owned())
        );
        assert_eq!(st_ref, st_mmap);
    }

    #[test]
    fn normalizer_preserves_exemplars_across_single_cycle_flushes_but_not_multi_cycle() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, exemplar::Value as ExVal,
            number_data_point::Value as NumVal,
        };

        let make_batch = |with_exemplar: bool| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "conformance-svc")],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "conformance.f2".to_owned(),
                        ..Default::default()
                    }),
                    metrics: vec![Metric {
                        name: "f2.http.requests".to_owned(),
                        description: String::new(),
                        unit: String::new(),
                        metadata: vec![],
                        data: Some(MetricData::Sum(Sum {
                            aggregation_temporality: 2,
                            is_monotonic: true,
                            data_points: vec![NumberDataPoint {
                                attributes: vec![kv_str("http.method", "POST")],
                                start_time_unix_nano: 1_700_000_000_000_000_000,
                                time_unix_nano: 1_700_000_000_100_000_000,
                                value: Some(NumVal::AsInt(1)),
                                exemplars: if with_exemplar {
                                    vec![Exemplar {
                                        filtered_attributes: vec![kv_str("request.id", "req-042")],
                                        time_unix_nano: 1_700_000_000_050_000_000,
                                        span_id: vec![2; 8],
                                        trace_id: vec![1; 16],
                                        value: Some(ExVal::AsInt(1)),
                                    }]
                                } else {
                                    vec![]
                                },
                                flags: 0,
                            }],
                        })),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let captured = CapturedTelemetry {
            traces: vec![],
            metrics: vec![make_batch(true), make_batch(false)],
            logs: vec![],
        };

        // Single-cycle mode (e.g. F2): preserves Cycle 1 exemplar when shutdown flush has [].
        let single = normalize(&captured, false);
        let NormalizedMetricData::Sum { data_points, .. } =
            &single.metrics[0].scope_metrics[0].metrics[0].data
        else {
            panic!("expected Sum");
        };
        assert_eq!(data_points[0].exemplars.len(), 1);

        // Multi-cycle mode (e.g. F4): final snapshot and Cycle 2 retain empty exemplars.
        let multi = normalize(&captured, true);
        let NormalizedMetricData::Sum { data_points, .. } =
            &multi.metrics[0].scope_metrics[0].metrics[0].data
        else {
            panic!("expected Sum");
        };
        assert!(data_points[0].exemplars.is_empty());
        assert_eq!(multi.metric_cycles.len(), 2);
    }

    #[test]
    fn normalizer_tracks_strict_sdk_resource_attrs_and_ignores_self_telemetry() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData, number_data_point::Value as NumberVal,
        };

        let make_metric_envelope = |scope: &str, attrs: Vec<KeyValue>| ResourceMetrics {
            resource: Some(Resource {
                attributes: attrs,
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: scope.to_owned(),
                    ..Default::default()
                }),
                metrics: vec![Metric {
                    name: "m".to_owned(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            value: Some(NumberVal::AsInt(1)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        };

        // 1. Complete telemetry.sdk.* alongside an ignored io.opentelemetry.sdk.* envelope
        let complete = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![
                    make_metric_envelope(
                        "conformance.test",
                        vec![
                            kv_str("service.name", "svc"),
                            kv_str("telemetry.sdk.name", "otlp-mmap"),
                            kv_str("telemetry.sdk.language", "rust"),
                            kv_str("telemetry.sdk.version", "0.2.0"),
                        ],
                    ),
                    // Self-telemetry without telemetry.sdk.* must be dropped and ignored.
                    make_metric_envelope(
                        "io.opentelemetry.sdk.metrics",
                        vec![kv_str("service.name", "svc")],
                    ),
                ],
            }],
        };
        let norm = normalize(&complete, true);
        assert!(norm.had_sdk_resource_attrs);
        assert_eq!(norm.sdk_resource_attrs.len(), 1);
        assert_eq!(
            norm.sdk_resource_attrs[0],
            StrippedSdkResourceAttrs {
                name: Some("otlp-mmap".to_owned()),
                language: Some("rust".to_owned()),
                version: Some("0.2.0".to_owned()),
            }
        );

        // 2. Missing telemetry.sdk.version -> had_sdk_resource_attrs == false
        let partial = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![make_metric_envelope(
                    "conformance.test",
                    vec![
                        kv_str("telemetry.sdk.name", "otlp-mmap"),
                        kv_str("telemetry.sdk.language", "go"),
                    ],
                )],
            }],
        };
        let norm_partial = normalize(&partial, false);
        assert!(!norm_partial.had_sdk_resource_attrs);
        assert_eq!(norm_partial.sdk_resource_attrs.len(), 1);
        assert_eq!(norm_partial.sdk_resource_attrs[0].version, None);

        // 3. Empty version string -> had_sdk_resource_attrs == false
        let empty_val = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![make_metric_envelope(
                    "conformance.test",
                    vec![
                        kv_str("telemetry.sdk.name", "otlp-mmap"),
                        kv_str("telemetry.sdk.language", "go"),
                        kv_str("telemetry.sdk.version", ""),
                    ],
                )],
            }],
        };
        assert!(!normalize(&empty_val, false).had_sdk_resource_attrs);

        // 4. Empty telemetry -> empty vec and false
        let empty_cap = CapturedTelemetry::default();
        let norm_empty = normalize(&empty_cap, false);
        assert!(norm_empty.sdk_resource_attrs.is_empty());
        assert!(!norm_empty.had_sdk_resource_attrs);
    }
}
