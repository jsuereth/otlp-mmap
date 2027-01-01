#![deny(unsafe_code)]

//! Compact, dictionary-interned native telemetry batches for zero-protobuf `mmap -> Arrow`
//! OTAP encoding and lower-allocation OTLP export.
//!
//! Instead of eagerly allocating `prost` `KeyValue`/`AnyValue`/`Span`/`LogRecord` trees and
//! heap-copying every dictionary-interned string and fixed-size `trace_id`/`span_id`,
//! `EventCollector` and `ActiveSpans` buffer records in these compact structs:
//! - Attribute keys and dictionary-interned string values share `Arc<String>` directly from
//!   `DictionaryReader`'s wait-free L1 cache (zero per-record heap copies).
//! - Standard severity names (`"INFO"`, `"WARN"`, `"ERROR"`, etc.) use `&'static str`.
//! - `trace_id`, `span_id`, and `parent_span_id` are stored inline (`[u8; 16]` / `[u8; 8]`).
//! - Up to 4 attributes per span/log are stored inline via `SmallVec<[CompactAttr; 4]>`.
//!
//! On OTAP export, `CompactTracesBatch` and `CompactLogsBatch` implement
//! `otel-arrow-dfe-pdata-views` traits directly (`crate::otap_views`), bypassing both `prost`
//! struct construction and protobuf serialize/re-parse completely.

use crate::config::{DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT, OversizedBytesPolicy};
use ahash::{AHashMap, AHashSet};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue as ProtoAnyValue, ArrayValue, EntityRef as ProtoEntityRef,
    InstrumentationScope as ProtoScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use opentelemetry_proto::tonic::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status,
    span::{Event, Link},
};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
use otlp_mmap_core::tlv::{AnyValueView, OwnedAnyValue, OwnedTlvAttr, TlvAttrView};
use smallvec::SmallVec;
use std::sync::{Arc, OnceLock};

/// Returns a shared process-wide empty `Arc<String>` without heap allocation on fallback paths.
#[inline]
pub fn empty_arc_str() -> Arc<String> {
    static EMPTY: OnceLock<Arc<String>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::new(String::new())))
}

/// Safely resolves a 64-bit TLV dictionary reference to a shared `Arc<String>` from
/// `DictionaryReader`'s wait-free L1 cache (rejecting `> u32::MAX` per `R-17`).
#[inline]
pub fn resolve_dict_arc64(dict: &DictionaryReader, r: u64) -> Arc<String> {
    u32::try_from(r)
        .ok()
        .and_then(|r32| dict.get_string(r32).ok())
        .unwrap_or_else(empty_arc_str)
}

/// Low-allocation string representation supporting empty, static, dictionary-interned, and owned strings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CompactStr {
    #[default]
    Empty,
    Static(&'static str),
    Dict(Arc<String>),
    Owned(String),
}

impl CompactStr {
    /// Interns common OTel log severity text values as `&'static str` with zero heap allocation.
    #[inline]
    pub fn from_severity_text(s: &str) -> Self {
        match s {
            "" => Self::Empty,
            "TRACE" => Self::Static("TRACE"),
            "TRACE2" => Self::Static("TRACE2"),
            "TRACE3" => Self::Static("TRACE3"),
            "TRACE4" => Self::Static("TRACE4"),
            "DEBUG" => Self::Static("DEBUG"),
            "DEBUG2" => Self::Static("DEBUG2"),
            "DEBUG3" => Self::Static("DEBUG3"),
            "DEBUG4" => Self::Static("DEBUG4"),
            "INFO" => Self::Static("INFO"),
            "INFO2" => Self::Static("INFO2"),
            "INFO3" => Self::Static("INFO3"),
            "INFO4" => Self::Static("INFO4"),
            "WARN" => Self::Static("WARN"),
            "WARN2" => Self::Static("WARN2"),
            "WARN3" => Self::Static("WARN3"),
            "WARN4" => Self::Static("WARN4"),
            "WARNING" => Self::Static("WARNING"),
            "ERROR" => Self::Static("ERROR"),
            "ERROR2" => Self::Static("ERROR2"),
            "ERROR3" => Self::Static("ERROR3"),
            "ERROR4" => Self::Static("ERROR4"),
            "FATAL" => Self::Static("FATAL"),
            "FATAL2" => Self::Static("FATAL2"),
            "FATAL3" => Self::Static("FATAL3"),
            "FATAL4" => Self::Static("FATAL4"),
            "info" => Self::Static("info"),
            "warn" => Self::Static("warn"),
            "error" => Self::Static("error"),
            "debug" => Self::Static("debug"),
            "trace" => Self::Static("trace"),
            "fatal" => Self::Static("fatal"),
            other => Self::Owned(other.to_owned()),
        }
    }

    #[inline]
    pub fn from_str_opt(s: &str) -> Self {
        if s.is_empty() {
            Self::Empty
        } else {
            Self::Owned(s.to_owned())
        }
    }

    #[inline]
    pub fn from_dict_ref(dict: &DictionaryReader, r: u32) -> Self {
        if r == 0 {
            return Self::Empty;
        }
        match dict.get_string(r) {
            Ok(arc) if !arc.is_empty() => Self::Dict(arc),
            _ => Self::Empty,
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Empty => "",
            Self::Static(s) => s,
            Self::Dict(a) => a.as_str(),
            Self::Owned(s) => s.as_str(),
        }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.as_str().as_bytes()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.as_str().is_empty()
    }

    #[inline]
    pub fn as_non_empty_bytes(&self) -> Option<&[u8]> {
        let b = self.as_bytes();
        (!b.is_empty()).then_some(b)
    }

    #[inline]
    pub fn into_string(self) -> String {
        match self {
            Self::Empty => String::new(),
            Self::Static(s) => s.to_owned(),
            Self::Dict(a) => a.as_str().to_owned(),
            Self::Owned(s) => s,
        }
    }
}

/// Compact representation of an OTel `AnyValue` reusing `Arc<String>` for dictionary references.
#[derive(Debug, Clone, PartialEq)]
pub enum CompactAnyValue {
    Empty,
    DictStr(Arc<String>),
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<CompactAnyValue>),
    KvList(Vec<CompactAttr>),
}

/// Attribute value truncation, nesting depth, and oversized `Bytes` enforcement policy
/// applied to span, span event, span link, and log record attributes (never `LogRecord.body`
/// or `Resource` attributes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttributeValueLimits {
    pub max_len: Option<usize>,
    pub max_depth: usize,
    pub oversized_bytes_policy: OversizedBytesPolicy,
}

impl Default for AttributeValueLimits {
    fn default() -> Self {
        Self {
            max_len: None,
            max_depth: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
            oversized_bytes_policy: OversizedBytesPolicy::Redact,
        }
    }
}

#[cold]
#[inline(never)]
fn warn_redacted_oversized_bytes(redacted_byte_fields: usize, limit: usize) {
    tracing::warn!(
        redacted_byte_fields,
        attribute_value_length_limit = limit,
        "redacted {redacted_byte_fields} oversized AnyValue::Bytes attribute field(s) to Empty under oversized_bytes_policy=redact (set distribution.otlp_mmap.oversized_bytes_policy: truncate for literal byte truncation)"
    );
}

impl CompactAnyValue {
    /// Converts a borrowed TLV `AnyValueView` into a `CompactAnyValue` WITHOUT attribute
    /// length/depth/bytes limits (used for `LogRecord.body` and unrestricted contexts).
    pub fn from_tlv_view(val: &AnyValueView<'_>, dict: &DictionaryReader) -> Self {
        match *val {
            AnyValueView::Empty => Self::Empty,
            AnyValueView::String(s) => Self::String(s.to_owned()),
            AnyValueView::Bool(b) => Self::Bool(b),
            AnyValueView::Int(i) => Self::Int(i),
            AnyValueView::Double(d) => Self::Double(d),
            AnyValueView::Bytes(b) => Self::Bytes(b.to_vec()),
            AnyValueView::ValueRef(r) => Self::DictStr(resolve_dict_arc64(dict, r)),
            AnyValueView::Array { .. } => {
                let mut values = Vec::new();
                if let Some(iter) = val.array_iter() {
                    for item in iter.flatten() {
                        values.push(Self::from_tlv_view(&item, dict));
                    }
                }
                Self::Array(values)
            }
            AnyValueView::KvList { .. } => {
                let mut values = Vec::new();
                if let Some(iter) = val.kvlist_iter() {
                    for attr in iter.flatten() {
                        values.push(CompactAttr::from_tlv_view(&attr, dict));
                    }
                }
                Self::KvList(values)
            }
        }
    }

    /// Converts a borrowed TLV `AnyValueView` into a `CompactAnyValue`, enforcing an optional
    /// Unicode-character `attribute_value_length_limit`, default depth limit (`64`), and
    /// default `OversizedBytesPolicy::Redact`.
    pub fn from_tlv_view_with_limit(
        val: &AnyValueView<'_>,
        dict: &DictionaryReader,
        max_len: Option<usize>,
    ) -> Self {
        Self::from_tlv_view_with_limits(
            val,
            dict,
            AttributeValueLimits {
                max_len,
                ..AttributeValueLimits::default()
            },
        )
    }

    /// Converts a borrowed TLV `AnyValueView` into a `CompactAnyValue`, enforcing Unicode
    /// character length limits, nesting depth limits (starting at depth `1` for top-level
    /// attribute values), and `OversizedBytesPolicy` across top-level values and nested
    /// arrays/maps.
    pub fn from_tlv_view_with_limits(
        val: &AnyValueView<'_>,
        dict: &DictionaryReader,
        limits: AttributeValueLimits,
    ) -> Self {
        let mut redacted_byte_fields = 0usize;
        let out = Self::from_tlv_view_with_limits_tracked(
            val,
            dict,
            limits,
            1,
            &mut redacted_byte_fields,
        );
        if redacted_byte_fields > 0 {
            warn_redacted_oversized_bytes(redacted_byte_fields, limits.max_len.unwrap_or(0));
        }
        out
    }

    fn from_tlv_view_with_limits_tracked(
        val: &AnyValueView<'_>,
        dict: &DictionaryReader,
        limits: AttributeValueLimits,
        depth: usize,
        redacted_byte_fields: &mut usize,
    ) -> Self {
        match *val {
            AnyValueView::Empty => Self::Empty,
            AnyValueView::String(s) => {
                let s = match limits.max_len {
                    Some(lim) => crate::config::truncate_chars(s, lim),
                    None => s,
                };
                Self::String(s.to_owned())
            }
            AnyValueView::Bool(b) => Self::Bool(b),
            AnyValueView::Int(i) => Self::Int(i),
            AnyValueView::Double(d) => Self::Double(d),
            AnyValueView::Bytes(b) => match limits.max_len {
                Some(lim) if b.len() > lim => match limits.oversized_bytes_policy {
                    OversizedBytesPolicy::Redact => {
                        *redacted_byte_fields = redacted_byte_fields.saturating_add(1);
                        Self::Empty
                    }
                    OversizedBytesPolicy::Truncate => Self::Bytes(b[..lim].to_vec()),
                },
                _ => Self::Bytes(b.to_vec()),
            },
            AnyValueView::ValueRef(r) => {
                let arc = resolve_dict_arc64(dict, r);
                match limits.max_len {
                    Some(lim) => {
                        let truncated = crate::config::truncate_chars(arc.as_str(), lim);
                        if truncated.len() < arc.len() {
                            Self::String(truncated.to_owned())
                        } else {
                            Self::DictStr(arc)
                        }
                    }
                    None => Self::DictStr(arc),
                }
            }
            AnyValueView::Array { .. } => {
                if depth > limits.max_depth {
                    return Self::Empty;
                }
                let mut values = Vec::new();
                if let Some(iter) = val.array_iter() {
                    for item in iter.flatten() {
                        values.push(Self::from_tlv_view_with_limits_tracked(
                            &item,
                            dict,
                            limits,
                            depth + 1,
                            redacted_byte_fields,
                        ));
                    }
                }
                Self::Array(values)
            }
            AnyValueView::KvList { .. } => {
                if depth > limits.max_depth {
                    return Self::Empty;
                }
                let mut values = Vec::new();
                if let Some(iter) = val.kvlist_iter() {
                    for attr in iter.flatten() {
                        values.push(CompactAttr {
                            key: resolve_dict_arc64(dict, attr.key_ref),
                            value: Self::from_tlv_view_with_limits_tracked(
                                &attr.value,
                                dict,
                                limits,
                                depth + 1,
                                redacted_byte_fields,
                            ),
                        });
                    }
                }
                Self::KvList(values)
            }
        }
    }

    /// Converts an owned dictionary `OwnedAnyValue` into a `CompactAnyValue`.
    pub fn from_owned_tlv(val: &OwnedAnyValue, dict: &DictionaryReader) -> Self {
        match val {
            OwnedAnyValue::Empty => Self::Empty,
            OwnedAnyValue::String(s) => Self::String(s.clone()),
            OwnedAnyValue::Bool(b) => Self::Bool(*b),
            OwnedAnyValue::Int(i) => Self::Int(*i),
            OwnedAnyValue::Double(d) => Self::Double(*d),
            OwnedAnyValue::Bytes(b) => Self::Bytes(b.clone()),
            OwnedAnyValue::ValueRef(r) => Self::DictStr(resolve_dict_arc64(dict, *r)),
            OwnedAnyValue::Array(items) => Self::Array(
                items
                    .iter()
                    .map(|v| Self::from_owned_tlv(v, dict))
                    .collect(),
            ),
            OwnedAnyValue::KvList(attrs) => Self::KvList(
                attrs
                    .iter()
                    .map(|a| CompactAttr::from_owned_tlv(a, dict))
                    .collect(),
            ),
        }
    }

    /// Converts into an OTLP protobuf `AnyValue` (used only by the OTLP/gRPC path).
    pub fn into_proto(self) -> ProtoAnyValue {
        let value = match self {
            Self::Empty => None,
            Self::DictStr(a) => Some(ProtoValue::StringValue(a.as_str().to_owned())),
            Self::String(s) => Some(ProtoValue::StringValue(s)),
            Self::Bool(b) => Some(ProtoValue::BoolValue(b)),
            Self::Int(i) => Some(ProtoValue::IntValue(i)),
            Self::Double(d) => Some(ProtoValue::DoubleValue(d)),
            Self::Bytes(b) => Some(ProtoValue::BytesValue(b)),
            Self::Array(items) => Some(ProtoValue::ArrayValue(ArrayValue {
                values: items.into_iter().map(Self::into_proto).collect(),
            })),
            Self::KvList(attrs) => Some(ProtoValue::KvlistValue(KeyValueList {
                values: attrs.into_iter().map(CompactAttr::into_proto).collect(),
            })),
        };
        ProtoAnyValue { value }
    }
}

/// Compact key-value attribute sharing dictionary-interned keys via `Arc<String>`.
#[derive(Debug, Clone, PartialEq)]
pub struct CompactAttr {
    pub key: Arc<String>,
    pub value: CompactAnyValue,
}

impl CompactAttr {
    #[inline]
    pub fn from_tlv_view(attr: &TlvAttrView<'_>, dict: &DictionaryReader) -> Self {
        Self {
            key: resolve_dict_arc64(dict, attr.key_ref),
            value: CompactAnyValue::from_tlv_view(&attr.value, dict),
        }
    }

    #[inline]
    pub fn from_tlv_view_with_limit(
        attr: &TlvAttrView<'_>,
        dict: &DictionaryReader,
        max_len: Option<usize>,
    ) -> Self {
        Self {
            key: resolve_dict_arc64(dict, attr.key_ref),
            value: CompactAnyValue::from_tlv_view_with_limit(&attr.value, dict, max_len),
        }
    }

    #[inline]
    pub fn from_tlv_view_with_limits(
        attr: &TlvAttrView<'_>,
        dict: &DictionaryReader,
        limits: AttributeValueLimits,
    ) -> Self {
        Self {
            key: resolve_dict_arc64(dict, attr.key_ref),
            value: CompactAnyValue::from_tlv_view_with_limits(&attr.value, dict, limits),
        }
    }

    #[inline]
    pub fn from_owned_tlv(attr: &OwnedTlvAttr, dict: &DictionaryReader) -> Self {
        Self {
            key: resolve_dict_arc64(dict, attr.key_ref),
            value: CompactAnyValue::from_owned_tlv(&attr.value, dict),
        }
    }

    #[inline]
    pub fn into_proto(self) -> KeyValue {
        KeyValue {
            key: self.key.as_str().to_owned(),
            key_strindex: 0,
            value: Some(self.value.into_proto()),
        }
    }
}

/// Inline small-vector of attributes: zero heap allocation for spans/logs with <= 4 attributes.
pub type CompactAttrVec = SmallVec<[CompactAttr; 4]>;

/// Number of unique attributes above which [`collect_compact_attrs_dedup_capped`] promotes
/// from zero-allocation linear scan to an `AHashMap` key index (empirically validated via
/// `benches/attr_dedup_bench.rs`).
pub const ATTR_DEDUP_LINEAR_THRESHOLD: usize = 16;

/// Collects TLV attributes into a `CompactAttrVec`, dropping invalid empty keys (`""`) without
/// counting them as dropped, deduplicating duplicate attribute keys (last-write-wins per OTel
/// `common/README.md`) BEFORE enforcing `max_count`, and applying [`AttributeValueLimits`]
/// (Unicode char truncation, depth limit, and `OversizedBytesPolicy`).
///
/// Uses a zero-allocation linear scan while `out.len() <= ATTR_DEDUP_LINEAR_THRESHOLD` and
/// lazily promotes to an `AHashMap` above the threshold to prevent O(N^2) overhead on large
/// attribute lists. Emits at most one warning per record when oversized `Bytes` fields are
/// redacted.
#[inline]
pub fn collect_compact_attrs_dedup_capped<'a, I>(
    iter: I,
    dict: &DictionaryReader,
    max_count: usize,
    limits: AttributeValueLimits,
) -> (CompactAttrVec, u32)
where
    I: Iterator<Item = Result<TlvAttrView<'a>, otlp_mmap_core::error::ProtocolError>>,
{
    collect_compact_attrs_dedup_capped_with_threshold(
        iter,
        dict,
        max_count,
        limits,
        ATTR_DEDUP_LINEAR_THRESHOLD,
    )
}

/// Configurable-threshold variant of [`collect_compact_attrs_dedup_capped`] exposed for
/// Criterion microbenchmarks comparing linear-scan vs. `AHashMap` crossover thresholds.
#[inline]
pub fn collect_compact_attrs_dedup_capped_with_threshold<'a, I>(
    iter: I,
    dict: &DictionaryReader,
    max_count: usize,
    limits: AttributeValueLimits,
    linear_threshold: usize,
) -> (CompactAttrVec, u32)
where
    I: Iterator<Item = Result<TlvAttrView<'a>, otlp_mmap_core::error::ProtocolError>>,
{
    let mut out = CompactAttrVec::new();
    let mut idx_map: Option<AHashMap<Arc<String>, usize>> = None;
    let mut dropped_keys: Option<AHashSet<Arc<String>>> = None;
    let mut dropped = 0u32;
    let mut redacted_byte_fields = 0usize;

    for attr in iter.flatten() {
        if attr.key_ref == 0 {
            continue;
        }
        let key = resolve_dict_arc64(dict, attr.key_ref);
        if key.is_empty() {
            continue;
        }
        let existing_pos = if let Some(ref map) = idx_map {
            map.get(&key).copied()
        } else {
            out.iter()
                .position(|e| Arc::ptr_eq(&e.key, &key) || e.key.as_str() == key.as_str())
        };

        if let Some(pos) = existing_pos {
            out[pos].value = CompactAnyValue::from_tlv_view_with_limits_tracked(
                &attr.value,
                dict,
                limits,
                1,
                &mut redacted_byte_fields,
            );
        } else if out.len() < max_count {
            let value = CompactAnyValue::from_tlv_view_with_limits_tracked(
                &attr.value,
                dict,
                limits,
                1,
                &mut redacted_byte_fields,
            );
            let idx = out.len();
            if let Some(ref mut map) = idx_map {
                map.insert(Arc::clone(&key), idx);
            }
            out.push(CompactAttr { key, value });
            if idx_map.is_none() && out.len() > linear_threshold {
                let mut map = AHashMap::with_capacity(out.len().saturating_mul(2));
                for (i, kv) in out.iter().enumerate() {
                    map.insert(Arc::clone(&kv.key), i);
                }
                idx_map = Some(map);
            }
        } else {
            let dk = dropped_keys.get_or_insert_with(AHashSet::new);
            if dk.insert(key) {
                dropped = dropped.saturating_add(1);
            }
        }
    }

    if redacted_byte_fields > 0 {
        warn_redacted_oversized_bytes(redacted_byte_fields, limits.max_len.unwrap_or(0));
    }

    (out, dropped)
}

/// Compact OpenTelemetry `EntityRef` resolved from Dictionary v2 `Resource.entity_refs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactEntityRef {
    pub schema_url: CompactStr,
    pub entity_type: Arc<String>,
    pub id_keys: Vec<Arc<String>>,
    pub description_keys: Vec<Arc<String>>,
}

impl CompactEntityRef {
    pub fn into_proto(self) -> ProtoEntityRef {
        ProtoEntityRef {
            schema_url: self.schema_url.into_string(),
            r#type: self.entity_type.as_str().to_owned(),
            id_keys: self
                .id_keys
                .into_iter()
                .map(|k| k.as_str().to_owned())
                .collect(),
            description_keys: self
                .description_keys
                .into_iter()
                .map(|k| k.as_str().to_owned())
                .collect(),
        }
    }
}

/// Compact resource resolved once per batch from a `ResourceEntry`.
#[derive(Debug, Clone)]
pub struct CompactResource {
    pub attributes: Vec<CompactAttr>,
    pub dropped_attributes_count: u32,
    pub entity_refs: Vec<CompactEntityRef>,
}

impl CompactResource {
    pub fn from_entry(entry: &ResourceEntry, dict: &DictionaryReader) -> (Self, CompactStr) {
        let schema_url = CompactStr::from_dict_ref(dict, entry.schema_url_ref);
        let attributes = entry
            .attributes
            .iter()
            .filter(|a| a.key_ref != 0)
            .map(|a| CompactAttr::from_owned_tlv(a, dict))
            .filter(|a| !a.key.is_empty())
            .collect();
        let entity_refs = entry
            .entity_refs
            .iter()
            .map(|er| CompactEntityRef {
                schema_url: CompactStr::from_dict_ref(dict, er.schema_url_ref),
                entity_type: resolve_dict_arc64(dict, er.type_ref as u64),
                id_keys: er
                    .id_key_refs
                    .iter()
                    .map(|&r| resolve_dict_arc64(dict, r as u64))
                    .collect(),
                description_keys: er
                    .desc_key_refs
                    .iter()
                    .map(|&r| resolve_dict_arc64(dict, r as u64))
                    .collect(),
            })
            .collect();
        (
            Self {
                attributes,
                dropped_attributes_count: entry.dropped_attributes_count,
                entity_refs,
            },
            schema_url,
        )
    }

    pub fn into_proto(self) -> ProtoResource {
        ProtoResource {
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            entity_refs: self
                .entity_refs
                .into_iter()
                .map(CompactEntityRef::into_proto)
                .collect(),
        }
    }
}

/// Compact instrumentation scope resolved once per batch from a `ScopeEntry`.
#[derive(Debug, Clone)]
pub struct CompactScope {
    pub name: CompactStr,
    pub version: CompactStr,
    pub attributes: Vec<CompactAttr>,
    pub dropped_attributes_count: u32,
}

impl CompactScope {
    pub fn from_entry(entry: &ScopeEntry, dict: &DictionaryReader) -> (Self, CompactStr) {
        let name = CompactStr::from_dict_ref(dict, entry.name_ref);
        let version = CompactStr::from_dict_ref(dict, entry.version_ref);
        let schema_url = CompactStr::from_dict_ref(dict, entry.schema_url_ref);
        let attributes = entry
            .attributes
            .iter()
            .filter(|a| a.key_ref != 0)
            .map(|a| CompactAttr::from_owned_tlv(a, dict))
            .filter(|a| !a.key.is_empty())
            .collect();
        (
            Self {
                name,
                version,
                attributes,
                dropped_attributes_count: entry.dropped_attributes_count,
            },
            schema_url,
        )
    }

    pub fn into_proto(self) -> ProtoScope {
        ProtoScope {
            name: self.name.into_string(),
            version: self.version.into_string(),
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
        }
    }
}

// ============================================================================
// Compact Traces Batch
// ============================================================================

/// Compact span event without protobuf `KeyValue` overhead.
#[derive(Debug, Clone)]
pub struct CompactEvent {
    pub time_unix_nano: u64,
    pub name: String,
    pub attributes: CompactAttrVec,
    pub dropped_attributes_count: u32,
}

impl CompactEvent {
    pub fn into_proto(self) -> Event {
        Event {
            time_unix_nano: self.time_unix_nano,
            name: self.name,
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
        }
    }
}

/// Compact span link storing `trace_id`/`span_id` inline (zero `Vec<u8>` allocs).
#[derive(Debug, Clone)]
pub struct CompactLink {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub trace_state: CompactStr,
    pub attributes: CompactAttrVec,
    pub dropped_attributes_count: u32,
    pub flags: u32,
}

impl CompactLink {
    pub fn into_proto(self) -> Link {
        Link {
            trace_id: self.trace_id.to_vec(),
            span_id: self.span_id.to_vec(),
            trace_state: self.trace_state.into_string(),
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
        }
    }
}

/// Compact completed span storing trace/span IDs inline and attributes in `CompactAttrVec`.
#[derive(Debug, Clone)]
pub struct CompactSpan {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub trace_state: CompactStr,
    pub flags: u32,
    pub name: String,
    pub kind: i32,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub attributes: CompactAttrVec,
    pub dropped_attributes_count: u32,
    pub events: Vec<CompactEvent>,
    pub dropped_events_count: u32,
    pub links: Vec<CompactLink>,
    pub dropped_links_count: u32,
    pub status_code: i32,
    pub status_message: CompactStr,
    pub has_status: bool,
}

impl CompactSpan {
    pub fn into_proto(self) -> Span {
        let status = if self.has_status || self.status_code != 0 || !self.status_message.is_empty()
        {
            Some(Status {
                message: self.status_message.into_string(),
                code: self.status_code,
            })
        } else {
            None
        };
        Span {
            trace_id: self.trace_id.to_vec(),
            span_id: self.span_id.to_vec(),
            trace_state: self.trace_state.into_string(),
            parent_span_id: self.parent_span_id.map(|p| p.to_vec()).unwrap_or_default(),
            flags: self.flags,
            name: self.name,
            kind: self.kind,
            start_time_unix_nano: self.start_time_unix_nano,
            end_time_unix_nano: self.end_time_unix_nano,
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            events: self
                .events
                .into_iter()
                .map(CompactEvent::into_proto)
                .collect(),
            dropped_events_count: self.dropped_events_count,
            links: self
                .links
                .into_iter()
                .map(CompactLink::into_proto)
                .collect(),
            dropped_links_count: self.dropped_links_count,
            status,
        }
    }
}

/// Scope-grouped completed spans ready for direct OTAP Arrow encoding or OTLP conversion.
#[derive(Debug, Clone)]
pub struct CompactScopeSpans {
    pub scope: Option<CompactScope>,
    pub spans: Vec<CompactSpan>,
    pub schema_url: CompactStr,
}

/// Resource-grouped completed spans ready for direct OTAP Arrow encoding or OTLP conversion.
#[derive(Debug, Clone)]
pub struct CompactResourceSpans {
    pub resource: Option<CompactResource>,
    pub scope_spans: Vec<CompactScopeSpans>,
    pub schema_url: CompactStr,
}

/// Native traces batch that directly implements `TracesView` for zero-protobuf OTAP Arrow encoding.
#[derive(Debug, Clone)]
pub struct CompactTracesBatch {
    pub resource_spans: Vec<CompactResourceSpans>,
}

impl CompactTracesBatch {
    /// Converts this native traces batch into an OTLP `ExportTraceServiceRequest`.
    pub fn into_proto(self) -> ExportTraceServiceRequest {
        let resource_spans = self
            .resource_spans
            .into_iter()
            .map(|rs| ResourceSpans {
                resource: rs.resource.map(CompactResource::into_proto),
                scope_spans: rs
                    .scope_spans
                    .into_iter()
                    .map(|ss| ScopeSpans {
                        scope: ss.scope.map(CompactScope::into_proto),
                        spans: ss.spans.into_iter().map(CompactSpan::into_proto).collect(),
                        schema_url: ss.schema_url.into_string(),
                    })
                    .collect(),
                schema_url: rs.schema_url.into_string(),
            })
            .collect();
        ExportTraceServiceRequest { resource_spans }
    }
}

// ============================================================================
// Compact Logs Batch
// ============================================================================

/// Compact log record storing trace/span IDs inline, static severity text, and interned keys.
#[derive(Debug, Clone)]
pub struct CompactLogRecord {
    pub time_unix_nano: u64,
    pub observed_time_unix_nano: u64,
    pub severity_number: i32,
    pub severity_text: CompactStr,
    pub body: Option<CompactAnyValue>,
    pub attributes: CompactAttrVec,
    pub dropped_attributes_count: u32,
    pub flags: u32,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub event_name: CompactStr,
}

impl CompactLogRecord {
    pub fn into_proto(self) -> LogRecord {
        LogRecord {
            time_unix_nano: self.time_unix_nano,
            observed_time_unix_nano: self.observed_time_unix_nano,
            severity_number: self.severity_number,
            severity_text: self.severity_text.into_string(),
            body: self.body.map(CompactAnyValue::into_proto),
            attributes: self
                .attributes
                .into_iter()
                .map(CompactAttr::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
            trace_id: self.trace_id.map(|t| t.to_vec()).unwrap_or_default(),
            span_id: self.span_id.map(|s| s.to_vec()).unwrap_or_default(),
            event_name: self.event_name.into_string(),
        }
    }
}

/// Scope-grouped log records ready for direct OTAP Arrow encoding or OTLP conversion.
#[derive(Debug, Clone)]
pub struct CompactScopeLogs {
    pub scope: Option<CompactScope>,
    pub log_records: Vec<CompactLogRecord>,
    pub schema_url: CompactStr,
}

/// Resource-grouped log records ready for direct OTAP Arrow encoding or OTLP conversion.
#[derive(Debug, Clone)]
pub struct CompactResourceLogs {
    pub resource: Option<CompactResource>,
    pub scope_logs: Vec<CompactScopeLogs>,
    pub schema_url: CompactStr,
}

/// Native logs batch that directly implements `LogsDataView` for zero-protobuf OTAP Arrow encoding.
#[derive(Debug, Clone)]
pub struct CompactLogsBatch {
    pub resource_logs: Vec<CompactResourceLogs>,
}

impl CompactLogsBatch {
    /// Converts this native logs batch into an OTLP `ExportLogsServiceRequest`.
    pub fn into_proto(self) -> ExportLogsServiceRequest {
        let resource_logs = self
            .resource_logs
            .into_iter()
            .map(|rl| ResourceLogs {
                resource: rl.resource.map(CompactResource::into_proto),
                scope_logs: rl
                    .scope_logs
                    .into_iter()
                    .map(|sl| ScopeLogs {
                        scope: sl.scope.map(CompactScope::into_proto),
                        log_records: sl
                            .log_records
                            .into_iter()
                            .map(CompactLogRecord::into_proto)
                            .collect(),
                        schema_url: sl.schema_url.into_string(),
                    })
                    .collect(),
                schema_url: rl.schema_url.into_string(),
            })
            .collect();
        ExportLogsServiceRequest { resource_logs }
    }
}
