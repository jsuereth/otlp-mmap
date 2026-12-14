#![deny(unsafe_code)]

//! Direct zero-copy `otel-arrow-dfe-pdata-views` adapters for both:
//! 1. Native mmap-collected batches ([`CompactTracesBatch`], [`CompactLogsBatch`]) —
//!    completely bypassing `prost` struct allocation, protobuf serialization, and protobuf wire
//!    re-parsing on the OTAP export path.
//! 2. Standard `opentelemetry_proto::tonic` requests ([`ProtoTracesView`], [`ProtoLogsView`],
//!    [`ProtoMetricsView`]) — eliminating the `req.encode()` + `Raw*Data` protobuf round-trip
//!    inside [`crate::OtapEncoder`].

use crate::compact::{
    CompactAnyValue, CompactAttr, CompactEvent, CompactLink, CompactLogRecord, CompactLogsBatch,
    CompactResource, CompactResourceLogs, CompactResourceSpans, CompactScope, CompactScopeLogs,
    CompactScopeSpans, CompactSpan, CompactTracesBatch,
};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue as ProtoAnyValue, InstrumentationScope as ProtoScope, KeyValue, any_value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use opentelemetry_proto::tonic::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status,
    span::{Event, Link},
};
use otel_arrow_dfe_pdata_views::views::common::{
    AnyValueView, AttributeView, InstrumentationScopeView, Str, ValueType,
};
use otel_arrow_dfe_pdata_views::views::logs::{
    LogRecordView, LogsDataView, ResourceLogsView, ScopeLogsView,
};
use otel_arrow_dfe_pdata_views::views::metrics::{
    AggregationTemporality, BucketsView, DataPointFlags, DataType, DataView, ExemplarView,
    ExponentialHistogramDataPointView, ExponentialHistogramView, GaugeView, HistogramDataPointView,
    HistogramView, MetricView, MetricsView, NumberDataPointView, ResourceMetricsView,
    ScopeMetricsView, SumView, SummaryDataPointView, SummaryView, Value, ValueAtQuantileView,
};
use otel_arrow_dfe_pdata_views::views::resource::ResourceView;
use otel_arrow_dfe_pdata_views::views::trace::{
    EventView, LinkView, ResourceSpansView, ScopeSpansView, SpanView, StatusView, TracesView,
};
use otel_arrow_dfe_pdata_views::{SpanId, TraceId};
use std::iter::Copied;
use std::marker::PhantomData;

// ============================================================================
// Shared Zero-Copy Slice Wrapper & O(1)-Count Iterator Primitives
// ============================================================================

#[inline]
fn non_empty_bytes(s: &str) -> Option<Str<'_>> {
    let b = s.as_bytes();
    (!b.is_empty()).then_some(b)
}

#[inline]
fn parse_trace_id_slice(data: &[u8]) -> Option<&TraceId> {
    let id: &TraceId = data.try_into().ok()?;
    (id != &[0u8; 16]).then_some(id)
}

#[inline]
fn parse_span_id_slice(data: &[u8]) -> Option<&SpanId> {
    let id: &SpanId = data.try_into().ok()?;
    (id != &[0u8; 8]).then_some(id)
}

#[inline]
fn parse_trace_id_arr(id: &TraceId) -> Option<&TraceId> {
    (id != &[0u8; 16]).then_some(id)
}

#[inline]
fn parse_span_id_arr(id: &SpanId) -> Option<&SpanId> {
    (id != &[0u8; 8]).then_some(id)
}

/// Zero-overhead `Copy` reference wrapper enabling clean view trait implementations.
pub struct RefView<'a, T>(&'a T);

impl<'a, T> RefView<'a, T> {
    #[inline]
    pub const fn new(inner: &'a T) -> Self {
        Self(inner)
    }
}

impl<T> Clone for RefView<'_, T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for RefView<'_, T> {}

/// Zero-overhead slice iterator yielding `RefView<'a, T>` with O(1) `.count()`.
pub struct RefSliceIter<'a, T> {
    it: std::slice::Iter<'a, T>,
}

impl<'a, T> RefSliceIter<'a, T> {
    #[inline]
    pub fn new(slice: &'a [T]) -> Self {
        Self { it: slice.iter() }
    }
}

impl<T> Clone for RefSliceIter<'_, T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            it: self.it.clone(),
        }
    }
}

impl<'a, T> Iterator for RefSliceIter<'a, T> {
    type Item = RefView<'a, T>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.it.next().map(RefView)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.it.size_hint()
    }

    #[inline]
    fn count(self) -> usize {
        self.it.len()
    }
}

impl<T> ExactSizeIterator for RefSliceIter<'_, T> {
    #[inline]
    fn len(&self) -> usize {
        self.it.len()
    }
}

// ============================================================================
// PART 1: Direct Zero-Copy Views over Native Compact Batches (mmap -> Arrow)
// ============================================================================

impl<'a> AnyValueView<'a> for RefView<'a, CompactAnyValue> {
    type KeyValue = RefView<'a, CompactAttr>;

    type ArrayIter<'arr>
        = RefSliceIter<'a, CompactAnyValue>
    where
        Self: 'arr;

    type KeyValueIter<'kv>
        = RefSliceIter<'a, CompactAttr>
    where
        Self: 'kv;

    #[inline]
    fn value_type(&self) -> ValueType {
        match self.0 {
            CompactAnyValue::Empty => ValueType::Empty,
            CompactAnyValue::DictStr(_) | CompactAnyValue::String(_) => ValueType::String,
            CompactAnyValue::Bool(_) => ValueType::Bool,
            CompactAnyValue::Int(_) => ValueType::Int64,
            CompactAnyValue::Double(_) => ValueType::Double,
            CompactAnyValue::Bytes(_) => ValueType::Bytes,
            CompactAnyValue::Array(_) => ValueType::Array,
            CompactAnyValue::KvList(_) => ValueType::KeyValueList,
        }
    }

    #[inline]
    fn as_string(&self) -> Option<Str<'_>> {
        match self.0 {
            CompactAnyValue::DictStr(a) => Some(a.as_bytes()),
            CompactAnyValue::String(s) => Some(s.as_bytes()),
            _ => None,
        }
    }

    #[inline]
    fn as_bool(&self) -> Option<bool> {
        match self.0 {
            CompactAnyValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    #[inline]
    fn as_int64(&self) -> Option<i64> {
        match self.0 {
            CompactAnyValue::Int(i) => Some(*i),
            _ => None,
        }
    }

    #[inline]
    fn as_double(&self) -> Option<f64> {
        match self.0 {
            CompactAnyValue::Double(d) => Some(*d),
            _ => None,
        }
    }

    #[inline]
    fn as_bytes(&self) -> Option<&[u8]> {
        match self.0 {
            CompactAnyValue::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    #[inline]
    fn as_array(&self) -> Option<Self::ArrayIter<'_>> {
        match self.0 {
            CompactAnyValue::Array(items) => Some(RefSliceIter::new(items)),
            _ => None,
        }
    }

    #[inline]
    fn as_kvlist(&self) -> Option<Self::KeyValueIter<'_>> {
        match self.0 {
            CompactAnyValue::KvList(attrs) => Some(RefSliceIter::new(attrs)),
            _ => None,
        }
    }
}

impl AttributeView for RefView<'_, CompactAttr> {
    type Val<'val>
        = RefView<'val, CompactAnyValue>
    where
        Self: 'val;

    #[inline]
    fn key(&self) -> Str<'_> {
        self.0.key.as_bytes()
    }

    #[inline]
    fn value(&self) -> Option<Self::Val<'_>> {
        Some(RefView(&self.0.value))
    }
}

impl ResourceView for RefView<'_, CompactResource> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributesIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    #[inline]
    fn attributes(&self) -> Self::AttributesIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

impl InstrumentationScopeView for RefView<'_, CompactScope> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        self.0.name.as_non_empty_bytes()
    }

    #[inline]
    fn version(&self) -> Option<Str<'_>> {
        self.0.version.as_non_empty_bytes()
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

// --- Compact TracesView ---

impl TracesView for CompactTracesBatch {
    type ResourceSpans<'res>
        = RefView<'res, CompactResourceSpans>
    where
        Self: 'res;

    type ResourcesIter<'res>
        = RefSliceIter<'res, CompactResourceSpans>
    where
        Self: 'res;

    #[inline]
    fn resources(&self) -> Self::ResourcesIter<'_> {
        RefSliceIter::new(&self.resource_spans)
    }
}

impl ResourceSpansView for RefView<'_, CompactResourceSpans> {
    type Resource<'res>
        = RefView<'res, CompactResource>
    where
        Self: 'res;

    type ScopeSpans<'scp>
        = RefView<'scp, CompactScopeSpans>
    where
        Self: 'scp;

    type ScopesIter<'scp>
        = RefSliceIter<'scp, CompactScopeSpans>
    where
        Self: 'scp;

    #[inline]
    fn resource(&self) -> Option<Self::Resource<'_>> {
        self.0.resource.as_ref().map(RefView)
    }

    #[inline]
    fn scopes(&self) -> Self::ScopesIter<'_> {
        RefSliceIter::new(&self.0.scope_spans)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        self.0.schema_url.as_non_empty_bytes()
    }
}

impl ScopeSpansView for RefView<'_, CompactScopeSpans> {
    type Scope<'scp>
        = RefView<'scp, CompactScope>
    where
        Self: 'scp;

    type Span<'sp>
        = RefView<'sp, CompactSpan>
    where
        Self: 'sp;

    type SpanIter<'sp>
        = RefSliceIter<'sp, CompactSpan>
    where
        Self: 'sp;

    #[inline]
    fn scope(&self) -> Option<Self::Scope<'_>> {
        self.0.scope.as_ref().map(RefView)
    }

    #[inline]
    fn spans(&self) -> Self::SpanIter<'_> {
        RefSliceIter::new(&self.0.spans)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        self.0.schema_url.as_non_empty_bytes()
    }
}

/// Zero-copy view of a [`CompactSpan`]'s status fields.
#[derive(Clone, Copy)]
pub struct CompactStatusView<'a>(&'a CompactSpan);

impl StatusView for CompactStatusView<'_> {
    #[inline]
    fn message(&self) -> Option<Str<'_>> {
        self.0.status_message.as_non_empty_bytes()
    }

    #[inline]
    fn status_code(&self) -> i32 {
        self.0.status_code
    }
}

impl SpanView for RefView<'_, CompactSpan> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    type Event<'ev>
        = RefView<'ev, CompactEvent>
    where
        Self: 'ev;

    type EventsIter<'ev>
        = RefSliceIter<'ev, CompactEvent>
    where
        Self: 'ev;

    type Link<'lnk>
        = RefView<'lnk, CompactLink>
    where
        Self: 'lnk;

    type LinksIter<'lnk>
        = RefSliceIter<'lnk, CompactLink>
    where
        Self: 'lnk;

    type Status<'st>
        = CompactStatusView<'st>
    where
        Self: 'st;

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_arr(&self.0.trace_id)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_arr(&self.0.span_id)
    }

    #[inline]
    fn trace_state(&self) -> Option<Str<'_>> {
        self.0.trace_state.as_non_empty_bytes()
    }

    #[inline]
    fn parent_span_id(&self) -> Option<&SpanId> {
        self.0.parent_span_id.as_ref().and_then(parse_span_id_arr)
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.name)
    }

    #[inline]
    fn kind(&self) -> i32 {
        self.0.kind
    }

    #[inline]
    fn start_time_unix_nano(&self) -> Option<u64> {
        (self.0.start_time_unix_nano != 0).then_some(self.0.start_time_unix_nano)
    }

    #[inline]
    fn end_time_unix_nano(&self) -> Option<u64> {
        (self.0.end_time_unix_nano != 0).then_some(self.0.end_time_unix_nano)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn events(&self) -> Self::EventsIter<'_> {
        RefSliceIter::new(&self.0.events)
    }

    #[inline]
    fn dropped_events_count(&self) -> u32 {
        self.0.dropped_events_count
    }

    #[inline]
    fn links(&self) -> Self::LinksIter<'_> {
        RefSliceIter::new(&self.0.links)
    }

    #[inline]
    fn dropped_links_count(&self) -> u32 {
        self.0.dropped_links_count
    }

    #[inline]
    fn status(&self) -> Option<Self::Status<'_>> {
        (self.0.has_status || self.0.status_code != 0 || !self.0.status_message.is_empty())
            .then_some(CompactStatusView(self.0))
    }
}

impl EventView for RefView<'_, CompactEvent> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    #[inline]
    fn time_unix_nano(&self) -> Option<u64> {
        (self.0.time_unix_nano != 0).then_some(self.0.time_unix_nano)
    }

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.name)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

impl LinkView for RefView<'_, CompactLink> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_arr(&self.0.trace_id)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_arr(&self.0.span_id)
    }

    #[inline]
    fn trace_state(&self) -> Option<Str<'_>> {
        self.0.trace_state.as_non_empty_bytes()
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }
}

// --- Compact LogsDataView ---

impl LogsDataView for CompactLogsBatch {
    type ResourceLogs<'res>
        = RefView<'res, CompactResourceLogs>
    where
        Self: 'res;

    type ResourcesIter<'res>
        = RefSliceIter<'res, CompactResourceLogs>
    where
        Self: 'res;

    #[inline]
    fn resources(&self) -> Self::ResourcesIter<'_> {
        RefSliceIter::new(&self.resource_logs)
    }
}

impl ResourceLogsView for RefView<'_, CompactResourceLogs> {
    type Resource<'res>
        = RefView<'res, CompactResource>
    where
        Self: 'res;

    type ScopeLogs<'scp>
        = RefView<'scp, CompactScopeLogs>
    where
        Self: 'scp;

    type ScopesIter<'scp>
        = RefSliceIter<'scp, CompactScopeLogs>
    where
        Self: 'scp;

    #[inline]
    fn resource(&self) -> Option<Self::Resource<'_>> {
        self.0.resource.as_ref().map(RefView)
    }

    #[inline]
    fn scopes(&self) -> Self::ScopesIter<'_> {
        RefSliceIter::new(&self.0.scope_logs)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        self.0.schema_url.as_non_empty_bytes()
    }
}

impl ScopeLogsView for RefView<'_, CompactScopeLogs> {
    type Scope<'scp>
        = RefView<'scp, CompactScope>
    where
        Self: 'scp;

    type LogRecord<'rec>
        = RefView<'rec, CompactLogRecord>
    where
        Self: 'rec;

    type LogRecordsIter<'rec>
        = RefSliceIter<'rec, CompactLogRecord>
    where
        Self: 'rec;

    #[inline]
    fn scope(&self) -> Option<Self::Scope<'_>> {
        self.0.scope.as_ref().map(RefView)
    }

    #[inline]
    fn log_records(&self) -> Self::LogRecordsIter<'_> {
        RefSliceIter::new(&self.0.log_records)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        self.0.schema_url.as_non_empty_bytes()
    }
}

impl LogRecordView for RefView<'_, CompactLogRecord> {
    type Attribute<'att>
        = RefView<'att, CompactAttr>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, CompactAttr>
    where
        Self: 'att;

    type Body<'bod>
        = RefView<'bod, CompactAnyValue>
    where
        Self: 'bod;

    #[inline]
    fn time_unix_nano(&self) -> Option<u64> {
        (self.0.time_unix_nano != 0).then_some(self.0.time_unix_nano)
    }

    #[inline]
    fn observed_time_unix_nano(&self) -> Option<u64> {
        (self.0.observed_time_unix_nano != 0).then_some(self.0.observed_time_unix_nano)
    }

    #[inline]
    fn severity_number(&self) -> Option<i32> {
        (self.0.severity_number != 0).then_some(self.0.severity_number)
    }

    #[inline]
    fn severity_text(&self) -> Option<Str<'_>> {
        self.0.severity_text.as_non_empty_bytes()
    }

    #[inline]
    fn body(&self) -> Option<Self::Body<'_>> {
        self.0.body.as_ref().map(RefView)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        self.0.trace_id.as_ref().and_then(parse_trace_id_arr)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        self.0.span_id.as_ref().and_then(parse_span_id_arr)
    }

    #[inline]
    fn event_name(&self) -> Option<Str<'_>> {
        self.0.event_name.as_non_empty_bytes()
    }
}

// ============================================================================
// PART 2: Direct Zero-Copy Views over opentelemetry_proto::tonic Structs
// (Eliminates prost::encode + Raw*Data protobuf re-parsing in OtapEncoder)
// ============================================================================

/// Direct zero-copy [`TracesView`] over an OTLP [`ExportTraceServiceRequest`].
#[derive(Clone, Copy)]
pub struct ProtoTracesView<'a>(pub &'a ExportTraceServiceRequest);

/// Direct zero-copy [`LogsDataView`] over an OTLP [`ExportLogsServiceRequest`].
#[derive(Clone, Copy)]
pub struct ProtoLogsView<'a>(pub &'a ExportLogsServiceRequest);

/// Direct zero-copy [`MetricsView`] over an OTLP [`ExportMetricsServiceRequest`].
#[derive(Clone, Copy)]
pub struct ProtoMetricsView<'a>(pub &'a ExportMetricsServiceRequest);

impl<'a> AnyValueView<'a> for RefView<'a, ProtoAnyValue> {
    type KeyValue = RefView<'a, KeyValue>;

    type ArrayIter<'arr>
        = RefSliceIter<'a, ProtoAnyValue>
    where
        Self: 'arr;

    type KeyValueIter<'kv>
        = RefSliceIter<'a, KeyValue>
    where
        Self: 'kv;

    #[inline]
    fn value_type(&self) -> ValueType {
        match self.0.value.as_ref() {
            None => ValueType::Empty,
            Some(any_value::Value::StringValue(_)) => ValueType::String,
            Some(any_value::Value::BoolValue(_)) => ValueType::Bool,
            Some(any_value::Value::IntValue(_)) => ValueType::Int64,
            Some(any_value::Value::DoubleValue(_)) => ValueType::Double,
            Some(any_value::Value::ArrayValue(_)) => ValueType::Array,
            Some(any_value::Value::KvlistValue(_)) => ValueType::KeyValueList,
            Some(any_value::Value::BytesValue(_)) => ValueType::Bytes,
            Some(any_value::Value::StringValueStrindex(_)) => ValueType::Empty,
        }
    }

    #[inline]
    fn as_string(&self) -> Option<Str<'_>> {
        match self.0.value.as_ref() {
            Some(any_value::Value::StringValue(s)) => Some(s.as_bytes()),
            _ => None,
        }
    }

    #[inline]
    fn as_bool(&self) -> Option<bool> {
        match self.0.value.as_ref() {
            Some(any_value::Value::BoolValue(b)) => Some(*b),
            _ => None,
        }
    }

    #[inline]
    fn as_int64(&self) -> Option<i64> {
        match self.0.value.as_ref() {
            Some(any_value::Value::IntValue(i)) => Some(*i),
            _ => None,
        }
    }

    #[inline]
    fn as_double(&self) -> Option<f64> {
        match self.0.value.as_ref() {
            Some(any_value::Value::DoubleValue(d)) => Some(*d),
            _ => None,
        }
    }

    #[inline]
    fn as_bytes(&self) -> Option<&[u8]> {
        match self.0.value.as_ref() {
            Some(any_value::Value::BytesValue(b)) => Some(b.as_slice()),
            _ => None,
        }
    }

    #[inline]
    fn as_array(&self) -> Option<Self::ArrayIter<'_>> {
        match self.0.value.as_ref() {
            Some(any_value::Value::ArrayValue(arr)) => Some(RefSliceIter::new(&arr.values)),
            _ => None,
        }
    }

    #[inline]
    fn as_kvlist(&self) -> Option<Self::KeyValueIter<'_>> {
        match self.0.value.as_ref() {
            Some(any_value::Value::KvlistValue(kv)) => Some(RefSliceIter::new(&kv.values)),
            _ => None,
        }
    }
}

impl AttributeView for RefView<'_, KeyValue> {
    type Val<'val>
        = RefView<'val, ProtoAnyValue>
    where
        Self: 'val;

    #[inline]
    fn key(&self) -> Str<'_> {
        self.0.key.as_bytes()
    }

    #[inline]
    fn value(&self) -> Option<Self::Val<'_>> {
        self.0.value.as_ref().map(RefView)
    }
}

impl ResourceView for RefView<'_, ProtoResource> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributesIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn attributes(&self) -> Self::AttributesIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

impl InstrumentationScopeView for RefView<'_, ProtoScope> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.name)
    }

    #[inline]
    fn version(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.version)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

// --- Proto TracesView ---

impl TracesView for ProtoTracesView<'_> {
    type ResourceSpans<'res>
        = RefView<'res, ResourceSpans>
    where
        Self: 'res;

    type ResourcesIter<'res>
        = RefSliceIter<'res, ResourceSpans>
    where
        Self: 'res;

    #[inline]
    fn resources(&self) -> Self::ResourcesIter<'_> {
        RefSliceIter::new(&self.0.resource_spans)
    }
}

impl ResourceSpansView for RefView<'_, ResourceSpans> {
    type Resource<'res>
        = RefView<'res, ProtoResource>
    where
        Self: 'res;

    type ScopeSpans<'scp>
        = RefView<'scp, ScopeSpans>
    where
        Self: 'scp;

    type ScopesIter<'scp>
        = RefSliceIter<'scp, ScopeSpans>
    where
        Self: 'scp;

    #[inline]
    fn resource(&self) -> Option<Self::Resource<'_>> {
        self.0.resource.as_ref().map(RefView)
    }

    #[inline]
    fn scopes(&self) -> Self::ScopesIter<'_> {
        RefSliceIter::new(&self.0.scope_spans)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.schema_url)
    }
}

impl ScopeSpansView for RefView<'_, ScopeSpans> {
    type Scope<'scp>
        = RefView<'scp, ProtoScope>
    where
        Self: 'scp;

    type Span<'sp>
        = RefView<'sp, Span>
    where
        Self: 'sp;

    type SpanIter<'sp>
        = RefSliceIter<'sp, Span>
    where
        Self: 'sp;

    #[inline]
    fn scope(&self) -> Option<Self::Scope<'_>> {
        self.0.scope.as_ref().map(RefView)
    }

    #[inline]
    fn spans(&self) -> Self::SpanIter<'_> {
        RefSliceIter::new(&self.0.spans)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.schema_url)
    }
}

impl SpanView for RefView<'_, Span> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type Event<'ev>
        = RefView<'ev, Event>
    where
        Self: 'ev;

    type EventsIter<'ev>
        = RefSliceIter<'ev, Event>
    where
        Self: 'ev;

    type Link<'lnk>
        = RefView<'lnk, Link>
    where
        Self: 'lnk;

    type LinksIter<'lnk>
        = RefSliceIter<'lnk, Link>
    where
        Self: 'lnk;

    type Status<'st>
        = RefView<'st, Status>
    where
        Self: 'st;

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_slice(&self.0.trace_id)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_slice(&self.0.span_id)
    }

    #[inline]
    fn trace_state(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.trace_state)
    }

    #[inline]
    fn parent_span_id(&self) -> Option<&SpanId> {
        parse_span_id_slice(&self.0.parent_span_id)
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.name)
    }

    #[inline]
    fn kind(&self) -> i32 {
        self.0.kind
    }

    #[inline]
    fn start_time_unix_nano(&self) -> Option<u64> {
        (self.0.start_time_unix_nano != 0).then_some(self.0.start_time_unix_nano)
    }

    #[inline]
    fn end_time_unix_nano(&self) -> Option<u64> {
        (self.0.end_time_unix_nano != 0).then_some(self.0.end_time_unix_nano)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn events(&self) -> Self::EventsIter<'_> {
        RefSliceIter::new(&self.0.events)
    }

    #[inline]
    fn dropped_events_count(&self) -> u32 {
        self.0.dropped_events_count
    }

    #[inline]
    fn links(&self) -> Self::LinksIter<'_> {
        RefSliceIter::new(&self.0.links)
    }

    #[inline]
    fn dropped_links_count(&self) -> u32 {
        self.0.dropped_links_count
    }

    #[inline]
    fn status(&self) -> Option<Self::Status<'_>> {
        self.0.status.as_ref().map(RefView)
    }
}

impl StatusView for RefView<'_, Status> {
    #[inline]
    fn message(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.message)
    }

    #[inline]
    fn status_code(&self) -> i32 {
        self.0.code
    }
}

impl EventView for RefView<'_, Event> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn time_unix_nano(&self) -> Option<u64> {
        (self.0.time_unix_nano != 0).then_some(self.0.time_unix_nano)
    }

    #[inline]
    fn name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.name)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }
}

impl LinkView for RefView<'_, Link> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_slice(&self.0.trace_id)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_slice(&self.0.span_id)
    }

    #[inline]
    fn trace_state(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.trace_state)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }
}

// --- Proto LogsDataView ---

impl LogsDataView for ProtoLogsView<'_> {
    type ResourceLogs<'res>
        = RefView<'res, ResourceLogs>
    where
        Self: 'res;

    type ResourcesIter<'res>
        = RefSliceIter<'res, ResourceLogs>
    where
        Self: 'res;

    #[inline]
    fn resources(&self) -> Self::ResourcesIter<'_> {
        RefSliceIter::new(&self.0.resource_logs)
    }
}

impl ResourceLogsView for RefView<'_, ResourceLogs> {
    type Resource<'res>
        = RefView<'res, ProtoResource>
    where
        Self: 'res;

    type ScopeLogs<'scp>
        = RefView<'scp, ScopeLogs>
    where
        Self: 'scp;

    type ScopesIter<'scp>
        = RefSliceIter<'scp, ScopeLogs>
    where
        Self: 'scp;

    #[inline]
    fn resource(&self) -> Option<Self::Resource<'_>> {
        self.0.resource.as_ref().map(RefView)
    }

    #[inline]
    fn scopes(&self) -> Self::ScopesIter<'_> {
        RefSliceIter::new(&self.0.scope_logs)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.schema_url)
    }
}

impl ScopeLogsView for RefView<'_, ScopeLogs> {
    type Scope<'scp>
        = RefView<'scp, ProtoScope>
    where
        Self: 'scp;

    type LogRecord<'rec>
        = RefView<'rec, LogRecord>
    where
        Self: 'rec;

    type LogRecordsIter<'rec>
        = RefSliceIter<'rec, LogRecord>
    where
        Self: 'rec;

    #[inline]
    fn scope(&self) -> Option<Self::Scope<'_>> {
        self.0.scope.as_ref().map(RefView)
    }

    #[inline]
    fn log_records(&self) -> Self::LogRecordsIter<'_> {
        RefSliceIter::new(&self.0.log_records)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.schema_url)
    }
}

impl LogRecordView for RefView<'_, LogRecord> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type Body<'bod>
        = RefView<'bod, ProtoAnyValue>
    where
        Self: 'bod;

    #[inline]
    fn time_unix_nano(&self) -> Option<u64> {
        (self.0.time_unix_nano != 0).then_some(self.0.time_unix_nano)
    }

    #[inline]
    fn observed_time_unix_nano(&self) -> Option<u64> {
        (self.0.observed_time_unix_nano != 0).then_some(self.0.observed_time_unix_nano)
    }

    #[inline]
    fn severity_number(&self) -> Option<i32> {
        (self.0.severity_number != 0).then_some(self.0.severity_number)
    }

    #[inline]
    fn severity_text(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.severity_text)
    }

    #[inline]
    fn body(&self) -> Option<Self::Body<'_>> {
        self.0.body.as_ref().map(RefView)
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn dropped_attributes_count(&self) -> u32 {
        self.0.dropped_attributes_count
    }

    #[inline]
    fn flags(&self) -> Option<u32> {
        (self.0.flags != 0).then_some(self.0.flags)
    }

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_slice(&self.0.trace_id)
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_slice(&self.0.span_id)
    }

    #[inline]
    fn event_name(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.event_name)
    }
}

// --- Proto MetricsView ---

#[inline]
fn to_view_temporality(v: i32) -> AggregationTemporality {
    match v {
        1 => AggregationTemporality::Delta,
        2 => AggregationTemporality::Cumulative,
        _ => AggregationTemporality::Unspecified,
    }
}

impl MetricsView for ProtoMetricsView<'_> {
    type ResourceMetrics<'res>
        = RefView<'res, ResourceMetrics>
    where
        Self: 'res;

    type ResourceMetricsIter<'res>
        = RefSliceIter<'res, ResourceMetrics>
    where
        Self: 'res;

    #[inline]
    fn resources(&self) -> Self::ResourceMetricsIter<'_> {
        RefSliceIter::new(&self.0.resource_metrics)
    }
}

impl ResourceMetricsView for RefView<'_, ResourceMetrics> {
    type Resource<'res>
        = RefView<'res, ProtoResource>
    where
        Self: 'res;

    type ScopeMetrics<'scp>
        = RefView<'scp, ScopeMetrics>
    where
        Self: 'scp;

    type ScopesIter<'scp>
        = RefSliceIter<'scp, ScopeMetrics>
    where
        Self: 'scp;

    #[inline]
    fn resource(&self) -> Option<Self::Resource<'_>> {
        self.0.resource.as_ref().map(RefView)
    }

    #[inline]
    fn scopes(&self) -> Self::ScopesIter<'_> {
        RefSliceIter::new(&self.0.scope_metrics)
    }

    #[inline]
    fn schema_url(&self) -> Option<Str<'_>> {
        non_empty_bytes(&self.0.schema_url)
    }
}

impl ScopeMetricsView for RefView<'_, ScopeMetrics> {
    type Scope<'scp>
        = RefView<'scp, ProtoScope>
    where
        Self: 'scp;

    type Metric<'met>
        = RefView<'met, Metric>
    where
        Self: 'met;

    type MetricIter<'met>
        = RefSliceIter<'met, Metric>
    where
        Self: 'met;

    #[inline]
    fn scope(&self) -> Option<Self::Scope<'_>> {
        self.0.scope.as_ref().map(RefView)
    }

    #[inline]
    fn metrics(&self) -> Self::MetricIter<'_> {
        RefSliceIter::new(&self.0.metrics)
    }

    #[inline]
    fn schema_url(&self) -> Str<'_> {
        self.0.schema_url.as_bytes()
    }
}

impl MetricView for RefView<'_, Metric> {
    type Data<'dat>
        = RefView<'dat, Data>
    where
        Self: 'dat;

    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn name(&self) -> Str<'_> {
        self.0.name.as_bytes()
    }

    #[inline]
    fn description(&self) -> Str<'_> {
        self.0.description.as_bytes()
    }

    #[inline]
    fn unit(&self) -> Str<'_> {
        self.0.unit.as_bytes()
    }

    #[inline]
    fn data(&self) -> Option<Self::Data<'_>> {
        self.0.data.as_ref().map(RefView)
    }

    #[inline]
    fn metadata(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.metadata)
    }
}

impl<'val> DataView<'val> for RefView<'val, Data> {
    type Gauge<'gauge>
        = RefView<'gauge, Gauge>
    where
        Self: 'gauge;

    type Sum<'sum>
        = RefView<'sum, Sum>
    where
        Self: 'sum;

    type Histogram<'histogram>
        = RefView<'histogram, Histogram>
    where
        Self: 'histogram;

    type ExponentialHistogram<'exp>
        = RefView<'exp, ExponentialHistogram>
    where
        Self: 'exp;

    type Summary<'summary>
        = RefView<'summary, Summary>
    where
        Self: 'summary;

    #[inline]
    fn value_type(&self) -> DataType {
        match self.0 {
            Data::Gauge(_) => DataType::Gauge,
            Data::Sum(_) => DataType::Sum,
            Data::Histogram(_) => DataType::Histogram,
            Data::ExponentialHistogram(_) => DataType::ExponentialHistogram,
            Data::Summary(_) => DataType::Summary,
        }
    }

    #[inline]
    fn as_gauge(&self) -> Option<Self::Gauge<'_>> {
        match self.0 {
            Data::Gauge(g) => Some(RefView(g)),
            _ => None,
        }
    }

    #[inline]
    fn as_sum(&self) -> Option<Self::Sum<'_>> {
        match self.0 {
            Data::Sum(s) => Some(RefView(s)),
            _ => None,
        }
    }

    #[inline]
    fn as_histogram(&self) -> Option<Self::Histogram<'_>> {
        match self.0 {
            Data::Histogram(h) => Some(RefView(h)),
            _ => None,
        }
    }

    #[inline]
    fn as_exponential_histogram(&self) -> Option<Self::ExponentialHistogram<'_>> {
        match self.0 {
            Data::ExponentialHistogram(eh) => Some(RefView(eh)),
            _ => None,
        }
    }

    #[inline]
    fn as_summary(&self) -> Option<Self::Summary<'_>> {
        match self.0 {
            Data::Summary(s) => Some(RefView(s)),
            _ => None,
        }
    }
}

impl GaugeView for RefView<'_, Gauge> {
    type NumberDataPoint<'dp>
        = RefView<'dp, NumberDataPoint>
    where
        Self: 'dp;

    type NumberDataPointIter<'dp>
        = RefSliceIter<'dp, NumberDataPoint>
    where
        Self: 'dp;

    #[inline]
    fn data_points(&self) -> Self::NumberDataPointIter<'_> {
        RefSliceIter::new(&self.0.data_points)
    }
}

impl SumView for RefView<'_, Sum> {
    type NumberDataPoint<'dp>
        = RefView<'dp, NumberDataPoint>
    where
        Self: 'dp;

    type NumberDataPointIter<'dp>
        = RefSliceIter<'dp, NumberDataPoint>
    where
        Self: 'dp;

    #[inline]
    fn data_points(&self) -> Self::NumberDataPointIter<'_> {
        RefSliceIter::new(&self.0.data_points)
    }

    #[inline]
    fn aggregation_temporality(&self) -> AggregationTemporality {
        to_view_temporality(self.0.aggregation_temporality)
    }

    #[inline]
    fn is_monotonic(&self) -> bool {
        self.0.is_monotonic
    }
}

impl NumberDataPointView for RefView<'_, NumberDataPoint> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type Exemplar<'ex>
        = RefView<'ex, Exemplar>
    where
        Self: 'ex;

    type ExemplarIter<'ex>
        = RefSliceIter<'ex, Exemplar>
    where
        Self: 'ex;

    #[inline]
    fn start_time_unix_nano(&self) -> u64 {
        self.0.start_time_unix_nano
    }

    #[inline]
    fn time_unix_nano(&self) -> u64 {
        self.0.time_unix_nano
    }

    #[inline]
    fn value(&self) -> Option<Value> {
        self.0.value.as_ref().map(|v| match *v {
            number_data_point::Value::AsDouble(d) => Value::Double(d),
            number_data_point::Value::AsInt(i) => Value::Integer(i),
        })
    }

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn exemplars(&self) -> Self::ExemplarIter<'_> {
        RefSliceIter::new(&self.0.exemplars)
    }

    #[inline]
    fn flags(&self) -> DataPointFlags {
        DataPointFlags::new(self.0.flags)
    }
}

impl ExemplarView for RefView<'_, Exemplar> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    #[inline]
    fn filtered_attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.filtered_attributes)
    }

    #[inline]
    fn time_unix_nano(&self) -> u64 {
        self.0.time_unix_nano
    }

    #[inline]
    fn value(&self) -> Option<Value> {
        self.0.value.as_ref().map(|v| match *v {
            exemplar::Value::AsDouble(d) => Value::Double(d),
            exemplar::Value::AsInt(i) => Value::Integer(i),
        })
    }

    #[inline]
    fn span_id(&self) -> Option<&SpanId> {
        parse_span_id_slice(&self.0.span_id)
    }

    #[inline]
    fn trace_id(&self) -> Option<&TraceId> {
        parse_trace_id_slice(&self.0.trace_id)
    }
}

impl HistogramView for RefView<'_, Histogram> {
    type HistogramDataPoint<'dp>
        = RefView<'dp, HistogramDataPoint>
    where
        Self: 'dp;

    type HistogramDataPointIter<'dp>
        = RefSliceIter<'dp, HistogramDataPoint>
    where
        Self: 'dp;

    #[inline]
    fn data_points(&self) -> Self::HistogramDataPointIter<'_> {
        RefSliceIter::new(&self.0.data_points)
    }

    #[inline]
    fn aggregation_temporality(&self) -> AggregationTemporality {
        to_view_temporality(self.0.aggregation_temporality)
    }
}

impl HistogramDataPointView for RefView<'_, HistogramDataPoint> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type BucketCountIter<'bc>
        = Copied<std::slice::Iter<'bc, u64>>
    where
        Self: 'bc;

    type ExplicitBoundsIter<'eb>
        = Copied<std::slice::Iter<'eb, f64>>
    where
        Self: 'eb;

    type Exemplar<'ex>
        = RefView<'ex, Exemplar>
    where
        Self: 'ex;

    type ExemplarIter<'ex>
        = RefSliceIter<'ex, Exemplar>
    where
        Self: 'ex;

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn start_time_unix_nano(&self) -> u64 {
        self.0.start_time_unix_nano
    }

    #[inline]
    fn time_unix_nano(&self) -> u64 {
        self.0.time_unix_nano
    }

    #[inline]
    fn count(&self) -> u64 {
        self.0.count
    }

    #[inline]
    fn sum(&self) -> Option<f64> {
        self.0.sum
    }

    #[inline]
    fn bucket_counts(&self) -> Self::BucketCountIter<'_> {
        self.0.bucket_counts.iter().copied()
    }

    #[inline]
    fn explicit_bounds(&self) -> Self::ExplicitBoundsIter<'_> {
        self.0.explicit_bounds.iter().copied()
    }

    #[inline]
    fn exemplars(&self) -> Self::ExemplarIter<'_> {
        RefSliceIter::new(&self.0.exemplars)
    }

    #[inline]
    fn flags(&self) -> DataPointFlags {
        DataPointFlags::new(self.0.flags)
    }

    #[inline]
    fn min(&self) -> Option<f64> {
        self.0.min
    }

    #[inline]
    fn max(&self) -> Option<f64> {
        self.0.max
    }
}

impl ExponentialHistogramView for RefView<'_, ExponentialHistogram> {
    type ExponentialHistogramDataPoint<'edp>
        = RefView<'edp, ExponentialHistogramDataPoint>
    where
        Self: 'edp;

    type ExponentialHistogramDataPointIter<'edp>
        = RefSliceIter<'edp, ExponentialHistogramDataPoint>
    where
        Self: 'edp;

    #[inline]
    fn data_points(&self) -> Self::ExponentialHistogramDataPointIter<'_> {
        RefSliceIter::new(&self.0.data_points)
    }

    #[inline]
    fn aggregation_temporality(&self) -> AggregationTemporality {
        to_view_temporality(self.0.aggregation_temporality)
    }
}

impl ExponentialHistogramDataPointView for RefView<'_, ExponentialHistogramDataPoint> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type Buckets<'b>
        = RefView<'b, Buckets>
    where
        Self: 'b;

    type Exemplar<'ex>
        = RefView<'ex, Exemplar>
    where
        Self: 'ex;

    type ExemplarIter<'ex>
        = RefSliceIter<'ex, Exemplar>
    where
        Self: 'ex;

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn start_time_unix_nano(&self) -> u64 {
        self.0.start_time_unix_nano
    }

    #[inline]
    fn time_unix_nano(&self) -> u64 {
        self.0.time_unix_nano
    }

    #[inline]
    fn count(&self) -> u64 {
        self.0.count
    }

    #[inline]
    fn sum(&self) -> Option<f64> {
        self.0.sum
    }

    #[inline]
    fn scale(&self) -> i32 {
        self.0.scale
    }

    #[inline]
    fn zero_count(&self) -> u64 {
        self.0.zero_count
    }

    #[inline]
    fn positive(&self) -> Option<Self::Buckets<'_>> {
        self.0.positive.as_ref().map(RefView)
    }

    #[inline]
    fn negative(&self) -> Option<Self::Buckets<'_>> {
        self.0.negative.as_ref().map(RefView)
    }

    #[inline]
    fn flags(&self) -> DataPointFlags {
        DataPointFlags::new(self.0.flags)
    }

    #[inline]
    fn exemplars(&self) -> Self::ExemplarIter<'_> {
        RefSliceIter::new(&self.0.exemplars)
    }

    #[inline]
    fn min(&self) -> Option<f64> {
        self.0.min
    }

    #[inline]
    fn max(&self) -> Option<f64> {
        self.0.max
    }

    #[inline]
    fn zero_threshold(&self) -> f64 {
        self.0.zero_threshold
    }
}

impl BucketsView for RefView<'_, Buckets> {
    type BucketCountIter<'bc>
        = Copied<std::slice::Iter<'bc, u64>>
    where
        Self: 'bc;

    #[inline]
    fn offset(&self) -> i32 {
        self.0.offset
    }

    #[inline]
    fn bucket_counts(&self) -> Self::BucketCountIter<'_> {
        self.0.bucket_counts.iter().copied()
    }
}

impl SummaryView for RefView<'_, Summary> {
    type SummaryDataPoint<'dp>
        = RefView<'dp, SummaryDataPoint>
    where
        Self: 'dp;

    type SummaryDataPointIter<'dp>
        = RefSliceIter<'dp, SummaryDataPoint>
    where
        Self: 'dp;

    #[inline]
    fn data_points(&self) -> Self::SummaryDataPointIter<'_> {
        RefSliceIter::new(&self.0.data_points)
    }
}

impl SummaryDataPointView for RefView<'_, SummaryDataPoint> {
    type Attribute<'att>
        = RefView<'att, KeyValue>
    where
        Self: 'att;

    type AttributeIter<'att>
        = RefSliceIter<'att, KeyValue>
    where
        Self: 'att;

    type ValueAtQuantile<'vaq>
        = RefView<'vaq, ValueAtQuantile>
    where
        Self: 'vaq;

    type ValueAtQuantileIter<'vaq>
        = RefSliceIter<'vaq, ValueAtQuantile>
    where
        Self: 'vaq;

    #[inline]
    fn attributes(&self) -> Self::AttributeIter<'_> {
        RefSliceIter::new(&self.0.attributes)
    }

    #[inline]
    fn start_time_unix_nano(&self) -> u64 {
        self.0.start_time_unix_nano
    }

    #[inline]
    fn time_unix_nano(&self) -> u64 {
        self.0.time_unix_nano
    }

    #[inline]
    fn count(&self) -> u64 {
        self.0.count
    }

    #[inline]
    fn sum(&self) -> f64 {
        self.0.sum
    }

    #[inline]
    fn quantile_values(&self) -> Self::ValueAtQuantileIter<'_> {
        RefSliceIter::new(&self.0.quantile_values)
    }

    #[inline]
    fn flags(&self) -> DataPointFlags {
        DataPointFlags::new(self.0.flags)
    }
}

impl ValueAtQuantileView for RefView<'_, ValueAtQuantile> {
    #[inline]
    fn quantile(&self) -> f64 {
        self.0.quantile
    }

    #[inline]
    fn value(&self) -> f64 {
        self.0.value
    }
}

// Keep unused-import lints clean without changing public module shape.
const _: PhantomData<()> = PhantomData;
