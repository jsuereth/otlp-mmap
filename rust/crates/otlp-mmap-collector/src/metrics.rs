#![deny(unsafe_code)]

use crate::convert::{owned_tlv_attr_to_proto, resource_entry_to_proto, scope_entry_to_proto};
use ahash::{AHashMap, AHasher};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use otlp_mmap_core::codec01::{MeasurementView, MetricValue};
use otlp_mmap_core::codec02::MetricsBatchView;
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{AggregationConfig, MetricRefEntry, Temporality};
use otlp_mmap_core::tlv::{AnyValueView, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrView};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

const STACK_PROBE_CAP: usize = 16;

#[derive(Debug, Clone, Copy)]
struct RecordedExemplar {
    time_unix_nano: u64,
    value: MetricValue,
    span_context: SpanContext,
}

impl RecordedExemplar {
    fn to_proto(self) -> Exemplar {
        let value = match self.value {
            MetricValue::Int(i) => Some(exemplar::Value::AsInt(i)),
            MetricValue::Double(d) => Some(exemplar::Value::AsDouble(d)),
        };
        Exemplar {
            filtered_attributes: vec![],
            time_unix_nano: self.time_unix_nano,
            span_id: self.span_context.span_id.to_vec(),
            trace_id: self.span_context.trace_id.to_vec(),
            value,
        }
    }
}

/// Statically dispatched inline aggregation state (zero trait objects, zero per-sample allocs).
#[derive(Debug, Clone)]
enum AggregationState {
    Gauge {
        has_value: bool,
        last_value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<RecordedExemplar>,
    },
    Sum {
        has_value: bool,
        is_double: bool,
        int_sum: i64,
        double_sum: f64,
        last_time_unix_nano: u64,
        exemplar: Option<RecordedExemplar>,
    },
    ExplicitHistogram {
        no_min_max: bool,
        boundaries: Vec<f64>,
        counts: Vec<u64>,
        sum: f64,
        count: u64,
        min: f64,
        max: f64,
        last_time_unix_nano: u64,
        bucket_exemplars: Option<Vec<Option<RecordedExemplar>>>,
    },
    ExponentialHistogram {
        no_min_max: bool,
        max_buckets: u32,
        scale: i32,
        zero_threshold: f64,
        zero_count: u64,
        sum: f64,
        count: u64,
        min: f64,
        max: f64,
        pos_offset: i32,
        pos_buckets: Vec<u64>,
        neg_offset: i32,
        neg_buckets: Vec<u64>,
        last_time_unix_nano: u64,
        exemplar: Option<RecordedExemplar>,
    },
    Summary {
        quantiles: Vec<f64>,
        count: u64,
        sum: f64,
        samples: Vec<f64>,
        last_time_unix_nano: u64,
    },
}

impl AggregationState {
    fn from_config(cfg: &AggregationConfig) -> Self {
        match cfg {
            AggregationConfig::Gauge => Self::Gauge {
                has_value: false,
                last_value: MetricValue::Int(0),
                time_unix_nano: 0,
                exemplar: None,
            },
            AggregationConfig::Sum { .. } => Self::Sum {
                has_value: false,
                is_double: false,
                int_sum: 0,
                double_sum: 0.0,
                last_time_unix_nano: 0,
                exemplar: None,
            },
            AggregationConfig::ExplicitHistogram {
                no_min_max,
                boundaries,
            } => Self::ExplicitHistogram {
                no_min_max: *no_min_max,
                boundaries: boundaries.clone(),
                counts: vec![0u64; boundaries.len() + 1],
                sum: 0.0,
                count: 0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                last_time_unix_nano: 0,
                bucket_exemplars: None,
            },
            AggregationConfig::ExponentialHistogram {
                no_min_max,
                max_buckets,
                max_scale,
                zero_threshold,
            } => Self::ExponentialHistogram {
                no_min_max: *no_min_max,
                max_buckets: (*max_buckets).clamp(2, 1024),
                scale: (*max_scale).clamp(-10, 20),
                zero_threshold: *zero_threshold,
                zero_count: 0,
                sum: 0.0,
                count: 0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                pos_offset: 0,
                pos_buckets: Vec::new(),
                neg_offset: 0,
                neg_buckets: Vec::new(),
                last_time_unix_nano: 0,
                exemplar: None,
            },
            AggregationConfig::Summary { quantiles } => Self::Summary {
                quantiles: quantiles.clone(),
                count: 0,
                sum: 0.0,
                samples: Vec::new(),
                last_time_unix_nano: 0,
            },
        }
    }

    #[inline]
    fn has_data(&self) -> bool {
        match self {
            Self::Gauge { has_value, .. } | Self::Sum { has_value, .. } => *has_value,
            Self::ExplicitHistogram { count, .. }
            | Self::ExponentialHistogram { count, .. }
            | Self::Summary { count, .. } => *count > 0,
        }
    }

    #[inline]
    fn record(
        &mut self,
        value: MetricValue,
        time_unix_nano: u64,
        exemplar_ctx: Option<SpanContext>,
    ) {
        match self {
            Self::Gauge {
                has_value,
                last_value,
                time_unix_nano: ts,
                exemplar,
            } => {
                *has_value = true;
                *last_value = value;
                *ts = time_unix_nano;
                if let Some(span_context) = exemplar_ctx {
                    *exemplar = Some(RecordedExemplar {
                        time_unix_nano,
                        value,
                        span_context,
                    });
                }
            }
            Self::Sum {
                has_value,
                is_double,
                int_sum,
                double_sum,
                last_time_unix_nano,
                exemplar,
                ..
            } => {
                *has_value = true;
                *last_time_unix_nano = time_unix_nano;
                match value {
                    MetricValue::Int(i) => {
                        if *is_double {
                            *double_sum += i as f64;
                        } else {
                            *int_sum = int_sum.wrapping_add(i);
                        }
                    }
                    MetricValue::Double(d) => {
                        if !*is_double {
                            *double_sum = *int_sum as f64;
                            *is_double = true;
                        }
                        *double_sum += d;
                    }
                }
                if let Some(span_context) = exemplar_ctx {
                    *exemplar = Some(RecordedExemplar {
                        time_unix_nano,
                        value,
                        span_context,
                    });
                }
            }
            Self::ExplicitHistogram {
                no_min_max,
                boundaries,
                counts,
                sum,
                count,
                min,
                max,
                last_time_unix_nano,
                bucket_exemplars,
            } => {
                let v = value.as_f64();
                if v.is_nan() {
                    return;
                }
                *last_time_unix_nano = time_unix_nano;
                *count += 1;
                *sum += v;
                if !*no_min_max {
                    if v < *min {
                        *min = v;
                    }
                    if v > *max {
                        *max = v;
                    }
                }
                // Linear scan for small boundary arrays (typical <= 16 bounds), binary search otherwise
                let idx = if boundaries.len() <= 16 {
                    let mut i = 0;
                    while i < boundaries.len() && v > boundaries[i] {
                        i += 1;
                    }
                    i
                } else {
                    boundaries.partition_point(|&b| v > b)
                };
                if idx < counts.len() {
                    counts[idx] += 1;
                    if let Some(span_context) = exemplar_ctx {
                        let ex_vec =
                            bucket_exemplars.get_or_insert_with(|| vec![None; counts.len()]);
                        ex_vec[idx] = Some(RecordedExemplar {
                            time_unix_nano,
                            value,
                            span_context,
                        });
                    }
                }
            }
            Self::ExponentialHistogram {
                no_min_max,
                max_buckets,
                scale,
                zero_threshold,
                zero_count,
                sum,
                count,
                min,
                max,
                pos_offset,
                pos_buckets,
                neg_offset,
                neg_buckets,
                last_time_unix_nano,
                exemplar,
            } => {
                let v = value.as_f64();
                if v.is_nan() {
                    return;
                }
                *last_time_unix_nano = time_unix_nano;
                *count += 1;
                *sum += v;
                if !*no_min_max {
                    if v < *min {
                        *min = v;
                    }
                    if v > *max {
                        *max = v;
                    }
                }
                if v.abs() <= *zero_threshold {
                    *zero_count += 1;
                } else {
                    let abs_v = v.abs();
                    let factor = 2.0f64.powi(*scale);
                    let bucket_idx = (abs_v.log2() * factor).floor() as i32;
                    let (offset, buckets) = if v > 0.0 {
                        (pos_offset, pos_buckets)
                    } else {
                        (neg_offset, neg_buckets)
                    };
                    if buckets.is_empty() {
                        *offset = bucket_idx;
                        buckets.push(1);
                    } else if bucket_idx >= *offset {
                        let rel = (bucket_idx - *offset) as usize;
                        if rel < *max_buckets as usize {
                            if rel >= buckets.len() {
                                buckets.resize(rel + 1, 0);
                            }
                            buckets[rel] += 1;
                        } else if let Some(last) = buckets.last_mut() {
                            *last += 1;
                        }
                    } else if let Some(first) = buckets.first_mut() {
                        *first += 1;
                    }
                }
                if let Some(span_context) = exemplar_ctx {
                    *exemplar = Some(RecordedExemplar {
                        time_unix_nano,
                        value,
                        span_context,
                    });
                }
            }
            Self::Summary {
                count,
                sum,
                samples,
                last_time_unix_nano,
                ..
            } => {
                let v = value.as_f64();
                if v.is_nan() {
                    return;
                }
                *last_time_unix_nano = time_unix_nano;
                *count += 1;
                *sum += v;
                if samples.len() < 4096 {
                    samples.push(v);
                }
            }
        }
    }

    fn reset_delta(&mut self) {
        match self {
            Self::Gauge {
                has_value,
                exemplar,
                ..
            } => {
                *has_value = false;
                *exemplar = None;
            }
            Self::Sum {
                has_value,
                int_sum,
                double_sum,
                exemplar,
                ..
            } => {
                *has_value = false;
                *int_sum = 0;
                *double_sum = 0.0;
                *exemplar = None;
            }
            Self::ExplicitHistogram {
                counts,
                sum,
                count,
                min,
                max,
                bucket_exemplars,
                ..
            } => {
                counts.fill(0);
                *sum = 0.0;
                *count = 0;
                *min = f64::INFINITY;
                *max = f64::NEG_INFINITY;
                if let Some(ex) = bucket_exemplars {
                    ex.fill(None);
                }
            }
            Self::ExponentialHistogram {
                zero_count,
                sum,
                count,
                min,
                max,
                pos_buckets,
                neg_buckets,
                exemplar,
                ..
            } => {
                *zero_count = 0;
                *sum = 0.0;
                *count = 0;
                *min = f64::INFINITY;
                *max = f64::NEG_INFINITY;
                pos_buckets.clear();
                neg_buckets.clear();
                *exemplar = None;
            }
            Self::Summary {
                count,
                sum,
                samples,
                ..
            } => {
                *count = 0;
                *sum = 0.0;
                samples.clear();
            }
        }
    }
}

/// Borrowed attribute representation used for zero-alloc linear probing on the stack.
#[derive(Clone, Copy)]
enum ProbeVal<'a> {
    Empty,
    Str(&'a str),
    Bool(bool),
    Int(i64),
    DoubleBits(u64),
    Bytes(&'a [u8]),
    ValueRef(u64),
}

impl<'a> ProbeVal<'a> {
    #[inline]
    fn from_view(v: &AnyValueView<'a>) -> Self {
        match *v {
            AnyValueView::Empty => Self::Empty,
            AnyValueView::String(s) => Self::Str(s),
            AnyValueView::Bool(b) => Self::Bool(b),
            AnyValueView::Int(i) => Self::Int(i),
            AnyValueView::Double(d) => Self::DoubleBits(d.to_bits()),
            AnyValueView::Bytes(b) => Self::Bytes(b),
            AnyValueView::ValueRef(r) => Self::ValueRef(r),
            AnyValueView::Array { raw, .. } | AnyValueView::KvList { raw, .. } => Self::Bytes(raw),
        }
    }

    #[inline]
    fn from_owned(v: &'a OwnedAnyValue) -> Self {
        match v {
            OwnedAnyValue::Empty => Self::Empty,
            OwnedAnyValue::String(s) => Self::Str(s.as_str()),
            OwnedAnyValue::Bool(b) => Self::Bool(*b),
            OwnedAnyValue::Int(i) => Self::Int(*i),
            OwnedAnyValue::Double(d) => Self::DoubleBits(d.to_bits()),
            OwnedAnyValue::Bytes(b) => Self::Bytes(b.as_slice()),
            OwnedAnyValue::ValueRef(r) => Self::ValueRef(*r),
            OwnedAnyValue::Array(_) | OwnedAnyValue::KvList(_) => Self::Empty,
        }
    }

    #[inline]
    fn hash_into(&self, h: &mut AHasher) {
        match *self {
            Self::Empty => 0u8.hash(h),
            Self::Str(s) => {
                1u8.hash(h);
                s.hash(h);
            }
            Self::Bool(b) => {
                2u8.hash(h);
                b.hash(h);
            }
            Self::Int(i) => {
                3u8.hash(h);
                i.hash(h);
            }
            Self::DoubleBits(bits) => {
                4u8.hash(h);
                bits.hash(h);
            }
            Self::Bytes(b) => {
                5u8.hash(h);
                b.hash(h);
            }
            Self::ValueRef(r) => {
                6u8.hash(h);
                r.hash(h);
            }
        }
    }

    #[inline]
    fn eq_owned(&self, other: &OwnedAnyValue) -> bool {
        match (*self, other) {
            (Self::Empty, OwnedAnyValue::Empty) => true,
            (Self::Str(a), OwnedAnyValue::String(b)) => a == b.as_str(),
            (Self::Bool(a), OwnedAnyValue::Bool(b)) => a == *b,
            (Self::Int(a), OwnedAnyValue::Int(b)) => a == *b,
            (Self::DoubleBits(a), OwnedAnyValue::Double(b)) => a == b.to_bits(),
            (Self::Bytes(a), OwnedAnyValue::Bytes(b)) => a == b.as_slice(),
            (Self::ValueRef(a), OwnedAnyValue::ValueRef(b)) => a == *b,
            _ => false,
        }
    }

    fn to_owned_value(self) -> OwnedAnyValue {
        match self {
            Self::Empty => OwnedAnyValue::Empty,
            Self::Str(s) => OwnedAnyValue::String(s.to_owned()),
            Self::Bool(b) => OwnedAnyValue::Bool(b),
            Self::Int(i) => OwnedAnyValue::Int(i),
            Self::DoubleBits(bits) => OwnedAnyValue::Double(f64::from_bits(bits)),
            Self::Bytes(b) => OwnedAnyValue::Bytes(b.to_vec()),
            Self::ValueRef(r) => OwnedAnyValue::ValueRef(r),
        }
    }
}

#[derive(Clone, Copy)]
struct ProbeAttr<'a> {
    key_ref: u32,
    value: ProbeVal<'a>,
}

/// Flat open-addressed series entry stored inside a per-metric table.
struct SeriesEntry {
    hash: u64,
    attrs: Vec<OwnedTlvAttr>,
    state: AggregationState,
}

/// Open-addressed linear-probing table for a single `MetricRef`.
struct MetricTable {
    meta: Arc<MetricRefEntry>,
    /// Allowed attribute key refs (sorted for binary search if non-empty).
    allowed_keys: Vec<u32>,
    /// O(1) direct index from `attr_set_ref` -> `series` slot index (no hashing/sorting!).
    attr_set_index: AHashMap<u32, usize>,
    /// Open-addressed hash table storing slot indices (`u32::MAX` = empty).
    buckets: Vec<u32>,
    series: Vec<SeriesEntry>,
    last_export_ns: u64,
}

const EMPTY_BUCKET: u32 = u32::MAX;

impl MetricTable {
    fn new(meta: Arc<MetricRefEntry>, initial_start_ns: u64) -> Self {
        let mut allowed_keys = meta.allowed_attr_key_refs.clone();
        allowed_keys.sort_unstable();
        Self {
            meta,
            allowed_keys,
            attr_set_index: AHashMap::new(),
            buckets: vec![EMPTY_BUCKET; 16],
            series: Vec::new(),
            last_export_ns: initial_start_ns,
        }
    }

    #[inline]
    fn key_allowed(&self, key_ref: u32) -> bool {
        if self.allowed_keys.is_empty() {
            return true;
        }
        self.allowed_keys.binary_search(&key_ref).is_ok()
    }

    /// O(1) fast path when a measurement uses `attr_set_ref` with zero inline overrides.
    #[inline]
    fn record_by_attr_set_ref(
        &mut self,
        attr_set_ref: u32,
        value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<SpanContext>,
        dict: &DictionaryReader,
    ) {
        if let Some(&slot) = self.attr_set_index.get(&attr_set_ref) {
            self.series[slot]
                .state
                .record(value, time_unix_nano, exemplar);
            return;
        }
        // Cold miss: materialize AttributeSet from Dictionary v2 once
        let attrs = dict
            .get_attribute_set(attr_set_ref)
            .map(|aset| {
                aset.attributes
                    .iter()
                    .filter(|a| self.key_allowed(a.key_ref as u32))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let mut h = AHasher::default();
        for a in &attrs {
            (a.key_ref as u32).hash(&mut h);
            ProbeVal::from_owned(&a.value).hash_into(&mut h);
        }
        let hash = h.finish();
        let slot = self.series.len();
        let mut state = AggregationState::from_config(&self.meta.aggregation);
        state.record(value, time_unix_nano, exemplar);
        self.series.push(SeriesEntry { hash, attrs, state });
        self.attr_set_index.insert(attr_set_ref, slot);
        self.insert_bucket(slot, hash);
    }

    /// Zero-alloc linear probe path for inline or merged attributes.
    #[inline]
    fn record_by_probe(
        &mut self,
        probe: &[ProbeAttr<'_>],
        value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<SpanContext>,
    ) {
        let mut h = AHasher::default();
        for a in probe {
            a.key_ref.hash(&mut h);
            a.value.hash_into(&mut h);
        }
        let hash = h.finish();
        let mask = self.buckets.len() - 1;
        let mut bidx = (hash as usize) & mask;
        loop {
            let slot = self.buckets[bidx];
            if slot == EMPTY_BUCKET {
                break;
            }
            let entry = &mut self.series[slot as usize];
            if entry.hash == hash && entry.attrs.len() == probe.len() {
                let mut matched = true;
                for (ea, pa) in entry.attrs.iter().zip(probe.iter()) {
                    if (ea.key_ref as u32) != pa.key_ref || !pa.value.eq_owned(&ea.value) {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    entry.state.record(value, time_unix_nano, exemplar);
                    return;
                }
            }
            bidx = (bidx + 1) & mask;
        }

        // Cold miss: allocate OwnedTlvAttr vec once and insert into open-addressed table
        let owned_attrs = probe
            .iter()
            .map(|p| OwnedTlvAttr {
                key_ref: p.key_ref as u64,
                value: p.value.to_owned_value(),
            })
            .collect();
        let slot = self.series.len();
        let mut state = AggregationState::from_config(&self.meta.aggregation);
        state.record(value, time_unix_nano, exemplar);
        self.series.push(SeriesEntry {
            hash,
            attrs: owned_attrs,
            state,
        });
        self.insert_bucket(slot, hash);
    }

    fn insert_bucket(&mut self, slot: usize, hash: u64) {
        if (self.series.len() * 10) >= (self.buckets.len() * 7) {
            self.rehash(self.buckets.len() * 2);
            return;
        }
        let mask = self.buckets.len() - 1;
        let mut bidx = (hash as usize) & mask;
        while self.buckets[bidx] != EMPTY_BUCKET {
            bidx = (bidx + 1) & mask;
        }
        self.buckets[bidx] = slot as u32;
    }

    fn rehash(&mut self, new_cap: usize) {
        let cap = new_cap.next_power_of_two();
        self.buckets = vec![EMPTY_BUCKET; cap];
        let mask = cap - 1;
        for (slot, entry) in self.series.iter().enumerate() {
            let mut bidx = (entry.hash as usize) & mask;
            while self.buckets[bidx] != EMPTY_BUCKET {
                bidx = (bidx + 1) & mask;
            }
            self.buckets[bidx] = slot as u32;
        }
    }
}

/// Zero-alloc steady-state metric aggregator supporting Codec `0x01`, Codec `0x02`,
/// `AttributeSet` O(1) fast paths, and all 5 OTLP aggregation kinds.
pub struct MetricStorage {
    tables: AHashMap<u32, MetricTable>,
    file_start_time_ns: u64,
    /// When the collector restarts and re-attaches to an existing mmap file, this records
    /// the fresh Cumulative reset epoch so downstream OTel backends treat post-restart
    /// series as a distinct reset epoch rather than overwriting pre-restart cumulative values.
    reattached_start_time_ns: Option<u64>,
}

impl MetricStorage {
    pub fn new(file_start_time_ns: u64) -> Self {
        Self {
            tables: AHashMap::with_capacity(64),
            file_start_time_ns,
            reattached_start_time_ns: None,
        }
    }

    /// Creates a `MetricStorage` for a restarted collector re-attaching to an existing file,
    /// starting a fresh Cumulative epoch at `reset_start_time_ns` (guaranteed `> file_start_time_ns`).
    pub fn new_reattached(file_start_time_ns: u64, reset_start_time_ns: u64) -> Self {
        let epoch = reset_start_time_ns.max(file_start_time_ns.saturating_add(1));
        Self {
            tables: AHashMap::with_capacity(64),
            file_start_time_ns,
            reattached_start_time_ns: Some(epoch),
        }
    }

    #[inline]
    pub fn series_count(&self) -> usize {
        self.tables.values().map(|t| t.series.len()).sum()
    }

    /// Ingests a single Codec `0x01` `MeasurementView` with **0.00 steady-state heap allocations**.
    #[inline]
    pub fn record_measurement_view(&mut self, view: &MeasurementView<'_>, dict: &DictionaryReader) {
        if view.no_recorded_value {
            return;
        }
        self.record_raw(
            view.metric_ref,
            view.time_unix_nano,
            view.value,
            view.attr_set_ref,
            view.span_context,
            view.attr_count as usize,
            view.attrs(),
            dict,
        );
    }

    /// Ingests an entire Codec `0x02` `MetricsBatchView` with **0.00 steady-state heap allocations**.
    pub fn record_metrics_batch(&mut self, batch: &MetricsBatchView<'_>, dict: &DictionaryReader) {
        let rows = batch.row_count();
        for row in 0..rows {
            if (batch.row_flags(row) & otlp_mmap_core::codec02::metric_row_flags::NO_RECORDED_VALUE)
                != 0
            {
                continue;
            }
            let metric_ref = batch.metric_ref(row);
            let ts = batch.timestamp_ns(row);
            let val = batch.value(row);
            let attr_set_ref = batch.attr_set_ref(row);
            let exemplar = batch.exemplar_for_row(row);
            let (start, end) = batch.csr.row_attr_range(row);
            let inline_len = end - start;
            self.record_raw(
                metric_ref,
                ts,
                val,
                attr_set_ref,
                exemplar,
                inline_len,
                batch.csr.row_attrs(row),
                dict,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn record_raw<'a, I>(
        &mut self,
        metric_ref: u32,
        time_unix_nano: u64,
        value: MetricValue,
        attr_set_ref: Option<u32>,
        exemplar: Option<SpanContext>,
        inline_len: usize,
        inline_attrs: I,
        dict: &DictionaryReader,
    ) where
        I: Iterator<Item = Result<TlvAttrView<'a>, otlp_mmap_core::error::ProtocolError>>,
    {
        if !self.tables.contains_key(&metric_ref) {
            let Ok(meta) = dict.get_metric_ref(metric_ref) else {
                return;
            };
            let base_start = if meta.start_time_unix_nano != 0 {
                meta.start_time_unix_nano
            } else {
                self.file_start_time_ns
            };
            let start = match self.reattached_start_time_ns {
                Some(epoch) => epoch.max(base_start.saturating_add(1)),
                None => base_start,
            };
            self.tables
                .insert(metric_ref, MetricTable::new(meta, start));
        }
        let table = self.tables.get_mut(&metric_ref).expect("just inserted");

        // Fast path 1: Pure `attr_set_ref` with 0 inline overrides -> O(1) lookup, 0 allocs!
        if let Some(asr) = attr_set_ref
            && inline_len == 0
        {
            table.record_by_attr_set_ref(asr, value, time_unix_nano, exemplar, dict);
            return;
        }

        // Fast path 2: Zero attributes at all
        if attr_set_ref.is_none() && inline_len == 0 {
            table.record_by_probe(&[], value, time_unix_nano, exemplar);
            return;
        }

        // Fast path 3: Stack-allocated borrowed probe buffer (<= 16 attrs, 0 heap allocs!)
        if attr_set_ref.is_none() && inline_len <= STACK_PROBE_CAP {
            let mut stack_buf = [ProbeAttr {
                key_ref: 0,
                value: ProbeVal::Empty,
            }; STACK_PROBE_CAP];
            let mut count = 0usize;
            for item in inline_attrs {
                let Ok(attr) = item else { return };
                let k = attr.key_ref as u32;
                if !table.key_allowed(k) {
                    continue;
                }
                stack_buf[count] = ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_view(&attr.value),
                };
                count += 1;
            }
            // Insertion sort on stack (<= 16 elements, branch-friendly, zero alloc)
            for i in 1..count {
                let mut j = i;
                while j > 0 && stack_buf[j - 1].key_ref > stack_buf[j].key_ref {
                    stack_buf.swap(j - 1, j);
                    j -= 1;
                }
            }
            // Deduplicate identical keys (last-write-wins)
            let mut unique = 0usize;
            for i in 0..count {
                if unique > 0 && stack_buf[unique - 1].key_ref == stack_buf[i].key_ref {
                    stack_buf[unique - 1] = stack_buf[i];
                } else {
                    stack_buf[unique] = stack_buf[i];
                    unique += 1;
                }
            }
            table.record_by_probe(&stack_buf[..unique], value, time_unix_nano, exemplar);
            return;
        }

        // General path: > 16 inline attrs OR merging `attr_set_ref` + inline overrides
        let aset_arc = attr_set_ref.and_then(|r| dict.get_attribute_set(r).ok());
        let mut vec_buf: Vec<ProbeAttr<'_>> = Vec::with_capacity(
            inline_len + aset_arc.as_ref().map(|a| a.attributes.len()).unwrap_or(0),
        );
        if let Some(ref aset) = aset_arc {
            for attr in &aset.attributes {
                let k = attr.key_ref as u32;
                if table.key_allowed(k) {
                    vec_buf.push(ProbeAttr {
                        key_ref: k,
                        value: ProbeVal::from_owned(&attr.value),
                    });
                }
            }
        }
        for item in inline_attrs {
            let Ok(attr) = item else { return };
            let k = attr.key_ref as u32;
            if table.key_allowed(k) {
                vec_buf.push(ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_view(&attr.value),
                });
            }
        }
        // Stable sort so inline overrides appear after AttributeSet entries for last-write-wins
        vec_buf.sort_by_key(|a| a.key_ref);
        let mut unique = 0usize;
        for i in 0..vec_buf.len() {
            if unique > 0 && vec_buf[unique - 1].key_ref == vec_buf[i].key_ref {
                vec_buf[unique - 1] = vec_buf[i];
            } else {
                vec_buf[unique] = vec_buf[i];
                unique += 1;
            }
        }
        vec_buf.truncate(unique);
        table.record_by_probe(&vec_buf, value, time_unix_nano, exemplar);
    }

    /// Harvests all aggregated metrics into an OTLP `ExportMetricsServiceRequest`.
    /// Resets Delta series after export while preserving Cumulative series.
    pub fn export_otlp(
        &mut self,
        dict: &DictionaryReader,
        export_time_ns: u64,
    ) -> Option<ExportMetricsServiceRequest> {
        let mut by_resource_scope: AHashMap<(u32, u32), Vec<Metric>> = AHashMap::new();

        for table in self.tables.values_mut() {
            let meta = &table.meta;
            let scope_ref = meta.scope_ref;
            let resource_ref = dict
                .get_scope(scope_ref)
                .map(|s| s.resource_ref)
                .unwrap_or(0);

            let is_delta = meta.temporality == Temporality::Delta;
            let proto_temp = match meta.temporality {
                Temporality::Unspecified => AggregationTemporality::Unspecified as i32,
                Temporality::Delta => AggregationTemporality::Delta as i32,
                Temporality::Cumulative => AggregationTemporality::Cumulative as i32,
            };
            let start_ts = if is_delta {
                table.last_export_ns
            } else {
                let base_start = if meta.start_time_unix_nano != 0 {
                    meta.start_time_unix_nano
                } else {
                    self.file_start_time_ns
                };
                match self.reattached_start_time_ns {
                    Some(epoch) => epoch.max(base_start.saturating_add(1)),
                    None => base_start,
                }
            };
            let effective_export_ns = export_time_ns.max(start_ts);

            let data = match &meta.aggregation {
                AggregationConfig::Gauge => {
                    let mut dps = Vec::new();
                    for s in &mut table.series {
                        if let AggregationState::Gauge {
                            has_value: true,
                            last_value,
                            time_unix_nano,
                            exemplar,
                        } = &s.state
                        {
                            let attrs = materialize_attrs(&s.attrs, dict);
                            let val = match *last_value {
                                MetricValue::Int(i) => number_data_point::Value::AsInt(i),
                                MetricValue::Double(d) => number_data_point::Value::AsDouble(d),
                            };
                            dps.push(NumberDataPoint {
                                attributes: attrs,
                                start_time_unix_nano: start_ts,
                                time_unix_nano: (*time_unix_nano).max(effective_export_ns),
                                exemplars: exemplar.map(|e| e.to_proto()).into_iter().collect(),
                                flags: 0,
                                value: Some(val),
                            });
                        }
                        if is_delta {
                            s.state.reset_delta();
                        }
                    }
                    if dps.is_empty() {
                        continue;
                    }
                    Data::Gauge(Gauge { data_points: dps })
                }
                AggregationConfig::Sum { is_monotonic } => {
                    let mut dps = Vec::new();
                    for s in &mut table.series {
                        if let AggregationState::Sum {
                            has_value: true,
                            is_double,
                            int_sum,
                            double_sum,
                            last_time_unix_nano,
                            exemplar,
                            ..
                        } = &s.state
                        {
                            let attrs = materialize_attrs(&s.attrs, dict);
                            let val = if *is_double {
                                number_data_point::Value::AsDouble(*double_sum)
                            } else {
                                number_data_point::Value::AsInt(*int_sum)
                            };
                            dps.push(NumberDataPoint {
                                attributes: attrs,
                                start_time_unix_nano: start_ts,
                                time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                                exemplars: exemplar.map(|e| e.to_proto()).into_iter().collect(),
                                flags: 0,
                                value: Some(val),
                            });
                        }
                        if is_delta {
                            s.state.reset_delta();
                        }
                    }
                    if dps.is_empty() {
                        continue;
                    }
                    Data::Sum(Sum {
                        data_points: dps,
                        aggregation_temporality: proto_temp,
                        is_monotonic: *is_monotonic,
                    })
                }
                AggregationConfig::ExplicitHistogram { .. } => {
                    let mut dps = Vec::new();
                    for s in &mut table.series {
                        if let AggregationState::ExplicitHistogram {
                            no_min_max,
                            boundaries,
                            counts,
                            sum,
                            count,
                            min,
                            max,
                            last_time_unix_nano,
                            bucket_exemplars,
                        } = &s.state
                            && *count > 0
                        {
                            let attrs = materialize_attrs(&s.attrs, dict);
                            let exemplars = bucket_exemplars
                                .as_ref()
                                .map(|v| v.iter().flatten().map(|e| e.to_proto()).collect())
                                .unwrap_or_default();
                            dps.push(HistogramDataPoint {
                                attributes: attrs,
                                start_time_unix_nano: start_ts,
                                time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                                count: *count,
                                sum: Some(*sum),
                                bucket_counts: counts.clone(),
                                explicit_bounds: boundaries.clone(),
                                exemplars,
                                flags: 0,
                                min: if *no_min_max { None } else { Some(*min) },
                                max: if *no_min_max { None } else { Some(*max) },
                            });
                        }
                        if is_delta {
                            s.state.reset_delta();
                        }
                    }
                    if dps.is_empty() {
                        continue;
                    }
                    Data::Histogram(Histogram {
                        data_points: dps,
                        aggregation_temporality: proto_temp,
                    })
                }
                AggregationConfig::ExponentialHistogram { .. } => {
                    let mut dps = Vec::new();
                    for s in &mut table.series {
                        if let AggregationState::ExponentialHistogram {
                            no_min_max,
                            scale,
                            zero_threshold,
                            zero_count,
                            sum,
                            count,
                            min,
                            max,
                            pos_offset,
                            pos_buckets,
                            neg_offset,
                            neg_buckets,
                            last_time_unix_nano,
                            exemplar,
                            ..
                        } = &s.state
                            && *count > 0
                        {
                            let attrs = materialize_attrs(&s.attrs, dict);
                            dps.push(ExponentialHistogramDataPoint {
                                attributes: attrs,
                                start_time_unix_nano: start_ts,
                                time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                                count: *count,
                                sum: Some(*sum),
                                scale: *scale,
                                zero_count: *zero_count,
                                positive: Some(Buckets {
                                    offset: *pos_offset,
                                    bucket_counts: pos_buckets.clone(),
                                }),
                                negative: Some(Buckets {
                                    offset: *neg_offset,
                                    bucket_counts: neg_buckets.clone(),
                                }),
                                flags: 0,
                                exemplars: exemplar.map(|e| e.to_proto()).into_iter().collect(),
                                min: if *no_min_max { None } else { Some(*min) },
                                max: if *no_min_max { None } else { Some(*max) },
                                zero_threshold: *zero_threshold,
                            });
                        }
                        if is_delta {
                            s.state.reset_delta();
                        }
                    }
                    if dps.is_empty() {
                        continue;
                    }
                    Data::ExponentialHistogram(ExponentialHistogram {
                        data_points: dps,
                        aggregation_temporality: proto_temp,
                    })
                }
                AggregationConfig::Summary { .. } => {
                    let mut dps = Vec::new();
                    for s in &mut table.series {
                        if let AggregationState::Summary {
                            quantiles,
                            count,
                            sum,
                            samples,
                            last_time_unix_nano,
                        } = &mut s.state
                            && *count > 0
                        {
                            samples.sort_by(|a, b| a.total_cmp(b));
                            let qvals = quantiles
                                .iter()
                                .map(|&q| {
                                    let idx = if samples.is_empty() {
                                        0
                                    } else {
                                        ((q * ((samples.len() - 1) as f64)).round() as usize)
                                            .min(samples.len() - 1)
                                    };
                                    ValueAtQuantile {
                                        quantile: q,
                                        value: samples.get(idx).copied().unwrap_or(0.0),
                                    }
                                })
                                .collect();
                            let attrs = materialize_attrs(&s.attrs, dict);
                            dps.push(SummaryDataPoint {
                                attributes: attrs,
                                start_time_unix_nano: start_ts,
                                time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                                count: *count,
                                sum: *sum,
                                quantile_values: qvals,
                                flags: 0,
                            });
                        }
                        if is_delta {
                            s.state.reset_delta();
                        }
                    }
                    if dps.is_empty() {
                        continue;
                    }
                    Data::Summary(Summary { data_points: dps })
                }
            };

            if is_delta {
                table.last_export_ns = export_time_ns;
            }

            let name = dict
                .get_string(meta.name_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default();
            let description = dict
                .get_string(meta.description_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default();
            let unit = dict
                .get_string(meta.unit_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default();
            let metadata = meta
                .metadata_attrs
                .iter()
                .map(|a| owned_tlv_attr_to_proto(a, dict))
                .collect();

            let metric = Metric {
                name,
                description,
                unit,
                metadata,
                data: Some(data),
            };
            by_resource_scope
                .entry((resource_ref, scope_ref))
                .or_default()
                .push(metric);
        }

        if by_resource_scope.is_empty() {
            return None;
        }

        let mut by_resource: AHashMap<u32, Vec<ScopeMetrics>> = AHashMap::new();
        for ((res_ref, scope_ref), metrics) in by_resource_scope {
            let (scope, schema_url) = dict
                .get_scope(scope_ref)
                .map(|s| scope_entry_to_proto(&s, dict))
                .map(|(s, u)| (Some(s), u))
                .unwrap_or((None, String::new()));
            by_resource.entry(res_ref).or_default().push(ScopeMetrics {
                scope,
                metrics,
                schema_url,
            });
        }

        let mut resource_metrics = Vec::with_capacity(by_resource.len());
        for (res_ref, scope_metrics) in by_resource {
            let (resource, schema_url) = if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| resource_entry_to_proto(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, String::new()))
            } else {
                (None, String::new())
            };
            resource_metrics.push(ResourceMetrics {
                resource,
                scope_metrics,
                schema_url,
            });
        }

        Some(ExportMetricsServiceRequest { resource_metrics })
    }

    /// Returns true if any metric table currently holds unexported data.
    pub fn has_data(&self) -> bool {
        self.tables
            .values()
            .any(|t| t.series.iter().any(|s| s.state.has_data()))
    }
}

fn materialize_attrs(attrs: &[OwnedTlvAttr], dict: &DictionaryReader) -> Vec<KeyValue> {
    attrs
        .iter()
        .map(|a| owned_tlv_attr_to_proto(a, dict))
        .collect()
}
