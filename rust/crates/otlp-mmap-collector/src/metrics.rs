#![deny(unsafe_code)]

use crate::config::{
    CardinalityLimits, CompiledKeyFilter, CompiledViewSet, DefaultHistogramAggregation,
    EntityResourceMerger, ExemplarContext, ExemplarFilter, ResolvedMetricStream,
    TemporalityPreference,
};
use crate::convert::{owned_tlv_attr_to_proto, resource_entry_to_proto, scope_entry_to_proto};
use ahash::{AHashMap, AHasher, RandomState};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue as ProtoAnyValue, KeyValue, any_value::Value as ProtoValue,
};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use otlp_mmap_core::codec01::{MeasurementView, MetricValue};
use otlp_mmap_core::codec02::MetricsBatchView;
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{AggregationConfig, MetricRefEntry, Temporality};
use otlp_mmap_core::tlv::{AnyValueView, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrView};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::Arc;

const STACK_PROBE_CAP: usize = 16;
const MAX_KEY_DECISION_CACHE: usize = 4096;
const MAX_MERGED_RESOURCE_CACHE: usize = 256;
/// Maximum number of filtered-out attributes captured per sampled exemplar (`P1-1`).
const MAX_EXEMPLAR_FILTERED_ATTRS: usize = 32;
/// Default fixed slot count for OTel `SimpleFixedSizeExemplarReservoir` on Sum and Gauge series (`P1-1`).
const SUM_GAUGE_EXEMPLAR_RESERVOIR_SIZE: usize = 2;
/// Default fixed slot count for OTel `SimpleFixedSizeExemplarReservoir` on ExponentialHistogram series (`P1-1`).
const EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE: usize = 8;
/// Default maximum distinct `MetricRef` tables retained per file (`R-06`).
pub const DEFAULT_MAX_METRICS: usize = 4096;
/// Default maximum distinct series per metric before routing to overflow bucket (`R-06`).
pub const DEFAULT_MAX_SERIES_PER_METRIC: usize = 2000;

/// Minimum allowed OpenTelemetry Base2 Exponential Histogram scale (`base = 2^1024`).
const MIN_EXP_SCALE: i32 = -10;
/// Maximum allowed OpenTelemetry Base2 Exponential Histogram scale (`base = 2^(2^-20)`).
const MAX_EXP_SCALE: i32 = 20;
/// Minimum bucket cap guaranteeing every finite `f64` fits at `MIN_EXP_SCALE = -10`.
const MIN_EXP_BUCKETS: u32 = 2;
/// Security cap on exponential histogram buckets per sign side (`R-06`).
const MAX_EXP_BUCKETS: u32 = 1024;

const F64_EXPONENT_MASK: u64 = 0x7FF0_0000_0000_0000;
const F64_SIGNIFICAND_MASK: u64 = 0x000F_FFFF_FFFF_FFFF;
const F64_EXPONENT_BIAS: i32 = 1023;
const F64_MIN_NORMAL_EXPONENT: i32 = -1022;
const F64_UNIT_EXPONENT_BITS: u64 = 0x3FF0_0000_0000_0000;

/// Maps a positive finite value `abs_v > 0.0` to its OpenTelemetry Base2 Exponential Histogram
/// bucket index `i` such that `base^i < abs_v <= base^(i + 1)` where `base = 2^(2^-scale)`.
///
/// Exact powers of two (`significand == 0`) are mapped bit-exactly via IEEE-754 decomposition:
/// - `scale <= 0`: exact `2^e` maps to `(e - 1) >> (-scale)`; non-powers-of-two map to `e >> (-scale)`.
/// - `scale > 0`: exact `2^e` maps to `(e << scale) - 1`; non-powers-of-two decompose
///   `abs_v = 2^e * m` (`m in (1, 2)`) and compute `(e << scale) + ceil(log2(m) * 2^scale) - 1`.
///
/// Subnormal values (`raw_exp == 0`) map to the minimum normal boundary index, preserving
/// downscaling invariance (`map(v, s - k) == map(v, s) >> k`) and fitting in 2 buckets at
/// `MIN_EXP_SCALE = -10`.
#[inline]
fn exp_map_to_index(abs_v: f64, scale: i32) -> i32 {
    debug_assert!(abs_v.is_finite() && abs_v > 0.0);
    debug_assert!((MIN_EXP_SCALE..=MAX_EXP_SCALE).contains(&scale));
    let bits = abs_v.to_bits();
    let raw_exp = ((bits & F64_EXPONENT_MASK) >> 52) as i32;
    let frac = bits & F64_SIGNIFICAND_MASK;

    if scale <= 0 {
        let shift = (-scale) as u32;
        if raw_exp == 0 {
            return (F64_MIN_NORMAL_EXPONENT - 1) >> shift;
        }
        let exp = raw_exp - F64_EXPONENT_BIAS;
        if frac == 0 {
            (exp - 1) >> shift
        } else {
            exp >> shift
        }
    } else {
        let s = scale as u32;
        if raw_exp == 0 {
            return (F64_MIN_NORMAL_EXPONENT << s) - 1;
        }
        let exp = raw_exp - F64_EXPONENT_BIAS;
        if frac == 0 {
            return (exp << s) - 1;
        }
        // Decompose `abs_v = 2^exp * m` (`m in (1.0, 2.0)`) to preserve full 53-bit significand
        // precision near large powers of two (e.g. `2^1023 * (1 +/- 2^-52)`).
        let m = f64::from_bits(frac | F64_UNIT_EXPONENT_BITS);
        let scale_factor = f64::from(1u32 << s) * std::f64::consts::LOG2_E;
        let frac_log = (m - 1.0).ln_1p() * scale_factor;
        let max_frac_idx = (1i32 << s) - 1;
        let frac_idx = ((frac_log.ceil() as i32) - 1).clamp(0, max_frac_idx);
        (exp << s) + frac_idx
    }
}

/// Contiguous dense bucket array for one sign side (positive or negative) of a
/// `Base2ExponentialBucketHistogram`, storing counts for bucket indices
/// `[offset, offset + counts.len() - 1]`.
#[derive(Debug, Clone, Default)]
struct ExpBuckets {
    offset: i32,
    counts: Vec<u64>,
}

impl ExpBuckets {
    #[inline]
    fn clear(&mut self) {
        self.offset = 0;
        self.counts.clear();
    }

    /// Computes the minimum scale shift `>= 0` (capped at `max_shift`) needed so that
    /// inserting `bucket_idx` into this bucket array fits within `max_buckets`.
    #[inline]
    fn required_downscale(&self, bucket_idx: i32, max_buckets: u32, max_shift: u32) -> u32 {
        if self.counts.is_empty() {
            return 0;
        }
        let old_min = i64::from(self.offset);
        let old_max = old_min + (self.counts.len() as i64) - 1;
        let idx = i64::from(bucket_idx);
        let mut low = old_min.min(idx);
        let mut high = old_max.max(idx);
        let limit = i64::from(max_buckets);
        let mut shift = 0u32;
        while (high - low + 1) > limit && shift < max_shift {
            low >>= 1;
            high >>= 1;
            shift += 1;
        }
        shift
    }

    /// Downscales existing buckets in-place by `shift` (`scale -= shift`), merging each
    /// aligned block of `2^shift` adjacent buckets without heap allocation.
    fn downscale(&mut self, shift: u32) {
        if self.counts.is_empty() || shift == 0 {
            return;
        }
        let old_offset = i64::from(self.offset);
        let new_offset = old_offset >> shift;
        let mut prev_dest = 0usize;
        for i in 1..self.counts.len() {
            let dest = (((old_offset + i as i64) >> shift) - new_offset) as usize;
            let count = self.counts[i];
            if dest == prev_dest {
                self.counts[dest] = self.counts[dest].saturating_add(count);
            } else {
                self.counts[dest] = count;
                prev_dest = dest;
            }
        }
        self.counts.truncate(prev_dest + 1);
        self.offset = new_offset as i32;
    }

    /// Increments the bucket at `bucket_idx`, shifting `offset` downward or growing upward
    /// as needed (caller has already downscaled so the span fits within `max_buckets`).
    #[inline]
    fn increment(&mut self, bucket_idx: i32, max_buckets: u32) {
        if self.counts.is_empty() {
            self.offset = bucket_idx;
            self.counts.push(1);
            return;
        }
        let old_offset = i64::from(self.offset);
        let idx = i64::from(bucket_idx);
        if idx < old_offset {
            let delta = (old_offset - idx) as usize;
            let old_len = self.counts.len();
            let new_len = old_len.saturating_add(delta);
            if new_len <= max_buckets as usize {
                self.counts.resize(new_len, 0);
                self.counts.copy_within(0..old_len, delta);
                self.counts[..delta].fill(0);
                self.offset = bucket_idx;
                self.counts[0] = 1;
            } else if let Some(first) = self.counts.first_mut() {
                *first = first.saturating_add(1);
            }
        } else {
            let rel = (idx - old_offset) as usize;
            if rel < self.counts.len() {
                // Warm steady-state fast path: 0 heap allocations, O(1).
                self.counts[rel] = self.counts[rel].saturating_add(1);
            } else if rel < max_buckets as usize {
                self.counts.resize(rel + 1, 0);
                self.counts[rel] = 1;
            } else if let Some(last) = self.counts.last_mut() {
                *last = last.saturating_add(1);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct RecordedExemplar {
    time_unix_nano: u64,
    value: MetricValue,
    exemplar_ctx: ExemplarContext,
    /// Attributes dropped by View `attribute_keys` / SDK `allowed_keys`, bounded to
    /// `MAX_EXEMPLAR_FILTERED_ATTRS`. Uses `Arc<[OwnedTlvAttr]>` so warm `attr_set_ref`
    /// hits reuse cached filtered attributes with 0 steady-state heap allocations.
    filtered_attributes: Option<Arc<[OwnedTlvAttr]>>,
}

impl RecordedExemplar {
    fn into_proto(self, dict: &DictionaryReader) -> Exemplar {
        let value = match self.value {
            MetricValue::Int(i) => Some(exemplar::Value::AsInt(i)),
            MetricValue::Double(d) => Some(exemplar::Value::AsDouble(d)),
        };
        let filtered_attributes = match self.filtered_attributes {
            Some(attrs) => attrs
                .iter()
                .map(|a| owned_tlv_attr_to_proto(a, dict))
                .collect(),
            None => Vec::new(),
        };
        let (trace_id, span_id) = match self.exemplar_ctx {
            ExemplarContext::WithSpan(sc) => (sc.trace_id.to_vec(), sc.span_id.to_vec()),
            ExemplarContext::Traceless => (Vec::new(), Vec::new()),
        };
        Exemplar {
            filtered_attributes,
            time_unix_nano: self.time_unix_nano,
            span_id,
            trace_id,
            value,
        }
    }
}

/// Deterministic splitmix64 seed mixer for per-series exemplar reservoirs.
#[inline]
fn reservoir_seed(time_unix_nano: u64, exemplar_ctx: &ExemplarContext) -> u64 {
    let span_bits = match exemplar_ctx {
        ExemplarContext::WithSpan(sc) => u64::from_le_bytes(sc.span_id),
        ExemplarContext::Traceless => 0,
    };
    let mut s = (time_unix_nano ^ span_bits).wrapping_add(0x9E37_79B9_7F4A_7C15);
    s = (s ^ (s >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    s = (s ^ (s >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    s ^= s >> 31;
    if s == 0 { 0x9E37_79B9_7F4A_7C15 } else { s }
}

/// Bounded OTel `SimpleFixedSizeExemplarReservoir` using count-based Algorithm R
/// (`K`-of-`N` uniform replacement).
///
/// Allocated lazily behind `Option<Box<Self>>` so series without exemplars incur
/// zero heap allocation and minimal inline footprint. On non-replaced hits, `offer`
/// returns before invoking `build_filtered` (zero heap allocation).
#[derive(Debug, Clone)]
struct SimpleFixedSizeReservoir<const N: usize> {
    slots: [Option<RecordedExemplar>; N],
    seen: u64,
    rng_state: u64,
}

impl<const N: usize> SimpleFixedSizeReservoir<N> {
    #[inline]
    fn new(seed: u64) -> Self {
        Self {
            slots: [const { None }; N],
            seen: 0,
            rng_state: if seed == 0 {
                0x9E37_79B9_7F4A_7C15
            } else {
                seed
            },
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[inline]
    fn select_slot(&mut self) -> Option<usize> {
        let idx = self.seen;
        self.seen = self.seen.saturating_add(1);
        if idx < N as u64 {
            return Some(idx as usize);
        }
        let bound = idx.saturating_add(1);
        let r = self.next_u64() % bound;
        if r < N as u64 { Some(r as usize) } else { None }
    }

    #[inline]
    fn offer<F>(
        &mut self,
        time_unix_nano: u64,
        value: MetricValue,
        exemplar_ctx: ExemplarContext,
        build_filtered: F,
    ) where
        F: FnOnce() -> Option<Arc<[OwnedTlvAttr]>>,
    {
        if let Some(slot) = self.select_slot() {
            self.slots[slot] = Some(RecordedExemplar {
                time_unix_nano,
                value,
                exemplar_ctx,
                filtered_attributes: build_filtered(),
            });
        }
    }

    /// Drains all retained exemplars and resets `seen` to `0`.
    /// Called unconditionally on every export cycle (including `Cumulative`).
    fn collect(&mut self, dict: &DictionaryReader) -> Vec<Exemplar> {
        self.seen = 0;
        let mut out = Vec::new();
        for slot in &mut self.slots {
            if let Some(ex) = slot.take() {
                out.push(ex.into_proto(dict));
            }
        }
        out
    }

    #[inline]
    fn reset(&mut self) {
        self.seen = 0;
        self.slots.fill(None);
    }
}

#[inline]
fn record_simple_exemplar<const N: usize, F>(
    reservoir: &mut Option<Box<SimpleFixedSizeReservoir<N>>>,
    time_unix_nano: u64,
    value: MetricValue,
    exemplar_ctx: ExemplarContext,
    build_filtered: F,
) where
    F: FnOnce() -> Option<Arc<[OwnedTlvAttr]>>,
{
    let res = reservoir.get_or_insert_with(|| {
        Box::new(SimpleFixedSizeReservoir::<N>::new(reservoir_seed(
            time_unix_nano,
            &exemplar_ctx,
        )))
    });
    res.offer(time_unix_nano, value, exemplar_ctx, build_filtered);
}

/// Statically dispatched inline aggregation state (zero trait objects, zero per-sample allocs).
#[derive(Debug, Clone)]
enum AggregationState {
    Gauge {
        has_value: bool,
        last_value: MetricValue,
        time_unix_nano: u64,
        exemplar_reservoir:
            Option<Box<SimpleFixedSizeReservoir<SUM_GAUGE_EXEMPLAR_RESERVOIR_SIZE>>>,
    },
    Sum {
        has_value: bool,
        is_double: bool,
        int_sum: i64,
        double_sum: f64,
        last_time_unix_nano: u64,
        exemplar_reservoir:
            Option<Box<SimpleFixedSizeReservoir<SUM_GAUGE_EXEMPLAR_RESERVOIR_SIZE>>>,
    },
    ExplicitHistogram {
        no_min_max: bool,
        boundaries: Arc<[f64]>,
        counts: Vec<u64>,
        sum: f64,
        count: u64,
        min: f64,
        max: f64,
        has_negative: bool,
        last_time_unix_nano: u64,
        bucket_exemplars: Option<Vec<Option<RecordedExemplar>>>,
    },
    ExponentialHistogram {
        no_min_max: bool,
        max_buckets: u32,
        max_scale: i32,
        scale: i32,
        zero_threshold: f64,
        zero_count: u64,
        sum: f64,
        count: u64,
        min: f64,
        max: f64,
        has_negative: bool,
        pos_buckets: ExpBuckets,
        neg_buckets: ExpBuckets,
        last_time_unix_nano: u64,
        exemplar_reservoir:
            Option<Box<SimpleFixedSizeReservoir<EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE>>>,
    },
    Summary {
        quantiles: Arc<[f64]>,
        count: u64,
        sum: f64,
        samples: Vec<f64>,
        last_time_unix_nano: u64,
    },
}

impl AggregationState {
    fn from_config(
        cfg: &AggregationConfig,
        shared_boundaries: &Arc<[f64]>,
        shared_quantiles: &Arc<[f64]>,
    ) -> Self {
        match cfg {
            AggregationConfig::Gauge => Self::Gauge {
                has_value: false,
                last_value: MetricValue::Int(0),
                time_unix_nano: 0,
                exemplar_reservoir: None,
            },
            AggregationConfig::Sum { .. } => Self::Sum {
                has_value: false,
                is_double: false,
                int_sum: 0,
                double_sum: 0.0,
                last_time_unix_nano: 0,
                exemplar_reservoir: None,
            },
            AggregationConfig::ExplicitHistogram { no_min_max, .. } => Self::ExplicitHistogram {
                no_min_max: *no_min_max,
                boundaries: Arc::clone(shared_boundaries),
                counts: vec![0u64; shared_boundaries.len() + 1],
                sum: 0.0,
                count: 0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                has_negative: false,
                last_time_unix_nano: 0,
                bucket_exemplars: None,
            },
            AggregationConfig::ExponentialHistogram {
                no_min_max,
                max_buckets,
                max_scale,
                zero_threshold,
            } => {
                let clamped_scale = (*max_scale).clamp(MIN_EXP_SCALE, MAX_EXP_SCALE);
                let sanitized_zero_threshold =
                    if zero_threshold.is_finite() && *zero_threshold >= 0.0 {
                        *zero_threshold
                    } else {
                        0.0
                    };
                Self::ExponentialHistogram {
                    no_min_max: *no_min_max,
                    max_buckets: (*max_buckets).clamp(MIN_EXP_BUCKETS, MAX_EXP_BUCKETS),
                    max_scale: clamped_scale,
                    scale: clamped_scale,
                    zero_threshold: sanitized_zero_threshold,
                    zero_count: 0,
                    sum: 0.0,
                    count: 0,
                    min: f64::INFINITY,
                    max: f64::NEG_INFINITY,
                    has_negative: false,
                    pos_buckets: ExpBuckets::default(),
                    neg_buckets: ExpBuckets::default(),
                    last_time_unix_nano: 0,
                    exemplar_reservoir: None,
                }
            }
            AggregationConfig::Summary { .. } => Self::Summary {
                quantiles: Arc::clone(shared_quantiles),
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
    fn record<F>(
        &mut self,
        value: MetricValue,
        time_unix_nano: u64,
        exemplar_ctx: Option<ExemplarContext>,
        build_filtered: F,
    ) where
        F: FnOnce() -> Option<Arc<[OwnedTlvAttr]>>,
    {
        match self {
            Self::Gauge {
                has_value,
                last_value,
                time_unix_nano: ts,
                exemplar_reservoir,
            } => {
                if let MetricValue::Double(d) = value
                    && d.is_nan()
                {
                    return;
                }
                // Guard against out-of-order delivery across SPSC and MPSC shards:
                // keep the newer sample's value/timestamp while preserving last-write-wins
                // for equal timestamps and legacy zero-timestamp (`time_unix_nano == 0`) recordings.
                if !(*has_value && time_unix_nano > 0 && *ts > 0 && time_unix_nano < *ts) {
                    *has_value = true;
                    *last_value = value;
                    if time_unix_nano > 0 {
                        *ts = time_unix_nano;
                    }
                }
                // Still offer out-of-order samples from the same window to the exemplar reservoir.
                if let Some(exemplar_ctx) = exemplar_ctx {
                    record_simple_exemplar(
                        exemplar_reservoir,
                        time_unix_nano,
                        value,
                        exemplar_ctx,
                        build_filtered,
                    );
                }
            }
            Self::Sum {
                has_value,
                is_double,
                int_sum,
                double_sum,
                last_time_unix_nano,
                exemplar_reservoir,
                ..
            } => {
                if let MetricValue::Double(d) = value
                    && d.is_nan()
                {
                    return;
                }
                *has_value = true;
                *last_time_unix_nano = (*last_time_unix_nano).max(time_unix_nano);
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
                if let Some(exemplar_ctx) = exemplar_ctx {
                    record_simple_exemplar(
                        exemplar_reservoir,
                        time_unix_nano,
                        value,
                        exemplar_ctx,
                        build_filtered,
                    );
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
                has_negative,
                last_time_unix_nano,
                bucket_exemplars,
            } => {
                let v = value.as_f64();
                if !v.is_finite() {
                    return;
                }
                *last_time_unix_nano = (*last_time_unix_nano).max(time_unix_nano);
                *count += 1;
                *sum += v;
                if v < 0.0 {
                    *has_negative = true;
                }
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
                    if let Some(exemplar_ctx) = exemplar_ctx {
                        let ex_vec =
                            bucket_exemplars.get_or_insert_with(|| vec![None; counts.len()]);
                        let should_replace = ex_vec[idx].as_ref().is_none_or(|prev| {
                            time_unix_nano == 0
                                || prev.time_unix_nano == 0
                                || time_unix_nano >= prev.time_unix_nano
                        });
                        if should_replace {
                            ex_vec[idx] = Some(RecordedExemplar {
                                time_unix_nano,
                                value,
                                exemplar_ctx,
                                filtered_attributes: build_filtered(),
                            });
                        }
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
                has_negative,
                pos_buckets,
                neg_buckets,
                last_time_unix_nano,
                exemplar_reservoir,
                ..
            } => {
                let v = value.as_f64();
                if !v.is_finite() {
                    return;
                }
                *last_time_unix_nano = (*last_time_unix_nano).max(time_unix_nano);
                *count += 1;
                *sum += v;
                if v < 0.0 {
                    *has_negative = true;
                }
                if !*no_min_max {
                    if v < *min {
                        *min = v;
                    }
                    if v > *max {
                        *max = v;
                    }
                }
                let abs_v = v.abs();
                if abs_v <= *zero_threshold {
                    *zero_count += 1;
                } else {
                    let mut bucket_idx = exp_map_to_index(abs_v, *scale);
                    let max_shift = (*scale - MIN_EXP_SCALE).max(0) as u32;
                    let shift = if v > 0.0 {
                        pos_buckets.required_downscale(bucket_idx, *max_buckets, max_shift)
                    } else {
                        neg_buckets.required_downscale(bucket_idx, *max_buckets, max_shift)
                    };
                    if shift > 0 {
                        *scale -= shift as i32;
                        pos_buckets.downscale(shift);
                        neg_buckets.downscale(shift);
                        bucket_idx >>= shift;
                    }
                    if v > 0.0 {
                        pos_buckets.increment(bucket_idx, *max_buckets);
                    } else {
                        neg_buckets.increment(bucket_idx, *max_buckets);
                    }
                }
                if let Some(exemplar_ctx) = exemplar_ctx {
                    record_simple_exemplar(
                        exemplar_reservoir,
                        time_unix_nano,
                        value,
                        exemplar_ctx,
                        build_filtered,
                    );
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
                if !v.is_finite() {
                    return;
                }
                *last_time_unix_nano = (*last_time_unix_nano).max(time_unix_nano);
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
                time_unix_nano,
                exemplar_reservoir,
                ..
            } => {
                *has_value = false;
                *time_unix_nano = 0;
                if let Some(res) = exemplar_reservoir {
                    res.reset();
                }
            }
            Self::Sum {
                has_value,
                int_sum,
                double_sum,
                last_time_unix_nano,
                exemplar_reservoir,
                ..
            } => {
                *has_value = false;
                *int_sum = 0;
                *double_sum = 0.0;
                *last_time_unix_nano = 0;
                if let Some(res) = exemplar_reservoir {
                    res.reset();
                }
            }
            Self::ExplicitHistogram {
                counts,
                sum,
                count,
                min,
                max,
                has_negative,
                last_time_unix_nano,
                bucket_exemplars,
                ..
            } => {
                counts.fill(0);
                *sum = 0.0;
                *count = 0;
                *min = f64::INFINITY;
                *max = f64::NEG_INFINITY;
                *has_negative = false;
                *last_time_unix_nano = 0;
                if let Some(ex) = bucket_exemplars {
                    ex.fill(None);
                }
            }
            Self::ExponentialHistogram {
                max_scale,
                scale,
                zero_count,
                sum,
                count,
                min,
                max,
                has_negative,
                pos_buckets,
                neg_buckets,
                last_time_unix_nano,
                exemplar_reservoir,
                ..
            } => {
                *scale = *max_scale;
                *zero_count = 0;
                *sum = 0.0;
                *count = 0;
                *min = f64::INFINITY;
                *max = f64::NEG_INFINITY;
                *has_negative = false;
                pos_buckets.clear();
                neg_buckets.clear();
                *last_time_unix_nano = 0;
                if let Some(res) = exemplar_reservoir {
                    res.reset();
                }
            }
            Self::Summary {
                count,
                sum,
                samples,
                last_time_unix_nano,
                ..
            } => {
                *count = 0;
                *sum = 0.0;
                samples.clear();
                *last_time_unix_nano = 0;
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
    ArrayView { count: u16, raw: &'a [u8] },
    KvListView { count: u16, raw: &'a [u8] },
    OwnedArray(&'a [OwnedAnyValue]),
    OwnedKvList(&'a [OwnedTlvAttr]),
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
            AnyValueView::Array { count, raw } => Self::ArrayView { count, raw },
            AnyValueView::KvList { count, raw } => Self::KvListView { count, raw },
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
            OwnedAnyValue::Array(items) => Self::OwnedArray(items.as_slice()),
            OwnedAnyValue::KvList(items) => Self::OwnedKvList(items.as_slice()),
        }
    }

    #[inline]
    fn hash_into(&self, h: &mut AHasher) {
        self.hash_into_depth(h, 0);
    }

    fn hash_into_depth(&self, h: &mut AHasher, depth: usize) {
        if depth > 16 {
            0xFFu8.hash(h);
            return;
        }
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
            Self::ArrayView { count, raw } => {
                7u8.hash(h);
                (count as usize).hash(h);
                if let Some(iter) = (AnyValueView::Array { count, raw }).array_iter() {
                    for elem in iter.flatten() {
                        Self::from_view(&elem).hash_into_depth(h, depth + 1);
                    }
                }
            }
            Self::OwnedArray(items) => {
                7u8.hash(h);
                items.len().hash(h);
                for elem in items {
                    Self::from_owned(elem).hash_into_depth(h, depth + 1);
                }
            }
            Self::KvListView { count, raw } => {
                8u8.hash(h);
                (count as usize).hash(h);
                if let Some(iter) = (AnyValueView::KvList { count, raw }).kvlist_iter() {
                    for attr in iter.flatten() {
                        attr.key_ref.hash(h);
                        Self::from_view(&attr.value).hash_into_depth(h, depth + 1);
                    }
                }
            }
            Self::OwnedKvList(items) => {
                8u8.hash(h);
                items.len().hash(h);
                for attr in items {
                    attr.key_ref.hash(h);
                    Self::from_owned(&attr.value).hash_into_depth(h, depth + 1);
                }
            }
        }
    }

    #[inline]
    fn eq_owned(&self, other: &OwnedAnyValue) -> bool {
        self.eq_owned_depth(other, 0)
    }

    fn eq_owned_depth(&self, other: &OwnedAnyValue, depth: usize) -> bool {
        if depth > 16 {
            return false;
        }
        match (*self, other) {
            (Self::Empty, OwnedAnyValue::Empty) => true,
            (Self::Str(a), OwnedAnyValue::String(b)) => a == b.as_str(),
            (Self::Bool(a), OwnedAnyValue::Bool(b)) => a == *b,
            (Self::Int(a), OwnedAnyValue::Int(b)) => a == *b,
            (Self::DoubleBits(a), OwnedAnyValue::Double(b)) => a == b.to_bits(),
            (Self::Bytes(a), OwnedAnyValue::Bytes(b)) => a == b.as_slice(),
            (Self::ValueRef(a), OwnedAnyValue::ValueRef(b)) => a == *b,
            (Self::OwnedArray(a), OwnedAnyValue::Array(b)) => a == b.as_slice(),
            (Self::OwnedKvList(a), OwnedAnyValue::KvList(b)) => a == b.as_slice(),
            (Self::ArrayView { count, raw }, OwnedAnyValue::Array(b)) => {
                if count as usize != b.len() {
                    return false;
                }
                let Some(mut iter) = (AnyValueView::Array { count, raw }).array_iter() else {
                    return false;
                };
                for expected in b {
                    match iter.next() {
                        Some(Ok(actual)) => {
                            if !Self::from_view(&actual).eq_owned_depth(expected, depth + 1) {
                                return false;
                            }
                        }
                        _ => return false,
                    }
                }
                iter.next().is_none()
            }
            (Self::KvListView { count, raw }, OwnedAnyValue::KvList(b)) => {
                if count as usize != b.len() {
                    return false;
                }
                let Some(mut iter) = (AnyValueView::KvList { count, raw }).kvlist_iter() else {
                    return false;
                };
                for expected in b {
                    match iter.next() {
                        Some(Ok(actual)) => {
                            if actual.key_ref != expected.key_ref
                                || !Self::from_view(&actual.value)
                                    .eq_owned_depth(&expected.value, depth + 1)
                            {
                                return false;
                            }
                        }
                        _ => return false,
                    }
                }
                iter.next().is_none()
            }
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
            Self::ArrayView { count, raw } => (AnyValueView::Array { count, raw })
                .to_owned_value()
                .unwrap_or(OwnedAnyValue::Empty),
            Self::KvListView { count, raw } => (AnyValueView::KvList { count, raw })
                .to_owned_value()
                .unwrap_or(OwnedAnyValue::Empty),
            Self::OwnedArray(items) => OwnedAnyValue::Array(items.to_vec()),
            Self::OwnedKvList(items) => OwnedAnyValue::KvList(items.to_vec()),
        }
    }
}

#[derive(Clone, Copy)]
struct ProbeAttr<'a> {
    key_ref: u32,
    value: ProbeVal<'a>,
}

/// Pushes a filtered-out attribute into a bounded stack buffer with last-write-wins key dedup.
/// Returns `true` iff `key_ref` resolves to a valid non-empty Dictionary v2 string.
/// Uses the wait-free L1 string cache on warm paths (0 atomics, 0 heap allocations).
#[inline]
fn is_non_empty_key_ref(key_ref: u32, dict: &DictionaryReader) -> bool {
    if key_ref == 0 {
        return false;
    }
    if let Some(s) = dict.get_string_l1(key_ref) {
        return !s.is_empty();
    }
    dict.get_string(key_ref).is_ok_and(|s| !s.is_empty())
}

#[inline]
fn push_filtered_probe<'a, const N: usize>(
    buf: &mut [ProbeAttr<'a>; N],
    count: &mut usize,
    attr: ProbeAttr<'a>,
) {
    if let Some(pos) = buf[..*count].iter().position(|a| a.key_ref == attr.key_ref) {
        buf[pos] = attr;
    } else if *count < N {
        buf[*count] = attr;
        *count += 1;
    }
}

/// Lazily materializes filtered-out `ProbeAttr`s into a shared `Arc<[OwnedTlvAttr]>`
/// only when a sampled exemplar is actually accepted by the reservoir.
fn materialize_filtered_probes(buf: &[ProbeAttr<'_>]) -> Option<Arc<[OwnedTlvAttr]>> {
    if buf.is_empty() {
        return None;
    }
    let out: Vec<OwnedTlvAttr> = buf
        .iter()
        .map(|p| OwnedTlvAttr {
            key_ref: u64::from(p.key_ref),
            value: p.value.to_owned_value(),
        })
        .collect();
    Some(Arc::from(out))
}

/// Cached `attr_set_ref` resolution storing both the post-filter series slot and any
/// immutable filtered-out attributes for zero-alloc warm exemplar capture.
struct AttrSetCacheEntry {
    slot: usize,
    filtered_attrs: Option<Arc<[OwnedTlvAttr]>>,
}

/// Flat open-addressed series entry stored inside a per-metric table.
struct SeriesEntry {
    hash: u64,
    attrs: Vec<OwnedTlvAttr>,
    state: AggregationState,
    is_overflow: bool,
    idle_exports: u8,
}

/// Open-addressed linear-probing table for a single resolved output metric stream.
struct MetricTable {
    meta: Arc<MetricRefEntry>,
    /// Optional View stream name override (`None` = use `meta.name_ref`).
    name_override: Option<Arc<str>>,
    /// Optional View stream description override (`None` = use `meta.description_ref`).
    description_override: Option<Arc<str>>,
    /// Effective aggregation (SDK default or View / reader override).
    effective_aggregation: AggregationConfig,
    /// Effective temporality (SDK default or reader `temporality_preference`).
    effective_temporality: Temporality,
    /// Shared immutable explicit histogram boundaries (`Arc<[f64]>`, zero per-series clone, `R-06`).
    shared_boundaries: Arc<[f64]>,
    /// Shared immutable summary quantiles (`Arc<[f64]>`, zero per-series clone, `R-06`).
    shared_quantiles: Arc<[f64]>,
    /// Seeded per-storage hasher preventing offline HashDoS (`R-14`).
    hasher: RandomState,
    /// SDK allowed attribute key refs (sorted for binary search if non-empty).
    allowed_keys: Vec<u32>,
    /// Optional View `attribute_keys` include/exclude filter (evaluated once per unique `key_ref`).
    key_filter: Option<CompiledKeyFilter>,
    /// Bounded O(1) cache mapping immutable Dictionary v2 `key_ref -> allowed` (0 allocs warm).
    key_decision_cache: AHashMap<u32, bool>,
    /// O(1) direct index from `attr_set_ref` -> `series` slot index + cached filtered attrs.
    attr_set_index: AHashMap<u32, AttrSetCacheEntry>,
    /// 1-entry inline L0 cache for consecutive measurements with the same `attr_set_ref`.
    last_attr_set_ref: u32,
    last_attr_set_slot: usize,
    last_attr_set_filtered: Option<Arc<[OwnedTlvAttr]>>,
    /// Open-addressed hash table storing slot indices (`u32::MAX` = empty).
    buckets: Vec<u32>,
    series: Vec<SeriesEntry>,
    /// Maximum distinct regular series before routing new series to `overflow_slot` (`R-06`).
    max_series: usize,
    /// Dedicated overflow series slot (`otel.metric.overflow = true`), not indexed in `buckets`.
    overflow_slot: Option<usize>,
    last_export_ns: u64,
}

const EMPTY_BUCKET: u32 = u32::MAX;

impl MetricTable {
    fn from_resolved(
        meta: Arc<MetricRefEntry>,
        resolved: ResolvedMetricStream,
        initial_start_ns: u64,
        hasher: RandomState,
    ) -> Self {
        let mut allowed_keys = meta.allowed_attr_key_refs.clone();
        allowed_keys.sort_unstable();
        let shared_boundaries: Arc<[f64]> = match &resolved.aggregation {
            AggregationConfig::ExplicitHistogram { boundaries, .. } => {
                Arc::from(boundaries.as_slice())
            }
            _ => Arc::from([] as [f64; 0]),
        };
        let shared_quantiles: Arc<[f64]> = match &resolved.aggregation {
            AggregationConfig::Summary { quantiles } => Arc::from(quantiles.as_slice()),
            _ => Arc::from([] as [f64; 0]),
        };
        Self {
            meta,
            name_override: resolved.name_override,
            description_override: resolved.description_override,
            effective_aggregation: resolved.aggregation,
            effective_temporality: resolved.temporality,
            shared_boundaries,
            shared_quantiles,
            hasher,
            allowed_keys,
            key_filter: resolved.key_filter,
            key_decision_cache: AHashMap::new(),
            attr_set_index: AHashMap::new(),
            last_attr_set_ref: u32::MAX,
            last_attr_set_slot: 0,
            last_attr_set_filtered: None,
            buckets: vec![EMPTY_BUCKET; 16],
            series: Vec::new(),
            max_series: resolved.max_series.max(1),
            overflow_slot: None,
            last_export_ns: initial_start_ns,
        }
    }

    #[inline]
    fn regular_series_count(&self) -> usize {
        self.series
            .len()
            .saturating_sub(usize::from(self.overflow_slot.is_some()))
    }

    /// Maximum number of distinct regular (non-overflow) attribute sets allowed before
    /// subsequent unseen attribute sets are routed to `{otel.metric.overflow: true}`.
    ///
    /// Per the OpenTelemetry Metrics SDK specification (`metrics/sdk.md#overflow-attribute`,
    /// lines 904-915):
    /// - "The SDK MUST provide the guarantee that overflow would not happen if the maximum
    ///   number of distinct, non-overflow attribute sets is less than or equal to the limit."
    /// - "Aggregators for synchronous instruments with cumulative temporality MUST continue
    ///   to export all attribute sets that were observed prior to the beginning of overflow."
    ///
    /// Thus up to `max_series` distinct regular attribute sets are retained without overflow
    /// (including `limit == 1` with 1 distinct series), and overflow triggers only upon the
    /// `(max_series + 1)`-th distinct attribute set (emitting `max_series` regular points +
    /// 1 overflow point = `max_series + 1` points total when overflow occurs).
    #[inline]
    fn regular_series_limit(&self) -> usize {
        self.max_series
    }

    #[inline]
    fn new_state(&self) -> AggregationState {
        AggregationState::from_config(
            &self.effective_aggregation,
            &self.shared_boundaries,
            &self.shared_quantiles,
        )
    }

    #[inline]
    fn record_overflow<F>(
        &mut self,
        value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<ExemplarContext>,
        build_filtered: F,
    ) where
        F: FnOnce() -> Option<Arc<[OwnedTlvAttr]>>,
    {
        if let Some(slot) = self.overflow_slot {
            self.series[slot]
                .state
                .record(value, time_unix_nano, exemplar, build_filtered);
            return;
        }
        let slot = self.series.len();
        let mut state = self.new_state();
        state.record(value, time_unix_nano, exemplar, build_filtered);
        self.series.push(SeriesEntry {
            hash: 0,
            attrs: Vec::new(),
            state,
            is_overflow: true,
            idle_exports: 0,
        });
        self.overflow_slot = Some(slot);
    }

    #[inline]
    fn has_key_filtering(&self) -> bool {
        self.key_filter.is_some() || !self.allowed_keys.is_empty()
    }

    /// Evaluates whether `key_ref` is allowed for this stream.
    ///
    /// Per the OpenTelemetry Metrics SDK specification, when a View defines `attribute_keys`
    /// (`self.key_filter.is_some()`), it **replaces** the instrument's advisory
    /// `allowed_attr_key_refs` rather than intersecting with them. Memoizes View glob results
    /// per immutable `key_ref` for 0-alloc O(1) warm checks.
    #[inline]
    fn key_allowed(&mut self, key_ref: u32, dict: &DictionaryReader) -> bool {
        let Some(ref filter) = self.key_filter else {
            return self.allowed_keys.is_empty()
                || self.allowed_keys.binary_search(&key_ref).is_ok();
        };
        if let Some(&cached) = self.key_decision_cache.get(&key_ref) {
            return cached;
        }
        let allowed = dict
            .get_string(key_ref)
            .map(|s| filter.allows_key_str(s.as_str()))
            .unwrap_or(false);
        if self.key_decision_cache.len() < MAX_KEY_DECISION_CACHE {
            self.key_decision_cache.insert(key_ref, allowed);
        }
        allowed
    }

    /// O(1) fast path when a measurement uses `attr_set_ref` with zero inline overrides.
    ///
    /// On cold miss, probes `self.buckets` AFTER applying SDK/View attribute filtering so
    /// distinct `attr_set_ref`s that project onto the same filtered attribute set merge into
    /// a single `SeriesEntry` while preserving O(1) warm lookup and caching immutable
    /// filtered-out exemplar attributes per `attr_set_ref` (0 heap allocations on warm hits).
    #[inline]
    fn record_by_attr_set_ref(
        &mut self,
        attr_set_ref: u32,
        value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<ExemplarContext>,
        dict: &DictionaryReader,
    ) {
        if attr_set_ref == self.last_attr_set_ref {
            let cached_filtered = &self.last_attr_set_filtered;
            self.series[self.last_attr_set_slot].state.record(
                value,
                time_unix_nano,
                exemplar,
                || cached_filtered.as_ref().map(Arc::clone),
            );
            return;
        }
        if let Some(cached) = self.attr_set_index.get(&attr_set_ref) {
            let slot = cached.slot;
            self.last_attr_set_ref = attr_set_ref;
            self.last_attr_set_slot = slot;
            self.last_attr_set_filtered = cached.filtered_attrs.as_ref().map(Arc::clone);
            let cached_filtered = &self.last_attr_set_filtered;
            self.series[slot]
                .state
                .record(value, time_unix_nano, exemplar, || {
                    cached_filtered.as_ref().map(Arc::clone)
                });
            return;
        }
        // Cold miss: materialize AttributeSet from Dictionary v2 once.
        // Reject invalid `attr_set_ref` instead of creating phantom series (`R-06`).
        let Ok(aset) = dict.get_attribute_set(attr_set_ref) else {
            return;
        };
        let mut attrs: Vec<OwnedTlvAttr> = Vec::with_capacity(aset.attributes.len());
        let mut filtered: Vec<OwnedTlvAttr> = Vec::new();
        for a in &aset.attributes {
            let Ok(k) = u32::try_from(a.key_ref) else {
                continue;
            };
            if !is_non_empty_key_ref(k, dict) {
                continue;
            }
            if self.key_allowed(k, dict) {
                attrs.push(a.clone());
            } else if let Some(existing) = filtered.iter_mut().find(|f| f.key_ref == a.key_ref) {
                existing.value = a.value.clone();
            } else if filtered.len() < MAX_EXEMPLAR_FILTERED_ATTRS {
                filtered.push(a.clone());
            }
        }
        attrs.sort_by_key(|a| a.key_ref);
        // Deduplicate duplicate keys in-place (last-write-wins, stable sort preserves write order)
        // at cold AttributeSet load time so warm `attr_set_ref` hits stay 0-alloc.
        let mut unique = 0usize;
        for i in 0..attrs.len() {
            if unique > 0 && attrs[unique - 1].key_ref == attrs[i].key_ref {
                attrs.swap(unique - 1, i);
            } else {
                if unique != i {
                    attrs.swap(unique, i);
                }
                unique += 1;
            }
        }
        attrs.truncate(unique);
        let filtered_arc: Option<Arc<[OwnedTlvAttr]>> =
            (!filtered.is_empty()).then(|| Arc::from(filtered));

        let mut h = self.hasher.build_hasher();
        for a in &attrs {
            (a.key_ref as u32).hash(&mut h);
            ProbeVal::from_owned(&a.value).hash_into(&mut h);
        }
        let hash = h.finish();

        // Probe open-addressed `buckets` first: if another `attr_set_ref` or inline sample
        // already created this exact post-filter series, reuse its slot!
        let mask = self.buckets.len() - 1;
        let mut bidx = (hash as usize) & mask;
        loop {
            let slot = self.buckets[bidx];
            if slot == EMPTY_BUCKET {
                break;
            }
            let entry = &mut self.series[slot as usize];
            if !entry.is_overflow && entry.hash == hash && entry.attrs.len() == attrs.len() {
                let matched = entry.attrs.iter().zip(attrs.iter()).all(|(ea, fa)| {
                    ea.key_ref == fa.key_ref && ProbeVal::from_owned(&fa.value).eq_owned(&ea.value)
                });
                if matched {
                    entry.state.record(value, time_unix_nano, exemplar, || {
                        filtered_arc.as_ref().map(Arc::clone)
                    });
                    if self.attr_set_index.len() < self.max_series.saturating_mul(4) {
                        self.attr_set_index.insert(
                            attr_set_ref,
                            AttrSetCacheEntry {
                                slot: slot as usize,
                                filtered_attrs: filtered_arc.as_ref().map(Arc::clone),
                            },
                        );
                        self.last_attr_set_ref = attr_set_ref;
                        self.last_attr_set_slot = slot as usize;
                        self.last_attr_set_filtered = filtered_arc;
                    }
                    return;
                }
            }
            bidx = (bidx + 1) & mask;
        }

        if self.regular_series_count() >= self.regular_series_limit() {
            self.record_overflow(value, time_unix_nano, exemplar, || {
                filtered_arc.as_ref().map(Arc::clone)
            });
            return;
        }

        let slot = self.series.len();
        let mut state = self.new_state();
        state.record(value, time_unix_nano, exemplar, || {
            filtered_arc.as_ref().map(Arc::clone)
        });
        self.series.push(SeriesEntry {
            hash,
            attrs,
            state,
            is_overflow: false,
            idle_exports: 0,
        });
        if self.attr_set_index.len() < self.max_series.saturating_mul(4) {
            self.attr_set_index.insert(
                attr_set_ref,
                AttrSetCacheEntry {
                    slot,
                    filtered_attrs: filtered_arc.as_ref().map(Arc::clone),
                },
            );
            self.last_attr_set_ref = attr_set_ref;
            self.last_attr_set_slot = slot;
            self.last_attr_set_filtered = filtered_arc;
        }
        self.insert_bucket(slot, hash);
    }

    /// Zero-alloc linear probe path for inline or merged attributes.
    #[inline]
    fn record_by_probe<F>(
        &mut self,
        probe: &[ProbeAttr<'_>],
        value: MetricValue,
        time_unix_nano: u64,
        exemplar: Option<ExemplarContext>,
        build_filtered: F,
    ) where
        F: FnOnce() -> Option<Arc<[OwnedTlvAttr]>>,
    {
        let mut h = self.hasher.build_hasher();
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
            if !entry.is_overflow && entry.hash == hash && entry.attrs.len() == probe.len() {
                let mut matched = true;
                for (ea, pa) in entry.attrs.iter().zip(probe.iter()) {
                    if u32::try_from(ea.key_ref) != Ok(pa.key_ref) || !pa.value.eq_owned(&ea.value)
                    {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    entry
                        .state
                        .record(value, time_unix_nano, exemplar, build_filtered);
                    return;
                }
            }
            bidx = (bidx + 1) & mask;
        }

        // Enforce per-metric cardinality ceiling via overflow bucket (`R-06`).
        if self.regular_series_count() >= self.regular_series_limit() {
            self.record_overflow(value, time_unix_nano, exemplar, build_filtered);
            return;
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
        let mut state = self.new_state();
        state.record(value, time_unix_nano, exemplar, build_filtered);
        self.series.push(SeriesEntry {
            hash,
            attrs: owned_attrs,
            state,
            is_overflow: false,
            idle_exports: 0,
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
        let cap = new_cap.max(16).next_power_of_two();
        self.buckets = vec![EMPTY_BUCKET; cap];
        let mask = cap - 1;
        for (slot, entry) in self.series.iter().enumerate() {
            if entry.is_overflow {
                continue;
            }
            let mut bidx = (entry.hash as usize) & mask;
            while self.buckets[bidx] != EMPTY_BUCKET {
                bidx = (bidx + 1) & mask;
            }
            self.buckets[bidx] = slot as u32;
        }
    }

    /// Prunes idle Delta series (those with no samples during the last export cycle)
    /// and rebuilds the open-addressed index (`R-06`).
    fn prune_idle_delta(&mut self) {
        self.series.retain(|s| s.idle_exports == 0);
        self.attr_set_index.clear();
        self.last_attr_set_ref = u32::MAX;
        self.last_attr_set_slot = 0;
        self.last_attr_set_filtered = None;
        self.overflow_slot = self.series.iter().position(|s| s.is_overflow);
        let desired_buckets = (self.series.len().saturating_mul(2)).max(16);
        self.rehash(desired_buckets);
    }
}

/// Pre-compiled dispatch plan cached once per `metric_ref` on cold registration.
enum MetricDispatchPlan {
    /// Instrument dropped by a View (`aggregation: drop`); hot path returns immediately (0 allocs).
    Drop,
    /// Common single-stream fast path (no View or 1 matching View).
    Single(Box<MetricTable>),
    /// Multi-view fan-out (2+ Views matching the same instrument).
    Multi(Vec<MetricTable>),
}

/// Zero-alloc steady-state metric aggregator supporting Codec `0x01`, Codec `0x02`,
/// `AttributeSet` O(1) fast paths, pre-compiled OpenTelemetry Views, exemplar filtering,
/// Entity-aware Resource merging, seeded hashing (`R-14`), and bounded cardinality (`R-06`).
pub struct MetricStorage {
    tables: AHashMap<u32, MetricDispatchPlan>,
    hasher: RandomState,
    max_metrics: usize,
    file_start_time_ns: u64,
    /// When the collector restarts and re-attaches to an existing mmap file, this records
    /// the fresh Cumulative reset epoch so downstream OTel backends treat post-restart
    /// series as a distinct reset epoch rather than overwriting pre-restart cumulative values.
    reattached_start_time_ns: Option<u64>,
    views: Arc<CompiledViewSet>,
    exemplar_filter: ExemplarFilter,
    temporality_preference: TemporalityPreference,
    default_histogram_aggregation: DefaultHistogramAggregation,
    cardinality_limits: CardinalityLimits,
    resource_merger: Arc<EntityResourceMerger>,
    merged_resource_cache: AHashMap<u32, (Option<ProtoResource>, String)>,
}

impl MetricStorage {
    pub fn new(file_start_time_ns: u64) -> Self {
        Self::with_limits(
            file_start_time_ns,
            DEFAULT_MAX_METRICS,
            DEFAULT_MAX_SERIES_PER_METRIC,
        )
    }

    pub fn with_limits(
        file_start_time_ns: u64,
        max_metrics: usize,
        max_series_per_metric: usize,
    ) -> Self {
        Self {
            tables: AHashMap::with_capacity(64),
            hasher: RandomState::new(),
            max_metrics: max_metrics.max(1),
            file_start_time_ns,
            reattached_start_time_ns: None,
            views: Arc::new(CompiledViewSet::default()),
            exemplar_filter: ExemplarFilter::TraceBased,
            temporality_preference: TemporalityPreference::SdkDefault,
            default_histogram_aggregation: DefaultHistogramAggregation::ExplicitBucketHistogram,
            cardinality_limits: CardinalityLimits {
                default: max_series_per_metric.max(1),
                ..CardinalityLimits::default()
            },
            resource_merger: Arc::new(EntityResourceMerger::default()),
            merged_resource_cache: AHashMap::new(),
        }
    }

    /// Creates a `MetricStorage` configured with pre-compiled Views, exemplar filter,
    /// temporality preference, cardinality limits, and Entity-aware Resource merger.
    #[allow(clippy::too_many_arguments)]
    pub fn with_policies(
        file_start_time_ns: u64,
        reattached_start_time_ns: Option<u64>,
        views: Arc<CompiledViewSet>,
        exemplar_filter: ExemplarFilter,
        temporality_preference: TemporalityPreference,
        default_histogram_aggregation: DefaultHistogramAggregation,
        cardinality_limits: CardinalityLimits,
        resource_merger: Arc<EntityResourceMerger>,
    ) -> Self {
        let reattached =
            reattached_start_time_ns.map(|epoch| epoch.max(file_start_time_ns.saturating_add(1)));
        Self {
            tables: AHashMap::with_capacity(64),
            hasher: RandomState::new(),
            max_metrics: DEFAULT_MAX_METRICS,
            file_start_time_ns,
            reattached_start_time_ns: reattached,
            views,
            exemplar_filter,
            temporality_preference,
            default_histogram_aggregation,
            cardinality_limits,
            resource_merger,
            merged_resource_cache: AHashMap::new(),
        }
    }

    /// Creates a `MetricStorage` for a restarted collector re-attaching to an existing file,
    /// starting a fresh Cumulative epoch at `reset_start_time_ns` (guaranteed `> file_start_time_ns`).
    pub fn new_reattached(file_start_time_ns: u64, reset_start_time_ns: u64) -> Self {
        let epoch = reset_start_time_ns.max(file_start_time_ns.saturating_add(1));
        let mut s = Self::new(file_start_time_ns);
        s.reattached_start_time_ns = Some(epoch);
        s
    }

    #[inline]
    pub fn metric_count(&self) -> usize {
        self.tables
            .values()
            .map(|p| match p {
                MetricDispatchPlan::Drop => 0,
                MetricDispatchPlan::Single(_) => 1,
                MetricDispatchPlan::Multi(v) => v.len(),
            })
            .sum()
    }

    #[inline]
    pub fn series_count(&self) -> usize {
        self.tables
            .values()
            .map(|p| match p {
                MetricDispatchPlan::Drop => 0,
                MetricDispatchPlan::Single(t) => t.series.len(),
                MetricDispatchPlan::Multi(v) => v.iter().map(|t| t.series.len()).sum(),
            })
            .sum()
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
    ///
    /// Groups contiguous rows sharing the same `metric_ref` so `self.tables` is probed once per
    /// run rather than once per row (eliminating 31/32 table hash lookups on typical SDK micro-batches).
    pub fn record_metrics_batch(&mut self, batch: &MetricsBatchView<'_>, dict: &DictionaryReader) {
        let rows = batch.row_count();
        let mut row = 0;
        while row < rows {
            if (batch.row_flags(row) & otlp_mmap_core::codec02::metric_row_flags::NO_RECORDED_VALUE)
                != 0
            {
                row += 1;
                continue;
            }
            let metric_ref = batch.metric_ref(row);
            let exemplar_filter = self.exemplar_filter;
            let Some(plan) = self.get_or_insert_plan(metric_ref, dict) else {
                // Skip all contiguous rows for this invalid/capped metric_ref.
                row += 1;
                while row < rows && batch.metric_ref(row) == metric_ref {
                    row += 1;
                }
                continue;
            };
            // Process the entire contiguous run of rows with the same `metric_ref` under one lookup.
            loop {
                if (batch.row_flags(row)
                    & otlp_mmap_core::codec02::metric_row_flags::NO_RECORDED_VALUE)
                    == 0
                {
                    let ts = batch.timestamp_ns(row);
                    let val = batch.value(row);
                    let attr_set_ref = batch.attr_set_ref(row);
                    let exemplar = exemplar_filter.filter(batch.exemplar_for_row(row));
                    let (start, end) = batch.csr.row_attr_range(row);
                    let inline_len = end.saturating_sub(start);
                    match plan {
                        MetricDispatchPlan::Drop => {}
                        MetricDispatchPlan::Single(table) => {
                            record_into_single_table(
                                table,
                                ts,
                                val,
                                attr_set_ref,
                                exemplar,
                                inline_len,
                                batch.csr.row_attrs(row),
                                dict,
                            );
                        }
                        MetricDispatchPlan::Multi(tables) => {
                            record_into_multi_tables(
                                tables,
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
                }
                row += 1;
                if row >= rows || batch.metric_ref(row) != metric_ref {
                    break;
                }
            }
        }
    }

    /// Resolves `metric_ref` with a single warm HashMap probe; delegates cold View compilation
    /// to `build_metric_plan` (`#[cold] #[inline(never)]`) to keep hot callers compact in I-cache.
    #[inline]
    fn get_or_insert_plan(
        &mut self,
        metric_ref: u32,
        dict: &DictionaryReader,
    ) -> Option<&mut MetricDispatchPlan> {
        use std::collections::hash_map::Entry;
        let current_len = self.tables.len();
        let max_metrics = self.max_metrics;
        match self.tables.entry(metric_ref) {
            Entry::Occupied(occ) => Some(occ.into_mut()),
            Entry::Vacant(vac) => {
                if current_len >= max_metrics {
                    return None;
                }
                let plan = build_metric_plan(
                    metric_ref,
                    dict,
                    self.file_start_time_ns,
                    self.reattached_start_time_ns,
                    &self.views,
                    self.temporality_preference,
                    self.default_histogram_aggregation,
                    &self.cardinality_limits,
                    &self.hasher,
                )?;
                Some(vac.insert(plan))
            }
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
        let exemplar = self.exemplar_filter.filter(exemplar);
        let Some(plan) = self.get_or_insert_plan(metric_ref, dict) else {
            return;
        };

        match plan {
            MetricDispatchPlan::Drop => {}
            MetricDispatchPlan::Single(table) => {
                record_into_single_table(
                    table,
                    time_unix_nano,
                    value,
                    attr_set_ref,
                    exemplar,
                    inline_len,
                    inline_attrs,
                    dict,
                );
            }
            MetricDispatchPlan::Multi(tables) => {
                record_into_multi_tables(
                    tables,
                    time_unix_nano,
                    value,
                    attr_set_ref,
                    exemplar,
                    inline_len,
                    inline_attrs,
                    dict,
                );
            }
        }
    }

    /// Harvests all aggregated metrics into an OTLP `ExportMetricsServiceRequest`.
    /// Resets Delta series after export while preserving Cumulative series.
    pub fn export_otlp(
        &mut self,
        dict: &DictionaryReader,
        export_time_ns: u64,
    ) -> Option<ExportMetricsServiceRequest> {
        let mut by_resource_scope: AHashMap<(u32, u32), Vec<Metric>> = AHashMap::new();
        let file_start_time_ns = self.file_start_time_ns;
        let reattached_start_time_ns = self.reattached_start_time_ns;

        for plan in self.tables.values_mut() {
            match plan {
                MetricDispatchPlan::Drop => {}
                MetricDispatchPlan::Single(table) => {
                    harvest_table(
                        table,
                        dict,
                        export_time_ns,
                        file_start_time_ns,
                        reattached_start_time_ns,
                        &mut by_resource_scope,
                    );
                }
                MetricDispatchPlan::Multi(tables) => {
                    for table in tables.iter_mut() {
                        harvest_table(
                            table,
                            dict,
                            export_time_ns,
                            file_start_time_ns,
                            reattached_start_time_ns,
                            &mut by_resource_scope,
                        );
                    }
                }
            }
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
            let (resource, schema_url) = self.resolve_merged_resource(res_ref, dict);
            resource_metrics.push(ResourceMetrics {
                resource,
                scope_metrics,
                schema_url,
            });
        }

        Some(ExportMetricsServiceRequest { resource_metrics })
    }

    fn resolve_merged_resource(
        &mut self,
        res_ref: u32,
        dict: &DictionaryReader,
    ) -> (Option<ProtoResource>, String) {
        if self.resource_merger.is_noop() {
            return if res_ref != 0 {
                dict.get_resource(res_ref)
                    .map(|r| resource_entry_to_proto(&r, dict))
                    .map(|(r, u)| (Some(r), u))
                    .unwrap_or((None, String::new()))
            } else {
                (None, String::new())
            };
        }
        if let Some(cached) = self.merged_resource_cache.get(&res_ref) {
            return cached.clone();
        }
        let sdk_res = if res_ref != 0 {
            dict.get_resource(res_ref).ok()
        } else {
            None
        };
        let merged = self.resource_merger.merge_proto(sdk_res.as_deref(), dict);
        if self.merged_resource_cache.len() < MAX_MERGED_RESOURCE_CACHE {
            self.merged_resource_cache.insert(res_ref, merged.clone());
        }
        merged
    }

    /// Returns true if any metric table currently holds unexported data.
    pub fn has_data(&self) -> bool {
        self.tables.values().any(|plan| match plan {
            MetricDispatchPlan::Drop => false,
            MetricDispatchPlan::Single(t) => t.series.iter().any(|s| s.state.has_data()),
            MetricDispatchPlan::Multi(v) => v
                .iter()
                .any(|t| t.series.iter().any(|s| s.state.has_data())),
        })
    }
}

#[allow(clippy::too_many_arguments)]
#[cold]
#[inline(never)]
fn build_metric_plan(
    metric_ref: u32,
    dict: &DictionaryReader,
    file_start_time_ns: u64,
    reattached_start_time_ns: Option<u64>,
    views: &CompiledViewSet,
    temporality_preference: TemporalityPreference,
    default_histogram_aggregation: DefaultHistogramAggregation,
    cardinality_limits: &CardinalityLimits,
    hasher: &RandomState,
) -> Option<MetricDispatchPlan> {
    let meta = dict.get_metric_ref(metric_ref).ok()?;
    let scope = dict.get_scope(meta.scope_ref).ok();
    let base_start = if meta.start_time_unix_nano != 0 {
        meta.start_time_unix_nano
    } else {
        file_start_time_ns
    };
    let start = match reattached_start_time_ns {
        Some(epoch) => epoch.max(base_start.saturating_add(1)),
        None => base_start,
    };
    let resolved_streams = views.resolve(
        &meta,
        scope.as_deref(),
        dict,
        temporality_preference,
        default_histogram_aggregation,
        cardinality_limits,
    );
    let plan = match resolved_streams.len() {
        0 => MetricDispatchPlan::Drop,
        1 => {
            let stream = resolved_streams.into_iter().next().expect("len == 1");
            MetricDispatchPlan::Single(Box::new(MetricTable::from_resolved(
                meta,
                stream,
                start,
                hasher.clone(),
            )))
        }
        _ => {
            let tables = resolved_streams
                .into_iter()
                .map(|stream| {
                    MetricTable::from_resolved(Arc::clone(&meta), stream, start, hasher.clone())
                })
                .collect();
            MetricDispatchPlan::Multi(tables)
        }
    };
    Some(plan)
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn record_into_single_table<'a, I>(
    table: &mut MetricTable,
    time_unix_nano: u64,
    value: MetricValue,
    attr_set_ref: Option<u32>,
    exemplar: Option<ExemplarContext>,
    inline_len: usize,
    inline_attrs: I,
    dict: &DictionaryReader,
) where
    I: Iterator<Item = Result<TlvAttrView<'a>, otlp_mmap_core::error::ProtocolError>>,
{
    // Fast path 1: Pure `attr_set_ref` with 0 inline overrides -> O(1) lookup, 0 allocs!
    if let Some(asr) = attr_set_ref
        && inline_len == 0
    {
        table.record_by_attr_set_ref(asr, value, time_unix_nano, exemplar, dict);
        return;
    }

    // Fast path 2: Zero attributes at all
    if attr_set_ref.is_none() && inline_len == 0 {
        table.record_by_probe(&[], value, time_unix_nano, exemplar, || None);
        return;
    }

    let capture_filtered = exemplar.is_some() && table.has_key_filtering();

    // Fast path 3: Stack-allocated borrowed probe buffer (<= 16 attrs, 0 heap allocs!)
    if attr_set_ref.is_none() && inline_len <= STACK_PROBE_CAP {
        let mut stack_buf = [ProbeAttr {
            key_ref: 0,
            value: ProbeVal::Empty,
        }; STACK_PROBE_CAP];
        let mut count = 0usize;
        if capture_filtered {
            let mut filtered_buf = [ProbeAttr {
                key_ref: 0,
                value: ProbeVal::Empty,
            }; STACK_PROBE_CAP];
            let mut filtered_count = 0usize;
            for item in inline_attrs {
                let Ok(attr) = item else { return };
                let Ok(k) = u32::try_from(attr.key_ref) else {
                    continue;
                };
                if !is_non_empty_key_ref(k, dict) {
                    continue;
                }
                let pa = ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_view(&attr.value),
                };
                if !table.key_allowed(k, dict) {
                    push_filtered_probe(&mut filtered_buf, &mut filtered_count, pa);
                    continue;
                }
                if count >= STACK_PROBE_CAP {
                    break;
                }
                stack_buf[count] = pa;
                count += 1;
            }
            let unique = sort_and_dedup_stack(&mut stack_buf[..count]);
            table.record_by_probe(
                &stack_buf[..unique],
                value,
                time_unix_nano,
                exemplar,
                || materialize_filtered_probes(&filtered_buf[..filtered_count]),
            );
        } else {
            for item in inline_attrs {
                let Ok(attr) = item else { return };
                let Ok(k) = u32::try_from(attr.key_ref) else {
                    continue;
                };
                if !is_non_empty_key_ref(k, dict) || !table.key_allowed(k, dict) {
                    continue;
                }
                if count >= STACK_PROBE_CAP {
                    break;
                }
                stack_buf[count] = ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_view(&attr.value),
                };
                count += 1;
            }
            let unique = sort_and_dedup_stack(&mut stack_buf[..count]);
            table.record_by_probe(
                &stack_buf[..unique],
                value,
                time_unix_nano,
                exemplar,
                || None,
            );
        }
        return;
    }

    // General path: > 16 inline attrs OR merging `attr_set_ref` + inline overrides.
    let aset_arc = match attr_set_ref {
        Some(r) => match dict.get_attribute_set(r) {
            Ok(a) => Some(a),
            Err(_) => return,
        },
        None => None,
    };
    let mut vec_buf: Vec<ProbeAttr<'_>> = Vec::with_capacity(
        inline_len.saturating_add(aset_arc.as_ref().map(|a| a.attributes.len()).unwrap_or(0)),
    );
    if capture_filtered {
        let mut filtered_buf = [ProbeAttr {
            key_ref: 0,
            value: ProbeVal::Empty,
        }; MAX_EXEMPLAR_FILTERED_ATTRS];
        let mut filtered_count = 0usize;
        if let Some(ref aset) = aset_arc {
            for attr in &aset.attributes {
                let Ok(k) = u32::try_from(attr.key_ref) else {
                    continue;
                };
                if !is_non_empty_key_ref(k, dict) {
                    continue;
                }
                let pa = ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_owned(&attr.value),
                };
                if table.key_allowed(k, dict) {
                    vec_buf.push(pa);
                } else {
                    push_filtered_probe(&mut filtered_buf, &mut filtered_count, pa);
                }
            }
        }
        for item in inline_attrs {
            let Ok(attr) = item else { return };
            let Ok(k) = u32::try_from(attr.key_ref) else {
                continue;
            };
            if !is_non_empty_key_ref(k, dict) {
                continue;
            }
            let pa = ProbeAttr {
                key_ref: k,
                value: ProbeVal::from_view(&attr.value),
            };
            if table.key_allowed(k, dict) {
                vec_buf.push(pa);
            } else {
                push_filtered_probe(&mut filtered_buf, &mut filtered_count, pa);
            }
        }
        vec_buf.sort_by_key(|a| a.key_ref);
        let unique = dedup_sorted(&mut vec_buf);
        vec_buf.truncate(unique);
        table.record_by_probe(&vec_buf, value, time_unix_nano, exemplar, || {
            materialize_filtered_probes(&filtered_buf[..filtered_count])
        });
    } else {
        if let Some(ref aset) = aset_arc {
            for attr in &aset.attributes {
                if let Ok(k) = u32::try_from(attr.key_ref)
                    && is_non_empty_key_ref(k, dict)
                    && table.key_allowed(k, dict)
                {
                    vec_buf.push(ProbeAttr {
                        key_ref: k,
                        value: ProbeVal::from_owned(&attr.value),
                    });
                }
            }
        }
        for item in inline_attrs {
            let Ok(attr) = item else { return };
            if let Ok(k) = u32::try_from(attr.key_ref)
                && is_non_empty_key_ref(k, dict)
                && table.key_allowed(k, dict)
            {
                vec_buf.push(ProbeAttr {
                    key_ref: k,
                    value: ProbeVal::from_view(&attr.value),
                });
            }
        }
        vec_buf.sort_by_key(|a| a.key_ref);
        let unique = dedup_sorted(&mut vec_buf);
        vec_buf.truncate(unique);
        table.record_by_probe(&vec_buf, value, time_unix_nano, exemplar, || None);
    }
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn record_into_multi_tables<'a, I>(
    tables: &mut [MetricTable],
    time_unix_nano: u64,
    value: MetricValue,
    attr_set_ref: Option<u32>,
    exemplar: Option<ExemplarContext>,
    inline_len: usize,
    inline_attrs: I,
    dict: &DictionaryReader,
) where
    I: Iterator<Item = Result<TlvAttrView<'a>, otlp_mmap_core::error::ProtocolError>>,
{
    if let Some(asr) = attr_set_ref
        && inline_len == 0
    {
        for table in tables.iter_mut() {
            table.record_by_attr_set_ref(asr, value, time_unix_nano, exemplar, dict);
        }
        return;
    }

    if attr_set_ref.is_none() && inline_len == 0 {
        for table in tables.iter_mut() {
            table.record_by_probe(&[], value, time_unix_nano, exemplar, || None);
        }
        return;
    }

    // Zero-alloc stack fan-out for <= 16 inline attributes!
    if attr_set_ref.is_none() && inline_len <= STACK_PROBE_CAP {
        let mut raw_buf = [ProbeAttr {
            key_ref: 0,
            value: ProbeVal::Empty,
        }; STACK_PROBE_CAP];
        let mut raw_count = 0usize;
        for item in inline_attrs {
            let Ok(attr) = item else { return };
            let Ok(k) = u32::try_from(attr.key_ref) else {
                continue;
            };
            if !is_non_empty_key_ref(k, dict) {
                continue;
            }
            if raw_count >= STACK_PROBE_CAP {
                break;
            }
            raw_buf[raw_count] = ProbeAttr {
                key_ref: k,
                value: ProbeVal::from_view(&attr.value),
            };
            raw_count += 1;
        }
        for table in tables.iter_mut() {
            let mut kept = [ProbeAttr {
                key_ref: 0,
                value: ProbeVal::Empty,
            }; STACK_PROBE_CAP];
            let mut count = 0usize;
            if exemplar.is_some() && table.has_key_filtering() {
                let mut dropped = [ProbeAttr {
                    key_ref: 0,
                    value: ProbeVal::Empty,
                }; STACK_PROBE_CAP];
                let mut dropped_count = 0usize;
                for &item in &raw_buf[..raw_count] {
                    if table.key_allowed(item.key_ref, dict) {
                        kept[count] = item;
                        count += 1;
                    } else {
                        push_filtered_probe(&mut dropped, &mut dropped_count, item);
                    }
                }
                let unique = sort_and_dedup_stack(&mut kept[..count]);
                table.record_by_probe(&kept[..unique], value, time_unix_nano, exemplar, || {
                    materialize_filtered_probes(&dropped[..dropped_count])
                });
            } else {
                for &item in &raw_buf[..raw_count] {
                    if table.key_allowed(item.key_ref, dict) {
                        kept[count] = item;
                        count += 1;
                    }
                }
                let unique = sort_and_dedup_stack(&mut kept[..count]);
                table.record_by_probe(&kept[..unique], value, time_unix_nano, exemplar, || None);
            }
        }
        return;
    }

    let aset_arc = match attr_set_ref {
        Some(r) => match dict.get_attribute_set(r) {
            Ok(a) => Some(a),
            Err(_) => return,
        },
        None => None,
    };
    let mut raw_inline: Vec<ProbeAttr<'_>> = Vec::with_capacity(inline_len);
    for item in inline_attrs {
        let Ok(attr) = item else { return };
        if let Ok(k) = u32::try_from(attr.key_ref)
            && is_non_empty_key_ref(k, dict)
        {
            raw_inline.push(ProbeAttr {
                key_ref: k,
                value: ProbeVal::from_view(&attr.value),
            });
        }
    }
    let mut vec_buf: Vec<ProbeAttr<'_>> = Vec::with_capacity(
        raw_inline.len() + aset_arc.as_ref().map(|a| a.attributes.len()).unwrap_or(0),
    );
    for table in tables.iter_mut() {
        vec_buf.clear();
        if exemplar.is_some() && table.has_key_filtering() {
            let mut dropped = [ProbeAttr {
                key_ref: 0,
                value: ProbeVal::Empty,
            }; MAX_EXEMPLAR_FILTERED_ATTRS];
            let mut dropped_count = 0usize;
            if let Some(ref aset) = aset_arc {
                for attr in &aset.attributes {
                    let Ok(k) = u32::try_from(attr.key_ref) else {
                        continue;
                    };
                    if !is_non_empty_key_ref(k, dict) {
                        continue;
                    }
                    let pa = ProbeAttr {
                        key_ref: k,
                        value: ProbeVal::from_owned(&attr.value),
                    };
                    if table.key_allowed(k, dict) {
                        vec_buf.push(pa);
                    } else {
                        push_filtered_probe(&mut dropped, &mut dropped_count, pa);
                    }
                }
            }
            for &attr in &raw_inline {
                if table.key_allowed(attr.key_ref, dict) {
                    vec_buf.push(attr);
                } else {
                    push_filtered_probe(&mut dropped, &mut dropped_count, attr);
                }
            }
            vec_buf.sort_by_key(|a| a.key_ref);
            let unique = dedup_sorted(&mut vec_buf);
            vec_buf.truncate(unique);
            table.record_by_probe(&vec_buf, value, time_unix_nano, exemplar, || {
                materialize_filtered_probes(&dropped[..dropped_count])
            });
        } else {
            if let Some(ref aset) = aset_arc {
                for attr in &aset.attributes {
                    if let Ok(k) = u32::try_from(attr.key_ref)
                        && is_non_empty_key_ref(k, dict)
                        && table.key_allowed(k, dict)
                    {
                        vec_buf.push(ProbeAttr {
                            key_ref: k,
                            value: ProbeVal::from_owned(&attr.value),
                        });
                    }
                }
            }
            for attr in &raw_inline {
                if table.key_allowed(attr.key_ref, dict) {
                    vec_buf.push(*attr);
                }
            }
            vec_buf.sort_by_key(|a| a.key_ref);
            let unique = dedup_sorted(&mut vec_buf);
            vec_buf.truncate(unique);
            table.record_by_probe(&vec_buf, value, time_unix_nano, exemplar, || None);
        }
    }
}

#[inline]
fn sort_and_dedup_stack(slice: &mut [ProbeAttr<'_>]) -> usize {
    for i in 1..slice.len() {
        let mut j = i;
        while j > 0 && slice[j - 1].key_ref > slice[j].key_ref {
            slice.swap(j - 1, j);
            j -= 1;
        }
    }
    dedup_sorted(slice)
}

#[inline]
fn dedup_sorted(slice: &mut [ProbeAttr<'_>]) -> usize {
    let mut unique = 0usize;
    for i in 0..slice.len() {
        if unique > 0 && slice[unique - 1].key_ref == slice[i].key_ref {
            slice[unique - 1] = slice[i];
        } else {
            slice[unique] = slice[i];
            unique += 1;
        }
    }
    unique
}

fn harvest_table(
    table: &mut MetricTable,
    dict: &DictionaryReader,
    export_time_ns: u64,
    file_start_time_ns: u64,
    reattached_start_time_ns: Option<u64>,
    by_resource_scope: &mut AHashMap<(u32, u32), Vec<Metric>>,
) {
    let meta = Arc::clone(&table.meta);
    let scope_ref = meta.scope_ref;
    let resource_ref = dict
        .get_scope(scope_ref)
        .map(|s| s.resource_ref)
        .unwrap_or(0);

    let is_delta = table.effective_temporality == Temporality::Delta;
    let proto_temp = match table.effective_temporality {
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
            file_start_time_ns
        };
        match reattached_start_time_ns {
            Some(epoch) => epoch.max(base_start.saturating_add(1)),
            None => base_start,
        }
    };
    let effective_export_ns = export_time_ns.max(start_ts);

    let mut any_idle_delta = false;
    let data: Option<Data> = match &table.effective_aggregation {
        AggregationConfig::Gauge => {
            // Asynchronous ObservableGauge callbacks report a fresh snapshot of active series
            // each collection cycle; unobserved series must not be re-exported and are pruned
            // even under Cumulative temporality. Synchronous Gauge retains cumulative last-value.
            let reset_series = is_delta || meta.is_async;
            let mut dps = Vec::new();
            for s in &mut table.series {
                let had_data = s.state.has_data();
                if let AggregationState::Gauge {
                    has_value: true,
                    last_value,
                    time_unix_nano,
                    exemplar_reservoir,
                } = &mut s.state
                {
                    let attrs = materialize_series_attrs(s.is_overflow, &s.attrs, dict);
                    let val = match *last_value {
                        MetricValue::Int(i) => number_data_point::Value::AsInt(i),
                        MetricValue::Double(d) => number_data_point::Value::AsDouble(d),
                    };
                    let exemplars = exemplar_reservoir
                        .as_mut()
                        .map(|r| r.collect(dict))
                        .unwrap_or_default();
                    dps.push(NumberDataPoint {
                        attributes: attrs,
                        start_time_unix_nano: start_ts,
                        time_unix_nano: (*time_unix_nano).max(effective_export_ns),
                        exemplars,
                        flags: 0,
                        value: Some(val),
                    });
                }
                if reset_series {
                    if had_data {
                        s.state.reset_delta();
                        s.idle_exports = 0;
                    } else {
                        s.idle_exports = s.idle_exports.saturating_add(1);
                        any_idle_delta = true;
                    }
                }
            }
            if reset_series && any_idle_delta {
                table.prune_idle_delta();
            }
            (!dps.is_empty()).then_some(Data::Gauge(Gauge { data_points: dps }))
        }
        AggregationConfig::Sum { is_monotonic } => {
            let is_monotonic = *is_monotonic;
            let mut dps = Vec::new();
            for s in &mut table.series {
                let had_data = s.state.has_data();
                if let AggregationState::Sum {
                    has_value: true,
                    is_double,
                    int_sum,
                    double_sum,
                    last_time_unix_nano,
                    exemplar_reservoir,
                    ..
                } = &mut s.state
                {
                    let attrs = materialize_series_attrs(s.is_overflow, &s.attrs, dict);
                    let val = if *is_double {
                        number_data_point::Value::AsDouble(*double_sum)
                    } else {
                        number_data_point::Value::AsInt(*int_sum)
                    };
                    let exemplars = exemplar_reservoir
                        .as_mut()
                        .map(|r| r.collect(dict))
                        .unwrap_or_default();
                    dps.push(NumberDataPoint {
                        attributes: attrs,
                        start_time_unix_nano: start_ts,
                        time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                        exemplars,
                        flags: 0,
                        value: Some(val),
                    });
                }
                if is_delta {
                    if had_data {
                        s.state.reset_delta();
                        s.idle_exports = 0;
                    } else {
                        s.idle_exports = s.idle_exports.saturating_add(1);
                        any_idle_delta = true;
                    }
                } else if meta.is_async {
                    // Asynchronous Cumulative Sum callbacks report a fresh snapshot of active
                    // series each collection cycle (OTel metrics/sdk.md: only emit data points
                    // with measurements recorded since the previous collection). Clear `has_value`
                    // so unobserved series are omitted in cycles where they disappear, while
                    // retaining the running cumulative sum so SDK cumulative-to-delta deltas
                    // remain exact if the series reappears or if the collector exports between
                    // SDK callback intervals.
                    if let AggregationState::Sum { has_value, .. } = &mut s.state {
                        *has_value = false;
                    }
                }
            }
            if is_delta && any_idle_delta {
                table.prune_idle_delta();
            }
            (!dps.is_empty()).then_some(Data::Sum(Sum {
                data_points: dps,
                aggregation_temporality: proto_temp,
                is_monotonic,
            }))
        }
        AggregationConfig::ExplicitHistogram { .. } => {
            let mut dps = Vec::new();
            for s in &mut table.series {
                let had_data = s.state.has_data();
                if let AggregationState::ExplicitHistogram {
                    no_min_max,
                    boundaries,
                    counts,
                    sum,
                    count,
                    min,
                    max,
                    has_negative,
                    last_time_unix_nano,
                    bucket_exemplars,
                } = &mut s.state
                    && *count > 0
                {
                    let attrs = materialize_series_attrs(s.is_overflow, &s.attrs, dict);
                    let exemplars = bucket_exemplars
                        .as_mut()
                        .map(|v| {
                            v.iter_mut()
                                .filter_map(|slot| slot.take().map(|e| e.into_proto(dict)))
                                .collect()
                        })
                        .unwrap_or_default();
                    dps.push(HistogramDataPoint {
                        attributes: attrs,
                        start_time_unix_nano: start_ts,
                        time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                        count: *count,
                        sum: if *has_negative { None } else { Some(*sum) },
                        bucket_counts: counts.clone(),
                        explicit_bounds: boundaries.to_vec(),
                        exemplars,
                        flags: 0,
                        min: if *no_min_max { None } else { Some(*min) },
                        max: if *no_min_max { None } else { Some(*max) },
                    });
                }
                if is_delta {
                    if had_data {
                        s.state.reset_delta();
                        s.idle_exports = 0;
                    } else {
                        s.idle_exports = s.idle_exports.saturating_add(1);
                        any_idle_delta = true;
                    }
                }
            }
            if is_delta && any_idle_delta {
                table.prune_idle_delta();
            }
            (!dps.is_empty()).then_some(Data::Histogram(Histogram {
                data_points: dps,
                aggregation_temporality: proto_temp,
            }))
        }
        AggregationConfig::ExponentialHistogram { .. } => {
            let mut dps = Vec::new();
            for s in &mut table.series {
                let had_data = s.state.has_data();
                if let AggregationState::ExponentialHistogram {
                    no_min_max,
                    scale,
                    zero_threshold,
                    zero_count,
                    sum,
                    count,
                    min,
                    max,
                    has_negative,
                    pos_buckets,
                    neg_buckets,
                    last_time_unix_nano,
                    exemplar_reservoir,
                    ..
                } = &mut s.state
                    && *count > 0
                {
                    let attrs = materialize_series_attrs(s.is_overflow, &s.attrs, dict);
                    let exemplars = exemplar_reservoir
                        .as_mut()
                        .map(|r| r.collect(dict))
                        .unwrap_or_default();
                    dps.push(ExponentialHistogramDataPoint {
                        attributes: attrs,
                        start_time_unix_nano: start_ts,
                        time_unix_nano: (*last_time_unix_nano).max(effective_export_ns),
                        count: *count,
                        sum: if *has_negative { None } else { Some(*sum) },
                        scale: *scale,
                        zero_count: *zero_count,
                        positive: Some(Buckets {
                            offset: pos_buckets.offset,
                            bucket_counts: pos_buckets.counts.clone(),
                        }),
                        negative: Some(Buckets {
                            offset: neg_buckets.offset,
                            bucket_counts: neg_buckets.counts.clone(),
                        }),
                        flags: 0,
                        exemplars,
                        min: if *no_min_max { None } else { Some(*min) },
                        max: if *no_min_max { None } else { Some(*max) },
                        zero_threshold: *zero_threshold,
                    });
                }
                if is_delta {
                    if had_data {
                        s.state.reset_delta();
                        s.idle_exports = 0;
                    } else {
                        s.idle_exports = s.idle_exports.saturating_add(1);
                        any_idle_delta = true;
                    }
                }
            }
            if is_delta && any_idle_delta {
                table.prune_idle_delta();
            }
            (!dps.is_empty()).then_some(Data::ExponentialHistogram(ExponentialHistogram {
                data_points: dps,
                aggregation_temporality: proto_temp,
            }))
        }
        AggregationConfig::Summary { .. } => {
            let mut dps = Vec::new();
            for s in &mut table.series {
                let had_data = s.state.has_data();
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
                    let attrs = materialize_series_attrs(s.is_overflow, &s.attrs, dict);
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
                    if had_data {
                        s.state.reset_delta();
                        s.idle_exports = 0;
                    } else {
                        s.idle_exports = s.idle_exports.saturating_add(1);
                        any_idle_delta = true;
                    }
                }
            }
            if is_delta && any_idle_delta {
                table.prune_idle_delta();
            }
            (!dps.is_empty()).then_some(Data::Summary(Summary { data_points: dps }))
        }
    };

    if is_delta {
        table.last_export_ns = effective_export_ns;
    }

    let Some(data) = data else {
        return;
    };

    let name = match &table.name_override {
        Some(n) => n.as_ref().to_owned(),
        None => dict
            .get_string(meta.name_ref)
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default(),
    };
    let description = match &table.description_override {
        Some(d) => d.as_ref().to_owned(),
        None => dict
            .get_string(meta.description_ref)
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default(),
    };
    let unit = dict
        .get_string(meta.unit_ref)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default();
    let metadata = meta
        .metadata_attrs
        .iter()
        .filter(|a| a.key_ref != 0)
        .map(|a| owned_tlv_attr_to_proto(a, dict))
        .filter(|kv| !kv.key.is_empty())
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

fn materialize_series_attrs(
    is_overflow: bool,
    attrs: &[OwnedTlvAttr],
    dict: &DictionaryReader,
) -> Vec<KeyValue> {
    if is_overflow {
        return vec![KeyValue {
            key: "otel.metric.overflow".to_owned(),
            key_strindex: 0,
            value: Some(ProtoAnyValue {
                value: Some(ProtoValue::BoolValue(true)),
            }),
        }];
    }
    attrs
        .iter()
        .map(|a| owned_tlv_attr_to_proto(a, dict))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use otlp_mmap_core::codec01::{MeasurementWrite, decode_measurement, encode_measurement};
    use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
    use otlp_mmap_core::file::{MmapReader, MmapWriter};
    use otlp_mmap_core::layout::FileConfig;
    use tempfile::tempdir;

    fn make_test_env() -> (tempfile::TempDir, MmapWriter, MmapReader, u32) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("metrics_unit.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();
        let scope_name = d.intern_string("test-meter").unwrap();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: scope_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let reader = MmapReader::open(&path).unwrap();
        (dir, writer, reader, scope_ref)
    }

    fn register_metric(
        writer: &MmapWriter,
        scope_ref: u32,
        name: &str,
        temporality: Temporality,
        aggregation: AggregationConfig,
    ) -> u32 {
        let d = writer.dict();
        let name_ref = d.intern_string(name).unwrap();
        d.write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality,
            aggregation,
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap()
    }

    fn record_val(
        storage: &mut MetricStorage,
        dict: &DictionaryReader,
        metric_ref: u32,
        time_unix_nano: u64,
        value: MetricValue,
    ) {
        let mut buf = [0u8; 256];
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref,
                time_unix_nano,
                value,
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        let view = decode_measurement(&buf[..len]).unwrap();
        storage.record_measurement_view(&view, dict);
    }

    #[test]
    fn exp_map_to_index_exact_upper_inclusive_boundaries_and_downscale_invariance() {
        // scale = 0: base = 2, bucket i covers (2^i, 2^(i+1)]
        assert_eq!(exp_map_to_index(0.25, 0), -3); // (0.125, 0.25]
        assert_eq!(exp_map_to_index(0.5, 0), -2); // (0.25, 0.5]
        assert_eq!(exp_map_to_index(0.75, 0), -1); // (0.5, 1.0]
        assert_eq!(exp_map_to_index(1.0, 0), -1); // (0.5, 1.0]
        assert_eq!(exp_map_to_index(1.0 + f64::EPSILON, 0), 0); // (1.0, 2.0]
        assert_eq!(exp_map_to_index(2.0, 0), 0); // (1.0, 2.0]
        assert_eq!(exp_map_to_index(2.0001, 0), 1); // (2.0, 4.0]
        assert_eq!(exp_map_to_index(4.0, 0), 1); // (2.0, 4.0]
        assert_eq!(exp_map_to_index(8.0, 0), 2); // (4.0, 8.0]

        // scale = -1: base = 4, bucket i covers (4^i, 4^(i+1)]
        assert_eq!(exp_map_to_index(0.25, -1), -2); // (0.0625, 0.25]
        assert_eq!(exp_map_to_index(0.5, -1), -1); // (0.25, 1.0]
        assert_eq!(exp_map_to_index(1.0, -1), -1); // (0.25, 1.0]
        assert_eq!(exp_map_to_index(2.0, -1), 0); // (1.0, 4.0]
        assert_eq!(exp_map_to_index(4.0, -1), 0); // (1.0, 4.0]
        assert_eq!(exp_map_to_index(4.0001, -1), 1); // (4.0, 16.0]
        assert_eq!(exp_map_to_index(16.0, -1), 1); // (4.0, 16.0]

        // scale = -10: base = 2^1024 -> all finite values map into [-1, 0] (2 buckets!)
        assert_eq!(exp_map_to_index(5e-324, -10), -1);
        assert_eq!(exp_map_to_index(f64::MIN_POSITIVE, -10), -1);
        assert_eq!(exp_map_to_index(1.0, -10), -1);
        assert_eq!(exp_map_to_index(1.0 + f64::EPSILON, -10), 0);
        assert_eq!(exp_map_to_index(f64::MAX, -10), 0);

        // scale > 0: exact powers of 2 map bit-exactly to (exp << scale) - 1
        for scale in [1, 2, 3, 8, 20] {
            assert_eq!(exp_map_to_index(1.0, scale), -1);
            assert_eq!(exp_map_to_index(2.0, scale), (1 << scale) - 1);
            assert_eq!(exp_map_to_index(4.0, scale), (2 << scale) - 1);
            assert_eq!(exp_map_to_index(0.5, scale), (-1 << scale) - 1);
            assert_eq!(
                exp_map_to_index(f64::MIN_POSITIVE, scale),
                (-1022 << scale) - 1
            );
            assert_eq!(exp_map_to_index(5e-324, scale), (-1022 << scale) - 1);
            assert_eq!(exp_map_to_index(f64::MAX, scale), (1024 << scale) - 1);
        }

        // Exact precision around large powers of two (2^1023 +/- 1 ULP) at scale = 20
        let pow2_1023 = 2.0_f64.powi(1023);
        let just_below = f64::from_bits(pow2_1023.to_bits() - 1);
        let just_above = f64::from_bits(pow2_1023.to_bits() + 1);
        assert_eq!(exp_map_to_index(just_below, 20), (1023 << 20) - 1);
        assert_eq!(exp_map_to_index(pow2_1023, 20), (1023 << 20) - 1);
        assert_eq!(exp_map_to_index(just_above, 20), 1023 << 20);

        // Exact base^k boundary check at scale = 2 (base = 2^0.25):
        // Value strictly below base^k must map to <= k - 1; value slightly above base^k maps to k.
        let base_s2 = 2.0_f64.powf(0.25);
        for k in 1..=3 {
            let b_k = base_s2.powi(k);
            let below = f64::from_bits(b_k.to_bits() - 2);
            let above = f64::from_bits(b_k.to_bits() + 2);
            assert_eq!(exp_map_to_index(below, 2), k - 1);
            assert_eq!(exp_map_to_index(above, 2), k);
        }

        // Verify downscale invariance: map(v, s) >> shift == map(v, s - shift)
        let probe_values = [
            5e-324,
            f64::MIN_POSITIVE,
            1e-9,
            1e-3,
            0.5,
            0.75,
            1.0,
            1.0 + f64::EPSILON,
            1.5,
            2.0,
            std::f64::consts::PI,
            4.0,
            100.0,
            1e6,
            pow2_1023,
            f64::MAX,
        ];
        for &v in &probe_values {
            let idx_20 = exp_map_to_index(v, 20);
            for s in MIN_EXP_SCALE..=MAX_EXP_SCALE {
                let shift = (20 - s) as u32;
                assert_eq!(
                    idx_20 >> shift,
                    exp_map_to_index(v, s),
                    "downscale invariance violated for v={v} at scale={s}"
                );
            }
        }
    }

    #[test]
    fn exp_histogram_wide_range_dynamic_downscaling_and_bucket_bounds() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let mref = register_metric(
            &writer,
            scope_ref,
            "wide_exp",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 20,
                zero_threshold: 0.0,
            },
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1000);
        let samples = [1e-3, 0.05, 1.0, 2.0, 42.5, 1_000.0, 1e6];
        for &v in &samples {
            record_val(&mut storage, dict, mref, 2000, MetricValue::Double(v));
        }

        let exported = storage.export_otlp(dict, 3000).unwrap();
        let metric = &exported.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(Data::ExponentialHistogram(ref eh)) = metric.data else {
            panic!("expected ExponentialHistogram");
        };
        let dp = &eh.data_points[0];
        assert_eq!(dp.count, samples.len() as u64);
        assert_eq!(dp.sum, Some(samples.iter().sum::<f64>()));
        assert_eq!(dp.min, Some(1e-3));
        assert_eq!(dp.max, Some(1e6));
        assert_eq!(dp.scale, 2); // 29.9 octaves * 4 buckets/octave = 120 <= 160 (scale=3 needs ~240)

        let pos = dp.positive.as_ref().unwrap();
        assert!(pos.bucket_counts.len() <= 160);
        assert_eq!(pos.bucket_counts.iter().sum::<u64>(), samples.len() as u64);

        // Verify every recorded sample landed in its exact bucket at the final scale.
        let mut expected_counts = vec![0u64; pos.bucket_counts.len()];
        for &v in &samples {
            let idx = exp_map_to_index(v, dp.scale);
            let rel = (idx - pos.offset) as usize;
            expected_counts[rel] += 1;
            let lower = 2.0_f64.powf(f64::from(idx) * 2.0_f64.powi(-dp.scale));
            let upper = 2.0_f64.powf(f64::from(idx + 1) * 2.0_f64.powi(-dp.scale));
            assert!(
                lower < v && v <= upper,
                "v={v} not in ({lower}, {upper}] for idx={idx} at scale={}",
                dp.scale
            );
        }
        assert_eq!(pos.bucket_counts, expected_counts);
    }

    #[test]
    fn exp_histogram_min_buckets_and_security_cap_and_downward_offset_shift() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();

        // 1. Pure downward offset shift without downscaling at scale = 0
        let m_shift = register_metric(
            &writer,
            scope_ref,
            "shift_only",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 0,
                zero_threshold: 0.0,
            },
        );
        // 2. Downward offset shift WITH downscaling (max_scale=2, max_buckets=4)
        let m_shift_downscale = register_metric(
            &writer,
            scope_ref,
            "shift_and_downscale",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 4,
                max_scale: 2,
                zero_threshold: 0.0,
            },
        );
        // 3. Minimum max_buckets=2 downscaling all the way to MIN_EXP_SCALE=-10
        let m_min_buckets = register_metric(
            &writer,
            scope_ref,
            "min_buckets",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 1, // clamped to MIN_EXP_BUCKETS (2)
                max_scale: 20,
                zero_threshold: 0.0,
            },
        );
        // 4. Security cap max_buckets=5000 clamped to MAX_EXP_BUCKETS (1024)
        let m_sec_cap = register_metric(
            &writer,
            scope_ref,
            "sec_cap",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 5000,
                max_scale: 20,
                zero_threshold: 0.0,
            },
        );

        let mut storage = MetricStorage::new(1000);
        for v in [8.0, 2.0, 0.5] {
            record_val(&mut storage, dict, m_shift, 2000, MetricValue::Double(v));
        }
        for v in [4.0, 1.0] {
            record_val(
                &mut storage,
                dict,
                m_shift_downscale,
                2000,
                MetricValue::Double(v),
            );
        }
        for v in [5e-324, f64::MAX] {
            record_val(
                &mut storage,
                dict,
                m_min_buckets,
                2000,
                MetricValue::Double(v),
            );
        }
        for v in [1.0, 1024.0] {
            record_val(&mut storage, dict, m_sec_cap, 2000, MetricValue::Double(v));
        }

        let exported = storage.export_otlp(dict, 3000).unwrap();
        let metrics = &exported.resource_metrics[0].scope_metrics[0].metrics;

        let find_eh = |name: &str| -> &ExponentialHistogramDataPoint {
            let m = metrics.iter().find(|m| m.name == name).unwrap();
            let Some(Data::ExponentialHistogram(ref eh)) = m.data else {
                panic!("expected ExponentialHistogram for {name}");
            };
            &eh.data_points[0]
        };

        // 1. shift_only: 8.0 -> idx 2, 2.0 -> idx 0, 0.5 -> idx -2
        let dp1 = find_eh("shift_only");
        assert_eq!(dp1.scale, 0);
        let pos1 = dp1.positive.as_ref().unwrap();
        assert_eq!(pos1.offset, -2);
        assert_eq!(pos1.bucket_counts, vec![1, 0, 1, 0, 1]);

        // 2. shift_and_downscale: 4.0 -> idx 7, 1.0 -> idx -1 -> shifts by 2 to scale=0
        let dp2 = find_eh("shift_and_downscale");
        assert_eq!(dp2.scale, 0);
        let pos2 = dp2.positive.as_ref().unwrap();
        assert_eq!(pos2.offset, -1);
        assert_eq!(pos2.bucket_counts, vec![1, 0, 1]);

        // 3. min_buckets: downscales to scale=-10 with exact buckets [-1, 0]
        let dp3 = find_eh("min_buckets");
        assert_eq!(dp3.scale, MIN_EXP_SCALE);
        let pos3 = dp3.positive.as_ref().unwrap();
        assert_eq!(pos3.offset, -1);
        assert_eq!(pos3.bucket_counts, vec![1, 1]);

        // 4. sec_cap: 1024 buckets max (10 octaves -> scale 6 uses 641 <= 1024, scale 7 needs 1282 > 1024)
        let dp4 = find_eh("sec_cap");
        assert_eq!(dp4.scale, 6);
        let pos4 = dp4.positive.as_ref().unwrap();
        assert!(pos4.bucket_counts.len() <= MAX_EXP_BUCKETS as usize);
        assert_eq!(pos4.bucket_counts.iter().sum::<u64>(), 2);
    }

    #[test]
    fn exp_histogram_negative_values_suppress_sum_and_downscale_both_sides() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();

        let m_both = register_metric(
            &writer,
            scope_ref,
            "neg_and_pos",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 8,
                max_scale: 4,
                zero_threshold: 0.0,
            },
        );
        let m_zero_neg = register_metric(
            &writer,
            scope_ref,
            "neg_in_zero_threshold",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 4,
                zero_threshold: 0.01,
            },
        );
        let m_neg_zero = register_metric(
            &writer,
            scope_ref,
            "neg_zero_keeps_sum",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 4,
                zero_threshold: 0.0,
            },
        );

        let mut storage = MetricStorage::new(1000);
        // Record positive, then negative, then large positive that forces scale downscale
        record_val(&mut storage, dict, m_both, 2000, MetricValue::Double(1.5));
        record_val(&mut storage, dict, m_both, 2001, MetricValue::Double(-2.0));
        record_val(&mut storage, dict, m_both, 2002, MetricValue::Double(-4.0));
        record_val(&mut storage, dict, m_both, 2003, MetricValue::Double(100.0));

        // Negative value inside zero_threshold must still suppress sum!
        record_val(
            &mut storage,
            dict,
            m_zero_neg,
            2000,
            MetricValue::Double(-0.005),
        );
        record_val(
            &mut storage,
            dict,
            m_zero_neg,
            2001,
            MetricValue::Double(5.0),
        );

        // -0.0 is NOT negative; sum must still be emitted!
        record_val(
            &mut storage,
            dict,
            m_neg_zero,
            2000,
            MetricValue::Double(-0.0),
        );
        record_val(
            &mut storage,
            dict,
            m_neg_zero,
            2001,
            MetricValue::Double(3.0),
        );

        let exported = storage.export_otlp(dict, 3000).unwrap();
        let metrics = &exported.resource_metrics[0].scope_metrics[0].metrics;
        let find_eh = |name: &str| -> &ExponentialHistogramDataPoint {
            let m = metrics.iter().find(|m| m.name == name).unwrap();
            let Some(Data::ExponentialHistogram(ref eh)) = m.data else {
                panic!("expected ExponentialHistogram for {name}");
            };
            &eh.data_points[0]
        };

        let dp_both = find_eh("neg_and_pos");
        assert_eq!(dp_both.count, 4);
        assert_eq!(dp_both.sum, None, "negative values must suppress sum");
        assert_eq!(dp_both.min, Some(-4.0));
        assert_eq!(dp_both.max, Some(100.0));
        assert!(dp_both.scale < 4, "must have downscaled from max_scale=4");
        let pos = dp_both.positive.as_ref().unwrap();
        let neg = dp_both.negative.as_ref().unwrap();
        assert_eq!(pos.bucket_counts.iter().sum::<u64>(), 2);
        assert_eq!(neg.bucket_counts.iter().sum::<u64>(), 2);
        // Verify negative buckets match the downscaled shared scale!
        let idx_neg2 = exp_map_to_index(2.0, dp_both.scale);
        let idx_neg4 = exp_map_to_index(4.0, dp_both.scale);
        let mut expected_neg = vec![0u64; (idx_neg4 - idx_neg2 + 1) as usize];
        expected_neg[0] += 1;
        expected_neg[(idx_neg4 - idx_neg2) as usize] += 1;
        assert_eq!(neg.offset, idx_neg2);
        assert_eq!(neg.bucket_counts, expected_neg);

        let dp_zero_neg = find_eh("neg_in_zero_threshold");
        assert_eq!(dp_zero_neg.count, 2);
        assert_eq!(dp_zero_neg.zero_count, 1);
        assert_eq!(
            dp_zero_neg.sum, None,
            "negative value inside zero_threshold must suppress sum"
        );

        let dp_neg_zero = find_eh("neg_zero_keeps_sum");
        assert_eq!(dp_neg_zero.count, 2);
        assert_eq!(dp_neg_zero.zero_count, 1);
        assert_eq!(dp_neg_zero.sum, Some(3.0));
    }

    #[test]
    fn exp_histogram_reset_delta_restores_max_scale_and_sum_eligibility() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();
        let mref = register_metric(
            &writer,
            scope_ref,
            "delta_exp",
            Temporality::Delta,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 20,
                zero_threshold: 0.0,
            },
        );

        let mut storage = MetricStorage::new(1000);
        // Interval 1: wide range + negative -> downscales to scale=2 and suppresses sum
        record_val(&mut storage, dict, mref, 1500, MetricValue::Double(1e-3));
        record_val(&mut storage, dict, mref, 1600, MetricValue::Double(1e6));
        record_val(&mut storage, dict, mref, 1700, MetricValue::Double(-1.0));

        let exp1 = storage.export_otlp(dict, 2000).unwrap();
        let Data::ExponentialHistogram(eh1) = exp1.resource_metrics[0].scope_metrics[0].metrics[0]
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected ExponentialHistogram");
        };
        assert_eq!(eh1.data_points[0].scale, 2);
        assert_eq!(eh1.data_points[0].sum, None);

        // Interval 2: single positive value -> must restore scale=20 and sum=Some(1.5)!
        record_val(&mut storage, dict, mref, 2500, MetricValue::Double(1.5));
        let exp2 = storage.export_otlp(dict, 3000).unwrap();
        let Data::ExponentialHistogram(eh2) = exp2.resource_metrics[0].scope_metrics[0].metrics[0]
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected ExponentialHistogram");
        };
        let dp2 = &eh2.data_points[0];
        assert_eq!(dp2.scale, 20, "reset_delta must restore max_scale");
        assert_eq!(dp2.sum, Some(1.5), "reset_delta must clear has_negative");
        assert_eq!(dp2.count, 1);
        assert_eq!(dp2.positive.as_ref().unwrap().bucket_counts, vec![1]);
        assert!(dp2.negative.as_ref().unwrap().bucket_counts.is_empty());
    }

    #[test]
    fn explicit_histogram_rejects_non_finite_and_suppresses_sum_on_negative() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();
        let m_pos = register_metric(
            &writer,
            scope_ref,
            "explicit_pos",
            Temporality::Cumulative,
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![0.0, 10.0, 100.0],
            },
        );
        let m_neg = register_metric(
            &writer,
            scope_ref,
            "explicit_neg",
            Temporality::Delta,
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![0.0, 10.0, 100.0],
            },
        );

        let mut storage = MetricStorage::new(1000);
        // Non-finite values (+Inf, -Inf, NaN) must be ignored completely
        for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 5.0, 20.0] {
            record_val(&mut storage, dict, m_pos, 2000, MetricValue::Double(v));
        }
        // Negative value suppresses sum, while ±Inf/NaN are ignored
        for v in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -2.5, 5.0] {
            record_val(&mut storage, dict, m_neg, 2000, MetricValue::Double(v));
        }

        let exp1 = storage.export_otlp(dict, 3000).unwrap();
        let metrics = &exp1.resource_metrics[0].scope_metrics[0].metrics;

        let find_h = |name: &str| -> &HistogramDataPoint {
            let m = metrics.iter().find(|m| m.name == name).unwrap();
            let Some(Data::Histogram(ref h)) = m.data else {
                panic!("expected Histogram for {name}");
            };
            &h.data_points[0]
        };

        let dp_pos = find_h("explicit_pos");
        assert_eq!(dp_pos.count, 2);
        assert_eq!(dp_pos.sum, Some(25.0));
        assert_eq!(dp_pos.min, Some(5.0));
        assert_eq!(dp_pos.max, Some(20.0));
        assert_eq!(dp_pos.bucket_counts, vec![0, 1, 1, 0]);

        let dp_neg = find_h("explicit_neg");
        assert_eq!(dp_neg.count, 2);
        assert_eq!(dp_neg.sum, None, "negative value must suppress sum");
        assert_eq!(dp_neg.min, Some(-2.5));
        assert_eq!(dp_neg.max, Some(5.0));
        assert_eq!(dp_neg.bucket_counts, vec![1, 1, 0, 0]);

        // Next Delta cycle with only positive values restores sum
        record_val(&mut storage, dict, m_neg, 3500, MetricValue::Double(7.0));
        let exp2 = storage.export_otlp(dict, 4000).unwrap();
        let m_neg2 = exp2.resource_metrics[0].scope_metrics[0]
            .metrics
            .iter()
            .find(|m| m.name == "explicit_neg")
            .unwrap();
        let Data::Histogram(h2) = m_neg2.data.as_ref().unwrap() else {
            panic!("expected Histogram");
        };
        assert_eq!(h2.data_points[0].sum, Some(7.0));
    }

    #[test]
    fn sum_and_gauge_reject_nan_without_poisoning_state() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();
        let m_sum_only_nan = register_metric(
            &writer,
            scope_ref,
            "sum_only_nan",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_gauge_only_nan = register_metric(
            &writer,
            scope_ref,
            "gauge_only_nan",
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        );
        let m_sum_int = register_metric(
            &writer,
            scope_ref,
            "sum_int",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_sum_dbl = register_metric(
            &writer,
            scope_ref,
            "sum_dbl",
            Temporality::Cumulative,
            AggregationConfig::Sum {
                is_monotonic: false,
            },
        );
        let m_gauge = register_metric(
            &writer,
            scope_ref,
            "gauge_val",
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        );

        let mut storage = MetricStorage::new(1000);
        record_val(
            &mut storage,
            dict,
            m_sum_only_nan,
            2000,
            MetricValue::Double(f64::NAN),
        );
        record_val(
            &mut storage,
            dict,
            m_gauge_only_nan,
            2000,
            MetricValue::Double(f64::NAN),
        );
        assert!(
            storage.export_otlp(dict, 2500).is_none(),
            "NaN-only Sum/Gauge must not emit data points"
        );

        // Int Sum followed by NaN must stay Int and keep value
        record_val(&mut storage, dict, m_sum_int, 2000, MetricValue::Int(10));
        record_val(
            &mut storage,
            dict,
            m_sum_int,
            2001,
            MetricValue::Double(f64::NAN),
        );
        record_val(&mut storage, dict, m_sum_int, 2002, MetricValue::Int(5));

        // Double Sum followed by NaN must not become NaN
        record_val(
            &mut storage,
            dict,
            m_sum_dbl,
            2000,
            MetricValue::Double(12.5),
        );
        record_val(
            &mut storage,
            dict,
            m_sum_dbl,
            2001,
            MetricValue::Double(f64::NAN),
        );
        record_val(
            &mut storage,
            dict,
            m_sum_dbl,
            2002,
            MetricValue::Double(2.5),
        );

        // Gauge followed by NaN must retain last valid value
        record_val(&mut storage, dict, m_gauge, 2000, MetricValue::Double(42.0));
        record_val(
            &mut storage,
            dict,
            m_gauge,
            2001,
            MetricValue::Double(f64::NAN),
        );

        let exported = storage.export_otlp(dict, 3000).unwrap();
        let metrics = &exported.resource_metrics[0].scope_metrics[0].metrics;
        assert_eq!(metrics.len(), 3);

        let sum_int = metrics.iter().find(|m| m.name == "sum_int").unwrap();
        let Data::Sum(si) = sum_int.data.as_ref().unwrap() else {
            panic!("expected Sum");
        };
        assert_eq!(
            si.data_points[0].value,
            Some(number_data_point::Value::AsInt(15))
        );

        let sum_dbl = metrics.iter().find(|m| m.name == "sum_dbl").unwrap();
        let Data::Sum(sd) = sum_dbl.data.as_ref().unwrap() else {
            panic!("expected Sum");
        };
        assert_eq!(
            sd.data_points[0].value,
            Some(number_data_point::Value::AsDouble(15.0))
        );

        let gauge = metrics.iter().find(|m| m.name == "gauge_val").unwrap();
        let Data::Gauge(g) = gauge.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        assert_eq!(
            g.data_points[0].value,
            Some(number_data_point::Value::AsDouble(42.0))
        );
    }

    #[test]
    fn delta_idle_cycles_advance_start_time_unix_nano() {
        let (_dir, writer, reader, scope_ref) = make_test_env();
        let dict = reader.dict();

        let m_sum = register_metric(
            &writer,
            scope_ref,
            "d_sum",
            Temporality::Delta,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_gauge = register_metric(
            &writer,
            scope_ref,
            "d_gauge",
            Temporality::Delta,
            AggregationConfig::Gauge,
        );
        let m_hist = register_metric(
            &writer,
            scope_ref,
            "d_hist",
            Temporality::Delta,
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![1.0, 10.0],
            },
        );
        let m_exp = register_metric(
            &writer,
            scope_ref,
            "d_exp",
            Temporality::Delta,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 4,
                zero_threshold: 0.0,
            },
        );
        let m_summary = register_metric(
            &writer,
            scope_ref,
            "d_summary",
            Temporality::Delta,
            AggregationConfig::Summary {
                quantiles: vec![0.5],
            },
        );
        let all_metrics = [m_sum, m_gauge, m_hist, m_exp, m_summary];

        let mut storage = MetricStorage::new(1000);
        for &mref in &all_metrics {
            record_val(&mut storage, dict, mref, 1500, MetricValue::Double(2.0));
        }

        // Export 1 at t=2000: interval [1000, 2000]
        let exp1 = storage.export_otlp(dict, 2000).unwrap();
        assert_eq!(exp1.resource_metrics[0].scope_metrics[0].metrics.len(), 5);

        // Two idle export cycles at t=3000 and t=4000 (dps empty for all Delta tables)
        assert!(storage.export_otlp(dict, 3000).is_none());
        assert!(storage.export_otlp(dict, 4000).is_none());

        // New measurements at t=4500, exported at t=5000 -> start_time must be 4000 (not 2000!)
        for &mref in &all_metrics {
            record_val(&mut storage, dict, mref, 4500, MetricValue::Double(3.0));
        }
        let exp4 = storage.export_otlp(dict, 5000).unwrap();
        let metrics = &exp4.resource_metrics[0].scope_metrics[0].metrics;
        assert_eq!(metrics.len(), 5);
        for m in metrics {
            let (start_ts, end_ts) = match m.data.as_ref().unwrap() {
                Data::Gauge(g) => (
                    g.data_points[0].start_time_unix_nano,
                    g.data_points[0].time_unix_nano,
                ),
                Data::Sum(s) => (
                    s.data_points[0].start_time_unix_nano,
                    s.data_points[0].time_unix_nano,
                ),
                Data::Histogram(h) => (
                    h.data_points[0].start_time_unix_nano,
                    h.data_points[0].time_unix_nano,
                ),
                Data::ExponentialHistogram(eh) => (
                    eh.data_points[0].start_time_unix_nano,
                    eh.data_points[0].time_unix_nano,
                ),
                Data::Summary(s) => (
                    s.data_points[0].start_time_unix_nano,
                    s.data_points[0].time_unix_nano,
                ),
            };
            assert_eq!(
                start_ts, 4000,
                "Delta metric {} start_time_unix_nano drifted across idle intervals",
                m.name
            );
            assert_eq!(end_ts, 5000);
        }
    }

    #[test]
    fn async_observable_gauge_prunes_unobserved_series_while_sync_gauge_retains() {
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope_ref) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("series").unwrap();
        let async_name = d.intern_string("async.temp").unwrap();
        let m_async = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: async_name,
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: AggregationConfig::Gauge,
                is_async: true,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap();
        let m_sync = register_metric(
            &writer,
            scope_ref,
            "sync.temp",
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        );
        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        let record_series =
            |storage: &mut MetricStorage, metric_ref: u32, ts: u64, label: &str, val: i64| {
                let mut buf = [0u8; 256];
                let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::String(label))];
                let n = encode_measurement(
                    &mut buf,
                    &MeasurementWrite {
                        metric_ref,
                        time_unix_nano: ts,
                        value: MetricValue::Int(val),
                        no_recorded_value: false,
                        attr_set_ref: None,
                        span_context: None,
                        attrs: &attrs,
                    },
                )
                .unwrap();
                let view = decode_measurement(&buf[..n]).unwrap();
                storage.record_measurement_view(&view, dict);
            };

        // Cycle 1: both A and B observed on async and sync gauges.
        record_series(&mut storage, m_async, 1_500, "A", 10);
        record_series(&mut storage, m_async, 1_500, "B", 20);
        record_series(&mut storage, m_sync, 1_500, "A", 100);
        record_series(&mut storage, m_sync, 1_500, "B", 200);

        let exp1 = storage.export_otlp(dict, 2_000).unwrap();
        let m1 = &exp1.resource_metrics[0].scope_metrics[0].metrics;
        let async1 = m1.iter().find(|m| m.name == "async.temp").unwrap();
        let sync1 = m1.iter().find(|m| m.name == "sync.temp").unwrap();
        let Data::Gauge(g_a1) = async1.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        let Data::Gauge(g_s1) = sync1.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        assert_eq!(g_a1.data_points.len(), 2);
        assert_eq!(g_s1.data_points.len(), 2);

        // Cycle 2: only A is observed; B vanished.
        record_series(&mut storage, m_async, 2_500, "A", 11);
        record_series(&mut storage, m_sync, 2_500, "A", 101);

        let exp2 = storage.export_otlp(dict, 3_000).unwrap();
        let m2 = &exp2.resource_metrics[0].scope_metrics[0].metrics;
        let async2 = m2.iter().find(|m| m.name == "async.temp").unwrap();
        let sync2 = m2.iter().find(|m| m.name == "sync.temp").unwrap();
        let Data::Gauge(g_a2) = async2.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        let Data::Gauge(g_s2) = sync2.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        assert_eq!(
            g_a2.data_points.len(),
            1,
            "vanished async ObservableGauge series B must not be re-exported"
        );
        assert_eq!(
            g_a2.data_points[0].value,
            Some(number_data_point::Value::AsInt(11))
        );
        assert_eq!(
            g_s2.data_points.len(),
            2,
            "sync Cumulative Gauge must retain series B"
        );
        // Verify vanished series B was pruned from async table memory.
        if let Some(MetricDispatchPlan::Single(t)) = storage.tables.get(&m_async) {
            assert_eq!(t.series.len(), 1);
        } else {
            panic!("expected single table for async.temp");
        }

        // Cycle 3: neither A nor B observed -> async emits nothing and prunes A; sync still emits 2.
        let exp3 = storage.export_otlp(dict, 4_000).unwrap();
        let m3 = &exp3.resource_metrics[0].scope_metrics[0].metrics;
        assert!(
            m3.iter().all(|m| m.name != "async.temp"),
            "async ObservableGauge with zero observations must not emit any points"
        );
        let sync3 = m3.iter().find(|m| m.name == "sync.temp").unwrap();
        let Data::Gauge(g_s3) = sync3.data.as_ref().unwrap() else {
            panic!("expected Gauge");
        };
        assert_eq!(g_s3.data_points.len(), 2);
        if let Some(MetricDispatchPlan::Single(t)) = storage.tables.get(&m_async) {
            assert_eq!(t.series.len(), 0);
        } else {
            panic!("expected single table for async.temp");
        }
    }

    #[test]
    fn inline_array_metric_attrs_decode_as_array_and_dedup_with_attribute_set() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let dir = tempdir().unwrap();
        let path = dir.path().join("inline_array_attrs.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();

        let k_tags = d.intern_string("tags").unwrap();
        let scope_name = d.intern_string("array.scope").unwrap();
        let res = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let scope = d
            .write_scope(&ScopeEntry {
                resource_ref: res,
                name_ref: scope_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let m_ref = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref: scope,
                name_ref: d.intern_string("array.counter").unwrap(),
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 1_000,
                temporality: Temporality::Cumulative,
                aggregation: AggregationConfig::Sum { is_monotonic: true },
                is_async: false,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap();
        let aset_ref = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![OwnedTlvAttr {
                    key_ref: k_tags as u64,
                    value: OwnedAnyValue::Array(vec![
                        OwnedAnyValue::String("a".into()),
                        OwnedAnyValue::String("b".into()),
                    ]),
                }],
            })
            .unwrap();

        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        // 1. Record inline Array attribute (uncached path) -> +3
        let mut buf = [0u8; 256];
        let arr_elems = [AnyValueRef::String("a"), AnyValueRef::String("b")];
        let inline_attrs = [TlvAttrRef::new(
            k_tags as u64,
            AnyValueRef::Array(&arr_elems),
        )];
        let n1 = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_ref,
                time_unix_nano: 1_500,
                value: MetricValue::Int(3),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &inline_attrs,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n1]).unwrap(), dict);

        // 2. Record matching AttributeSet entry -> +4 (must merge into the exact same series = 7!)
        let n2 = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_ref,
                time_unix_nano: 1_600,
                value: MetricValue::Int(4),
                no_recorded_value: false,
                attr_set_ref: Some(aset_ref),
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n2]).unwrap(), dict);

        let exported = storage.export_otlp(dict, 2_000).unwrap();
        let Data::Sum(sum) = exported.resource_metrics[0].scope_metrics[0].metrics[0]
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Sum");
        };
        assert_eq!(
            sum.data_points.len(),
            1,
            "inline Array and dictionary AttributeSet Array must hash & merge into 1 series"
        );
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(7))
        );
        assert_eq!(sum.data_points[0].attributes.len(), 1);
        assert_eq!(sum.data_points[0].attributes[0].key, "tags");
        let Some(ProtoValue::ArrayValue(arr)) = sum.data_points[0].attributes[0]
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref())
        else {
            panic!(
                "expected ArrayValue (not BytesValue), got {:?}",
                sum.data_points[0].attributes[0].value
            );
        };
        assert_eq!(arr.values.len(), 2);
        assert_eq!(
            arr.values[0].value,
            Some(ProtoValue::StringValue("a".into()))
        );
        assert_eq!(
            arr.values[1].value,
            Some(ProtoValue::StringValue("b".into()))
        );
    }

    fn make_ctx(id: u8) -> SpanContext {
        SpanContext {
            trace_id: [id; 16],
            span_id: [id.wrapping_add(1); 8],
            flags: 1,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_one(
        storage: &mut MetricStorage,
        dict: &DictionaryReader,
        metric_ref: u32,
        ts: u64,
        value: MetricValue,
        attr_set_ref: Option<u32>,
        span_context: Option<SpanContext>,
        attrs: &[otlp_mmap_core::tlv::TlvAttrRef<'_>],
    ) {
        let mut buf = [0u8; 4096];
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref,
                time_unix_nano: ts,
                value,
                no_recorded_value: false,
                attr_set_ref,
                span_context,
                attrs,
            },
        )
        .unwrap();
        let view = decode_measurement(&buf[..len]).unwrap();
        storage.record_measurement_view(&view, dict);
    }

    fn extract_metric<'a>(req: &'a ExportMetricsServiceRequest, name: &str) -> &'a Metric {
        req.resource_metrics
            .iter()
            .flat_map(|rm| &rm.scope_metrics)
            .flat_map(|sm| &sm.metrics)
            .find(|m| m.name == name)
            .unwrap_or_else(|| panic!("metric {name} not found"))
    }

    #[test]
    fn cumulative_exemplars_reset_on_every_export_all_aggregations() {
        let (_dir, writer, reader, scope) = make_test_env();
        let m_sum = register_metric(
            &writer,
            scope,
            "cum_sum",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_gauge = register_metric(
            &writer,
            scope,
            "cum_gauge",
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        );
        let m_hist = register_metric(
            &writer,
            scope,
            "cum_hist",
            Temporality::Cumulative,
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![10.0, 50.0],
            },
        );
        let m_exp = register_metric(
            &writer,
            scope,
            "cum_exp",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 3,
                zero_threshold: 0.0,
            },
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1000);

        record_one(
            &mut storage,
            dict,
            m_sum,
            2000,
            MetricValue::Int(5),
            None,
            Some(make_ctx(0x11)),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_gauge,
            2000,
            MetricValue::Double(12.5),
            None,
            Some(make_ctx(0x22)),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            2000,
            MetricValue::Double(5.0),
            None,
            Some(make_ctx(0x33)),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            2001,
            MetricValue::Double(25.0),
            None,
            Some(make_ctx(0x34)),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_exp,
            2000,
            MetricValue::Double(8.0),
            None,
            Some(make_ctx(0x44)),
            &[],
        );

        let c1 = storage.export_otlp(dict, 3000).unwrap();
        match extract_metric(&c1, "cum_sum").data.as_ref().unwrap() {
            Data::Sum(s) => {
                assert_eq!(s.data_points[0].exemplars.len(), 1);
                assert_eq!(s.data_points[0].exemplars[0].trace_id, vec![0x11; 16]);
            }
            other => panic!("expected Sum, got {other:?}"),
        }
        match extract_metric(&c1, "cum_gauge").data.as_ref().unwrap() {
            Data::Gauge(g) => {
                assert_eq!(g.data_points[0].exemplars.len(), 1);
                assert_eq!(g.data_points[0].exemplars[0].trace_id, vec![0x22; 16]);
            }
            other => panic!("expected Gauge, got {other:?}"),
        }
        match extract_metric(&c1, "cum_hist").data.as_ref().unwrap() {
            Data::Histogram(h) => {
                assert_eq!(h.data_points[0].exemplars.len(), 2);
                assert_eq!(h.data_points[0].exemplars[0].trace_id, vec![0x33; 16]);
                assert_eq!(h.data_points[0].exemplars[1].trace_id, vec![0x34; 16]);
            }
            other => panic!("expected Histogram, got {other:?}"),
        }
        match extract_metric(&c1, "cum_exp").data.as_ref().unwrap() {
            Data::ExponentialHistogram(eh) => {
                assert_eq!(eh.data_points[0].exemplars.len(), 1);
                assert_eq!(eh.data_points[0].exemplars[0].trace_id, vec![0x44; 16]);
            }
            other => panic!("expected ExponentialHistogram, got {other:?}"),
        }

        // Cycle 2: unsampled observations advance cumulative state; all 4 must emit 0 exemplars.
        record_one(
            &mut storage,
            dict,
            m_sum,
            4000,
            MetricValue::Int(3),
            None,
            None,
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_gauge,
            4000,
            MetricValue::Double(15.0),
            None,
            None,
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            4000,
            MetricValue::Double(75.0),
            None,
            None,
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_exp,
            4000,
            MetricValue::Double(16.0),
            None,
            None,
            &[],
        );

        let c2 = storage.export_otlp(dict, 5000).unwrap();
        match extract_metric(&c2, "cum_sum").data.as_ref().unwrap() {
            Data::Sum(s) => {
                assert_eq!(
                    s.data_points[0].value,
                    Some(number_data_point::Value::AsInt(8))
                );
                assert!(s.data_points[0].exemplars.is_empty());
            }
            other => panic!("expected Sum, got {other:?}"),
        }
        match extract_metric(&c2, "cum_gauge").data.as_ref().unwrap() {
            Data::Gauge(g) => {
                assert_eq!(
                    g.data_points[0].value,
                    Some(number_data_point::Value::AsDouble(15.0))
                );
                assert!(g.data_points[0].exemplars.is_empty());
            }
            other => panic!("expected Gauge, got {other:?}"),
        }
        match extract_metric(&c2, "cum_hist").data.as_ref().unwrap() {
            Data::Histogram(h) => {
                assert_eq!(h.data_points[0].count, 3);
                assert!(h.data_points[0].exemplars.is_empty());
            }
            other => panic!("expected Histogram, got {other:?}"),
        }
        match extract_metric(&c2, "cum_exp").data.as_ref().unwrap() {
            Data::ExponentialHistogram(eh) => {
                assert_eq!(eh.data_points[0].count, 2);
                assert!(eh.data_points[0].exemplars.is_empty());
            }
            other => panic!("expected ExponentialHistogram, got {other:?}"),
        }

        // Cycle 3 accepts a new sampled observation; cycle 4 clears it again.
        record_one(
            &mut storage,
            dict,
            m_sum,
            6000,
            MetricValue::Int(1),
            None,
            Some(make_ctx(0x99)),
            &[],
        );
        let c3 = storage.export_otlp(dict, 7000).unwrap();
        match extract_metric(&c3, "cum_sum").data.as_ref().unwrap() {
            Data::Sum(s) => {
                assert_eq!(s.data_points[0].exemplars.len(), 1);
                assert_eq!(s.data_points[0].exemplars[0].trace_id, vec![0x99; 16]);
            }
            other => panic!("expected Sum, got {other:?}"),
        }
        let c4 = storage.export_otlp(dict, 8000).unwrap();
        match extract_metric(&c4, "cum_sum").data.as_ref().unwrap() {
            Data::Sum(s) => assert!(s.data_points[0].exemplars.is_empty()),
            other => panic!("expected Sum, got {other:?}"),
        }
    }

    #[test]
    fn exemplar_filtered_attributes_captured_across_all_ingest_paths_and_bounded() {
        use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();

        let k_keep = d.intern_string("http.method").unwrap();
        let k_req = d.intern_string("request.id").unwrap();
        let k_user = d.intern_string("user.tier").unwrap();
        let k_extra_val = d.intern_string("gold").unwrap();
        let mut extra_keys = Vec::with_capacity(40);
        for i in 0..40 {
            extra_keys.push(d.intern_string(&format!("drop.k{i:02}")).unwrap());
        }

        let mk = |name: &str, agg: AggregationConfig, allowed: Vec<u32>| {
            let nr = d.intern_string(name).unwrap();
            d.write_metric_ref(&MetricRefEntry {
                scope_ref: scope,
                name_ref: nr,
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: agg,
                allowed_attr_key_refs: allowed,
                metadata_attrs: vec![],
                is_async: false,
            })
            .unwrap()
        };

        let m_inline = mk(
            "m_inline",
            AggregationConfig::Sum { is_monotonic: true },
            vec![k_keep],
        );
        let m_aset = mk("m_aset", AggregationConfig::Gauge, vec![k_keep]);
        let m_merged = mk(
            "m_merged",
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![10.0, 50.0],
            },
            vec![k_keep],
        );
        let m_bounded = mk(
            "m_bounded",
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 3,
                zero_threshold: 0.0,
            },
            vec![k_keep],
        );
        let m_soa = mk(
            "m_soa",
            AggregationConfig::Sum { is_monotonic: true },
            vec![k_keep],
        );
        let m_unfiltered = mk(
            "m_unfiltered",
            AggregationConfig::Sum { is_monotonic: true },
            vec![],
        );

        let aset_ref = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![
                    OwnedTlvAttr {
                        key_ref: k_keep as u64,
                        value: OwnedAnyValue::String("GET".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k_req as u64,
                        value: OwnedAnyValue::String("req-from-aset".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k_user as u64,
                        value: OwnedAnyValue::ValueRef(k_extra_val as u64),
                    },
                ],
            })
            .unwrap();

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1000);

        // 1. Fast Path 3: Inline <= 16 attrs with duplicate filtered key (last-write-wins).
        record_one(
            &mut storage,
            dict,
            m_inline,
            2000,
            MetricValue::Int(1),
            None,
            Some(make_ctx(0x10)),
            &[
                TlvAttrRef::new(k_keep as u64, AnyValueRef::String("POST")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("old-id")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("new-id")),
                TlvAttrRef::new(k_user as u64, AnyValueRef::Int(7)),
            ],
        );

        // 2. Fast Path 1: Pure attr_set_ref — cold miss (no exemplar) + warm L0 hit (with exemplar).
        record_one(
            &mut storage,
            dict,
            m_aset,
            2000,
            MetricValue::Double(1.0),
            Some(aset_ref),
            None,
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_aset,
            2001,
            MetricValue::Double(2.0),
            Some(aset_ref),
            Some(make_ctx(0x20)),
            &[],
        );

        // 3. General path: attr_set_ref + inline override overriding a filtered key.
        record_one(
            &mut storage,
            dict,
            m_merged,
            2000,
            MetricValue::Double(12.0),
            Some(aset_ref),
            Some(make_ctx(0x30)),
            &[TlvAttrRef::new(
                k_req as u64,
                AnyValueRef::String("req-overridden"),
            )],
        );

        // 4. General path: > 16 inline attrs and > 32 filtered attrs (bound check <= 32).
        let mut many_attrs = Vec::with_capacity(41);
        many_attrs.push(TlvAttrRef::new(k_keep as u64, AnyValueRef::String("PUT")));
        for (i, &k) in extra_keys.iter().enumerate() {
            many_attrs.push(TlvAttrRef::new(k as u64, AnyValueRef::Int(i as i64)));
        }
        record_one(
            &mut storage,
            dict,
            m_bounded,
            2000,
            MetricValue::Double(4.0),
            None,
            Some(make_ctx(0x40)),
            &many_attrs,
        );

        // 5. Codec 0x02 SoA batch with filtered attributes and exemplar.
        let mut mb = MetricsBatchBuilder::new(4096);
        mb.try_push(
            m_soa,
            2000,
            MetricValue::Int(9),
            false,
            None,
            Some(make_ctx(0x50)),
            &[
                TlvAttrRef::new(k_keep as u64, AnyValueRef::String("DELETE")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("soa-req-42")),
            ],
        )
        .unwrap();
        let mut soa_buf = [0u8; 4096];
        let soa_len = mb.finish(&mut soa_buf).unwrap();
        storage.record_metrics_batch(&decode_metrics_batch(&soa_buf[..soa_len]).unwrap(), dict);

        // 6. Unfiltered metric (empty allowed_keys): filtered_attributes must stay empty.
        record_one(
            &mut storage,
            dict,
            m_unfiltered,
            2000,
            MetricValue::Int(1),
            None,
            Some(make_ctx(0x60)),
            &[
                TlvAttrRef::new(k_keep as u64, AnyValueRef::String("GET")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("kept-here")),
            ],
        );

        let exported = storage.export_otlp(dict, 3000).unwrap();

        if let Data::Sum(s) = extract_metric(&exported, "m_inline").data.as_ref().unwrap() {
            let dp = &s.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            let ex = &dp.exemplars[0];
            assert_eq!(ex.filtered_attributes.len(), 2);
            assert!(
                !ex.filtered_attributes
                    .iter()
                    .any(|kv| kv.key == "http.method")
            );
            let req_kv = ex
                .filtered_attributes
                .iter()
                .find(|kv| kv.key == "request.id")
                .unwrap();
            assert_eq!(
                req_kv.value.as_ref().and_then(|v| v.value.as_ref()),
                Some(&ProtoValue::StringValue("new-id".to_owned()))
            );
            let user_kv = ex
                .filtered_attributes
                .iter()
                .find(|kv| kv.key == "user.tier")
                .unwrap();
            assert_eq!(
                user_kv.value.as_ref().and_then(|v| v.value.as_ref()),
                Some(&ProtoValue::IntValue(7))
            );
        } else {
            panic!("expected Sum");
        }

        if let Data::Gauge(g) = extract_metric(&exported, "m_aset").data.as_ref().unwrap() {
            let dp = &g.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            let ex = &dp.exemplars[0];
            assert_eq!(ex.filtered_attributes.len(), 2);
            assert!(
                ex.filtered_attributes
                    .iter()
                    .any(|kv| kv.key == "request.id"
                        && kv.value.as_ref().and_then(|v| v.value.as_ref())
                            == Some(&ProtoValue::StringValue("req-from-aset".to_owned())))
            );
            assert!(ex.filtered_attributes.iter().any(|kv| kv.key == "user.tier"
                && kv.value.as_ref().and_then(|v| v.value.as_ref())
                    == Some(&ProtoValue::StringValue("gold".to_owned()))));
        } else {
            panic!("expected Gauge");
        }

        if let Data::Histogram(h) = extract_metric(&exported, "m_merged").data.as_ref().unwrap() {
            let dp = &h.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            let ex = &dp.exemplars[0];
            assert_eq!(ex.filtered_attributes.len(), 2);
            let req_kv = ex
                .filtered_attributes
                .iter()
                .find(|kv| kv.key == "request.id")
                .unwrap();
            assert_eq!(
                req_kv.value.as_ref().and_then(|v| v.value.as_ref()),
                Some(&ProtoValue::StringValue("req-overridden".to_owned()))
            );
        } else {
            panic!("expected Histogram");
        }

        if let Data::ExponentialHistogram(eh) = extract_metric(&exported, "m_bounded")
            .data
            .as_ref()
            .unwrap()
        {
            let dp = &eh.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            let ex = &dp.exemplars[0];
            assert_eq!(ex.filtered_attributes.len(), MAX_EXEMPLAR_FILTERED_ATTRS);
            assert!(
                !ex.filtered_attributes
                    .iter()
                    .any(|kv| kv.key == "http.method")
            );
        } else {
            panic!("expected ExponentialHistogram");
        }

        if let Data::Sum(s) = extract_metric(&exported, "m_soa").data.as_ref().unwrap() {
            let dp = &s.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            assert_eq!(dp.exemplars.len(), 1);
            assert_eq!(dp.exemplars[0].filtered_attributes.len(), 1);
            assert_eq!(dp.exemplars[0].filtered_attributes[0].key, "request.id");
            assert_eq!(
                dp.exemplars[0].filtered_attributes[0]
                    .value
                    .as_ref()
                    .and_then(|v| v.value.as_ref()),
                Some(&ProtoValue::StringValue("soa-req-42".to_owned()))
            );
        } else {
            panic!("expected Sum");
        }

        if let Data::Sum(s) = extract_metric(&exported, "m_unfiltered")
            .data
            .as_ref()
            .unwrap()
        {
            let dp = &s.data_points[0];
            assert_eq!(dp.attributes.len(), 2);
            assert_eq!(dp.exemplars.len(), 1);
            assert!(dp.exemplars[0].filtered_attributes.is_empty());
        } else {
            panic!("expected Sum");
        }
    }

    #[test]
    fn simple_fixed_size_reservoir_algorithm_r_bounded_lazy_and_resets_counter() {
        let (_dir, _writer, reader, _scope) = make_test_env();
        let dict = reader.dict();

        let mut res =
            SimpleFixedSizeReservoir::<EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE>::new(0x1234_5678);
        let mut build_calls = 0usize;
        for i in 0..500u64 {
            res.offer(
                1000 + i,
                MetricValue::Int(i as i64),
                ExemplarContext::WithSpan(make_ctx((i % 250) as u8 + 1)),
                || {
                    build_calls += 1;
                    None
                },
            );
        }
        assert!(
            build_calls < 80,
            "expected lazy filtered builder to be skipped on non-replaced hits, got {build_calls} calls out of 500"
        );

        let exported = res.collect(dict);
        assert_eq!(exported.len(), EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE);
        let values: Vec<i64> = exported
            .iter()
            .map(|e| match e.value {
                Some(exemplar::Value::AsInt(v)) => v,
                other => panic!("expected AsInt, got {other:?}"),
            })
            .collect();
        assert_ne!(
            values,
            (0..EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE as i64).collect::<Vec<_>>()
        );
        assert_ne!(
            values,
            ((500 - EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE as i64)..500).collect::<Vec<_>>()
        );

        assert_eq!(res.seen, 0);
        res.offer(
            9999,
            MetricValue::Int(4242),
            ExemplarContext::WithSpan(make_ctx(0xAB)),
            || None,
        );
        let next = res.collect(dict);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].value, Some(exemplar::Value::AsInt(4242)));
        assert_eq!(next[0].trace_id, vec![0xAB; 16]);
        assert!(res.collect(dict).is_empty());
    }

    #[test]
    fn default_reservoir_sizes_differ_between_sum_gauge_and_exponential_histogram() {
        let (_dir, writer, reader, scope) = make_test_env();
        let m_sum = register_metric(
            &writer,
            scope,
            "res.sum",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_gauge = register_metric(
            &writer,
            scope,
            "res.gauge",
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        );
        let m_exp = register_metric(
            &writer,
            scope,
            "res.exp_hist",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 20,
                zero_threshold: 0.0,
            },
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1000);
        for i in 1..=50u64 {
            let ctx = Some(make_ctx((i % 250) as u8 + 1));
            record_one(
                &mut storage,
                dict,
                m_sum,
                1000 + i,
                MetricValue::Int(1),
                None,
                ctx,
                &[],
            );
            record_one(
                &mut storage,
                dict,
                m_gauge,
                1000 + i,
                MetricValue::Int(i as i64),
                None,
                ctx,
                &[],
            );
            record_one(
                &mut storage,
                dict,
                m_exp,
                1000 + i,
                MetricValue::Double(i as f64),
                None,
                ctx,
                &[],
            );
        }

        let exported = storage.export_otlp(dict, 2000).unwrap();
        if let Data::Sum(s) = extract_metric(&exported, "res.sum").data.as_ref().unwrap() {
            assert_eq!(
                s.data_points[0].exemplars.len(),
                SUM_GAUGE_EXEMPLAR_RESERVOIR_SIZE
            );
        } else {
            panic!("expected Sum");
        }
        if let Data::Gauge(g) = extract_metric(&exported, "res.gauge")
            .data
            .as_ref()
            .unwrap()
        {
            assert_eq!(
                g.data_points[0].exemplars.len(),
                SUM_GAUGE_EXEMPLAR_RESERVOIR_SIZE
            );
        } else {
            panic!("expected Gauge");
        }
        if let Data::ExponentialHistogram(eh) = extract_metric(&exported, "res.exp_hist")
            .data
            .as_ref()
            .unwrap()
        {
            assert_eq!(
                eh.data_points[0].exemplars.len(),
                EXP_HISTOGRAM_EXEMPLAR_RESERVOIR_SIZE
            );
        } else {
            panic!("expected ExponentialHistogram");
        }
    }

    #[test]
    fn view_attribute_keys_filter_populates_exemplar_filtered_attributes_on_single_and_multi_views()
    {
        use crate::config::parse_config_str;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();
        let k_method = d.intern_string("http.method").unwrap();
        let k_req = d.intern_string("request.id").unwrap();
        let k_tier = d.intern_string("user.tier").unwrap();
        let m_req = register_metric(
            &writer,
            scope,
            "view.http.requests",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );

        let cfg = parse_config_str(
            r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: trace_based
  views:
    - selector: { instrument_name: "view.http.requests" }
      stream:
        name: "view.http.requests.method_only"
        attribute_keys:
          included: ["http.method"]
    - selector: { instrument_name: "view.http.requests" }
      stream:
        name: "view.http.requests.tier_only"
        attribute_keys:
          included: ["user.tier"]
"#,
        )
        .unwrap();

        let dict = reader.dict();
        let mut storage = MetricStorage::with_policies(
            1000,
            None,
            Arc::clone(&cfg.views),
            cfg.exemplar_filter,
            cfg.temporality_preference,
            cfg.default_histogram_aggregation,
            cfg.cardinality_limits,
            Arc::clone(&cfg.resource_merger),
        );

        record_one(
            &mut storage,
            dict,
            m_req,
            2000,
            MetricValue::Int(1),
            None,
            Some(make_ctx(0x55)),
            &[
                TlvAttrRef::new(k_method as u64, AnyValueRef::String("GET")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-view-1")),
                TlvAttrRef::new(k_tier as u64, AnyValueRef::String("pro")),
            ],
        );

        let exported = storage.export_otlp(dict, 3000).unwrap();
        if let Data::Sum(s) = extract_metric(&exported, "view.http.requests.method_only")
            .data
            .as_ref()
            .unwrap()
        {
            let dp = &s.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "http.method");
            let fkeys: Vec<&str> = dp.exemplars[0]
                .filtered_attributes
                .iter()
                .map(|kv| kv.key.as_str())
                .collect();
            assert_eq!(fkeys, vec!["request.id", "user.tier"]);
        } else {
            panic!("expected Sum");
        }
        if let Data::Sum(s) = extract_metric(&exported, "view.http.requests.tier_only")
            .data
            .as_ref()
            .unwrap()
        {
            let dp = &s.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.attributes[0].key, "user.tier");
            let fkeys: Vec<&str> = dp.exemplars[0]
                .filtered_attributes
                .iter()
                .map(|kv| kv.key.as_str())
                .collect();
            assert_eq!(fkeys, vec!["http.method", "request.id"]);
        } else {
            panic!("expected Sum");
        }
    }

    #[test]
    fn always_on_records_traceless_unsampled_and_sampled_exemplars_with_empty_ids_on_traceless() {
        use crate::config::parse_config_str;
        use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();
        let k_ctx = d.intern_string("ctx").unwrap();
        let k_req = d.intern_string("request.id").unwrap();

        let register_filtered = |name: &str, agg: AggregationConfig| -> u32 {
            let nref = d.intern_string(name).unwrap();
            d.write_metric_ref(&MetricRefEntry {
                scope_ref: scope,
                name_ref: nref,
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: agg,
                allowed_attr_key_refs: vec![k_ctx],
                metadata_attrs: vec![],
                is_async: false,
            })
            .unwrap()
        };

        let m_sum = register_filtered("ao.sum", AggregationConfig::Sum { is_monotonic: true });
        let m_gauge = register_filtered("ao.gauge", AggregationConfig::Gauge);
        let m_hist = register_filtered(
            "ao.hist",
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![10.0, 50.0],
            },
        );
        let m_exp = register_filtered(
            "ao.exp",
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 3,
                zero_threshold: 0.0,
            },
        );
        let m_soa = register_filtered("ao.soa", AggregationConfig::Sum { is_monotonic: true });

        let aset_none = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![
                    OwnedTlvAttr {
                        key_ref: k_ctx as u64,
                        value: OwnedAnyValue::String("none_aset".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k_req as u64,
                        value: OwnedAnyValue::String("req-aset-traceless".into()),
                    },
                ],
            })
            .unwrap();

        let cfg = parse_config_str(
            r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: always_on
"#,
        )
        .unwrap();
        assert_eq!(cfg.exemplar_filter, ExemplarFilter::AlwaysOn);

        let dict = reader.dict();
        let mut storage = MetricStorage::with_policies(
            1000,
            None,
            Arc::clone(&cfg.views),
            cfg.exemplar_filter,
            cfg.temporality_preference,
            cfg.default_histogram_aggregation,
            cfg.cardinality_limits,
            Arc::clone(&cfg.resource_merger),
        );

        let unsampled_ctx = SpanContext {
            trace_id: [0xF1; 16],
            span_id: [0xE2; 8],
            flags: 0,
        };
        let zero_ctx = SpanContext {
            trace_id: [0u8; 16],
            span_id: [0u8; 8],
            flags: 0,
        };

        // Codec 0x01: sampled, unsampled, None, all-zero SpanContext, and cached attr_set_ref None
        record_one(
            &mut storage,
            dict,
            m_sum,
            2001,
            MetricValue::Int(10),
            None,
            Some(make_ctx(0xAA)),
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("sampled")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-sampled")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_sum,
            2002,
            MetricValue::Int(20),
            None,
            Some(unsampled_ctx),
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("unsampled")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-unsampled")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_sum,
            2003,
            MetricValue::Int(30),
            None,
            None,
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("none")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-none")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_sum,
            2004,
            MetricValue::Int(40),
            None,
            Some(zero_ctx),
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("zero")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-zero")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_sum,
            2005,
            MetricValue::Int(50),
            Some(aset_none),
            None,
            &[],
        );

        // NaN / non-finite measurements must NOT produce traceless exemplars even under AlwaysOn.
        record_one(
            &mut storage,
            dict,
            m_gauge,
            2010,
            MetricValue::Double(f64::NAN),
            None,
            None,
            &[TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("nan"))],
        );
        record_one(
            &mut storage,
            dict,
            m_gauge,
            2011,
            MetricValue::Double(7.25),
            None,
            None,
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("valid")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-gauge")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            2012,
            MetricValue::Double(f64::INFINITY),
            None,
            None,
            &[TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("inf"))],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            2013,
            MetricValue::Double(25.0),
            None,
            None,
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("valid")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-hist")),
            ],
        );
        record_one(
            &mut storage,
            dict,
            m_exp,
            2014,
            MetricValue::Double(8.0),
            None,
            None,
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("valid")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-exp")),
            ],
        );

        // Codec 0x02 SoA batch with traceless (None) and unsampled measurements.
        let mut mb = MetricsBatchBuilder::new(4096);
        mb.try_push(
            m_soa,
            2020,
            MetricValue::Int(11),
            false,
            None,
            None,
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("soa_none")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-soa-none")),
            ],
        )
        .unwrap();
        mb.try_push(
            m_soa,
            2021,
            MetricValue::Int(22),
            false,
            None,
            Some(unsampled_ctx),
            &[
                TlvAttrRef::new(k_ctx as u64, AnyValueRef::String("soa_unsampled")),
                TlvAttrRef::new(k_req as u64, AnyValueRef::String("req-soa-unsampled")),
            ],
        )
        .unwrap();
        let mut soa_buf = [0u8; 4096];
        let soa_len = mb.finish(&mut soa_buf).unwrap();
        storage.record_metrics_batch(&decode_metrics_batch(&soa_buf[..soa_len]).unwrap(), dict);

        let exported = storage.export_otlp(dict, 3000).unwrap();

        fn find_dp<'a>(dps: &'a [NumberDataPoint], ctx_val: &str) -> &'a NumberDataPoint {
            dps.iter()
                .find(|dp| {
                    dp.attributes.iter().any(|kv| {
                        kv.key == "ctx"
                            && kv.value.as_ref().and_then(|v| v.value.as_ref())
                                == Some(&ProtoValue::StringValue(ctx_val.to_owned()))
                    })
                })
                .unwrap_or_else(|| panic!("missing dp for ctx={ctx_val}"))
        }

        if let Data::Sum(s) = extract_metric(&exported, "ao.sum").data.as_ref().unwrap() {
            assert_eq!(s.data_points.len(), 5);

            let dp_sampled = find_dp(&s.data_points, "sampled");
            assert_eq!(dp_sampled.exemplars.len(), 1);
            assert_eq!(dp_sampled.exemplars[0].trace_id, vec![0xAA; 16]);
            assert_eq!(dp_sampled.exemplars[0].span_id, vec![0xAB; 8]);
            assert_eq!(dp_sampled.exemplars[0].time_unix_nano, 2001);
            assert_eq!(
                dp_sampled.exemplars[0].value,
                Some(exemplar::Value::AsInt(10))
            );

            let dp_unsampled = find_dp(&s.data_points, "unsampled");
            assert_eq!(dp_unsampled.exemplars.len(), 1);
            assert_eq!(dp_unsampled.exemplars[0].trace_id, vec![0xF1; 16]);
            assert_eq!(dp_unsampled.exemplars[0].span_id, vec![0xE2; 8]);
            assert_eq!(dp_unsampled.exemplars[0].time_unix_nano, 2002);
            assert_eq!(
                dp_unsampled.exemplars[0].value,
                Some(exemplar::Value::AsInt(20))
            );

            for (label, expected_ts, expected_val, expected_req) in [
                ("none", 2003u64, 30i64, "req-none"),
                ("zero", 2004u64, 40i64, "req-zero"),
                ("none_aset", 2005u64, 50i64, "req-aset-traceless"),
            ] {
                let dp = find_dp(&s.data_points, label);
                assert_eq!(dp.exemplars.len(), 1, "expected 1 exemplar for {label}");
                let ex = &dp.exemplars[0];
                assert!(
                    ex.trace_id.is_empty(),
                    "traceless exemplar ({label}) must emit empty trace_id, got {:?}",
                    ex.trace_id
                );
                assert!(
                    ex.span_id.is_empty(),
                    "traceless exemplar ({label}) must emit empty span_id, got {:?}",
                    ex.span_id
                );
                assert_eq!(ex.time_unix_nano, expected_ts);
                assert_eq!(ex.value, Some(exemplar::Value::AsInt(expected_val)));
                assert_eq!(ex.filtered_attributes.len(), 1);
                assert_eq!(ex.filtered_attributes[0].key, "request.id");
                assert_eq!(
                    ex.filtered_attributes[0]
                        .value
                        .as_ref()
                        .and_then(|v| v.value.as_ref()),
                    Some(&ProtoValue::StringValue(expected_req.to_owned()))
                );
            }
        } else {
            panic!("expected Sum");
        }

        if let Data::Gauge(g) = extract_metric(&exported, "ao.gauge").data.as_ref().unwrap() {
            assert_eq!(g.data_points.len(), 1, "NaN gauge series must be ignored");
            let ex = &g.data_points[0].exemplars[0];
            assert!(ex.trace_id.is_empty());
            assert!(ex.span_id.is_empty());
            assert_eq!(ex.time_unix_nano, 2011);
            assert_eq!(ex.value, Some(exemplar::Value::AsDouble(7.25)));
            assert_eq!(ex.filtered_attributes[0].key, "request.id");
        } else {
            panic!("expected Gauge");
        }

        if let Data::Histogram(h) = extract_metric(&exported, "ao.hist").data.as_ref().unwrap() {
            assert_eq!(h.data_points.len(), 1, "Inf hist series must be ignored");
            assert_eq!(h.data_points[0].exemplars.len(), 1);
            let ex = &h.data_points[0].exemplars[0];
            assert!(ex.trace_id.is_empty());
            assert!(ex.span_id.is_empty());
            assert_eq!(ex.time_unix_nano, 2013);
            assert_eq!(ex.value, Some(exemplar::Value::AsDouble(25.0)));
            assert_eq!(ex.filtered_attributes[0].key, "request.id");
        } else {
            panic!("expected Histogram");
        }

        if let Data::ExponentialHistogram(eh) =
            extract_metric(&exported, "ao.exp").data.as_ref().unwrap()
        {
            assert_eq!(eh.data_points.len(), 1);
            assert_eq!(eh.data_points[0].exemplars.len(), 1);
            let ex = &eh.data_points[0].exemplars[0];
            assert!(ex.trace_id.is_empty());
            assert!(ex.span_id.is_empty());
            assert_eq!(ex.time_unix_nano, 2014);
            assert_eq!(ex.value, Some(exemplar::Value::AsDouble(8.0)));
            assert_eq!(ex.filtered_attributes[0].key, "request.id");
        } else {
            panic!("expected ExponentialHistogram");
        }

        if let Data::Sum(s) = extract_metric(&exported, "ao.soa").data.as_ref().unwrap() {
            let dp_none = find_dp(&s.data_points, "soa_none");
            assert_eq!(dp_none.exemplars.len(), 1);
            assert!(dp_none.exemplars[0].trace_id.is_empty());
            assert!(dp_none.exemplars[0].span_id.is_empty());
            assert_eq!(dp_none.exemplars[0].value, Some(exemplar::Value::AsInt(11)));
            assert_eq!(dp_none.exemplars[0].filtered_attributes.len(), 1);

            let dp_unsampled = find_dp(&s.data_points, "soa_unsampled");
            assert_eq!(dp_unsampled.exemplars.len(), 1);
            assert_eq!(dp_unsampled.exemplars[0].trace_id, vec![0xF1; 16]);
            assert_eq!(dp_unsampled.exemplars[0].span_id, vec![0xE2; 8]);
            assert_eq!(
                dp_unsampled.exemplars[0].value,
                Some(exemplar::Value::AsInt(22))
            );
        } else {
            panic!("expected Sum for ao.soa");
        }

        // Verify next export cycle resets all traceless exemplars to empty.
        let cycle2 = storage.export_otlp(dict, 4000).unwrap();
        if let Data::Sum(s) = extract_metric(&cycle2, "ao.sum").data.as_ref().unwrap() {
            for dp in &s.data_points {
                assert!(dp.exemplars.is_empty());
            }
        }
    }

    #[test]
    fn exemplar_filter_trace_based_and_always_off_semantics_unchanged() {
        let sampled = SpanContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            flags: 0x01,
        };
        let unsampled = SpanContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            flags: 0x00,
        };
        let zero_sampled = SpanContext {
            trace_id: [0u8; 16],
            span_id: [0u8; 8],
            flags: 0x01,
        };

        assert_eq!(
            ExemplarFilter::TraceBased.filter(Some(sampled)),
            Some(ExemplarContext::WithSpan(sampled))
        );
        assert_eq!(ExemplarFilter::TraceBased.filter(Some(unsampled)), None);
        assert_eq!(ExemplarFilter::TraceBased.filter(Some(zero_sampled)), None);
        assert_eq!(ExemplarFilter::TraceBased.filter(None), None);

        assert_eq!(ExemplarFilter::AlwaysOff.filter(Some(sampled)), None);
        assert_eq!(ExemplarFilter::AlwaysOff.filter(Some(unsampled)), None);
        assert_eq!(ExemplarFilter::AlwaysOff.filter(None), None);

        assert_eq!(
            ExemplarFilter::AlwaysOn.filter(Some(sampled)),
            Some(ExemplarContext::WithSpan(sampled))
        );
        assert_eq!(
            ExemplarFilter::AlwaysOn.filter(Some(unsampled)),
            Some(ExemplarContext::WithSpan(unsampled))
        );
        assert_eq!(
            ExemplarFilter::AlwaysOn.filter(Some(zero_sampled)),
            Some(ExemplarContext::Traceless)
        );
        assert_eq!(
            ExemplarFilter::AlwaysOn.filter(None),
            Some(ExemplarContext::Traceless)
        );
    }

    #[test]
    fn async_observable_sum_omits_unobserved_series_and_preserves_cumulative_running_sum() {
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope_ref) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("series").unwrap();

        let m_async_cum = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: d.intern_string("async.cum.counter").unwrap(),
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: AggregationConfig::Sum { is_monotonic: true },
                is_async: true,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap();
        let m_async_delta = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: d.intern_string("async.delta.counter").unwrap(),
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Delta,
                aggregation: AggregationConfig::Sum { is_monotonic: true },
                is_async: true,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap();
        let m_sync_cum = register_metric(
            &writer,
            scope_ref,
            "sync.cum.counter",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        let record_series =
            |storage: &mut MetricStorage, metric_ref: u32, ts: u64, label: &str, delta: i64| {
                let mut buf = [0u8; 256];
                let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::String(label))];
                let n = encode_measurement(
                    &mut buf,
                    &MeasurementWrite {
                        metric_ref,
                        time_unix_nano: ts,
                        value: MetricValue::Int(delta),
                        no_recorded_value: false,
                        attr_set_ref: None,
                        span_context: None,
                        attrs: &attrs,
                    },
                )
                .unwrap();
                let view = decode_measurement(&buf[..n]).unwrap();
                storage.record_measurement_view(&view, dict);
            };

        let extract_sum_map = |exported: &ExportMetricsServiceRequest, name: &str| {
            let mut out = std::collections::BTreeMap::new();
            for rm in &exported.resource_metrics {
                for sm in &rm.scope_metrics {
                    for m in &sm.metrics {
                        if m.name == name
                            && let Some(Data::Sum(s)) = m.data.as_ref()
                        {
                            for dp in &s.data_points {
                                let label = dp
                                    .attributes
                                    .iter()
                                    .find(|kv| kv.key == "series")
                                    .and_then(|kv| kv.value.as_ref())
                                    .and_then(|v| match v.value.as_ref() {
                                        Some(ProtoValue::StringValue(s)) => Some(s.clone()),
                                        _ => None,
                                    })
                                    .unwrap_or_default();
                                let val = match dp.value {
                                    Some(number_data_point::Value::AsInt(i)) => i,
                                    other => panic!("unexpected value {other:?}"),
                                };
                                out.insert(label, val);
                            }
                        }
                    }
                }
            }
            out
        };

        // Cycle 1: both A (+10) and B (+20) observed.
        for m in [m_async_cum, m_async_delta, m_sync_cum] {
            record_series(&mut storage, m, 1_500, "A", 10);
            record_series(&mut storage, m, 1_500, "B", 20);
        }
        let exp1 = storage.export_otlp(dict, 2_000).unwrap();
        assert_eq!(
            extract_sum_map(&exp1, "async.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 10), ("B".into(), 20)])
        );
        assert_eq!(
            extract_sum_map(&exp1, "async.delta.counter"),
            std::collections::BTreeMap::from([("A".into(), 10), ("B".into(), 20)])
        );
        assert_eq!(
            extract_sum_map(&exp1, "sync.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 10), ("B".into(), 20)])
        );

        // Cycle 2: only A (+5) observed; B disappeared.
        for m in [m_async_cum, m_async_delta, m_sync_cum] {
            record_series(&mut storage, m, 2_500, "A", 5);
        }
        let exp2 = storage.export_otlp(dict, 3_000).unwrap();
        assert_eq!(
            extract_sum_map(&exp2, "async.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 15)]),
            "unobserved async Cumulative Sum series B must be omitted"
        );
        assert_eq!(
            extract_sum_map(&exp2, "async.delta.counter"),
            std::collections::BTreeMap::from([("A".into(), 5)]),
            "unobserved async Delta Sum series B must be omitted and pruned"
        );
        assert_eq!(
            extract_sum_map(&exp2, "sync.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 15), ("B".into(), 20)]),
            "sync Cumulative Sum must retain series B"
        );
        if let Some(MetricDispatchPlan::Single(t)) = storage.tables.get(&m_async_delta) {
            assert_eq!(
                t.series.len(),
                1,
                "idle Delta async Sum series must be pruned"
            );
        } else {
            panic!("expected single table for async.delta.counter");
        }

        // Cycle 3: A unchanged (SDK sends delta 0) and B reappears with cumulative 25 (SDK sends delta +5).
        for m in [m_async_cum, m_async_delta] {
            record_series(&mut storage, m, 3_500, "A", 0);
            record_series(&mut storage, m, 3_500, "B", 5);
        }
        let exp3 = storage.export_otlp(dict, 4_000).unwrap();
        assert_eq!(
            extract_sum_map(&exp3, "async.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 15), ("B".into(), 25)]),
            "reappearing async Cumulative Sum series B must preserve cumulative running sum (20 + 5 = 25)"
        );
        assert_eq!(
            extract_sum_map(&exp3, "async.delta.counter"),
            std::collections::BTreeMap::from([("A".into(), 0), ("B".into(), 5)])
        );

        // Cycle 4: zero observations on async instruments -> neither async metric emits data points;
        // sync Cumulative Sum still emits both A and B.
        let exp4 = storage.export_otlp(dict, 5_000).unwrap();
        assert!(extract_sum_map(&exp4, "async.cum.counter").is_empty());
        assert!(extract_sum_map(&exp4, "async.delta.counter").is_empty());
        assert_eq!(
            extract_sum_map(&exp4, "sync.cum.counter"),
            std::collections::BTreeMap::from([("A".into(), 15), ("B".into(), 20)])
        );
    }

    #[test]
    fn low_memory_views_and_cardinality_limits_discriminate_sync_vs_async_end_to_end() {
        use crate::config::parse_config_str;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope_ref) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("id").unwrap();

        let reg = |name: &str, agg: AggregationConfig, is_async: bool| {
            d.write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: d.intern_string(name).unwrap(),
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: agg,
                is_async,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap()
        };

        let m_sync_ctr = reg(
            "req.sync",
            AggregationConfig::Sum { is_monotonic: true },
            false,
        );
        let m_async_ctr = reg(
            "req.async",
            AggregationConfig::Sum { is_monotonic: true },
            true,
        );
        let m_sync_gauge = reg("mem.sync", AggregationConfig::Gauge, false);
        let m_async_gauge = reg("mem.async", AggregationConfig::Gauge, true);

        let cfg = parse_config_str(
            r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        cardinality_limits:
          default: 10
          counter: 2
          observable_counter: 4
          gauge: 2
          observable_gauge: 4
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            temporality_preference: low_memory
  views:
    - selector:
        instrument_type: counter
      stream:
        name: "view.sync.counter"
    - selector:
        instrument_type: observable_counter
      stream:
        name: "view.async.counter"
    - selector:
        instrument_type: gauge
      stream:
        name: "view.sync.gauge"
    - selector:
        instrument_type: observable_gauge
      stream:
        name: "view.async.gauge"
"#,
        )
        .unwrap();

        let dict = reader.dict();
        let mut storage = MetricStorage::with_policies(
            1_000,
            None,
            Arc::clone(&cfg.views),
            cfg.exemplar_filter,
            cfg.temporality_preference,
            cfg.default_histogram_aggregation,
            cfg.cardinality_limits,
            Arc::clone(&cfg.resource_merger),
        );

        // Record 4 distinct series into each of the 4 instruments.
        for i in 0..4 {
            let label = format!("s{i}");
            let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::String(&label))];
            for m in [m_sync_ctr, m_async_ctr, m_sync_gauge, m_async_gauge] {
                record_one(
                    &mut storage,
                    dict,
                    m,
                    2_000,
                    MetricValue::Int(1),
                    None,
                    None,
                    &attrs,
                );
            }
        }

        let exported = storage.export_otlp(dict, 3_000).unwrap();

        // Sync counter: renamed by `counter` View, Delta under LowMemory, limit=2 -> 2 regular + 1 overflow = 3.
        let sync_ctr = extract_metric(&exported, "view.sync.counter");
        let Data::Sum(s_sync) = sync_ctr.data.as_ref().unwrap() else {
            panic!("expected Sum for view.sync.counter");
        };
        assert_eq!(
            s_sync.aggregation_temporality,
            AggregationTemporality::Delta as i32
        );
        assert_eq!(s_sync.data_points.len(), 3);
        assert_eq!(
            s_sync
                .data_points
                .iter()
                .filter(|dp| sum_dp_is_overflow(dp))
                .count(),
            1
        );

        // Async ObservableCounter: renamed by `observable_counter` View, Cumulative under LowMemory, limit=4 -> all 4 regular, no overflow.
        let async_ctr = extract_metric(&exported, "view.async.counter");
        let Data::Sum(s_async) = async_ctr.data.as_ref().unwrap() else {
            panic!("expected Sum for view.async.counter");
        };
        assert_eq!(
            s_async.aggregation_temporality,
            AggregationTemporality::Cumulative as i32
        );
        assert_eq!(s_async.data_points.len(), 4);
        assert!(s_async.data_points.iter().all(|dp| !sum_dp_is_overflow(dp)));

        // Sync gauge: renamed by `gauge` View, limit=2 -> 2 regular + 1 overflow = 3.
        let sync_gauge = extract_metric(&exported, "view.sync.gauge");
        let Data::Gauge(g_sync) = sync_gauge.data.as_ref().unwrap() else {
            panic!("expected Gauge for view.sync.gauge");
        };
        assert_eq!(g_sync.data_points.len(), 3);
        assert_eq!(
            g_sync
                .data_points
                .iter()
                .filter(|dp| sum_dp_is_overflow(dp))
                .count(),
            1
        );

        // Async ObservableGauge: renamed by `observable_gauge` View, limit=4 -> all 4 regular, no overflow.
        let async_gauge = extract_metric(&exported, "view.async.gauge");
        let Data::Gauge(g_async) = async_gauge.data.as_ref().unwrap() else {
            panic!("expected Gauge for view.async.gauge");
        };
        assert_eq!(g_async.data_points.len(), 4);
        assert!(g_async.data_points.iter().all(|dp| !sum_dp_is_overflow(dp)));
    }

    fn sum_dp_is_overflow(dp: &NumberDataPoint) -> bool {
        dp.attributes.iter().any(|kv| {
            kv.key == "otel.metric.overflow"
                && matches!(
                    kv.value.as_ref().and_then(|v| v.value.as_ref()),
                    Some(opentelemetry_proto::tonic::common::v1::any_value::Value::BoolValue(true))
                )
        })
    }

    fn sum_dp_int_value(dp: &NumberDataPoint) -> i64 {
        match dp.value {
            Some(number_data_point::Value::AsInt(v)) => v,
            other => panic!("expected AsInt value, got {other:?}"),
        }
    }

    #[test]
    fn cardinality_limit_distinct_equals_limit_emits_no_overflow() {
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("id").unwrap();
        let m_inline = register_metric(
            &writer,
            scope,
            "card.inline.exact",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_aset = register_metric(
            &writer,
            scope,
            "card.aset.exact",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let asets: Vec<u32> = (0..3i64)
            .map(|i| {
                d.write_attribute_set(&AttributeSetEntry {
                    attributes: vec![OwnedTlvAttr {
                        key_ref: k_id as u64,
                        value: OwnedAnyValue::Int(i),
                    }],
                })
                .unwrap()
            })
            .collect();

        let dict = reader.dict();
        let mut storage = MetricStorage::with_limits(1_000, 16, 3);

        // Record exactly `limit` (3) distinct series via both inline and attr_set_ref paths,
        // plus repeat updates to existing series: NO overflow may occur (metrics/sdk.md:905-907).
        for round in 0..2 {
            for (i, &aset_ref) in asets.iter().enumerate() {
                let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(i as i64))];
                record_one(
                    &mut storage,
                    dict,
                    m_inline,
                    2_000 + round * 100 + i as u64,
                    MetricValue::Int(1),
                    None,
                    None,
                    &attrs,
                );
                record_one(
                    &mut storage,
                    dict,
                    m_aset,
                    2_000 + round * 100 + i as u64,
                    MetricValue::Int(1),
                    Some(aset_ref),
                    None,
                    &[],
                );
            }
        }

        let exported = storage.export_otlp(dict, 3_000).unwrap();
        for name in ["card.inline.exact", "card.aset.exact"] {
            let Data::Sum(sum) = extract_metric(&exported, name).data.as_ref().unwrap() else {
                panic!("expected Sum for {name}");
            };
            assert_eq!(
                sum.data_points.len(),
                3,
                "{name}: distinct == limit (3) must emit all 3 regular series"
            );
            assert!(
                sum.data_points.iter().all(|dp| !sum_dp_is_overflow(dp)),
                "{name}: distinct == limit must NOT emit otel.metric.overflow"
            );
            let total: i64 = sum.data_points.iter().map(sum_dp_int_value).sum();
            assert_eq!(
                total, 6,
                "{name}: all repeat measurements must be conserved"
            );
        }
    }

    #[test]
    fn cardinality_limit_distinct_equals_limit_plus_one_triggers_overflow_and_preserves_prior() {
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("id").unwrap();
        let m_inline = register_metric(
            &writer,
            scope,
            "card.inline.over",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_aset = register_metric(
            &writer,
            scope,
            "card.aset.over",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let asets: Vec<u32> = (0..5i64)
            .map(|i| {
                d.write_attribute_set(&AttributeSetEntry {
                    attributes: vec![OwnedTlvAttr {
                        key_ref: k_id as u64,
                        value: OwnedAnyValue::Int(i),
                    }],
                })
                .unwrap()
            })
            .collect();

        let dict = reader.dict();
        let mut storage = MetricStorage::with_limits(1_000, 16, 3);

        // Cycle 1: 3 distinct series (== limit) -> 3 regular, NO overflow.
        for (i, &aset_ref) in asets.iter().enumerate().take(3) {
            let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(i as i64))];
            record_one(
                &mut storage,
                dict,
                m_inline,
                2_000,
                MetricValue::Int(10),
                None,
                None,
                &attrs,
            );
            record_one(
                &mut storage,
                dict,
                m_aset,
                2_000,
                MetricValue::Int(10),
                Some(aset_ref),
                None,
                &[],
            );
        }
        let cycle1 = storage.export_otlp(dict, 2_500).unwrap();
        for name in ["card.inline.over", "card.aset.over"] {
            let Data::Sum(sum) = extract_metric(&cycle1, name).data.as_ref().unwrap() else {
                panic!("expected Sum");
            };
            assert_eq!(sum.data_points.len(), 3);
            assert!(sum.data_points.iter().all(|dp| !sum_dp_is_overflow(dp)));
        }

        // Cycle 2: (limit + 1)-th and (limit + 2)-th distinct series trigger overflow,
        // while updates to an already-observed series (id=1) still land in its regular slot.
        for i in [3usize, 4usize] {
            let attrs = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(i as i64))];
            record_one(
                &mut storage,
                dict,
                m_inline,
                3_000,
                MetricValue::Int(1),
                None,
                None,
                &attrs,
            );
            record_one(
                &mut storage,
                dict,
                m_aset,
                3_000,
                MetricValue::Int(1),
                Some(asets[i]),
                None,
                &[],
            );
        }
        let existing_attr = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(1))];
        record_one(
            &mut storage,
            dict,
            m_inline,
            3_100,
            MetricValue::Int(5),
            None,
            None,
            &existing_attr,
        );
        record_one(
            &mut storage,
            dict,
            m_aset,
            3_100,
            MetricValue::Int(5),
            Some(asets[1]),
            None,
            &[],
        );

        let cycle2 = storage.export_otlp(dict, 3_500).unwrap();
        for name in ["card.inline.over", "card.aset.over"] {
            let Data::Sum(sum) = extract_metric(&cycle2, name).data.as_ref().unwrap() else {
                panic!("expected Sum");
            };
            // 3 regular series (preserved from prior to overflow) + 1 overflow = 4 data points.
            assert_eq!(
                sum.data_points.len(),
                4,
                "{name}: expected 3 regular + 1 overflow"
            );
            let overflow_dps: Vec<_> = sum
                .data_points
                .iter()
                .filter(|dp| sum_dp_is_overflow(dp))
                .collect();
            assert_eq!(
                overflow_dps.len(),
                1,
                "{name}: expected exactly 1 overflow point"
            );
            assert_eq!(
                overflow_dps[0].attributes.len(),
                1,
                "{name}: overflow point must have ONLY otel.metric.overflow: true"
            );
            assert_eq!(sum_dp_int_value(overflow_dps[0]), 2, "{name}: u3+u4 = 2");

            let regular_sum: i64 = sum
                .data_points
                .iter()
                .filter(|dp| !sum_dp_is_overflow(dp))
                .map(sum_dp_int_value)
                .sum();
            assert_eq!(
                regular_sum, 35,
                "{name}: 10+15+10 = 35 across 3 regular series"
            );
        }
    }

    #[test]
    fn cardinality_limit_one_edge_cases() {
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let (_dir, writer, reader, scope) = make_test_env();
        let d = writer.dict();
        let k_id = d.intern_string("id").unwrap();
        let m_inline = register_metric(
            &writer,
            scope,
            "card.one.inline",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_aset = register_metric(
            &writer,
            scope,
            "card.one.aset",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let aset0 = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![OwnedTlvAttr {
                    key_ref: k_id as u64,
                    value: OwnedAnyValue::Int(0),
                }],
            })
            .unwrap();
        let aset1 = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![OwnedTlvAttr {
                    key_ref: k_id as u64,
                    value: OwnedAnyValue::Int(1),
                }],
            })
            .unwrap();

        let dict = reader.dict();
        let mut storage = MetricStorage::with_limits(1_000, 16, 1);

        // 1. limit == 1 with 1 distinct series (recorded twice): MUST keep regular series, NO overflow.
        let attr0 = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(0))];
        for ts in [2_000, 2_100] {
            record_one(
                &mut storage,
                dict,
                m_inline,
                ts,
                MetricValue::Int(3),
                None,
                None,
                &attr0,
            );
            record_one(
                &mut storage,
                dict,
                m_aset,
                ts,
                MetricValue::Int(3),
                Some(aset0),
                None,
                &[],
            );
        }

        let exported1 = storage.export_otlp(dict, 2_500).unwrap();
        for name in ["card.one.inline", "card.one.aset"] {
            let Data::Sum(sum) = extract_metric(&exported1, name).data.as_ref().unwrap() else {
                panic!("expected Sum");
            };
            assert_eq!(
                sum.data_points.len(),
                1,
                "{name}: limit=1 with 1 distinct series must emit 1 regular point"
            );
            assert!(
                !sum_dp_is_overflow(&sum.data_points[0]),
                "{name}: limit=1 with 1 distinct series MUST NOT overflow"
            );
            assert_eq!(sum.data_points[0].attributes.len(), 1);
            assert_eq!(sum.data_points[0].attributes[0].key, "id");
            assert_eq!(sum_dp_int_value(&sum.data_points[0]), 6);
        }

        // 2. limit == 1 with 2nd distinct series: preserves 1st regular series + routes 2nd to overflow.
        let attr1 = [TlvAttrRef::new(k_id as u64, AnyValueRef::Int(1))];
        record_one(
            &mut storage,
            dict,
            m_inline,
            3_000,
            MetricValue::Int(7),
            None,
            None,
            &attr1,
        );
        record_one(
            &mut storage,
            dict,
            m_aset,
            3_000,
            MetricValue::Int(7),
            Some(aset1),
            None,
            &[],
        );

        let exported2 = storage.export_otlp(dict, 3_500).unwrap();
        for name in ["card.one.inline", "card.one.aset"] {
            let Data::Sum(sum) = extract_metric(&exported2, name).data.as_ref().unwrap() else {
                panic!("expected Sum");
            };
            assert_eq!(
                sum.data_points.len(),
                2,
                "{name}: limit=1 with 2 distinct series must emit 1 regular + 1 overflow"
            );
            let reg = sum
                .data_points
                .iter()
                .find(|dp| !sum_dp_is_overflow(dp))
                .expect("expected preserved first regular series");
            assert_eq!(reg.attributes[0].key, "id");
            assert_eq!(sum_dp_int_value(reg), 6);

            let ovf = sum
                .data_points
                .iter()
                .find(|dp| sum_dp_is_overflow(dp))
                .expect("expected overflow series");
            assert_eq!(ovf.attributes.len(), 1);
            assert_eq!(sum_dp_int_value(ovf), 7);
        }
    }

    #[test]
    fn gauge_out_of_order_timestamps_keep_newest_value_and_offer_exemplars() {
        let (_dir, writer, reader, scope) = make_test_env();
        let m_int = register_metric(
            &writer,
            scope,
            "ooo.gauge.int",
            Temporality::Unspecified,
            AggregationConfig::Gauge,
        );
        let m_double = register_metric(
            &writer,
            scope,
            "ooo.gauge.double",
            Temporality::Unspecified,
            AggregationConfig::Gauge,
        );
        let m_zero = register_metric(
            &writer,
            scope,
            "ooo.gauge.zero_ts",
            Temporality::Unspecified,
            AggregationConfig::Gauge,
        );
        let m_delta = register_metric(
            &writer,
            scope,
            "ooo.gauge.delta",
            Temporality::Delta,
            AggregationConfig::Gauge,
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        let sc1 = SpanContext {
            trace_id: [1u8; 16],
            span_id: [0x11u8; 8],
            flags: 0x01,
        };
        let sc2 = SpanContext {
            trace_id: [2u8; 16],
            span_id: [0x22u8; 8],
            flags: 0x01,
        };

        // 1. Newer ts=2000, val=20 arrives first (e.g. SPSC), then older ts=1000, val=10 (MPSC):
        // must keep val=20, ts=2000, while still offering the older sample's exemplar!
        record_one(
            &mut storage,
            dict,
            m_int,
            2_000,
            MetricValue::Int(20),
            None,
            Some(sc1),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_int,
            1_000,
            MetricValue::Int(10),
            None,
            Some(sc2),
            &[],
        );

        let exported1 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(g1) = extract_metric(&exported1, "ooo.gauge.int")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(g1.data_points.len(), 1);
        assert_eq!(
            g1.data_points[0].value,
            Some(number_data_point::Value::AsInt(20))
        );
        assert_eq!(g1.data_points[0].time_unix_nano, 2_000);
        assert_eq!(
            g1.data_points[0].exemplars.len(),
            2,
            "older out-of-order gauge sample must still be offered to exemplar reservoir"
        );

        // 2. Equal ts=2000, val=25 must update (last-write-wins).
        record_val(&mut storage, dict, m_int, 2_000, MetricValue::Int(25));
        let exported2 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(g2) = extract_metric(&exported2, "ooo.gauge.int")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(
            g2.data_points[0].value,
            Some(number_data_point::Value::AsInt(25))
        );
        assert_eq!(g2.data_points[0].time_unix_nano, 2_000);

        // 3. Newer ts=3000, val=30 must update to 30, ts=3000.
        record_val(&mut storage, dict, m_int, 3_000, MetricValue::Int(30));
        let exported3 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(g3) = extract_metric(&exported3, "ooo.gauge.int")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(
            g3.data_points[0].value,
            Some(number_data_point::Value::AsInt(30))
        );
        assert_eq!(g3.data_points[0].time_unix_nano, 3_000);

        // 4. Double gauge out-of-order + NaN ignored.
        record_val(
            &mut storage,
            dict,
            m_double,
            4_000,
            MetricValue::Double(17.25),
        );
        record_val(
            &mut storage,
            dict,
            m_double,
            3_500,
            MetricValue::Double(99.0),
        );
        record_val(
            &mut storage,
            dict,
            m_double,
            5_000,
            MetricValue::Double(f64::NAN),
        );
        let exported4 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(gd) = extract_metric(&exported4, "ooo.gauge.double")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(
            gd.data_points[0].value,
            Some(number_data_point::Value::AsDouble(17.25))
        );
        assert_eq!(gd.data_points[0].time_unix_nano, 4_000);

        // 5. Legacy zero-timestamp fallback: ts=0 updates last_value even after timestamped samples
        // without regressing the recorded timestamp back to 0.
        record_val(&mut storage, dict, m_zero, 0, MetricValue::Int(1));
        record_val(&mut storage, dict, m_zero, 0, MetricValue::Int(2));
        record_val(&mut storage, dict, m_zero, 2_500, MetricValue::Int(3));
        record_val(&mut storage, dict, m_zero, 0, MetricValue::Int(4));
        let exported5 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(gz) = extract_metric(&exported5, "ooo.gauge.zero_ts")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(
            gz.data_points[0].value,
            Some(number_data_point::Value::AsInt(4))
        );
        assert_eq!(gz.data_points[0].time_unix_nano, 2_500);

        // 6. Delta gauge reset clears previous cycle timestamp so next cycle starts fresh.
        record_val(&mut storage, dict, m_delta, 9_000, MetricValue::Int(100));
        let _ = storage.export_otlp(dict, 1_500).unwrap();
        record_val(&mut storage, dict, m_delta, 5_000, MetricValue::Int(42));
        let exported6 = storage.export_otlp(dict, 1_500).unwrap();
        let Data::Gauge(gdelta) = extract_metric(&exported6, "ooo.gauge.delta")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Gauge");
        };
        assert_eq!(
            gdelta.data_points[0].value,
            Some(number_data_point::Value::AsInt(42))
        );
        assert_eq!(gdelta.data_points[0].time_unix_nano, 5_000);
    }

    #[test]
    fn sum_and_histograms_keep_monotonic_last_time_under_out_of_order_samples() {
        let (_dir, writer, reader, scope) = make_test_env();
        let m_sum = register_metric(
            &writer,
            scope,
            "ooo.sum",
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        );
        let m_hist = register_metric(
            &writer,
            scope,
            "ooo.explicit_hist",
            Temporality::Cumulative,
            AggregationConfig::ExplicitHistogram {
                boundaries: vec![10.0, 50.0],
                no_min_max: false,
            },
        );
        let m_exp = register_metric(
            &writer,
            scope,
            "ooo.exp_hist",
            Temporality::Cumulative,
            AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 20,
                max_scale: 4,
                zero_threshold: 0.0,
            },
        );
        let m_summary = register_metric(
            &writer,
            scope,
            "ooo.summary",
            Temporality::Cumulative,
            AggregationConfig::Summary {
                quantiles: vec![0.5, 0.99],
            },
        );

        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        let sc_new = SpanContext {
            trace_id: [0xAA; 16],
            span_id: [0xA1; 8],
            flags: 0x01,
        };
        let sc_old = SpanContext {
            trace_id: [0xBB; 16],
            span_id: [0xB1; 8],
            flags: 0x01,
        };

        // Feed newer ts=5000 first, then older ts=2000 second across every aggregation kind.
        record_val(&mut storage, dict, m_sum, 5_000, MetricValue::Int(7));
        record_val(&mut storage, dict, m_sum, 2_000, MetricValue::Int(3));

        record_one(
            &mut storage,
            dict,
            m_hist,
            5_000,
            MetricValue::Double(25.0),
            None,
            Some(sc_new),
            &[],
        );
        record_one(
            &mut storage,
            dict,
            m_hist,
            2_000,
            MetricValue::Double(20.0),
            None,
            Some(sc_old),
            &[],
        );

        record_val(&mut storage, dict, m_exp, 5_000, MetricValue::Double(4.0));
        record_val(&mut storage, dict, m_exp, 2_000, MetricValue::Double(2.0));

        record_val(
            &mut storage,
            dict,
            m_summary,
            5_000,
            MetricValue::Double(10.0),
        );
        record_val(
            &mut storage,
            dict,
            m_summary,
            2_000,
            MetricValue::Double(5.0),
        );

        // Export with export_time_ns=3000 (< 5000) so `(*last_time_unix_nano).max(effective_export_ns)`
        // directly exposes whether `last_time_unix_nano` stayed at 5000 or regressed to 2000.
        let exported = storage.export_otlp(dict, 3_000).unwrap();

        let Data::Sum(sum) = extract_metric(&exported, "ooo.sum").data.as_ref().unwrap() else {
            panic!("expected Sum");
        };
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(10))
        );
        assert_eq!(sum.data_points[0].time_unix_nano, 5_000);

        let Data::Histogram(hist) = extract_metric(&exported, "ooo.explicit_hist")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected ExplicitHistogram");
        };
        assert_eq!(hist.data_points[0].count, 2);
        assert_eq!(hist.data_points[0].time_unix_nano, 5_000);
        assert_eq!(hist.data_points[0].exemplars.len(), 1);
        assert_eq!(
            hist.data_points[0].exemplars[0].time_unix_nano, 5_000,
            "older out-of-order histogram sample must not overwrite newer bucket exemplar"
        );
        assert_eq!(hist.data_points[0].exemplars[0].trace_id, sc_new.trace_id);

        let Data::ExponentialHistogram(exp) = extract_metric(&exported, "ooo.exp_hist")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected ExponentialHistogram");
        };
        assert_eq!(exp.data_points[0].count, 2);
        assert_eq!(exp.data_points[0].time_unix_nano, 5_000);

        let Data::Summary(summary) = extract_metric(&exported, "ooo.summary")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Summary");
        };
        assert_eq!(summary.data_points[0].count, 2);
        assert_eq!(summary.data_points[0].time_unix_nano, 5_000);
    }

    #[test]
    fn defensive_guard_drops_empty_metric_attr_keys_on_inline_and_attr_set() {
        use otlp_mmap_core::dict_codec::AttributeSetEntry;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};

        let dir = tempdir().unwrap();
        let path = dir.path().join("metrics_empty_key.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();

        let k_valid = d.intern_string("valid.key").unwrap();
        let m_name = d.intern_string("guarded.sum").unwrap();
        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: m_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let metric_ref = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: m_name,
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: AggregationConfig::Sum { is_monotonic: true },
                is_async: false,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![
                    OwnedTlvAttr {
                        key_ref: 0,
                        value: OwnedAnyValue::String("drop-meta".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k_valid as u64,
                        value: OwnedAnyValue::String(String::new()),
                    },
                ],
            })
            .unwrap();
        let aset_ref = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![
                    OwnedTlvAttr {
                        key_ref: 0,
                        value: OwnedAnyValue::String("drop-aset".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k_valid as u64,
                        value: OwnedAnyValue::String(String::new()),
                    },
                ],
            })
            .unwrap();

        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        // 1. AttributeSet with key_ref=0 + valid key -> merges with inline sample having same valid key!
        record_one(
            &mut storage,
            dict,
            metric_ref,
            2_000,
            MetricValue::Int(4),
            Some(aset_ref),
            None,
            &[],
        );
        let inline_mixed = [
            TlvAttrRef::new(0, AnyValueRef::String("drop-inline")),
            TlvAttrRef::new(k_valid as u64, AnyValueRef::String("")),
        ];
        record_one(
            &mut storage,
            dict,
            metric_ref,
            3_000,
            MetricValue::Int(6),
            None,
            None,
            &inline_mixed,
        );

        let exported = storage.export_otlp(dict, 4_000).unwrap();
        let m = extract_metric(&exported, "guarded.sum");
        assert_eq!(m.metadata.len(), 1);
        assert_eq!(m.metadata[0].key, "valid.key");

        let Data::Sum(sum) = m.data.as_ref().unwrap() else {
            panic!("expected Sum");
        };
        assert_eq!(
            sum.data_points.len(),
            1,
            "attr_set and inline series must coalesce after dropping empty key"
        );
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(10))
        );
        assert_eq!(sum.data_points[0].attributes.len(), 1);
        assert_eq!(sum.data_points[0].attributes[0].key, "valid.key");
        assert_eq!(
            sum.data_points[0].attributes[0]
                .value
                .as_ref()
                .and_then(|v| v.value.as_ref()),
            Some(&ProtoValue::StringValue(String::new()))
        );
    }

    #[test]
    fn attribute_set_duplicate_keys_dedup_last_write_wins_and_merge_with_inline() {
        use otlp_mmap_core::codec01::{MeasurementWrite, decode_measurement, encode_measurement};
        use otlp_mmap_core::dict_codec::{AttributeSetEntry, ResourceEntry, ScopeEntry};
        use otlp_mmap_core::file::{MmapReader, MmapWriter};
        use otlp_mmap_core::layout::FileConfig;
        use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let path = dir.path().join("aset_dedup.otlp");
        let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
        let d = writer.dict();

        let res_ref = d
            .write_resource(&ResourceEntry {
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
                entity_refs: vec![],
            })
            .unwrap();
        let scope_name = d.intern_string("dedup.meter").unwrap();
        let scope_ref = d
            .write_scope(&ScopeEntry {
                resource_ref: res_ref,
                name_ref: scope_name,
                version_ref: 0,
                schema_url_ref: 0,
                dropped_attributes_count: 0,
                attributes: vec![],
            })
            .unwrap();
        let m_name = d.intern_string("dedup.counter").unwrap();
        let m_ref = d
            .write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref: m_name,
                description_ref: 0,
                unit_ref: 0,
                start_time_unix_nano: 0,
                temporality: Temporality::Cumulative,
                aggregation: AggregationConfig::Sum { is_monotonic: true },
                is_async: false,
                allowed_attr_key_refs: vec![],
                metadata_attrs: vec![],
            })
            .unwrap();
        let k1 = d.intern_string("env").unwrap();
        let k2 = d.intern_string("region").unwrap();

        // AttributeSet with duplicate `env` key: last-write-wins => env="prod", region="us-east"
        let aset_dup = d
            .write_attribute_set(&AttributeSetEntry {
                attributes: vec![
                    OwnedTlvAttr {
                        key_ref: k1 as u64,
                        value: OwnedAnyValue::String("staging".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k2 as u64,
                        value: OwnedAnyValue::String("us-east".into()),
                    },
                    OwnedTlvAttr {
                        key_ref: k1 as u64,
                        value: OwnedAnyValue::String("prod".into()),
                    },
                ],
            })
            .unwrap();

        let reader = MmapReader::open(&path).unwrap();
        let dict = reader.dict();
        let mut storage = MetricStorage::new(1_000);

        // 1. Record via duplicate-key AttributeSet (+10)
        let mut buf = [0u8; 256];
        let n1 = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_ref,
                time_unix_nano: 2_000,
                value: MetricValue::Int(10),
                no_recorded_value: false,
                attr_set_ref: Some(aset_dup),
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n1]).unwrap(), dict);

        // 2. Record via deduplicated inline attrs (+5) -> MUST merge into the exact same series!
        let inline = [
            TlvAttrRef::new(k2 as u64, AnyValueRef::String("us-east")),
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("ignored")),
            TlvAttrRef::new(k1 as u64, AnyValueRef::String("prod")),
        ];
        let n2 = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_ref,
                time_unix_nano: 3_000,
                value: MetricValue::Int(5),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &inline,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n2]).unwrap(), dict);

        assert_eq!(storage.series_count(), 1);
        let exported = storage.export_otlp(dict, 4_000).unwrap();
        let Data::Sum(sum) = extract_metric(&exported, "dedup.counter")
            .data
            .as_ref()
            .unwrap()
        else {
            panic!("expected Sum");
        };
        assert_eq!(sum.data_points.len(), 1);
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(15))
        );
        assert_eq!(sum.data_points[0].attributes.len(), 2);
        let attr_map: std::collections::HashMap<&str, Option<&ProtoValue>> = sum.data_points[0]
            .attributes
            .iter()
            .map(|kv| {
                (
                    kv.key.as_str(),
                    kv.value.as_ref().and_then(|v| v.value.as_ref()),
                )
            })
            .collect();
        assert_eq!(
            attr_map.get("env"),
            Some(&Some(&ProtoValue::StringValue("prod".into())))
        );
        assert_eq!(
            attr_map.get("region"),
            Some(&Some(&ProtoValue::StringValue("us-east".into())))
        );
    }
}
