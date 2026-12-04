//! Aggregation extraction for metric SDK implementation.

mod exp_hist;
mod gauge;
mod histogram;
mod no_aggregation;
mod sum;
mod summary;

use gauge::GaugeAggregationConfig;
use histogram::HistogramConfig;
use no_aggregation::NoAggregationConfig;
use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    metrics::v1::{AggregationTemporality, Exemplar, exemplar},
};
use otlp_mmap_protocol::Measurement;
use sum::SumConfig;
use summary::SummaryConfig;

use crate::{
    Error,
    metric::{CollectionContext, timeseries_id::TimeSeriesIdentity},
};

/// Returns true if the given aggregation temporality integer represents `DELTA`.
pub(crate) fn is_delta_temporality(temporality: i32) -> bool {
    temporality == AggregationTemporality::Delta as i32
}

/// Normalizes an aggregation temporality value, defaulting `UNSPECIFIED` (0) to `CUMULATIVE`.
pub(crate) fn normalize_temporality(temporality: i32) -> i32 {
    if is_delta_temporality(temporality) {
        AggregationTemporality::Delta as i32
    } else {
        AggregationTemporality::Cumulative as i32
    }
}

/// Builds an OTLP [`Exemplar`] from a measurement if it carries a valid `SpanContext`
/// (non-empty `trace_id` and `span_id`).
pub(crate) fn build_exemplar(
    m: &Measurement,
    filtered_attributes: Vec<KeyValue>,
) -> Option<Exemplar> {
    let ctx = m.span_context.as_ref()?;
    if ctx.trace_id.is_empty() || ctx.span_id.is_empty() {
        return None;
    }
    let value = m.value.map(|v| match v {
        otlp_mmap_protocol::measurement::Value::AsLong(lv) => exemplar::Value::AsInt(lv),
        otlp_mmap_protocol::measurement::Value::AsDouble(dv) => exemplar::Value::AsDouble(dv),
    });
    Some(Exemplar {
        filtered_attributes,
        time_unix_nano: m.time_unix_nano,
        span_id: ctx.span_id.clone(),
        trace_id: ctx.trace_id.clone(),
        value,
    })
}

/// Converts from an SDK mmap metric configuration to an aggregation.
pub fn convert_sdk_mmap_config(
    config: Option<otlp_mmap_protocol::metric_ref::Aggregation>,
) -> Box<dyn AggregationConfig> {
    match config {
        Some(otlp_mmap_protocol::metric_ref::Aggregation::Gauge(_)) => {
            Box::new(GaugeAggregationConfig {})
        }
        Some(otlp_mmap_protocol::metric_ref::Aggregation::Sum(sum)) => Box::new(SumConfig {
            is_monotonic: sum.is_monotonic,
            aggregation_temporality: normalize_temporality(sum.aggregation_temporality),
        }),
        Some(otlp_mmap_protocol::metric_ref::Aggregation::Histogram(hist)) => {
            Box::new(HistogramConfig::new(
                hist.bucket_boundaries,
                normalize_temporality(hist.aggregation_temporality),
                hist.no_min_max,
            ))
        }
        Some(otlp_mmap_protocol::metric_ref::Aggregation::ExpHist(ehist)) => {
            let max_size = if ehist.max_buckets > 0 {
                ehist.max_buckets.min(i32::MAX as i64) as i32
            } else {
                exp_hist::DEFAULT_MAX_BUCKETS
            };
            let max_scale = if ehist.max_scale == 0 && ehist.max_buckets == 0 {
                exp_hist::EXPO_MAX_SCALE
            } else {
                ehist.max_scale.clamp(
                    exp_hist::EXPO_MIN_SCALE as i64,
                    exp_hist::EXPO_MAX_SCALE as i64,
                ) as i8
            };
            Box::new(exp_hist::BucketConfig {
                max_size,
                max_scale,
                aggregation_temporality: normalize_temporality(ehist.aggregation_temporality),
                zero_threshold: if ehist.zero_threshold.is_finite() && ehist.zero_threshold > 0.0 {
                    ehist.zero_threshold
                } else {
                    0.0
                },
                no_min_max: ehist.no_min_max,
            })
        }
        Some(otlp_mmap_protocol::metric_ref::Aggregation::Summary(summary)) => {
            Box::new(SummaryConfig::new(summary.quantiles))
        }
        None => Box::new(NoAggregationConfig {}),
    }
}

/// An implementation of aggregation views for metrics.
///
/// This needs to be able to:
/// - Allocate new storage for newly discovered timeseries.
/// - Allocate new storage on collection, for recording current
///   aggregated values.
pub trait AggregationConfig: Send + Sync {
    /// Allocates a new per-timeseries aggregation cell.
    fn new_aggregation(&self) -> Box<dyn Aggregation>;

    /// Constructs a new data container we can use to fill out timeseries.
    /// Returning `None` means this aggregation does not return values.
    fn new_collection_data(&self) -> Option<opentelemetry_proto::tonic::metrics::v1::metric::Data>;

    /// Returns `true` if this aggregation uses `DELTA` temporality.
    fn is_delta(&self) -> bool {
        false
    }
}

/// Storage which performs aggregation for a single metric timeseries.
pub trait Aggregation: Send {
    /// Joins the incoming measurement into the current aggregation.
    ///
    /// `filtered_attributes` contains any attributes excluded by instrument advice
    /// (`allowed_attribute_keys`) so they can be recorded on exemplars.
    fn join(&mut self, m: Measurement, filtered_attributes: Vec<KeyValue>) -> Result<(), Error>;

    /// Collects the current value into the given OTLP structure.
    ///
    /// For `DELTA` temporality aggregations, this resets the internal state for the
    /// next collection interval. Exemplars are drained on every collection.
    fn collect(
        &mut self,
        id: &TimeSeriesIdentity,
        ctx: &CollectionContext,
        cell: &mut opentelemetry_proto::tonic::metrics::v1::metric::Data,
    );
}
