//! Explicit Bucket Histogram Aggregation.

use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    metrics::v1::{Exemplar, Histogram, HistogramDataPoint},
};

use super::{build_exemplar, is_delta_temporality, normalize_temporality};

/// Default OpenTelemetry explicit bucket histogram boundaries.
pub const DEFAULT_BUCKET_BOUNDARIES: &[f64] = &[
    0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0,
    10000.0,
];

/// Configuration for an explicit bucket histogram.
#[derive(Debug, Clone)]
pub struct HistogramConfig {
    pub bucket_boundaries: Vec<f64>,
    pub aggregation_temporality: i32,
    pub no_min_max: bool,
}

impl HistogramConfig {
    pub fn new(
        mut bucket_boundaries: Vec<f64>,
        aggregation_temporality: i32,
        no_min_max: bool,
    ) -> Self {
        if bucket_boundaries.is_empty() {
            bucket_boundaries = DEFAULT_BUCKET_BOUNDARIES.to_vec();
        } else {
            // Ensure boundaries are finite and sorted in ascending order.
            bucket_boundaries.retain(|b| b.is_finite());
            bucket_boundaries.sort_by(|a, b| a.total_cmp(b));
            bucket_boundaries.dedup();
        }
        Self {
            bucket_boundaries,
            aggregation_temporality: normalize_temporality(aggregation_temporality),
            no_min_max,
        }
    }
}

impl super::AggregationConfig for HistogramConfig {
    fn new_aggregation(&self) -> Box<dyn super::Aggregation> {
        let num_buckets = self.bucket_boundaries.len() + 1;
        Box::new(HistogramAggregation {
            bucket_boundaries: self.bucket_boundaries.clone(),
            bucket_counts: vec![0; num_buckets],
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            no_min_max: self.no_min_max,
            is_delta: is_delta_temporality(self.aggregation_temporality),
            bucket_exemplars: vec![None; num_buckets],
            explicit_start_time: None,
            flags: 0,
        })
    }

    fn new_collection_data(&self) -> Option<opentelemetry_proto::tonic::metrics::v1::metric::Data> {
        Some(
            opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(Histogram {
                data_points: Vec::new(),
                aggregation_temporality: self.aggregation_temporality,
            }),
        )
    }

    fn is_delta(&self) -> bool {
        is_delta_temporality(self.aggregation_temporality)
    }
}

struct HistogramAggregation {
    bucket_boundaries: Vec<f64>,
    bucket_counts: Vec<u64>,
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    no_min_max: bool,
    is_delta: bool,
    /// One exemplar slot per explicit bucket (aligned histogram exemplar reservoir).
    bucket_exemplars: Vec<Option<Exemplar>>,
    explicit_start_time: Option<u64>,
    flags: u32,
}

impl HistogramAggregation {
    fn bucket_index(&self, value: f64) -> usize {
        // Explicit bounds are inclusive upper bounds: (-inf, b[0]], (b[0], b[1]], ..., (b[n-1], +inf).
        self.bucket_boundaries.partition_point(|&b| b < value)
    }

    fn reset(&mut self) {
        self.count = 0;
        self.sum = 0.0;
        self.min = f64::INFINITY;
        self.max = f64::NEG_INFINITY;
        self.bucket_counts.fill(0);
        self.bucket_exemplars.fill(None);
        self.explicit_start_time = None;
        self.flags = 0;
    }
}

impl super::Aggregation for HistogramAggregation {
    fn join(
        &mut self,
        m: otlp_mmap_protocol::Measurement,
        filtered_attributes: Vec<KeyValue>,
    ) -> Result<(), crate::Error> {
        let Some(val) = m.value else {
            return Ok(());
        };
        let v = match val {
            otlp_mmap_protocol::measurement::Value::AsLong(lv) => lv as f64,
            otlp_mmap_protocol::measurement::Value::AsDouble(dv) => dv,
        };
        if v.is_nan() {
            return Ok(());
        }

        if m.start_time_unix_nano != 0 && self.explicit_start_time.is_none() {
            self.explicit_start_time = Some(m.start_time_unix_nano);
        }
        if m.flags != 0 {
            self.flags |= m.flags;
        }

        self.count += 1;
        self.sum += v;
        if !self.no_min_max {
            if v < self.min {
                self.min = v;
            }
            if v > self.max {
                self.max = v;
            }
        }

        let idx = self.bucket_index(v);
        self.bucket_counts[idx] += 1;

        if let Some(exemplar) = build_exemplar(&m, filtered_attributes) {
            self.bucket_exemplars[idx] = Some(exemplar);
        }

        Ok(())
    }

    fn collect(
        &mut self,
        id: &crate::metric::timeseries_id::TimeSeriesIdentity,
        ctx: &crate::metric::CollectionContext,
        cell: &mut opentelemetry_proto::tonic::metrics::v1::metric::Data,
    ) {
        if self.count == 0 {
            return;
        }
        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h) = cell {
            let exemplars: Vec<Exemplar> = self
                .bucket_exemplars
                .iter_mut()
                .filter_map(|slot| slot.take())
                .collect();
            let start_time_unix_nano = self
                .explicit_start_time
                .unwrap_or_else(|| ctx.start_unix_nano_for(self.is_delta));
            let (min, max) = if self.no_min_max {
                (None, None)
            } else {
                (Some(self.min), Some(self.max))
            };
            h.data_points.push(HistogramDataPoint {
                attributes: id.to_otlp_attributes(),
                start_time_unix_nano,
                time_unix_nano: ctx.current_unix_nano(),
                count: self.count,
                sum: Some(self.sum),
                bucket_counts: self.bucket_counts.clone(),
                explicit_bounds: self.bucket_boundaries.clone(),
                exemplars,
                flags: self.flags,
                min,
                max,
            });
            if self.is_delta {
                self.reset();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric::CollectionContext;
    use crate::metric::aggregation::AggregationConfig;
    use crate::metric::timeseries_id::TimeSeriesIdentity;
    use opentelemetry_proto::tonic::metrics::v1::{AggregationTemporality, exemplar};
    use otlp_mmap_protocol::{Measurement, SpanContext, measurement::Value};

    fn make_measurement(val: Value) -> Measurement {
        Measurement {
            metric_ref: 1,
            time_unix_nano: 150,
            value: Some(val),
            ..Default::default()
        }
    }

    #[test]
    fn test_explicit_histogram_cumulative_and_boundaries() {
        let config = HistogramConfig::new(
            vec![0.0, 5.0, 10.0],
            AggregationTemporality::Cumulative as i32,
            false,
        );
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        // -1.0 -> bucket 0 (-inf, 0]
        //  0.0 -> bucket 0 (-inf, 0]
        //  5.0 -> bucket 1 (0, 5]
        //  7.5 -> bucket 2 (5, 10]
        // 15.0 -> bucket 3 (10, +inf)
        for v in [-1.0, 0.0, 5.0, 7.5, 15.0] {
            agg.join(make_measurement(Value::AsDouble(v)), vec![])
                .expect("join failed");
        }

        let ctx1 = CollectionContext::with_delta_start(100, 100, 200);
        let mut data1 = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx1, &mut data1);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h1) = data1 else {
            panic!("Expected Histogram data");
        };
        assert_eq!(
            h1.aggregation_temporality,
            AggregationTemporality::Cumulative as i32
        );
        assert_eq!(h1.data_points.len(), 1);
        let dp = &h1.data_points[0];
        assert_eq!(dp.start_time_unix_nano, 100);
        assert_eq!(dp.time_unix_nano, 200);
        assert_eq!(dp.count, 5);
        assert_eq!(dp.sum, Some(26.5));
        assert_eq!(dp.min, Some(-1.0));
        assert_eq!(dp.max, Some(15.0));
        assert_eq!(dp.explicit_bounds, vec![0.0, 5.0, 10.0]);
        assert_eq!(dp.bucket_counts, vec![2, 1, 1, 1]);

        // Cumulative retains state on second collect
        agg.join(make_measurement(Value::AsLong(10)), vec![])
            .expect("join failed");
        let ctx2 = CollectionContext::with_delta_start(100, 200, 300);
        let mut data2 = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx2, &mut data2);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h2) = data2 else {
            panic!("Expected Histogram data");
        };
        let dp2 = &h2.data_points[0];
        assert_eq!(dp2.start_time_unix_nano, 100);
        assert_eq!(dp2.time_unix_nano, 300);
        assert_eq!(dp2.count, 6);
        assert_eq!(dp2.sum, Some(36.5));
        assert_eq!(dp2.bucket_counts, vec![2, 1, 2, 1]);
    }

    #[test]
    fn test_explicit_histogram_delta_reset_and_no_min_max() {
        let config =
            HistogramConfig::new(vec![10.0, 20.0], AggregationTemporality::Delta as i32, true);
        assert!(config.is_delta());
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        agg.join(make_measurement(Value::AsDouble(5.0)), vec![])
            .expect("join failed");
        agg.join(make_measurement(Value::AsDouble(25.0)), vec![])
            .expect("join failed");

        let ctx1 = CollectionContext::with_delta_start(100, 100, 200);
        let mut data1 = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx1, &mut data1);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h1) = data1 else {
            panic!("Expected Histogram");
        };
        assert_eq!(
            h1.aggregation_temporality,
            AggregationTemporality::Delta as i32
        );
        assert_eq!(h1.data_points.len(), 1);
        let dp1 = &h1.data_points[0];
        assert_eq!(dp1.count, 2);
        assert_eq!(dp1.sum, Some(30.0));
        assert_eq!(dp1.min, None);
        assert_eq!(dp1.max, None);
        assert_eq!(dp1.bucket_counts, vec![1, 0, 1]);

        // Collecting again with no new measurements should emit 0 data points
        let ctx2 = CollectionContext::with_delta_start(100, 200, 300);
        let mut data2 = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx2, &mut data2);
        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h2) = data2 else {
            panic!("Expected Histogram");
        };
        assert!(h2.data_points.is_empty());

        // New measurement starts fresh with delta_start_unix_nano
        agg.join(make_measurement(Value::AsDouble(15.0)), vec![])
            .expect("join failed");
        let ctx3 = CollectionContext::with_delta_start(100, 300, 400);
        let mut data3 = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx3, &mut data3);
        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h3) = data3 else {
            panic!("Expected Histogram");
        };
        assert_eq!(h3.data_points.len(), 1);
        let dp3 = &h3.data_points[0];
        assert_eq!(dp3.start_time_unix_nano, 300);
        assert_eq!(dp3.time_unix_nano, 400);
        assert_eq!(dp3.count, 1);
        assert_eq!(dp3.sum, Some(15.0));
        assert_eq!(dp3.bucket_counts, vec![0, 1, 0]);
    }

    #[test]
    fn test_explicit_histogram_default_boundaries_and_exemplars() {
        let config = HistogramConfig::new(vec![], AggregationTemporality::Cumulative as i32, false);
        assert_eq!(config.bucket_boundaries, DEFAULT_BUCKET_BOUNDARIES);

        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);
        let filtered = vec![KeyValue {
            key: "extra".to_owned(),
            value: None,
            ..Default::default()
        }];
        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 1234,
                value: Some(Value::AsLong(42)),
                span_context: Some(SpanContext {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    flags: 1,
                }),
                ..Default::default()
            },
            filtered.clone(),
        )
        .expect("join failed");

        let ctx = CollectionContext::new(100, 200);
        let mut data = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx, &mut data);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(h) = data else {
            panic!("Expected Histogram");
        };
        let dp = &h.data_points[0];
        assert_eq!(dp.exemplars.len(), 1);
        assert_eq!(dp.exemplars[0].time_unix_nano, 1234);
        assert_eq!(dp.exemplars[0].trace_id, vec![1; 16]);
        assert_eq!(dp.exemplars[0].span_id, vec![2; 8]);
        assert_eq!(dp.exemplars[0].value, Some(exemplar::Value::AsInt(42)));
        assert_eq!(dp.exemplars[0].filtered_attributes, filtered);
    }
}
