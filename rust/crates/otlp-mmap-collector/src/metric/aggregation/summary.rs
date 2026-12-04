//! Summary Aggregation (cumulative count, sum, and configured quantiles).

use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    metrics::v1::{Summary, SummaryDataPoint, summary_data_point::ValueAtQuantile},
};

/// Maximum number of samples retained per summary timeseries for quantile calculation.
const MAX_SUMMARY_SAMPLES: usize = 10_000;

/// Configuration for a Summary metric.
#[derive(Debug, Clone)]
pub struct SummaryConfig {
    /// Quantiles in [0.0, 1.0] to report on each collected data point.
    pub quantiles: Vec<f64>,
}

impl SummaryConfig {
    pub fn new(quantiles: Vec<f64>) -> Self {
        let mut cleaned: Vec<f64> = quantiles
            .into_iter()
            .filter(|q| q.is_finite() && (0.0..=1.0).contains(q))
            .collect();
        cleaned.sort_by(|a, b| a.total_cmp(b));
        cleaned.dedup();
        Self { quantiles: cleaned }
    }
}

impl super::AggregationConfig for SummaryConfig {
    fn new_aggregation(&self) -> Box<dyn super::Aggregation> {
        Box::new(SummaryAggregation {
            quantiles: self.quantiles.clone(),
            count: 0,
            sum: 0.0,
            samples: Vec::new(),
            explicit_start_time: None,
            flags: 0,
        })
    }

    fn new_collection_data(&self) -> Option<opentelemetry_proto::tonic::metrics::v1::metric::Data> {
        Some(
            opentelemetry_proto::tonic::metrics::v1::metric::Data::Summary(Summary {
                data_points: Vec::new(),
            }),
        )
    }
}

struct SummaryAggregation {
    quantiles: Vec<f64>,
    count: u64,
    sum: f64,
    samples: Vec<f64>,
    explicit_start_time: Option<u64>,
    flags: u32,
}

impl SummaryAggregation {
    fn compute_quantiles(&self) -> Vec<ValueAtQuantile> {
        if self.quantiles.is_empty() || self.samples.is_empty() {
            return Vec::new();
        }
        let mut sorted = self.samples.clone();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let last_idx = (sorted.len() - 1) as f64;
        self.quantiles
            .iter()
            .map(|&q| {
                let pos = q * last_idx;
                let lo = pos.floor() as usize;
                let hi = pos.ceil() as usize;
                let value = if lo == hi {
                    sorted[lo]
                } else {
                    let frac = pos - lo as f64;
                    sorted[lo] + frac * (sorted[hi] - sorted[lo])
                };
                ValueAtQuantile { quantile: q, value }
            })
            .collect()
    }
}

impl super::Aggregation for SummaryAggregation {
    fn join(
        &mut self,
        m: otlp_mmap_protocol::Measurement,
        _filtered_attributes: Vec<KeyValue>,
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

        if !self.quantiles.is_empty() {
            if self.samples.len() < MAX_SUMMARY_SAMPLES {
                self.samples.push(v);
            } else {
                // Deterministic replacement keeps memory bounded for long-running streams.
                let slot = ((self.count - 1) as usize) % MAX_SUMMARY_SAMPLES;
                self.samples[slot] = v;
            }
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
        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Summary(summary) = cell {
            let start_time_unix_nano = self
                .explicit_start_time
                .unwrap_or_else(|| ctx.cumulative_start_unix_nano());
            summary.data_points.push(SummaryDataPoint {
                attributes: id.to_otlp_attributes(),
                start_time_unix_nano,
                time_unix_nano: ctx.current_unix_nano(),
                count: self.count,
                sum: self.sum,
                quantile_values: self.compute_quantiles(),
                flags: self.flags,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric::CollectionContext;
    use crate::metric::aggregation::AggregationConfig;
    use crate::metric::timeseries_id::TimeSeriesIdentity;
    use otlp_mmap_protocol::{Measurement, measurement::Value};

    #[test]
    fn test_summary_count_sum_and_quantiles() {
        let config = SummaryConfig::new(vec![0.0, 0.5, 0.9, 1.0]);
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        for v in [10.0, 20.0, 30.0, 40.0, 50.0] {
            agg.join(
                Measurement {
                    metric_ref: 1,
                    time_unix_nano: 150,
                    value: Some(Value::AsDouble(v)),
                    ..Default::default()
                },
                vec![],
            )
            .expect("join failed");
        }

        let ctx = CollectionContext::new(100, 200);
        let mut data = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx, &mut data);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Summary(s) = data else {
            panic!("Expected Summary data");
        };
        assert_eq!(s.data_points.len(), 1);
        let dp = &s.data_points[0];
        assert_eq!(dp.start_time_unix_nano, 100);
        assert_eq!(dp.time_unix_nano, 200);
        assert_eq!(dp.count, 5);
        assert_eq!(dp.sum, 150.0);
        assert_eq!(dp.quantile_values.len(), 4);
        assert_eq!(dp.quantile_values[0].quantile, 0.0);
        assert_eq!(dp.quantile_values[0].value, 10.0);
        assert_eq!(dp.quantile_values[1].quantile, 0.5);
        assert_eq!(dp.quantile_values[1].value, 30.0);
        assert_eq!(dp.quantile_values[2].quantile, 0.9);
        assert!((dp.quantile_values[2].value - 46.0).abs() < 1e-9);
        assert_eq!(dp.quantile_values[3].quantile, 1.0);
        assert_eq!(dp.quantile_values[3].value, 50.0);
    }

    #[test]
    fn test_summary_no_quantiles() {
        let config = SummaryConfig::new(vec![]);
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        agg.join(
            Measurement {
                metric_ref: 1,
                value: Some(Value::AsLong(5)),
                ..Default::default()
            },
            vec![],
        )
        .expect("join failed");

        let ctx = CollectionContext::new(100, 200);
        let mut data = config.new_collection_data().expect("collection data");
        agg.collect(&id, &ctx, &mut data);

        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Summary(s) = data else {
            panic!("Expected Summary data");
        };
        assert_eq!(s.data_points.len(), 1);
        assert_eq!(s.data_points[0].count, 1);
        assert_eq!(s.data_points[0].sum, 5.0);
        assert!(s.data_points[0].quantile_values.is_empty());
    }
}
