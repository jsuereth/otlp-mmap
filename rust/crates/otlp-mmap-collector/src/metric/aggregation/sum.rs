//! Sum Aggregation

use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    metrics::v1::{Exemplar, NumberDataPoint, number_data_point},
};

use super::{build_exemplar, is_delta_temporality, normalize_temporality};

/// Configuration for a SUM.
pub struct SumConfig {
    /// Whether we disallow negative measurements (monotonic counter).
    pub is_monotonic: bool,
    /// CUMULATIVE or DELTA.
    pub aggregation_temporality: i32,
}

impl super::AggregationConfig for SumConfig {
    fn new_aggregation(&self) -> Box<dyn super::Aggregation> {
        Box::new(SumAggregation {
            value: None,
            is_monotonic: self.is_monotonic,
            is_delta: is_delta_temporality(self.aggregation_temporality),
            exemplar: None,
            explicit_start_time: None,
            flags: 0,
        })
    }

    fn new_collection_data(&self) -> Option<opentelemetry_proto::tonic::metrics::v1::metric::Data> {
        Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(
            opentelemetry_proto::tonic::metrics::v1::Sum {
                data_points: Vec::new(),
                aggregation_temporality: normalize_temporality(self.aggregation_temporality),
                is_monotonic: self.is_monotonic,
            },
        ))
    }

    fn is_delta(&self) -> bool {
        is_delta_temporality(self.aggregation_temporality)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum SumValue {
    Int(i64),
    Double(f64),
}

struct SumAggregation {
    value: Option<SumValue>,
    is_monotonic: bool,
    is_delta: bool,
    exemplar: Option<Exemplar>,
    explicit_start_time: Option<u64>,
    flags: u32,
}

impl super::Aggregation for SumAggregation {
    fn join(
        &mut self,
        m: otlp_mmap_protocol::Measurement,
        filtered_attributes: Vec<KeyValue>,
    ) -> Result<(), crate::Error> {
        let Some(v) = m.value else {
            return Ok(());
        };
        match v {
            otlp_mmap_protocol::measurement::Value::AsLong(lv) => {
                if self.is_monotonic && lv < 0 {
                    return Ok(());
                }
                self.value = Some(match self.value {
                    None => SumValue::Int(lv),
                    Some(SumValue::Int(cur)) => SumValue::Int(cur.saturating_add(lv)),
                    Some(SumValue::Double(cur)) => SumValue::Double(cur + lv as f64),
                });
            }
            otlp_mmap_protocol::measurement::Value::AsDouble(dv) => {
                if dv.is_nan() || (self.is_monotonic && dv < 0.0) {
                    return Ok(());
                }
                self.value = Some(match self.value {
                    None => SumValue::Double(dv),
                    Some(SumValue::Int(cur)) => SumValue::Double(cur as f64 + dv),
                    Some(SumValue::Double(cur)) => SumValue::Double(cur + dv),
                });
            }
        }
        if m.start_time_unix_nano != 0 && self.explicit_start_time.is_none() {
            self.explicit_start_time = Some(m.start_time_unix_nano);
        }
        if m.flags != 0 {
            self.flags |= m.flags;
        }
        if let Some(ex) = build_exemplar(&m, filtered_attributes) {
            self.exemplar = Some(ex);
        }
        Ok(())
    }

    fn collect(
        &mut self,
        id: &crate::metric::timeseries_id::TimeSeriesIdentity,
        ctx: &crate::metric::CollectionContext,
        cell: &mut opentelemetry_proto::tonic::metrics::v1::metric::Data,
    ) {
        let Some(current_val) = self.value else {
            return;
        };
        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum) = cell {
            let value = match current_val {
                SumValue::Int(i) => number_data_point::Value::AsInt(i),
                SumValue::Double(d) => number_data_point::Value::AsDouble(d),
            };
            let exemplars = self.exemplar.take().into_iter().collect();
            let start_time_unix_nano = self
                .explicit_start_time
                .unwrap_or_else(|| ctx.start_unix_nano_for(self.is_delta));
            let point = NumberDataPoint {
                attributes: id.to_otlp_attributes(),
                start_time_unix_nano,
                time_unix_nano: ctx.current_unix_nano(),
                exemplars,
                flags: self.flags,
                value: Some(value),
            };
            sum.data_points.push(point);
            if self.is_delta {
                self.value = None;
                self.explicit_start_time = None;
                self.flags = 0;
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

    #[test]
    fn test_sum_aggregation_long_preserves_int() {
        let config = SumConfig {
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Delta as i32,
        };
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);
        let ctx = CollectionContext::new(100, 200);
        let mut data = config
            .new_collection_data()
            .expect("Failed to create collection data");

        agg.join(
            Measurement {
                metric_ref: 1,
                attributes: vec![],
                time_unix_nano: 150,
                span_context: None,
                value: Some(Value::AsLong(10)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.join(
            Measurement {
                metric_ref: 1,
                attributes: vec![],
                time_unix_nano: 160,
                span_context: None,
                value: Some(Value::AsLong(20)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.collect(&id, &ctx, &mut data);

        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum) = data {
            assert_eq!(sum.data_points.len(), 1);
            let dp = &sum.data_points[0];
            assert_eq!(dp.start_time_unix_nano, 100);
            assert_eq!(dp.time_unix_nano, 200);
            assert_eq!(dp.value, Some(number_data_point::Value::AsInt(30)));
        } else {
            panic!("Expected Sum data");
        }
    }

    #[test]
    fn test_sum_aggregation_double() {
        let config = SumConfig {
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
        };
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);
        let ctx = CollectionContext::new(100, 200);
        let mut data = config
            .new_collection_data()
            .expect("Failed to create collection data");

        agg.join(
            Measurement {
                metric_ref: 1,
                attributes: vec![],
                time_unix_nano: 150,
                span_context: None,
                value: Some(Value::AsDouble(10.5)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.join(
            Measurement {
                metric_ref: 1,
                attributes: vec![],
                time_unix_nano: 160,
                span_context: None,
                value: Some(Value::AsDouble(20.25)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.collect(&id, &ctx, &mut data);

        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum) = data {
            assert_eq!(sum.data_points.len(), 1);
            assert_eq!(
                sum.data_points[0].value,
                Some(number_data_point::Value::AsDouble(30.75))
            );
        } else {
            panic!("Expected Sum data");
        }
    }

    #[test]
    fn test_sum_aggregation_mixed_promotes_to_double() {
        let config = SumConfig {
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Delta as i32,
        };
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);
        let ctx = CollectionContext::new(100, 200);
        let mut data = config
            .new_collection_data()
            .expect("Failed to create collection data");

        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 150,
                value: Some(Value::AsLong(10)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 160,
                value: Some(Value::AsDouble(20.5)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.collect(&id, &ctx, &mut data);

        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum) = data {
            assert_eq!(sum.data_points.len(), 1);
            assert_eq!(
                sum.data_points[0].value,
                Some(number_data_point::Value::AsDouble(30.5))
            );
        } else {
            panic!("Expected Sum data");
        }
    }

    #[test]
    fn test_sum_monotonic_ignores_negative_and_delta_resets() {
        let config = SumConfig {
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Delta as i32,
        };
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 150,
                value: Some(Value::AsLong(10)),
                span_context: Some(SpanContext {
                    trace_id: vec![9; 16],
                    span_id: vec![8; 8],
                    flags: 1,
                }),
                ..Default::default()
            },
            vec![],
        )
        .expect("join");
        // Negative measurement ignored for monotonic sum
        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 155,
                value: Some(Value::AsLong(-5)),
                ..Default::default()
            },
            vec![],
        )
        .expect("join");

        let mut data1 = config.new_collection_data().expect("data");
        agg.collect(
            &id,
            &CollectionContext::with_delta_start(100, 100, 200),
            &mut data1,
        );
        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum1) = data1 else {
            panic!("Expected Sum");
        };
        assert_eq!(sum1.data_points.len(), 1);
        assert_eq!(
            sum1.data_points[0].value,
            Some(number_data_point::Value::AsInt(10))
        );
        assert_eq!(sum1.data_points[0].exemplars.len(), 1);
        assert_eq!(
            sum1.data_points[0].exemplars[0].value,
            Some(exemplar::Value::AsInt(10))
        );

        // Second collect with no new measurements emits nothing (delta reset!)
        let mut data2 = config.new_collection_data().expect("data");
        agg.collect(
            &id,
            &CollectionContext::with_delta_start(100, 200, 300),
            &mut data2,
        );
        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum2) = data2 else {
            panic!("Expected Sum");
        };
        assert!(sum2.data_points.is_empty());
    }

    #[test]
    fn test_sum_non_monotonic_allows_negative() {
        let config = SumConfig {
            is_monotonic: false,
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
        };
        let mut agg = config.new_aggregation();
        let id = TimeSeriesIdentity::new(vec![]);

        agg.join(
            Measurement {
                metric_ref: 1,
                value: Some(Value::AsLong(10)),
                ..Default::default()
            },
            vec![],
        )
        .expect("join");
        agg.join(
            Measurement {
                metric_ref: 1,
                value: Some(Value::AsLong(-15)),
                ..Default::default()
            },
            vec![],
        )
        .expect("join");

        let mut data = config.new_collection_data().expect("data");
        agg.collect(&id, &CollectionContext::new(100, 200), &mut data);
        let opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum) = data else {
            panic!("Expected Sum");
        };
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(-5))
        );
    }
}
