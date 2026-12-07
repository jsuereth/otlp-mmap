//! Gauge Aggregation

use opentelemetry_proto::tonic::{
    common::v1::KeyValue,
    metrics::v1::{Exemplar, NumberDataPoint, number_data_point},
};

use super::build_exemplar;

/// Configuration for a Gauge.
pub struct GaugeAggregationConfig {}

impl super::AggregationConfig for GaugeAggregationConfig {
    fn new_aggregation(&self) -> Box<dyn super::Aggregation> {
        Box::new(GaugeAggregation {
            latest_value: None,
            is_double: false,
            exemplar: None,
            explicit_start_time: None,
            flags: 0,
        })
    }

    fn new_collection_data(&self) -> Option<opentelemetry_proto::tonic::metrics::v1::metric::Data> {
        Some(
            opentelemetry_proto::tonic::metrics::v1::metric::Data::Gauge(
                opentelemetry_proto::tonic::metrics::v1::Gauge {
                    data_points: Vec::new(),
                },
            ),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum GaugeValue {
    Int(i64),
    Double(f64),
}

struct GaugeAggregation {
    latest_value: Option<GaugeValue>,
    /// Promotes to `AsDouble` once any double measurement is observed on this series.
    is_double: bool,
    exemplar: Option<Exemplar>,
    explicit_start_time: Option<u64>,
    flags: u32,
}

impl super::Aggregation for GaugeAggregation {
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
                self.latest_value = Some(if self.is_double {
                    GaugeValue::Double(lv as f64)
                } else {
                    GaugeValue::Int(lv)
                });
            }
            otlp_mmap_protocol::measurement::Value::AsDouble(dv) => {
                if dv.is_nan() {
                    return Ok(());
                }
                self.is_double = true;
                self.latest_value = Some(GaugeValue::Double(dv));
            }
        }
        if m.start_time_unix_nano != 0 {
            self.explicit_start_time = Some(m.start_time_unix_nano);
        }
        self.flags = m.flags;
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
        let Some(latest) = self.latest_value else {
            return;
        };
        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Gauge(gauge) = cell {
            let value = match latest {
                GaugeValue::Int(i) => number_data_point::Value::AsInt(i),
                GaugeValue::Double(d) => number_data_point::Value::AsDouble(d),
            };
            let exemplars = self.exemplar.take().into_iter().collect();
            let start_time_unix_nano = self
                .explicit_start_time
                .unwrap_or_else(|| ctx.cumulative_start_unix_nano());
            let point = NumberDataPoint {
                attributes: id.to_otlp_attributes(),
                start_time_unix_nano,
                time_unix_nano: ctx.current_unix_nano(),
                exemplars,
                flags: self.flags,
                value: Some(value),
            };
            gauge.data_points.push(point);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metric::CollectionContext;
    use crate::metric::aggregation::AggregationConfig;
    use crate::metric::timeseries_id::TimeSeriesIdentity;
    use opentelemetry_proto::tonic::metrics::v1::exemplar;
    use otlp_mmap_protocol::{Measurement, SpanContext, measurement::Value};

    #[test]
    fn test_gauge_aggregation_latest_preserves_int() {
        let config = GaugeAggregationConfig {};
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
                span_context: Some(SpanContext {
                    trace_id: vec![5; 16],
                    span_id: vec![6; 8],
                    flags: 1,
                }),
                value: Some(Value::AsLong(20)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.collect(&id, &ctx, &mut data);

        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Gauge(gauge) = data {
            assert_eq!(gauge.data_points.len(), 1);
            let dp = &gauge.data_points[0];
            assert_eq!(dp.start_time_unix_nano, 100);
            assert_eq!(dp.time_unix_nano, 200);
            assert_eq!(dp.value, Some(number_data_point::Value::AsInt(20)));
            assert_eq!(dp.exemplars.len(), 1);
            assert_eq!(dp.exemplars[0].value, Some(exemplar::Value::AsInt(20)));
        } else {
            panic!("Expected Gauge data");
        }
    }

    #[test]
    fn test_gauge_aggregation_double_and_mixed_promotion() {
        let config = GaugeAggregationConfig {};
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
                value: Some(Value::AsDouble(10.5)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        // Subsequent int on a series that already saw a double promotes to AsDouble
        agg.join(
            Measurement {
                metric_ref: 1,
                time_unix_nano: 160,
                value: Some(Value::AsLong(20)),
                ..Default::default()
            },
            vec![],
        )
        .expect("Failed to join measurement");

        agg.collect(&id, &ctx, &mut data);

        if let opentelemetry_proto::tonic::metrics::v1::metric::Data::Gauge(gauge) = data {
            assert_eq!(gauge.data_points.len(), 1);
            assert_eq!(
                gauge.data_points[0].value,
                Some(number_data_point::Value::AsDouble(20.0))
            );
        } else {
            panic!("Expected Gauge data");
        }
    }
}
