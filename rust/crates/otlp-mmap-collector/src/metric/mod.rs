//! Metric SDK implementation

use std::collections::{BTreeMap, HashSet, btree_map::Entry};

use opentelemetry_proto::tonic::{common::v1::KeyValue, metrics::v1::metric};
use otlp_mmap_protocol::Measurement;

use crate::{
    Error, SdkLookup,
    metric::{
        aggregation::{Aggregation, AggregationConfig},
        timeseries_id::TimeSeriesIdentity,
    },
};

mod aggregation;
mod timeseries_id;

/// Current value of a collected metric, in OTLP form.
pub struct CollectedMetric {
    /// Reference to the scope in which the metric was collected.
    pub scope_ref: i64,
    /// The metric point value.
    pub metric: opentelemetry_proto::tonic::metrics::v1::Metric,
}

/// Context used when collecting metrics.
#[derive(Debug, Clone, Copy)]
pub struct CollectionContext {
    cumulative_start_unix_nano: u64,
    delta_start_unix_nano: u64,
    current_unix_nano: u64,
}

impl CollectionContext {
    /// Constructs a collection context where both cumulative and delta metrics share `start_unix_nano`.
    pub fn new(start_unix_nano: u64, current_unix_nano: u64) -> CollectionContext {
        CollectionContext {
            cumulative_start_unix_nano: start_unix_nano,
            delta_start_unix_nano: start_unix_nano,
            current_unix_nano,
        }
    }

    /// Constructs a collection context with separate start timestamps for cumulative vs delta metrics.
    pub fn with_delta_start(
        cumulative_start_unix_nano: u64,
        delta_start_unix_nano: u64,
        current_unix_nano: u64,
    ) -> CollectionContext {
        CollectionContext {
            cumulative_start_unix_nano,
            delta_start_unix_nano,
            current_unix_nano,
        }
    }

    /// Start timestamp for cumulative metrics (e.g. file start time).
    pub fn cumulative_start_unix_nano(&self) -> u64 {
        self.cumulative_start_unix_nano
    }

    /// Start timestamp for delta metrics (e.g. end of previous collection interval).
    pub fn delta_start_unix_nano(&self) -> u64 {
        self.delta_start_unix_nano
    }

    /// Returns the appropriate start timestamp for the given temporality.
    pub fn start_unix_nano_for(&self, is_delta: bool) -> u64 {
        if is_delta {
            self.delta_start_unix_nano
        } else {
            self.cumulative_start_unix_nano
        }
    }

    /// Current collection timestamp (end of interval).
    pub fn current_unix_nano(&self) -> u64 {
        self.current_unix_nano
    }
}

/// Metric storage for a single SDK.
pub struct MetricStorage {
    /// Map from metric reference id to the aggregator handling measurements for it.
    metrics: BTreeMap<i64, MetricAggregator>,
}

impl Default for MetricStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricStorage {
    /// Constructs new metric storage.
    pub fn new() -> Self {
        Self {
            metrics: BTreeMap::new(),
        }
    }

    /// Handles an incoming measurement.
    pub fn handle_measurement(
        &mut self,
        lookup: &impl SdkLookup,
        measurement: Measurement,
    ) -> Result<(), Error> {
        match self.metrics.entry(measurement.metric_ref) {
            Entry::Vacant(entry) => entry
                .insert(MetricAggregator::new(measurement.metric_ref, lookup)?)
                .handle(lookup, measurement),
            Entry::Occupied(mut aggregator) => aggregator.get_mut().handle(lookup, measurement),
        }
    }

    /// Collects the metrics in this storage.
    ///
    /// Delta aggregations reset cleanly on collection and drop empty series so
    /// subsequent intervals emit only updated series.
    pub fn collect(&mut self, ctx: &CollectionContext) -> Vec<CollectedMetric> {
        self.metrics
            .values_mut()
            .filter_map(|storage| {
                storage.collect(ctx).map(|metric| CollectedMetric {
                    scope_ref: storage.scope_ref,
                    metric,
                })
            })
            .collect()
    }
}

fn data_has_points(data: &metric::Data) -> bool {
    match data {
        metric::Data::Gauge(g) => !g.data_points.is_empty(),
        metric::Data::Sum(s) => !s.data_points.is_empty(),
        metric::Data::Histogram(h) => !h.data_points.is_empty(),
        metric::Data::ExponentialHistogram(eh) => !eh.data_points.is_empty(),
        metric::Data::Summary(s) => !s.data_points.is_empty(),
    }
}

struct MetricAggregator {
    name: String,
    unit: String,
    description: String,
    metadata: Vec<KeyValue>,
    allowed_attribute_keys: Option<HashSet<String>>,
    /// The aggregation configuration, used to build per-timeseries storage.
    aggregation: Box<dyn AggregationConfig>,
    /// The active timeseries in this current metric.
    timeseries: BTreeMap<TimeSeriesIdentity, Box<dyn Aggregation>>,
    /// Reference to an instrumentation scope.
    scope_ref: i64,
}

impl MetricAggregator {
    /// Constructs a new metric aggregator.
    fn new(metric_ref: i64, dictionary: &impl SdkLookup) -> Result<MetricAggregator, Error> {
        let definition = dictionary.try_lookup_metric(metric_ref)?;
        println!(
            "Discovered metric <{} on scope:{}>",
            definition.name, definition.instrumentation_scope_ref
        );
        let mut metadata = Vec::with_capacity(definition.metadata.len());
        for kv in definition.metadata {
            metadata.push(dictionary.try_convert_attribute(kv)?);
        }
        let allowed_attribute_keys = if definition.allowed_attribute_keys.is_empty() {
            None
        } else {
            let mut set = HashSet::with_capacity(definition.allowed_attribute_keys.len());
            for key_ref in definition.allowed_attribute_keys {
                set.insert(dictionary.try_read_string(key_ref)?);
            }
            Some(set)
        };
        let aggregation: Box<dyn AggregationConfig> =
            aggregation::convert_sdk_mmap_config(definition.aggregation);
        Ok(MetricAggregator {
            name: definition.name,
            unit: definition.unit,
            description: definition.description,
            metadata,
            allowed_attribute_keys,
            timeseries: BTreeMap::new(),
            aggregation,
            scope_ref: definition.instrumentation_scope_ref,
        })
    }

    /// Takes a measurement and passes it into the appropriate aggregation.
    fn handle(&mut self, lookup: &impl SdkLookup, measurement: Measurement) -> Result<(), Error> {
        let (id, filtered_attributes) = TimeSeriesIdentity::from_keyvalue_refs_filtered(
            &measurement.attributes,
            lookup,
            self.allowed_attribute_keys.as_ref(),
        )?;
        self.timeseries
            .entry(id)
            .or_insert_with(|| self.aggregation.new_aggregation())
            .join(measurement, filtered_attributes)
    }

    fn collect(
        &mut self,
        ctx: &CollectionContext,
    ) -> Option<opentelemetry_proto::tonic::metrics::v1::Metric> {
        let mut result = self.aggregation.new_collection_data()?;
        for (id, agg) in &mut self.timeseries {
            agg.collect(id, ctx, &mut result);
        }
        if self.aggregation.is_delta() {
            self.timeseries.clear();
        }
        if !data_has_points(&result) {
            return None;
        }
        Some(opentelemetry_proto::tonic::metrics::v1::Metric {
            name: self.name.clone(),
            description: self.description.clone(),
            unit: self.unit.clone(),
            metadata: self.metadata.clone(),
            data: Some(result),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::MockSdkLookup;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, exemplar, metric::Data, number_data_point,
    };
    use otlp_mmap_protocol::{
        AnyValue, KeyValueRef, MetricRef, SpanContext,
        any_value::Value as MmapAnyVal,
        measurement::Value as MmapMeasVal,
        metric_ref::{self, Aggregation as MmapAgg},
    };

    #[test]
    fn test_metric_storage_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<MetricStorage>();
    }

    #[test]
    fn test_metric_storage_metadata_allowed_keys_and_exemplars() -> Result<(), Error> {
        let mut lookup = MockSdkLookup::new();
        lookup.strings.insert(1, "meta.owner".to_owned());
        lookup.strings.insert(2, "http.method".to_owned());
        lookup.strings.insert(3, "request.id".to_owned());

        lookup.metrics.insert(
            10,
            MetricRef {
                name: "http.requests".to_owned(),
                description: "Request count".to_owned(),
                unit: "{request}".to_owned(),
                instrumentation_scope_ref: 1,
                metadata: vec![KeyValueRef {
                    key_ref: 1,
                    value: Some(AnyValue {
                        value: Some(MmapAnyVal::StringValue("team-obs".to_owned())),
                    }),
                }],
                allowed_attribute_keys: vec![2], // Only keep http.method; filter request.id
                aggregation: Some(MmapAgg::Sum(metric_ref::Sum {
                    aggregation_temporality: AggregationTemporality::Delta as i32,
                    is_monotonic: true,
                })),
            },
        );

        let mut storage = MetricStorage::new();
        storage.handle_measurement(
            &lookup,
            Measurement {
                metric_ref: 10,
                attributes: vec![
                    KeyValueRef {
                        key_ref: 2,
                        value: Some(AnyValue {
                            value: Some(MmapAnyVal::StringValue("GET".to_owned())),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 3,
                        value: Some(AnyValue {
                            value: Some(MmapAnyVal::StringValue("req-123".to_owned())),
                        }),
                    },
                ],
                time_unix_nano: 150,
                value: Some(MmapMeasVal::AsLong(1)),
                span_context: Some(SpanContext {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    flags: 1,
                }),
                ..Default::default()
            },
        )?;
        // Second measurement with different filtered attribute merges into same timeseries!
        storage.handle_measurement(
            &lookup,
            Measurement {
                metric_ref: 10,
                attributes: vec![
                    KeyValueRef {
                        key_ref: 2,
                        value: Some(AnyValue {
                            value: Some(MmapAnyVal::StringValue("GET".to_owned())),
                        }),
                    },
                    KeyValueRef {
                        key_ref: 3,
                        value: Some(AnyValue {
                            value: Some(MmapAnyVal::StringValue("req-456".to_owned())),
                        }),
                    },
                ],
                time_unix_nano: 175,
                value: Some(MmapMeasVal::AsLong(2)),
                span_context: Some(SpanContext {
                    trace_id: vec![3; 16],
                    span_id: vec![4; 8],
                    flags: 1,
                }),
                ..Default::default()
            },
        )?;

        let collected1 = storage.collect(&CollectionContext::with_delta_start(100, 100, 200));
        assert_eq!(collected1.len(), 1);
        let metric = &collected1[0].metric;
        assert_eq!(metric.name, "http.requests");
        assert_eq!(metric.metadata.len(), 1);
        assert_eq!(metric.metadata[0].key, "meta.owner");

        let Some(Data::Sum(sum)) = &metric.data else {
            panic!("Expected Sum");
        };
        assert_eq!(sum.data_points.len(), 1);
        let dp = &sum.data_points[0];
        assert_eq!(dp.attributes.len(), 1);
        assert_eq!(dp.attributes[0].key, "http.method");
        assert_eq!(dp.value, Some(number_data_point::Value::AsInt(3)));
        assert_eq!(dp.exemplars.len(), 1);
        let ex = &dp.exemplars[0];
        assert_eq!(ex.trace_id, vec![3; 16]);
        assert_eq!(ex.span_id, vec![4; 8]);
        assert_eq!(ex.value, Some(exemplar::Value::AsInt(2)));
        assert_eq!(ex.filtered_attributes.len(), 1);
        assert_eq!(ex.filtered_attributes[0].key, "request.id");

        // Second delta collection with no new measurements emits nothing!
        let collected2 = storage.collect(&CollectionContext::with_delta_start(100, 200, 300));
        assert!(collected2.is_empty());

        Ok(())
    }

    #[test]
    fn test_metric_storage_all_five_aggregation_variants() -> Result<(), Error> {
        let mut lookup = MockSdkLookup::new();
        lookup.metrics.insert(
            1,
            MetricRef {
                name: "m.gauge".to_owned(),
                instrumentation_scope_ref: 1,
                aggregation: Some(MmapAgg::Gauge(metric_ref::Gauge {})),
                ..Default::default()
            },
        );
        lookup.metrics.insert(
            2,
            MetricRef {
                name: "m.sum".to_owned(),
                instrumentation_scope_ref: 1,
                aggregation: Some(MmapAgg::Sum(metric_ref::Sum {
                    aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    is_monotonic: true,
                })),
                ..Default::default()
            },
        );
        lookup.metrics.insert(
            3,
            MetricRef {
                name: "m.hist".to_owned(),
                instrumentation_scope_ref: 1,
                aggregation: Some(MmapAgg::Histogram(metric_ref::Histogram {
                    aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    bucket_boundaries: vec![1.0, 10.0],
                    no_min_max: false,
                })),
                ..Default::default()
            },
        );
        lookup.metrics.insert(
            4,
            MetricRef {
                name: "m.exphist".to_owned(),
                instrumentation_scope_ref: 1,
                aggregation: Some(MmapAgg::ExpHist(metric_ref::ExponentialHistogram {
                    aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    max_buckets: 16,
                    max_scale: 4,
                    zero_threshold: 0.0,
                    no_min_max: false,
                })),
                ..Default::default()
            },
        );
        lookup.metrics.insert(
            5,
            MetricRef {
                name: "m.summary".to_owned(),
                instrumentation_scope_ref: 1,
                aggregation: Some(MmapAgg::Summary(metric_ref::Summary {
                    quantiles: vec![0.5, 0.99],
                })),
                ..Default::default()
            },
        );

        let mut storage = MetricStorage::new();
        for metric_ref in 1..=5 {
            storage.handle_measurement(
                &lookup,
                Measurement {
                    metric_ref,
                    time_unix_nano: 150,
                    value: Some(MmapMeasVal::AsDouble(5.0)),
                    ..Default::default()
                },
            )?;
        }

        let collected = storage.collect(&CollectionContext::new(100, 200));
        assert_eq!(collected.len(), 5);
        assert!(matches!(collected[0].metric.data, Some(Data::Gauge(_))));
        assert!(matches!(collected[1].metric.data, Some(Data::Sum(_))));
        assert!(matches!(collected[2].metric.data, Some(Data::Histogram(_))));
        assert!(matches!(
            collected[3].metric.data,
            Some(Data::ExponentialHistogram(_))
        ));
        assert!(matches!(collected[4].metric.data, Some(Data::Summary(_))));

        Ok(())
    }
}
