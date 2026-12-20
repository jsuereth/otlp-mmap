use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use otlp_mmap_collector::config::parse_config_str;
use otlp_mmap_collector::{EventCollector, MetricStorage};
use otlp_mmap_core::codec01::{
    LogEventWrite, MeasurementWrite, MetricValue, decode_log_event, decode_measurement,
    encode_log_event, encode_measurement,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use std::hint::black_box;
use std::sync::Arc;
use tempfile::tempdir;

fn bench_collector_metrics(c: &mut Criterion) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("collector_bench.otlp");
    let writer =
        MmapWriter::create(&path, FileConfig::from_preset(SizingPreset::Standard8MiB)).unwrap();
    let d = writer.dict();

    let k1 = d.intern_string("http.method").unwrap();
    let k2 = d.intern_string("http.route").unwrap();
    let k3 = d.intern_string("http.status").unwrap();
    let k4 = d.intern_string("server.address").unwrap();
    let name_ref = d.intern_string("http.server.duration").unwrap();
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
            name_ref,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let metric_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![1.0, 5.0, 10.0, 25.0, 50.0, 100.0],
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();
    let aset_ref = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![
                OwnedTlvAttr {
                    key_ref: k1 as u64,
                    value: OwnedAnyValue::String("GET".into()),
                },
                OwnedTlvAttr {
                    key_ref: k2 as u64,
                    value: OwnedAnyValue::String("/api/v1/items".into()),
                },
                OwnedTlvAttr {
                    key_ref: k3 as u64,
                    value: OwnedAnyValue::Int(200),
                },
                OwnedTlvAttr {
                    key_ref: k4 as u64,
                    value: OwnedAnyValue::String("prod-01".into()),
                },
            ],
        })
        .unwrap();
    let aset_ref_2 = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![
                OwnedTlvAttr {
                    key_ref: k1 as u64,
                    value: OwnedAnyValue::String("GET".into()),
                },
                OwnedTlvAttr {
                    key_ref: k2 as u64,
                    value: OwnedAnyValue::String("/api/v1/items".into()),
                },
                OwnedTlvAttr {
                    key_ref: k3 as u64,
                    value: OwnedAnyValue::Int(200),
                },
                OwnedTlvAttr {
                    key_ref: k4 as u64,
                    value: OwnedAnyValue::String("prod-02".into()),
                },
            ],
        })
        .unwrap();

    let mut reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict().clone();
    let mut storage = MetricStorage::new(1_700_000_000_000_000_000);

    let mut buf_aset = [0u8; 256];
    let len_aset = encode_measurement(
        &mut buf_aset,
        &MeasurementWrite {
            metric_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(12.5),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref),
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    let mut buf_aset_2 = [0u8; 256];
    let len_aset_2 = encode_measurement(
        &mut buf_aset_2,
        &MeasurementWrite {
            metric_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(14.5),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref_2),
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();

    let inline_attrs = [
        TlvAttrRef::new(k1 as u64, AnyValueRef::String("POST")),
        TlvAttrRef::new(k2 as u64, AnyValueRef::String("/orders")),
        TlvAttrRef::new(k3 as u64, AnyValueRef::Int(201)),
        TlvAttrRef::new(k4 as u64, AnyValueRef::String("prod-02")),
    ];
    let mut buf_inline = [0u8; 256];
    let len_inline = encode_measurement(
        &mut buf_inline,
        &MeasurementWrite {
            metric_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(18.25),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &inline_attrs,
        },
    )
    .unwrap();

    let mut mb = MetricsBatchBuilder::new(8192);
    for i in 0..32u64 {
        mb.try_push(
            metric_ref,
            1_700_000_001_000_000_000 + i * 100,
            MetricValue::Double((i % 50) as f64),
            false,
            Some(aset_ref),
            None,
            &[],
        )
        .unwrap();
    }
    let mut buf_soa = [0u8; 8192];
    let len_soa = mb.finish(&mut buf_soa).unwrap();

    // Warm caches & series
    storage.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), &dict);
    storage.record_measurement_view(
        &decode_measurement(&buf_inline[..len_inline]).unwrap(),
        &dict,
    );
    storage.record_metrics_batch(&decode_metrics_batch(&buf_soa[..len_soa]).unwrap(), &dict);

    let mut group = c.benchmark_group("collector_metrics");

    group.throughput(Throughput::Elements(1));
    group.bench_function("agg_0x01_attr_set_ref_o1", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_aset[..len_aset])).unwrap();
            storage.record_measurement_view(&v, &dict);
        });
    });

    group.bench_function("agg_0x01_4attrs_stack_probe", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_inline[..len_inline])).unwrap();
            storage.record_measurement_view(&v, &dict);
        });
    });

    group.throughput(Throughput::Elements(32));
    group.bench_function("agg_0x02_soa_n32_attr_set_ref", |b| {
        b.iter(|| {
            let batch = decode_metrics_batch(black_box(&buf_soa[..len_soa])).unwrap();
            storage.record_metrics_batch(&batch, &dict);
        });
    });

    let mut lease = writer.lease_spsc_shard(SignalKind::Metrics).unwrap();
    group.bench_function("e2e_spsc_0x02_n32_write_drain_agg", |b| {
        b.iter(|| {
            lease
                .try_write_no_spill(CodecId::ColumnarSoa, black_box(&buf_soa[..len_soa]))
                .unwrap();
            reader
                .drain_lane(SignalKind::Metrics, 4, 64 * 1024, |_, _, payload| {
                    let batch = decode_metrics_batch(payload).unwrap();
                    storage.record_metrics_batch(&batch, &dict);
                })
                .unwrap();
        });
    });

    group.finish();

    // -----------------------------------------------------------------------
    // Declarative Configuration Pre-Compiled Views & LoggerConfig Benchmarks
    // -----------------------------------------------------------------------
    let mut vg = c.benchmark_group("declarative_views");
    vg.throughput(Throughput::Elements(1));

    // 1. 10 non-matching views active (proves 0 hot-path scan overhead)
    let non_matching_yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - { selector: { instrument_name: "db.client.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "rpc.client.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "rpc.server.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "jvm.gc.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "jvm.memory.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "process.cpu.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "system.disk.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "system.network.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "messaging.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "gen_ai.*" }, stream: { aggregation: { drop: {} } } }
"#;
    let cfg_10nm = parse_config_str(non_matching_yaml).unwrap();
    let mut st_10nm = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_10nm.views),
        cfg_10nm.exemplar_filter,
        cfg_10nm.temporality_preference,
        cfg_10nm.default_histogram_aggregation,
        cfg_10nm.cardinality_limits,
        Arc::clone(&cfg_10nm.resource_merger),
    );
    st_10nm.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), &dict);
    st_10nm.record_measurement_view(
        &decode_measurement(&buf_inline[..len_inline]).unwrap(),
        &dict,
    );

    vg.bench_function("10_non_matching_views_attr_set_ref", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_aset[..len_aset])).unwrap();
            st_10nm.record_measurement_view(&v, &dict);
        });
    });
    vg.bench_function("10_non_matching_views_4attrs_inline", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_inline[..len_inline])).unwrap();
            st_10nm.record_measurement_view(&v, &dict);
        });
    });

    // 2. Drop View (`MetricDispatchPlan::Drop`)
    let drop_yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector: { instrument_name: "http.server.*" }
      stream: { aggregation: { drop: {} } }
"#;
    let cfg_drop = parse_config_str(drop_yaml).unwrap();
    let mut st_drop = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_drop.views),
        cfg_drop.exemplar_filter,
        cfg_drop.temporality_preference,
        cfg_drop.default_histogram_aggregation,
        cfg_drop.cardinality_limits,
        Arc::clone(&cfg_drop.resource_merger),
    );
    st_drop.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), &dict);
    vg.bench_function("drop_view_hot_path", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_aset[..len_aset])).unwrap();
            st_drop.record_measurement_view(&v, &dict);
        });
    });

    // 3. Attribute-filtering View (`included`/`excluded`) on inline attrs & `attr_set_ref` dedup
    let filter_yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector: { instrument_name: "http.server.duration" }
      stream:
        attribute_keys:
          included: ["http.method", "http.route", "http.status"]
          excluded: ["server.*"]
"#;
    let cfg_filter = parse_config_str(filter_yaml).unwrap();
    let mut st_filter = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_filter.views),
        cfg_filter.exemplar_filter,
        cfg_filter.temporality_preference,
        cfg_filter.default_histogram_aggregation,
        cfg_filter.cardinality_limits,
        Arc::clone(&cfg_filter.resource_merger),
    );
    st_filter.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), &dict);
    st_filter.record_measurement_view(
        &decode_measurement(&buf_aset_2[..len_aset_2]).unwrap(),
        &dict,
    );
    st_filter.record_measurement_view(
        &decode_measurement(&buf_inline[..len_inline]).unwrap(),
        &dict,
    );

    vg.bench_function("attr_filter_view_attr_set_ref_dedup", |b| {
        b.iter(|| {
            let v1 = decode_measurement(black_box(&buf_aset[..len_aset])).unwrap();
            st_filter.record_measurement_view(&v1, &dict);
            let v2 = decode_measurement(black_box(&buf_aset_2[..len_aset_2])).unwrap();
            st_filter.record_measurement_view(&v2, &dict);
        });
    });
    vg.bench_function("attr_filter_view_4attrs_inline", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_inline[..len_inline])).unwrap();
            st_filter.record_measurement_view(&v, &dict);
        });
    });

    // 4. Multi-view fan-out (`MetricDispatchPlan::Multi`, 2 views on 1 instrument)
    let multi_yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector: { instrument_name: "http.server.duration" }
      stream:
        name: "http.server.duration.explicit"
        attribute_keys: { included: ["http.method", "http.status"] }
    - selector: { instrument_name: "http.server.duration" }
      stream:
        name: "http.server.duration.exp"
        aggregation:
          base2_exponential_bucket_histogram:
            max_size: 160
            max_scale: 4
        attribute_keys: { included: ["http.method"] }
"#;
    let cfg_multi = parse_config_str(multi_yaml).unwrap();
    let mut st_multi = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_multi.views),
        cfg_multi.exemplar_filter,
        cfg_multi.temporality_preference,
        cfg_multi.default_histogram_aggregation,
        cfg_multi.cardinality_limits,
        Arc::clone(&cfg_multi.resource_merger),
    );
    st_multi.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), &dict);
    st_multi.record_measurement_view(
        &decode_measurement(&buf_inline[..len_inline]).unwrap(),
        &dict,
    );

    vg.bench_function("multi_view_2x_fanout_attr_set_ref", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_aset[..len_aset])).unwrap();
            st_multi.record_measurement_view(&v, &dict);
        });
    });
    vg.bench_function("multi_view_2x_fanout_4attrs_inline", |b| {
        b.iter(|| {
            let v = decode_measurement(black_box(&buf_inline[..len_inline])).unwrap();
            st_multi.record_measurement_view(&v, &dict);
        });
    });

    // 5. Scope-cached `LoggerConfig` filtering (filtered DEBUG log skipped before body/attr decode)
    let log_yaml = r#"
file_format: "1.0"
logger_provider:
  logger_configurator/development:
    default_config:
      enabled: true
      minimum_severity: info
    loggers:
      - name: "http.*"
        config:
          enabled: true
          minimum_severity: warn
          trace_based: true
"#;
    let cfg_log = parse_config_str(log_yaml).unwrap();
    let mut log_col = EventCollector::with_policies(
        2048,
        256,
        cfg_log.log_limits,
        Arc::clone(&cfg_log.logger_configurator),
        Default::default(),
        Arc::clone(&cfg_log.resource_merger),
    );
    let mut buf_log = [0u8; 512];
    let len_log = encode_log_event(
        &mut buf_log,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            observed_time_unix_nano: None,
            severity_number: 5, // DEBUG -> filtered out!
            severity_text: Some("DEBUG"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 0x01,
            }),
            body: Some(AnyValueRef::String(
                "noisy debug payload that should never be allocated",
            )),
            attrs: &inline_attrs,
        },
    )
    .unwrap();
    log_col.record_log_view(&decode_log_event(&buf_log[..len_log]).unwrap(), &dict);

    vg.bench_function("logger_config_scope_cached_filter_drop", |b| {
        b.iter(|| {
            let v = decode_log_event(black_box(&buf_log[..len_log])).unwrap();
            log_col.record_log_view(&v, &dict);
        });
    });

    vg.finish();
}

criterion_group!(benches, bench_collector_metrics);
criterion_main!(benches);
