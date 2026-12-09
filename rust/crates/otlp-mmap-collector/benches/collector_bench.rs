use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use otlp_mmap_collector::MetricStorage;
use otlp_mmap_core::codec01::{
    MeasurementWrite, MetricValue, decode_measurement, encode_measurement,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, TlvAttrRef};
use std::hint::black_box;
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
}

criterion_group!(benches, bench_collector_metrics);
criterion_main!(benches);
