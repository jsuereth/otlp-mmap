use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use otlp_mmap_core::codec01::{
    LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite, SpanEventWrite,
    decode_log_event, decode_measurement, decode_span_event, encode_log_event, encode_measurement,
    encode_span_event,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use std::hint::black_box;
use tempfile::tempdir;

fn bench_codecs(c: &mut Criterion) {
    let mut group = c.benchmark_group("wire_codecs");
    let mut buf = [0u8; 8192];
    let attrs = [
        TlvAttrRef::new(64, AnyValueRef::String("GET")),
        TlvAttrRef::new(88, AnyValueRef::String("/api/v1/items")),
        TlvAttrRef::new(112, AnyValueRef::Int(200)),
        TlvAttrRef::new(128, AnyValueRef::String("prod-01")),
    ];

    group.throughput(Throughput::Elements(1));
    group.bench_function("codec01_meas_attr_set_ref_enc_dec", |b| {
        let m = MeasurementWrite {
            metric_ref: 288,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Int(42),
            no_recorded_value: false,
            attr_set_ref: Some(328),
            span_context: None,
            attrs: &[],
        };
        b.iter(|| {
            let n = encode_measurement(&mut buf, black_box(&m)).unwrap();
            let v = decode_measurement(black_box(&buf[..n])).unwrap();
            black_box(v.metric_ref);
        });
    });

    group.bench_function("codec01_meas_4attrs_enc_dec", |b| {
        let m = MeasurementWrite {
            metric_ref: 288,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(14.25),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &attrs,
        };
        b.iter(|| {
            let n = encode_measurement(&mut buf, black_box(&m)).unwrap();
            let v = decode_measurement(black_box(&buf[..n])).unwrap();
            black_box(v.attr_count);
        });
    });

    group.bench_function("codec01_span_start_enc_dec", |b| {
        let ev = SpanEventWrite {
            scope_ref: 256,
            trace_id: [1; 16],
            span_id: [2; 8],
            timestamp_ns: 1_700_000_001_000_000_000,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 2,
                flags: 1,
                parent_span_id: Some([3; 8]),
                dropped_attributes_count: None,
                name: "GET /api/v1/items",
                trace_state: None,
                attrs: &attrs,
            },
        };
        b.iter(|| {
            let n = encode_span_event(&mut buf, black_box(&ev)).unwrap();
            let v = decode_span_event(black_box(&buf[..n])).unwrap();
            black_box(v.scope_ref);
        });
    });

    group.bench_function("codec01_log_4attrs_enc_dec", |b| {
        let log = LogEventWrite {
            scope_ref: 256,
            time_unix_nano: 1_700_000_001_000_000_000,
            observed_time_unix_nano: Some(1_700_000_001_000_000_100),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: Some(64),
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 1,
            }),
            body: Some(AnyValueRef::String("request completed cleanly")),
            attrs: &attrs,
        };
        b.iter(|| {
            let n = encode_log_event(&mut buf, black_box(&log)).unwrap();
            let v = decode_log_event(black_box(&buf[..n])).unwrap();
            black_box(v.severity_number);
        });
    });

    group.throughput(Throughput::Elements(32));
    group.bench_function("codec02_metrics_soa_n32_4attrs_enc_dec", |b| {
        let mut builder = MetricsBatchBuilder::new(8192);
        b.iter(|| {
            builder.clear();
            for i in 0..32u64 {
                builder
                    .try_push(
                        288,
                        1_700_000_001_000_000_000 + i * 100,
                        MetricValue::Double(12.5 + i as f64),
                        false,
                        None,
                        None,
                        &attrs,
                    )
                    .unwrap();
            }
            let n = builder.finish(&mut buf).unwrap();
            let view = decode_metrics_batch(black_box(&buf[..n])).unwrap();
            black_box(view.row_count());
        });
    });

    group.finish();
}

fn bench_rings_and_dict(c: &mut Criterion) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("bench.otlp");
    let writer =
        MmapWriter::create(&path, FileConfig::from_preset(SizingPreset::Standard8MiB)).unwrap();
    let k1 = writer.dict().intern_string("service.name").unwrap();
    let res = writer
        .dict()
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![OwnedTlvAttr {
                key_ref: k1 as u64,
                value: OwnedAnyValue::String("bench-svc".into()),
            }],
            entity_refs: vec![],
        })
        .unwrap();
    let scope = writer
        .dict()
        .write_scope(&ScopeEntry {
            resource_ref: res,
            name_ref: k1,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let mut reader = MmapReader::open(&path).unwrap();
    let mut lease = writer.lease_spsc_shard(SignalKind::Metrics).unwrap();

    // Warm dictionary L1 cache
    let _ = reader.dict().get_string(k1).unwrap();
    let _ = reader.dict().get_scope(scope).unwrap();
    let _ = reader.dict().get_resource(res).unwrap();

    let mut group = c.benchmark_group("ipc_and_dict");
    let payload = [0xABu8; 64];

    group.throughput(Throughput::Elements(64));
    group.bench_function("spsc_64b_batch64_write_drain", |b| {
        b.iter(|| {
            for _ in 0..64 {
                lease
                    .try_write_no_spill(CodecId::CompactBinary, black_box(&payload))
                    .unwrap();
            }
            let mut count = 0usize;
            reader
                .drain_lane(SignalKind::Metrics, 64, 64 * 1024, |_, _, p| {
                    count += p.len();
                })
                .unwrap();
            black_box(count);
        });
    });

    group.bench_function("mpsc_64b_batch64_write_drain", |b| {
        b.iter(|| {
            for _ in 0..64 {
                writer
                    .write_mpsc(
                        SignalKind::Logs,
                        CodecId::CompactBinary,
                        black_box(&payload),
                    )
                    .unwrap();
            }
            let mut count = 0usize;
            reader
                .drain_lane(SignalKind::Logs, 64, 64 * 1024, |_, _, p| {
                    count += p.len();
                })
                .unwrap();
            black_box(count);
        });
    });

    group.throughput(Throughput::Elements(1));
    group.bench_function("dict_l1_lookup_string", |b| {
        let dict = reader.dict();
        b.iter(|| black_box(dict.get_string(black_box(k1)).unwrap()));
    });
    group.bench_function("dict_l1_lookup_scope", |b| {
        let dict = reader.dict();
        b.iter(|| black_box(dict.get_scope(black_box(scope)).unwrap()));
    });
    group.bench_function("dict_l1_lookup_resource", |b| {
        let dict = reader.dict();
        b.iter(|| black_box(dict.get_resource(black_box(res)).unwrap()));
    });

    group.finish();
}

criterion_group!(benches, bench_codecs, bench_rings_and_dict);
criterion_main!(benches);
