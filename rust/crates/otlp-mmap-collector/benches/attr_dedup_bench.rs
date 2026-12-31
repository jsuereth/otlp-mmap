//! Criterion microbenchmarks for `collect_compact_attrs_dedup_capped` across attribute counts
//! (`4`, `8`, `16`, `24`, `32`, `64`, `128`), unique vs. duplicate-key workloads, and
//! linear-scan vs. `AHashMap` promotion threshold sweeps (`0`, `8`, `16`, `32`, `usize::MAX`).

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use otlp_mmap_collector::compact::{
    AttributeValueLimits, collect_compact_attrs_dedup_capped,
    collect_compact_attrs_dedup_capped_with_threshold,
};
use otlp_mmap_core::codec01::{LogEventWrite, decode_log_event, encode_log_event};
use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::FileConfig;
use otlp_mmap_core::tlv::{AnyValueRef, TlvAttrRef};
use std::hint::black_box;
use tempfile::tempdir;

const ATTR_COUNTS: &[usize] = &[4, 8, 16, 24, 32, 64, 128];

fn encode_attrs_payload(scope_ref: u32, attrs: &[TlvAttrRef<'_>]) -> Vec<u8> {
    let mut buf = vec![0u8; 16 * 1024];
    let len = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_000_000_000_000,
            observed_time_unix_nano: Some(1_700_000_000_000_000_000),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: None,
            attrs,
        },
    )
    .expect("encode log event with attrs");
    buf.truncate(len);
    buf
}

fn bench_attr_dedup(c: &mut Criterion) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("attr_dedup_bench.otlp");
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
    let scope_name = d.intern_string("bench.attr.dedup").unwrap();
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

    let key_refs: Vec<u32> = (0..128)
        .map(|i| {
            d.intern_string(&format!("service.request.attr.{i:03}"))
                .unwrap()
        })
        .collect();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    // Warm DictionaryReader L1 cache so measurements isolate attribute dedup rather than cold I/O.
    for &kr in &key_refs {
        let _ = dict.get_string(kr).unwrap();
    }

    let unique_payloads: Vec<(usize, Vec<u8>)> = ATTR_COUNTS
        .iter()
        .map(|&n| {
            let attrs: Vec<TlvAttrRef<'_>> = (0..n)
                .map(|i| TlvAttrRef::new(key_refs[i] as u64, AnyValueRef::Int(i as i64)))
                .collect();
            (n, encode_attrs_payload(scope_ref, &attrs))
        })
        .collect();

    let dup_payloads: Vec<(usize, Vec<u8>)> = ATTR_COUNTS
        .iter()
        .map(|&n| {
            let distinct = (n / 2).max(1);
            let attrs: Vec<TlvAttrRef<'_>> = (0..n)
                .map(|i| TlvAttrRef::new(key_refs[i % distinct] as u64, AnyValueRef::Int(i as i64)))
                .collect();
            (n, encode_attrs_payload(scope_ref, &attrs))
        })
        .collect();

    let limits = AttributeValueLimits::default();

    // 1. Production `collect_compact_attrs_dedup_capped` across unique & duplicate workloads.
    let mut default_group = c.benchmark_group("attr_dedup_default");
    for (n, payload) in &unique_payloads {
        default_group.throughput(Throughput::Elements(*n as u64));
        default_group.bench_with_input(BenchmarkId::new("unique", n), payload, |b, bytes| {
            let view = decode_log_event(bytes).unwrap();
            b.iter(|| {
                black_box(collect_compact_attrs_dedup_capped(
                    view.attrs(),
                    dict,
                    128,
                    limits,
                ))
            });
        });
    }
    for (n, payload) in &dup_payloads {
        default_group.throughput(Throughput::Elements(*n as u64));
        default_group.bench_with_input(BenchmarkId::new("dup_50pct", n), payload, |b, bytes| {
            let view = decode_log_event(bytes).unwrap();
            b.iter(|| {
                black_box(collect_compact_attrs_dedup_capped(
                    view.attrs(),
                    dict,
                    128,
                    limits,
                ))
            });
        });
    }
    default_group.finish();

    // 2. Crossover threshold sweep on worst-case unique keys (`0`=eager map, `8`, `16`, `32`, `MAX`=linear).
    let mut sweep_group = c.benchmark_group("attr_dedup_threshold_sweep");
    let thresholds: &[(&str, usize)] = &[
        ("t0_map", 0),
        ("t8", 8),
        ("t16", 16),
        ("t32", 32),
        ("t_linear", usize::MAX),
    ];
    for (n, payload) in &unique_payloads {
        sweep_group.throughput(Throughput::Elements(*n as u64));
        for &(label, threshold) in thresholds {
            sweep_group.bench_with_input(
                BenchmarkId::new(format!("n{n:03}"), label),
                payload,
                |b, bytes| {
                    let view = decode_log_event(bytes).unwrap();
                    b.iter(|| {
                        black_box(collect_compact_attrs_dedup_capped_with_threshold(
                            view.attrs(),
                            dict,
                            128,
                            limits,
                            threshold,
                        ))
                    });
                },
            );
        }
    }
    sweep_group.finish();
}

criterion_group!(benches, bench_attr_dedup);
criterion_main!(benches);
