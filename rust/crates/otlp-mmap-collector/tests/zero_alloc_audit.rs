//! `CountingAllocator` verification proving `0.00` steady-state heap allocations/op
//! across cached Dictionary v2 reads, Codec `0x01`/`0x02` decoding, and warm `MetricStorage`
//! aggregation (ADR-003 / ADR-004 / NFR-4).

use otlp_mmap_collector::MetricStorage;
use otlp_mmap_core::codec01::{
    MeasurementWrite, MetricValue, decode_measurement, encode_measurement,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::FileConfig;
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, TlvAttrRef};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::tempdir;

struct CountingAllocator;

static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(new_size, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

fn reset_allocs() {
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
}

fn read_allocs() -> (usize, usize) {
    (
        ALLOC_COUNT.load(Ordering::SeqCst),
        ALLOC_BYTES.load(Ordering::SeqCst),
    )
}

#[test]
fn steady_state_metric_aggregation_and_dict_cache_zero_allocs() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("zero_alloc.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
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

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::new(1_700_000_000_000_000_000);

    // Pre-encode test payloads for Codec 0x01 (attr_set_ref), Codec 0x01 (4 inline attrs),
    // and Codec 0x02 (N=32 columnar batch).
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
            if i % 2 == 0 { Some(aset_ref) } else { None },
            None,
            if i % 2 == 0 { &[] } else { &inline_attrs },
        )
        .unwrap();
    }
    let mut buf_soa = [0u8; 8192];
    let len_soa = mb.finish(&mut buf_soa).unwrap();

    // Warm up dictionary L1 caches and metric series tables (cold misses happen once)
    let _ = dict.get_string(k1).unwrap();
    let _ = dict.get_resource(res_ref).unwrap();
    let _ = dict.get_scope(scope_ref).unwrap();
    let _ = dict.get_metric_ref(metric_ref).unwrap();
    let _ = dict.get_attribute_set(aset_ref).unwrap();

    storage.record_measurement_view(&decode_measurement(&buf_aset[..len_aset]).unwrap(), dict);
    storage.record_measurement_view(
        &decode_measurement(&buf_inline[..len_inline]).unwrap(),
        dict,
    );
    storage.record_metrics_batch(&decode_metrics_batch(&buf_soa[..len_soa]).unwrap(), dict);
    assert_eq!(storage.series_count(), 2);

    // 1. Verify 0.00 allocs on 10,000 cached dictionary L1 lookups
    reset_allocs();
    for _ in 0..10_000 {
        let _ = dict.get_string(k1).unwrap();
        let _ = dict.get_scope(scope_ref).unwrap();
        let _ = dict.get_resource(res_ref).unwrap();
        let _ = dict.get_metric_ref(metric_ref).unwrap();
        let _ = dict.get_attribute_set(aset_ref).unwrap();
    }
    let (dict_allocs, dict_bytes) = read_allocs();
    assert_eq!(
        (dict_allocs, dict_bytes),
        (0, 0),
        "cached dictionary lookups must perform 0 heap allocations"
    );

    // 2. Verify 0.00 allocs on 10,000 warm Codec 0x01 attr_set_ref aggregations
    reset_allocs();
    for _ in 0..10_000 {
        let view = decode_measurement(&buf_aset[..len_aset]).unwrap();
        storage.record_measurement_view(&view, dict);
    }
    let (aset_allocs, aset_bytes) = read_allocs();
    assert_eq!(
        (aset_allocs, aset_bytes),
        (0, 0),
        "warm Codec 0x01 attr_set_ref aggregation must perform 0 heap allocations"
    );

    // 3. Verify 0.00 allocs on 10,000 warm Codec 0x01 4-inline-attr stack-probed aggregations
    reset_allocs();
    for _ in 0..10_000 {
        let view = decode_measurement(&buf_inline[..len_inline]).unwrap();
        storage.record_measurement_view(&view, dict);
    }
    let (inline_allocs, inline_bytes) = read_allocs();
    assert_eq!(
        (inline_allocs, inline_bytes),
        (0, 0),
        "warm Codec 0x01 inline-attr aggregation must perform 0 heap allocations"
    );

    // 4. Verify 0.00 allocs on 1,000 warm Codec 0x02 batches (32,000 measurements!)
    reset_allocs();
    for _ in 0..1_000 {
        let batch = decode_metrics_batch(&buf_soa[..len_soa]).unwrap();
        storage.record_metrics_batch(&batch, dict);
    }
    let (soa_allocs, soa_bytes) = read_allocs();
    assert_eq!(
        (soa_allocs, soa_bytes),
        (0, 0),
        "warm Codec 0x02 SoA batch aggregation must perform 0 heap allocations"
    );

    // 5. Verify 0.00 allocs on end-to-end ring write + R-01 atomic snapshot copy drain + decode + aggregate!
    let mut reader_mut = MmapReader::open(&path).unwrap();
    // Warm up reader_mut's dictionary cache once
    let _ = reader_mut.dict().get_metric_ref(metric_ref).unwrap();
    let _ = reader_mut.dict().get_attribute_set(aset_ref).unwrap();
    reset_allocs();
    for _ in 0..200 {
        writer
            .write_mpsc(
                otlp_mmap_core::layout::SignalKind::Metrics,
                otlp_mmap_core::layout::CodecId::CompactBinary,
                &buf_aset[..len_aset],
            )
            .unwrap();
        let dict_clone = std::sync::Arc::clone(reader_mut.dict());
        let drained = reader_mut
            .drain_lane(
                otlp_mmap_core::layout::SignalKind::Metrics,
                16,
                4096,
                |_, _, payload| {
                    let view = decode_measurement(payload).unwrap();
                    storage.record_measurement_view(&view, &dict_clone);
                },
            )
            .unwrap();
        assert_eq!(drained, 1);
    }
    let (drain_allocs, drain_bytes) = read_allocs();
    assert_eq!(
        (drain_allocs, drain_bytes),
        (0, 0),
        "R-01 atomic snapshot copy ring drain + decode + aggregation must perform 0 heap allocations"
    );

    // 6. Verify 0.00 allocs on warm filtered Sum (allowed_attr_key_refs non-empty) when no exemplar
    //    is attached, and on warm unfiltered Sum WITH sampled exemplars after initial reservoir box.
    let filtered_sum_name = d.intern_string("filtered.requests").unwrap();
    let filtered_sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: filtered_sum_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            allowed_attr_key_refs: vec![k1],
            metadata_attrs: vec![],
        })
        .unwrap();
    let unfiltered_sum_name = d.intern_string("unfiltered.requests").unwrap();
    let unfiltered_sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: unfiltered_sum_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();

    let mut buf_filtered_inline = [0u8; 256];
    let len_filtered_inline = encode_measurement(
        &mut buf_filtered_inline,
        &MeasurementWrite {
            metric_ref: filtered_sum_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &inline_attrs,
        },
    )
    .unwrap();
    let mut buf_filtered_aset = [0u8; 256];
    let len_filtered_aset = encode_measurement(
        &mut buf_filtered_aset,
        &MeasurementWrite {
            metric_ref: filtered_sum_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref),
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    let mut buf_exemplar_unfiltered = [0u8; 256];
    let len_exemplar_unfiltered = encode_measurement(
        &mut buf_exemplar_unfiltered,
        &MeasurementWrite {
            metric_ref: unfiltered_sum_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref),
            span_context: Some(otlp_mmap_core::tlv::SpanContext {
                trace_id: [0x11; 16],
                span_id: [0x22; 8],
                flags: 1,
            }),
            attrs: &[],
        },
    )
    .unwrap();

    // Warm up dictionary cache, series tables, and initial lazy reservoir box once
    let _ = dict.get_metric_ref(filtered_sum_ref).unwrap();
    let _ = dict.get_metric_ref(unfiltered_sum_ref).unwrap();
    storage.record_measurement_view(
        &decode_measurement(&buf_filtered_inline[..len_filtered_inline]).unwrap(),
        dict,
    );
    storage.record_measurement_view(
        &decode_measurement(&buf_filtered_aset[..len_filtered_aset]).unwrap(),
        dict,
    );
    storage.record_measurement_view(
        &decode_measurement(&buf_exemplar_unfiltered[..len_exemplar_unfiltered]).unwrap(),
        dict,
    );

    reset_allocs();
    for _ in 0..5_000 {
        let v1 = decode_measurement(&buf_filtered_inline[..len_filtered_inline]).unwrap();
        storage.record_measurement_view(&v1, dict);
        let v2 = decode_measurement(&buf_filtered_aset[..len_filtered_aset]).unwrap();
        storage.record_measurement_view(&v2, dict);
        let v3 = decode_measurement(&buf_exemplar_unfiltered[..len_exemplar_unfiltered]).unwrap();
        storage.record_measurement_view(&v3, dict);
    }
    let (ex_allocs, ex_bytes) = read_allocs();
    assert_eq!(
        (ex_allocs, ex_bytes),
        (0, 0),
        "warm filtered non-exemplar and warm unfiltered reservoir paths must perform 0 heap allocations"
    );
}
