//! `CountingAllocator` verification proving `0.00` steady-state heap allocations/op
//! across cached Dictionary v2 reads, Codec `0x01`/`0x02` decoding, and warm `MetricStorage`
//! aggregation (ADR-003 / ADR-004 / NFR-4).

use otlp_mmap_collector::config::parse_config_str;
use otlp_mmap_collector::{
    CollectorMetrics, EventCollector, MetricStorage, OtlpMmapExportProtocol, OtlpMmapExportStatus,
    OtlpMmapSignal,
};
use otlp_mmap_core::codec01::{
    LogEventWrite, MeasurementWrite, MetricValue, decode_log_event, decode_measurement,
    encode_log_event, encode_measurement,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::FileConfig;
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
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

    // 6. Verify 0.00 allocs with active pre-compiled Declarative Views & LoggerConfig!
    audit_precompiled_views_and_logger_config_zero_allocs(
        &writer,
        dict,
        scope_ref,
        metric_ref,
        aset_ref,
        k1,
        k2,
        k3,
        k4,
        &buf_aset[..len_aset],
        &buf_inline[..len_inline],
        &inline_attrs,
    );
}

#[allow(clippy::too_many_arguments)]
fn audit_precompiled_views_and_logger_config_zero_allocs(
    writer: &MmapWriter,
    dict: &otlp_mmap_core::dict::DictionaryReader,
    scope_ref: u32,
    metric_ref: u32,
    _aset_ref_1: u32,
    k1: u32,
    k2: u32,
    k3: u32,
    k4: u32,
    buf_aset_1: &[u8],
    buf_inline: &[u8],
    inline_attrs: &[TlvAttrRef<'_>],
) {
    let d = writer.dict();
    // Second distinct AttributeSet differing only in `server.address` (which the View drops!).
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
                    value: OwnedAnyValue::String("prod-99".into()),
                },
            ],
        })
        .unwrap();
    let mut buf_aset_2 = [0u8; 256];
    let len_aset_2 = encode_measurement(
        &mut buf_aset_2,
        &MeasurementWrite {
            metric_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Double(22.5),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref_2),
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 0x01,
            }),
            attrs: &[],
        },
    )
    .unwrap();

    // 6a. 10 non-matching views active -> 0.00 allocs
    let cfg_nm = parse_config_str(
        r#"
file_format: "1.0"
meter_provider:
  views:
    - { selector: { instrument_name: "db.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "rpc.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "jvm.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "process.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "system.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "messaging.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "gen_ai.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "net.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "dns.*" }, stream: { aggregation: { drop: {} } } }
    - { selector: { instrument_name: "tls.*" }, stream: { aggregation: { drop: {} } } }
"#,
    )
    .unwrap();
    let mut st_nm = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_nm.views),
        cfg_nm.exemplar_filter,
        cfg_nm.temporality_preference,
        cfg_nm.default_histogram_aggregation,
        cfg_nm.cardinality_limits,
        Arc::clone(&cfg_nm.resource_merger),
    );
    st_nm.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
    st_nm.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    reset_allocs();
    for _ in 0..5_000 {
        st_nm.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
        st_nm.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "10 non-matching views active must perform 0 steady-state heap allocations"
    );

    // 6b. Drop view -> 0.00 allocs
    let cfg_drop = parse_config_str(
        r#"
file_format: "1.0"
meter_provider:
  views:
    - { selector: { instrument_name: "http.server.*" }, stream: { aggregation: { drop: {} } } }
"#,
    )
    .unwrap();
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
    st_drop.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
    assert_eq!(st_drop.metric_count(), 0);
    reset_allocs();
    for _ in 0..10_000 {
        st_drop.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
        st_drop.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Drop view hot path must perform 0 heap allocations"
    );

    // 6c. Attribute-filtering view + attr_set_ref dedup collapse + multi-view fan-out (2 views) -> 0.00 allocs!
    let cfg_multi = parse_config_str(
        r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: trace_based
  views:
    - selector: { instrument_name: "http.server.duration" }
      stream:
        name: "http.server.duration.explicit"
        attribute_keys:
          included: ["http.method", "http.route", "http.status"]
          excluded: ["server.*"]
    - selector: { instrument_name: "http.server.duration" }
      stream:
        name: "http.server.duration.exp"
        aggregation:
          base2_exponential_bucket_histogram:
            max_size: 160
            max_scale: 4
        attribute_keys:
          included: ["http.method", "http.status"]
"#,
    )
    .unwrap();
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
    // Warm cold registration + cold key_decision_cache + cold attr_set_ref dedup
    st_multi.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
    st_multi.record_measurement_view(
        &decode_measurement(&buf_aset_2[..len_aset_2]).unwrap(),
        dict,
    );
    st_multi.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    // Verify aset_ref_1 & aset_ref_2 collapsed onto 1 series per view (2 regular series per view = 4 total)
    assert_eq!(st_multi.metric_count(), 2);
    assert_eq!(st_multi.series_count(), 4);

    reset_allocs();
    for _ in 0..5_000 {
        st_multi.record_measurement_view(&decode_measurement(buf_aset_1).unwrap(), dict);
        st_multi.record_measurement_view(
            &decode_measurement(&buf_aset_2[..len_aset_2]).unwrap(),
            dict,
        );
        st_multi.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Multi-view fan-out + attribute_keys filter + attr_set_ref dedup + inline stack probe must perform 0 steady-state heap allocations"
    );

    // 6d. Scope-cached LoggerConfig filtering -> 0.00 allocs on dropped logs!
    let cfg_log = parse_config_str(
        r#"
file_format: "1.0"
logger_provider:
  logger_configurator/development:
    default_config:
      enabled: true
      minimum_severity: warn
      trace_based: true
"#,
    )
    .unwrap();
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
            severity_number: 5, // DEBUG -> filtered out before body/attr decode!
            severity_text: Some("DEBUG"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 0x01,
            }),
            body: Some(AnyValueRef::String("debug body that must never allocate")),
            attrs: inline_attrs,
        },
    )
    .unwrap();
    // Warm scope_config_cache once
    log_col.record_log_view(&decode_log_event(&buf_log[..len_log]).unwrap(), dict);
    assert_eq!(log_col.len(), 0);
    assert_eq!(log_col.filtered_records(), 1);

    reset_allocs();
    for _ in 0..10_000 {
        log_col.record_log_view(&decode_log_event(&buf_log[..len_log]).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Scope-cached LoggerConfig filtered log path must perform 0 heap allocations"
    );

    // 7. Verify 0.00 allocs on warm inline TLV Array metric attribute (`ProbeVal::ArrayView`)!
    let k_tags = d.intern_string("tags").unwrap();
    let arr_elems = [AnyValueRef::String("edge"), AnyValueRef::String("prod")];
    let arr_attrs = [TlvAttrRef::new(
        k_tags as u64,
        AnyValueRef::Array(&arr_elems),
    )];
    let mut buf_arr = [0u8; 256];
    let len_arr = encode_measurement(
        &mut buf_arr,
        &MeasurementWrite {
            metric_ref,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(7.5),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &arr_attrs,
        },
    )
    .unwrap();
    let mut st_arr = MetricStorage::new(1_700_000_000_000_000_000);
    st_arr.record_measurement_view(&decode_measurement(&buf_arr[..len_arr]).unwrap(), dict);
    reset_allocs();
    for _ in 0..10_000 {
        st_arr.record_measurement_view(&decode_measurement(&buf_arr[..len_arr]).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Warm inline TLV Array metric attribute stack probe must perform 0 heap allocations"
    );

    // 8. Verify 0.00 allocs on warm filtered Sum (allowed_attr_key_refs non-empty) without exemplar
    //    and on warm filtered/unfiltered Sum WITH sampled exemplars via cached `attr_set_ref`.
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
            is_async: false,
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
            is_async: false,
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
            attrs: inline_attrs,
        },
    )
    .unwrap();
    let mut buf_filtered_aset_ex = [0u8; 256];
    let len_filtered_aset_ex = encode_measurement(
        &mut buf_filtered_aset_ex,
        &MeasurementWrite {
            metric_ref: filtered_sum_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref_2),
            span_context: Some(SpanContext {
                trace_id: [0x11; 16],
                span_id: [0x22; 8],
                flags: 1,
            }),
            attrs: &[],
        },
    )
    .unwrap();
    let mut buf_unfiltered_aset_ex = [0u8; 256];
    let len_unfiltered_aset_ex = encode_measurement(
        &mut buf_unfiltered_aset_ex,
        &MeasurementWrite {
            metric_ref: unfiltered_sum_ref,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref_2),
            span_context: Some(SpanContext {
                trace_id: [0x33; 16],
                span_id: [0x44; 8],
                flags: 1,
            }),
            attrs: &[],
        },
    )
    .unwrap();

    let mut st_ex = MetricStorage::new(1_700_000_000_000_000_000);
    let _ = dict.get_metric_ref(filtered_sum_ref).unwrap();
    let _ = dict.get_metric_ref(unfiltered_sum_ref).unwrap();
    st_ex.record_measurement_view(
        &decode_measurement(&buf_filtered_inline[..len_filtered_inline]).unwrap(),
        dict,
    );
    st_ex.record_measurement_view(
        &decode_measurement(&buf_filtered_aset_ex[..len_filtered_aset_ex]).unwrap(),
        dict,
    );
    st_ex.record_measurement_view(
        &decode_measurement(&buf_unfiltered_aset_ex[..len_unfiltered_aset_ex]).unwrap(),
        dict,
    );

    reset_allocs();
    for _ in 0..5_000 {
        st_ex.record_measurement_view(
            &decode_measurement(&buf_filtered_inline[..len_filtered_inline]).unwrap(),
            dict,
        );
        st_ex.record_measurement_view(
            &decode_measurement(&buf_filtered_aset_ex[..len_filtered_aset_ex]).unwrap(),
            dict,
        );
        st_ex.record_measurement_view(
            &decode_measurement(&buf_unfiltered_aset_ex[..len_unfiltered_aset_ex]).unwrap(),
            dict,
        );
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Warm filtered non-exemplar and cached attr_set_ref exemplar reservoir paths must perform 0 heap allocations"
    );

    // 9. Verify 0.00 allocs on Weaver-generated CollectorMetrics wrapper hot-path updates
    let obs_metrics = CollectorMetrics::new();
    reset_allocs();
    for _ in 0..10_000 {
        obs_metrics.frames_drained.add(OtlpMmapSignal::Metrics, 32);
        obs_metrics.export_batches.inc(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapExportStatus::Ok,
            OtlpMmapSignal::Metrics,
        );
        obs_metrics.export_duration.record(
            OtlpMmapExportProtocol::Otlp,
            OtlpMmapSignal::Metrics,
            std::time::Duration::from_micros(250),
        );
        obs_metrics.export_queue_drops.inc(OtlpMmapSignal::Logs);
        obs_metrics
            .export_retries
            .inc(OtlpMmapExportProtocol::Otap, OtlpMmapSignal::Traces);
    }
    let (obs_allocs, obs_bytes) = read_allocs();
    assert_eq!(
        (obs_allocs, obs_bytes),
        (0, 0),
        "CollectorMetrics lock-free updates must perform 0 heap allocations"
    );

    // 10. Verify 0.00 allocs under `exemplar_filter: always_on` for warm traceless (`span_context: None`)
    //     measurements on cached `attr_set_ref` (with filtered attrs) and unfiltered inline attrs.
    let cfg_ao = parse_config_str(
        r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: always_on
"#,
    )
    .unwrap();
    let mut buf_filtered_aset_none = [0u8; 256];
    let len_filtered_aset_none = encode_measurement(
        &mut buf_filtered_aset_none,
        &MeasurementWrite {
            metric_ref: filtered_sum_ref,
            time_unix_nano: 1_700_000_003_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: Some(aset_ref_2),
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    let mut buf_unfiltered_inline_none = [0u8; 256];
    let len_unfiltered_inline_none = encode_measurement(
        &mut buf_unfiltered_inline_none,
        &MeasurementWrite {
            metric_ref: unfiltered_sum_ref,
            time_unix_nano: 1_700_000_003_000_000_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: inline_attrs,
        },
    )
    .unwrap();

    let mut st_ao = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg_ao.views),
        cfg_ao.exemplar_filter,
        cfg_ao.temporality_preference,
        cfg_ao.default_histogram_aggregation,
        cfg_ao.cardinality_limits,
        Arc::clone(&cfg_ao.resource_merger),
    );
    // Warm cold series + lazy reservoir Box/bucket_exemplars Vec allocation once
    st_ao.record_measurement_view(
        &decode_measurement(&buf_filtered_aset_none[..len_filtered_aset_none]).unwrap(),
        dict,
    );
    st_ao.record_measurement_view(
        &decode_measurement(&buf_unfiltered_inline_none[..len_unfiltered_inline_none]).unwrap(),
        dict,
    );
    st_ao.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);

    reset_allocs();
    for _ in 0..5_000 {
        st_ao.record_measurement_view(
            &decode_measurement(&buf_filtered_aset_none[..len_filtered_aset_none]).unwrap(),
            dict,
        );
        st_ao.record_measurement_view(
            &decode_measurement(&buf_unfiltered_inline_none[..len_unfiltered_inline_none]).unwrap(),
            dict,
        );
        st_ao.record_measurement_view(&decode_measurement(buf_inline).unwrap(), dict);
    }
    assert_eq!(
        read_allocs(),
        (0, 0),
        "Warm ExemplarFilter::AlwaysOn traceless exemplar paths must perform 0 heap allocations"
    );
}
