//! Byte-for-byte conformance verification against all 20 hex vectors in
//! `spec/CONFORMANCE_VECTORS.md`.

use otlp_mmap_core::codec01::{
    FrameEnvelope, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyView,
    SpanEventBodyWrite, SpanEventWrite, decode_log_event, decode_measurement, decode_span_event,
    encode_framed, encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::codec02::{MetricsBatchBuilder, decode_metrics_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, DictEntry, MetricRefEntry, ResourceEntry, ScopeEntry,
    Temporality, decode_dict_entry, encode_attribute_set_entry, encode_metric_ref_entry,
    encode_resource_entry, encode_scope_entry, encode_string_entry,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{
    CodecId, FileConfig, FileHeader, LaneDescriptor, SignalKind, feature_flags,
};
use otlp_mmap_core::tlv::{
    AnyValueRef, AnyValueView, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef,
};
use tempfile::tempdir;

const START_TS: u64 = 1_700_000_000_000_000_000;
const T1: u64 = 1_700_000_001_000_000_000;
const T2: u64 = 1_700_000_001_000_500_000;
const T3: u64 = 1_700_000_001_001_000_000;
const TRACE_ID: [u8; 16] = [
    0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10,
];
const SPAN_ID: [u8; 8] = [0xA1, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7, 0xA8];
const PARENT_SPAN_ID: [u8; 8] = [0xB1, 0xB2, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7, 0xB8];

fn parse_hex(s: &str) -> Vec<u8> {
    let mut out = Vec::new();
    for line in s.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let hex_part = match trimmed.split_once(':') {
            Some((_, rhs)) => rhs,
            None => trimmed,
        };
        for tok in hex_part.split_whitespace() {
            out.push(u8::from_str_radix(tok, 16).expect("valid hex byte"));
        }
    }
    out
}

#[test]
fn vector_01_file_header() {
    let expected = parse_hex(
        "
        0000: 4F 54 4C 50 4D 4D 50 32 02 00 00 00 0B 00 00 00
        0010: 00 00 2A 36 FE 9C 97 17 00 01 00 00 00 00 00 00
        0020: 00 34 00 00 00 00 00 00 00 00 00 04 00 00 00 00
        0030: 08 07 06 05 04 03 02 01 92 10 00 00 00 00 00 00
        0040: 00 00 2A 36 FE 9C 97 17 01 00 00 00 00 00 00 00
        0050: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        0060: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        0070: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        0080: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        0090: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00A0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00B0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00C0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00D0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00E0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        00F0: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        ",
    );
    assert_eq!(expected.len(), 256);

    let dir = tempdir().unwrap();
    let path = dir.path().join("vec1.otlp");
    let writer = MmapWriter::create_with_params(
        &path,
        FileConfig::minimal_conformance(),
        START_TS,
        0x0102_0304_0506_0708,
        4242,
    )
    .unwrap();

    assert_eq!(writer.raw_header_bytes().as_slice(), expected.as_slice());

    let decoded = FileHeader::decode(&expected).unwrap();
    assert_eq!(decoded.version, 2);
    assert_eq!(
        decoded.feature_flags,
        feature_flags::HAS_FUTEX_WAKEUP
            | feature_flags::HAS_COLUMNAR_SOA
            | feature_flags::HAS_ATTR_SET_DICT
    );
    assert_eq!(decoded.start_time_unix_nano, START_TS);
    assert_eq!(decoded.lane_dir_offset, 256);
    assert_eq!(decoded.dict_offset, 13_312);
    assert_eq!(decoded.max_dict_bytes, 67_108_864);
    assert_eq!(decoded.file_generation, 0x0102_0304_0506_0708);
    assert_eq!(decoded.producer_pid, 4242);
    assert_eq!(decoded.producer_state, 1);
    assert_eq!(decoded.encode().as_slice(), expected.as_slice());
}

#[test]
fn vector_02_lane_descriptor() {
    let expected = parse_hex(
        "
        0000: 01 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        0010: 00 00 00 00 00 00 00 00 C0 01 00 00 00 00 00 00
        0020: 00 10 00 00 00 00 00 00 00 02 00 00 02 00 00 00
        0030: 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        ",
    );
    assert_eq!(expected.len(), 64);

    let dir = tempdir().unwrap();
    let path = dir.path().join("vec2.otlp");
    let writer = MmapWriter::create_with_params(
        &path,
        FileConfig::minimal_conformance(),
        START_TS,
        0x0102_0304_0506_0708,
        4242,
    )
    .unwrap();

    assert_eq!(
        writer.raw_lane_descriptor_bytes(0).as_slice(),
        expected.as_slice()
    );

    let decoded = LaneDescriptor::decode(&expected, 0).unwrap();
    assert_eq!(decoded.signal_kind, 1);
    assert_eq!(decoded.num_spsc_shards, 0);
    assert_eq!(decoded.mpsc_offset, 448);
    assert_eq!(decoded.mpsc_capacity, 4096);
    assert_eq!(decoded.max_frame_size, 512);
    assert_eq!(decoded.default_codec, 2);
    assert_eq!(decoded.encode().as_slice(), expected.as_slice());
}

#[test]
fn vector_03_all_11_dictionary_entries_and_live_mmap() {
    // Vectors 3a (7 strings) + 3b (Resource) + 3c (Scope) + 3d (MetricRef) + 3e (AttributeSet) = 11 vectors!
    let v_str_service_name = parse_hex(
        "
        0000: 14 00 00 00 01 00 00 00 73 65 72 76 69 63 65 2E
        0010: 6E 61 6D 65 00 00 00 00
        ",
    );
    let v_str_otlp_demo = parse_hex(
        "
        0000: 11 00 00 00 01 00 00 00 6F 74 6C 70 2E 64 65 6D
        0010: 6F 00 00 00 00 00 00 00
        ",
    );
    let v_str_version = parse_hex("0000: 0D 00 00 00 01 00 00 00 31 2E 30 2E 30 00 00 00");
    let v_str_metric_name = parse_hex(
        "
        0000: 16 00 00 00 01 00 00 00 68 74 74 70 2E 72 65 71
        0010: 2E 63 6F 75 6E 74 00 00
        ",
    );
    let v_str_unit = parse_hex("0000: 0D 00 00 00 01 00 00 00 7B 72 65 71 7D 00 00 00");
    let v_str_http_method = parse_hex(
        "
        0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 6D 65 74
        0010: 68 6F 64 00 00 00 00 00
        ",
    );
    let v_str_http_status = parse_hex(
        "
        0000: 13 00 00 00 01 00 00 00 68 74 74 70 2E 73 74 61
        0010: 74 75 73 00 00 00 00 00
        ",
    );
    let v_resource = parse_hex(
        "
        0000: 22 00 00 00 02 00 00 00 00 00 00 00 00 00 00 00
        0010: 01 00 00 00 81 40 00 00 00 08 63 68 65 63 6B 6F
        0020: 75 74 00 00 00 00 00 00
        ",
    );
    let v_scope = parse_hex(
        "
        0000: 20 00 00 00 03 00 00 00 D8 00 00 00 58 00 00 00
        0010: 70 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00
        ",
    );
    let v_metric_ref = parse_hex(
        "
        0000: 28 00 00 00 04 00 00 00 00 01 00 00 80 00 00 00
        0010: 00 00 00 00 98 00 00 00 00 00 00 00 00 00 00 00
        0020: 02 02 01 00 00 00 00 00
        ",
    );
    let v_attr_set = parse_hex(
        "
        0000: 1E 00 00 00 05 00 00 00 02 00 00 00 81 A8 00 00
        0010: 00 03 47 45 54 04 C0 00 00 00 C8 00 00 00 00 00
        ",
    );

    // 1. Direct encode/decode verification for all 11 vectors
    let str_cases = [
        ("service.name", &v_str_service_name),
        ("otlp.demo", &v_str_otlp_demo),
        ("1.0.0", &v_str_version),
        ("http.req.count", &v_str_metric_name),
        ("{req}", &v_str_unit),
        ("http.method", &v_str_http_method),
        ("http.status", &v_str_http_status),
    ];
    for (s, expected) in str_cases {
        let enc = encode_string_entry(s).unwrap();
        assert_eq!(enc, *expected, "string encode mismatch for {s}");
        let (dec, aligned) = decode_dict_entry(expected).unwrap();
        assert_eq!(aligned, expected.len());
        assert_eq!(dec, DictEntry::String(s.to_owned()));
    }

    let resource = ResourceEntry {
        schema_url_ref: 0,
        dropped_attributes_count: 0,
        attributes: vec![OwnedTlvAttr {
            key_ref: 64,
            value: OwnedAnyValue::String("checkout".into()),
        }],
        entity_refs: vec![],
    };
    assert_eq!(encode_resource_entry(&resource).unwrap(), v_resource);
    assert_eq!(
        decode_dict_entry(&v_resource).unwrap(),
        (DictEntry::Resource(resource.clone()), 40)
    );

    let scope = ScopeEntry {
        resource_ref: 216,
        name_ref: 88,
        version_ref: 112,
        schema_url_ref: 0,
        dropped_attributes_count: 0,
        attributes: vec![],
    };
    assert_eq!(encode_scope_entry(&scope).unwrap(), v_scope);
    assert_eq!(
        decode_dict_entry(&v_scope).unwrap(),
        (DictEntry::Scope(scope.clone()), 32)
    );

    let metric_ref = MetricRefEntry {
        scope_ref: 256,
        name_ref: 128,
        description_ref: 0,
        unit_ref: 152,
        start_time_unix_nano: 0,
        temporality: Temporality::Cumulative,
        aggregation: AggregationConfig::Sum { is_monotonic: true },
        is_async: false,
        allowed_attr_key_refs: vec![],
        metadata_attrs: vec![],
    };
    assert_eq!(encode_metric_ref_entry(&metric_ref).unwrap(), v_metric_ref);
    assert_eq!(
        decode_dict_entry(&v_metric_ref).unwrap(),
        (DictEntry::MetricRef(metric_ref.clone()), 40)
    );

    let attr_set = AttributeSetEntry {
        attributes: vec![
            OwnedTlvAttr {
                key_ref: 168,
                value: OwnedAnyValue::String("GET".into()),
            },
            OwnedTlvAttr {
                key_ref: 192,
                value: OwnedAnyValue::Int(200),
            },
        ],
    };
    assert_eq!(encode_attribute_set_entry(&attr_set).unwrap(), v_attr_set);
    assert_eq!(
        decode_dict_entry(&v_attr_set).unwrap(),
        (DictEntry::AttributeSet(attr_set.clone()), 32)
    );

    // 2. Live MmapWriter -> MmapReader offset & end verification
    let dir = tempdir().unwrap();
    let path = dir.path().join("dict.otlp");
    let writer = MmapWriter::create_with_params(
        &path,
        FileConfig::minimal_conformance(),
        START_TS,
        0x0102_0304_0506_0708,
        4242,
    )
    .unwrap();
    let d = writer.dict();
    assert_eq!(d.intern_string("service.name").unwrap(), 64);
    assert_eq!(d.intern_string("otlp.demo").unwrap(), 88);
    assert_eq!(d.intern_string("1.0.0").unwrap(), 112);
    assert_eq!(d.intern_string("http.req.count").unwrap(), 128);
    assert_eq!(d.intern_string("{req}").unwrap(), 152);
    assert_eq!(d.intern_string("http.method").unwrap(), 168);
    assert_eq!(d.intern_string("http.status").unwrap(), 192);
    assert_eq!(d.write_resource(&resource).unwrap(), 216);
    assert_eq!(d.write_scope(&scope).unwrap(), 256);
    assert_eq!(d.write_metric_ref(&metric_ref).unwrap(), 288);
    assert_eq!(d.write_attribute_set(&attr_set).unwrap(), 328);
    assert_eq!(d.current_end(), 360);
    assert_eq!(d.num_entries(), 11);

    let reader = MmapReader::open(&path).unwrap();
    assert_eq!(
        reader.dict().get_string(64).unwrap().as_str(),
        "service.name"
    );
    assert_eq!(*reader.dict().get_resource(216).unwrap(), resource);
    assert_eq!(*reader.dict().get_scope(256).unwrap(), scope);
    assert_eq!(*reader.dict().get_metric_ref(288).unwrap(), metric_ref);
    assert_eq!(*reader.dict().get_attribute_set(328).unwrap(), attr_set);
}

#[test]
fn vector_04a_and_04b_codec01_measurements() {
    // 4a: Steady-State Measurement Using attr_set_ref
    let expected_4a = parse_hex(
        "
        0000: 24 00 00 00 01 01 00 00 04 00 00 00 20 01 00 00
        0010: 00 CA C4 71 FE 9C 97 17 2A 00 00 00 00 00 00 00
        0020: 48 01 00 00 00 00 00 00
        ",
    );
    let mut payload = [0u8; 256];
    let plen = encode_measurement(
        &mut payload,
        &MeasurementWrite {
            metric_ref: 288,
            time_unix_nano: T1,
            value: MetricValue::Int(42),
            no_recorded_value: false,
            attr_set_ref: Some(328),
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    let mut framed = [0u8; 256];
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Metrics,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected_4a.as_slice());

    let env = FrameEnvelope::decode(&expected_4a).unwrap();
    assert_eq!(env.frame_len, 36);
    assert_eq!(env.codec_id, CodecId::CompactBinary);
    assert_eq!(env.signal_kind, SignalKind::Metrics);
    let dec = decode_measurement(&expected_4a[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.metric_ref, 288);
    assert_eq!(dec.time_unix_nano, T1);
    assert_eq!(dec.value, MetricValue::Int(42));
    assert_eq!(dec.attr_set_ref, Some(328));
    assert_eq!(dec.attr_count, 0);

    // 4b: Double 14.25 + 2 inline TLV attributes
    let expected_4b = parse_hex(
        "
        0000: 32 00 00 00 01 01 00 00 01 02 00 00 20 01 00 00
        0010: 00 CA C4 71 FE 9C 97 17 00 00 00 00 00 80 2C 40
        0020: 81 A8 00 00 00 03 47 45 54 04 C0 00 00 00 C8 00
        0030: 00 00 00 00 00 00 00 00
        ",
    );
    let attrs = [
        TlvAttrRef::new(168, AnyValueRef::String("GET")),
        TlvAttrRef::new(192, AnyValueRef::Int(200)),
    ];
    let plen = encode_measurement(
        &mut payload,
        &MeasurementWrite {
            metric_ref: 288,
            time_unix_nano: T1,
            value: MetricValue::Double(14.25),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &attrs,
        },
    )
    .unwrap();
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Metrics,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected_4b.as_slice());

    let env = FrameEnvelope::decode(&expected_4b).unwrap();
    assert_eq!(env.frame_len, 50);
    let dec = decode_measurement(&expected_4b[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.value, MetricValue::Double(14.25));
    let dec_attrs: Vec<_> = dec.attrs().map(|r| r.unwrap()).collect();
    assert_eq!(dec_attrs.len(), 2);
    assert_eq!(dec_attrs[0].key_ref, 168);
    assert_eq!(dec_attrs[0].value, AnyValueView::String("GET"));
    assert_eq!(dec_attrs[1].key_ref, 192);
    assert_eq!(dec_attrs[1].value, AnyValueView::Int(200));
}

#[test]
fn vector_05a_05b_05c_codec01_span_lifecycle() {
    let mut payload = [0u8; 256];
    let mut framed = [0u8; 256];

    // 5a: StartSpan
    let expected_5a = parse_hex(
        "
        0000: 50 00 00 00 01 02 00 00 01 01 01 00 00 01 00 00
        0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
        0020: A1 A2 A3 A4 A5 A6 A7 A8 00 CA C4 71 FE 9C 97 17
        0030: 02 00 00 00 01 00 00 00 B1 B2 B3 B4 B5 B6 B7 B8
        0040: 05 00 47 45 54 20 2F 81 A8 00 00 00 03 47 45 54
        ",
    );
    let attrs_5a = [TlvAttrRef::new(168, AnyValueRef::String("GET"))];
    let plen = encode_span_event(
        &mut payload,
        &SpanEventWrite {
            scope_ref: 256,
            trace_id: TRACE_ID,
            span_id: SPAN_ID,
            timestamp_ns: T1,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 2,
                flags: 1,
                parent_span_id: Some(PARENT_SPAN_ID),
                dropped_attributes_count: None,
                name: "GET /",
                trace_state: None,
                attrs: &attrs_5a,
            },
        },
    )
    .unwrap();
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Traces,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected_5a.as_slice());

    let env = FrameEnvelope::decode(&expected_5a).unwrap();
    let dec = decode_span_event(&expected_5a[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.scope_ref, 256);
    assert_eq!(dec.trace_id, TRACE_ID);
    assert_eq!(dec.span_id, SPAN_ID);
    assert_eq!(dec.timestamp_ns, T1);
    match dec.body {
        SpanEventBodyView::StartSpan {
            span_kind,
            flags,
            parent_span_id,
            name,
            attr_count,
            ..
        } => {
            assert_eq!(span_kind, 2);
            assert_eq!(flags, 1);
            assert_eq!(parent_span_id, Some(PARENT_SPAN_ID));
            assert_eq!(name, "GET /");
            assert_eq!(attr_count, 1);
        }
        other => panic!("unexpected body: {other:?}"),
    }

    // 5b: AddEvent
    let expected_5b = parse_hex(
        "
        0000: 40 00 00 00 01 02 00 00 07 00 01 00 00 01 00 00
        0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
        0020: A1 A2 A3 A4 A5 A6 A7 A8 20 6B CC 71 FE 9C 97 17
        0030: 05 00 64 62 2E 6F 6B 04 C0 00 00 00 C8 00 00 00
        ",
    );
    let attrs_5b = [TlvAttrRef::new(192, AnyValueRef::Int(200))];
    let plen = encode_span_event(
        &mut payload,
        &SpanEventWrite {
            scope_ref: 256,
            trace_id: TRACE_ID,
            span_id: SPAN_ID,
            timestamp_ns: T2,
            body: SpanEventBodyWrite::AddEvent {
                dropped_attributes_count: None,
                name: "db.ok",
                attrs: &attrs_5b,
            },
        },
    )
    .unwrap();
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Traces,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected_5b.as_slice());

    let env = FrameEnvelope::decode(&expected_5b).unwrap();
    let dec = decode_span_event(&expected_5b[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.timestamp_ns, T2);
    match dec.body {
        SpanEventBodyView::AddEvent {
            name, attr_count, ..
        } => {
            assert_eq!(name, "db.ok");
            assert_eq!(attr_count, 1);
        }
        other => panic!("unexpected body: {other:?}"),
    }

    // 5c: EndSpan
    let expected_5c = parse_hex(
        "
        0000: 34 00 00 00 01 02 00 00 02 00 00 00 00 01 00 00
        0010: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
        0020: A1 A2 A3 A4 A5 A6 A7 A8 40 0C D4 71 FE 9C 97 17
        0030: 01 00 00 00 00 00 00 00
        ",
    );
    let plen = encode_span_event(
        &mut payload,
        &SpanEventWrite {
            scope_ref: 256,
            trace_id: TRACE_ID,
            span_id: SPAN_ID,
            timestamp_ns: T3,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Traces,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected_5c.as_slice());

    let env = FrameEnvelope::decode(&expected_5c).unwrap();
    assert_eq!(env.frame_len, 52);
    let dec = decode_span_event(&expected_5c[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.timestamp_ns, T3);
    assert_eq!(
        dec.body,
        SpanEventBodyView::EndSpan {
            status_code: 1,
            dropped_attributes_count: 0,
            dropped_events_count: 0,
            dropped_links_count: 0,
            status_message: None,
        }
    );
}

#[test]
fn vector_06_codec01_log_event() {
    let expected = parse_hex(
        "
        0000: 52 00 00 00 01 03 00 00 1D 09 01 00 00 01 00 00
        0010: 00 CA C4 71 FE 9C 97 17 64 CA C4 71 FE 9C 97 17
        0020: 01 02 03 04 05 06 07 08 09 0A 0B 0C 0D 0E 0F 10
        0030: A1 A2 A3 A4 A5 A6 A7 A8 01 00 00 00 04 00 49 4E
        0040: 46 4F 81 05 68 65 6C 6C 6F 04 C0 00 00 00 C8 00
        0050: 00 00 00 00 00 00 00 00
        ",
    );
    let attrs = [TlvAttrRef::new(192, AnyValueRef::Int(200))];
    let mut payload = [0u8; 256];
    let plen = encode_log_event(
        &mut payload,
        &LogEventWrite {
            scope_ref: 256,
            time_unix_nano: T1,
            observed_time_unix_nano: Some(T1 + 100),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: TRACE_ID,
                span_id: SPAN_ID,
                flags: 1,
            }),
            body: Some(AnyValueRef::String("hello")),
            attrs: &attrs,
        },
    )
    .unwrap();
    let mut framed = [0u8; 256];
    let flen = encode_framed(
        &mut framed,
        CodecId::CompactBinary,
        SignalKind::Logs,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected.as_slice());

    let env = FrameEnvelope::decode(&expected).unwrap();
    assert_eq!(env.frame_len, 82);
    let dec = decode_log_event(&expected[8..env.frame_len as usize]).unwrap();
    assert_eq!(dec.scope_ref, 256);
    assert_eq!(dec.time_unix_nano, T1);
    assert_eq!(dec.observed_time_unix_nano, Some(T1 + 100));
    assert_eq!(dec.severity_number, 9);
    assert_eq!(dec.severity_text, Some("INFO"));
    assert_eq!(dec.body, Some(AnyValueView::String("hello")));
    let dec_attrs: Vec<_> = dec.attrs().map(|r| r.unwrap()).collect();
    assert_eq!(dec_attrs.len(), 1);
    assert_eq!(dec_attrs[0].key_ref, 192);
    assert_eq!(dec_attrs[0].value, AnyValueView::Int(200));
}

#[test]
fn vector_07_codec02_columnar_soa_metrics() {
    let expected = parse_hex(
        "
        0000: 71 00 00 00 02 01 00 00 02 00 03 00 20 01 00 00
        0010: 00 CA C4 71 FE 9C 97 17 04 00 00 00 03 00 00 00
        0020: 00 00 00 00 00 00 00 00 0A 00 00 00 00 00 00 00
        0030: 00 00 00 00 00 00 04 40 00 00 00 00 E8 03 00 00
        0040: 00 01 00 00 A8 00 00 00 C0 00 00 00 A8 00 00 00
        0050: C0 00 00 00 00 00 03 00 C8 00 00 00 00 00 03 00
        0060: C9 00 00 00 00 00 02 00 04 00 01 04 01 04 47 45
        0070: 54 00 00 00 00 00 00 00
        ",
    );
    assert_eq!(expected.len(), 120);

    let mut builder = MetricsBatchBuilder::new(8192);
    assert!(
        builder
            .try_push(
                288,
                T1,
                MetricValue::Int(10),
                false,
                None,
                None,
                &[
                    TlvAttrRef::new(168, AnyValueRef::String("GET")),
                    TlvAttrRef::new(192, AnyValueRef::Int(200)),
                ],
            )
            .unwrap()
    );
    assert!(
        builder
            .try_push(
                288,
                T1 + 1000,
                MetricValue::Double(2.5),
                false,
                None,
                None,
                &[
                    TlvAttrRef::new(168, AnyValueRef::String("GET")),
                    TlvAttrRef::new(192, AnyValueRef::Int(201)),
                ],
            )
            .unwrap()
    );

    let mut payload = [0u8; 512];
    let plen = builder.finish(&mut payload).unwrap();
    let mut framed = [0u8; 512];
    let flen = encode_framed(
        &mut framed,
        CodecId::ColumnarSoa,
        SignalKind::Metrics,
        &payload[..plen],
    )
    .unwrap();
    assert_eq!(&framed[..flen], expected.as_slice());

    let env = FrameEnvelope::decode(&expected).unwrap();
    assert_eq!(env.frame_len, 113);
    assert_eq!(env.codec_id, CodecId::ColumnarSoa);
    let view = decode_metrics_batch(&expected[8..env.frame_len as usize]).unwrap();
    assert_eq!(view.row_count(), 2);
    assert_eq!(view.metric_ref(0), 288);
    assert_eq!(view.metric_ref(1), 288);
    assert_eq!(view.timestamp_ns(0), T1);
    assert_eq!(view.timestamp_ns(1), T1 + 1000);
    assert_eq!(view.value(0), MetricValue::Int(10));
    assert_eq!(view.value(1), MetricValue::Double(2.5));
    assert_eq!(view.csr.string_arena(), "GET");

    let r0: Vec<_> = view.csr.row_attrs(0).map(|r| r.unwrap()).collect();
    let r1: Vec<_> = view.csr.row_attrs(1).map(|r| r.unwrap()).collect();
    assert_eq!(r0[0].value, AnyValueView::String("GET"));
    assert_eq!(r0[1].value, AnyValueView::Int(200));
    assert_eq!(r1[0].value, AnyValueView::String("GET"));
    assert_eq!(r1[1].value, AnyValueView::Int(201));
}
