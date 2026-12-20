//! Adversarial, truncation, multi-threaded ring, dictionary growth, and cross-process
//! `fork()` shared-futex & tombstone recovery tests for `otlp-mmap-core`.

use otlp_mmap_core::codec01::{
    LinkRecordWrite, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyView,
    SpanEventBodyWrite, SpanEventKind, SpanEventWrite, decode_log_event, decode_measurement,
    decode_span_event, encode_framed, encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::codec02::{
    LogsBatchBuilder, MetricsBatchBuilder, TraceAuxView, TraceAuxWrite, TracesBatchBuilder,
    decode_logs_batch, decode_metrics_batch, decode_traces_batch,
};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, DictEntry, EntityRefEntry, MetricRefEntry, ResourceEntry, ScopeEntry,
    Temporality, decode_dict_entry, encode_metric_ref_entry, encode_resource_entry,
};
use otlp_mmap_core::error::{DictError, ProtocolError, RingWriteError};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{
    CodecId, FileConfig, FileHeader, LaneConfig, LaneDescriptor, ProducerState, SignalKind,
    SizingPreset, feature_flags,
};
use otlp_mmap_core::tlv::{
    AnyValueRef, AnyValueView, OwnedAnyValue, OwnedTlvAttr, SliceReader, SpanContext, TlvAttrRef,
    decode_any_value, encode_owned_any_value,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;

#[test]
fn exhaustive_prefix_truncation_zero_panics() {
    let mut buf = [0u8; 2048];
    let attrs = [
        TlvAttrRef::new(64, AnyValueRef::String("GET")),
        TlvAttrRef::new(88, AnyValueRef::Int(200)),
        TlvAttrRef::new(112, AnyValueRef::Double(3.5)),
        TlvAttrRef::new(128, AnyValueRef::Bool(true)),
        TlvAttrRef::new(152, AnyValueRef::Bytes(&[1, 2, 3, 4])),
    ];

    // 1. Measurement
    let mlen = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: 288,
            time_unix_nano: 1_700_000_000_000_000_000,
            value: MetricValue::Double(99.5),
            no_recorded_value: false,
            attr_set_ref: Some(328),
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 1,
            }),
            attrs: &attrs,
        },
    )
    .unwrap();
    let mbytes = buf[..mlen].to_vec();
    for cut in 0..mbytes.len() {
        assert!(decode_measurement(&mbytes[..cut]).is_err());
    }
    assert!(decode_measurement(&mbytes).is_ok());

    // 2. SpanEvent (StartSpan)
    let slen = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref: 256,
            trace_id: [3; 16],
            span_id: [4; 8],
            timestamp_ns: 42,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 2,
                flags: 1,
                parent_span_id: Some([5; 8]),
                dropped_attributes_count: Some(2),
                name: "op",
                trace_state: Some("k=v"),
                attrs: &attrs,
            },
        },
    )
    .unwrap();
    let sbytes = buf[..slen].to_vec();
    for cut in 0..sbytes.len() {
        assert!(decode_span_event(&sbytes[..cut]).is_err());
    }
    assert!(decode_span_event(&sbytes).is_ok());

    // 3. LogEvent
    let llen = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref: 256,
            time_unix_nano: 100,
            observed_time_unix_nano: Some(105),
            severity_number: 17,
            severity_text: Some("ERROR"),
            event_name_ref: Some(64),
            dropped_attributes_count: Some(1),
            span_context: Some(SpanContext {
                trace_id: [9; 16],
                span_id: [8; 8],
                flags: 1,
            }),
            body: Some(AnyValueRef::String("boom")),
            attrs: &attrs,
        },
    )
    .unwrap();
    let lbytes = buf[..llen].to_vec();
    for cut in 0..lbytes.len() {
        assert!(decode_log_event(&lbytes[..cut]).is_err());
    }
    assert!(decode_log_event(&lbytes).is_ok());

    // 4. Codec 0x02 Metrics
    let mut mb = MetricsBatchBuilder::new(8192);
    mb.try_push(
        288,
        1000,
        MetricValue::Int(7),
        false,
        Some(328),
        Some(SpanContext {
            trace_id: [7; 16],
            span_id: [6; 8],
            flags: 1,
        }),
        &attrs,
    )
    .unwrap();
    let clen = mb.finish(&mut buf).unwrap();
    let cbytes = buf[..clen].to_vec();
    for cut in 0..cbytes.len() {
        assert!(decode_metrics_batch(&cbytes[..cut]).is_err());
    }
    assert!(decode_metrics_batch(&cbytes).is_ok());

    // 5. Codec 0x02 Traces & Logs
    let mut tb = TracesBatchBuilder::new(8192);
    tb.push_row(
        100,
        256,
        1,
        "span-a",
        [1; 16],
        [2; 8],
        SpanEventKind::StartSpan,
        2,
        &attrs[..2],
        Some(TraceAuxWrite::StartAux {
            row_idx: 0,
            parent_span_id: [3; 8],
            trace_state: "a=1",
            dropped_attributes_count: 1,
        }),
    )
    .unwrap();
    let tlen = tb.finish(&mut buf).unwrap();
    let tbytes = buf[..tlen].to_vec();
    for cut in 0..tbytes.len() {
        assert!(decode_traces_batch(&tbytes[..cut]).is_err());
    }
    assert!(decode_traces_batch(&tbytes).is_ok());

    let mut lb = LogsBatchBuilder::new(8192);
    lb.push_row(
        200,
        256,
        64,
        9,
        AnyValueRef::String("msg"),
        Some(205),
        Some("INFO"),
        Some(SpanContext {
            trace_id: [1; 16],
            span_id: [2; 8],
            flags: 1,
        }),
        Some(0),
        &attrs[..2],
    )
    .unwrap();
    let loglen = lb.finish(&mut buf).unwrap();
    let logbytes = buf[..loglen].to_vec();
    for cut in 0..logbytes.len() {
        assert!(decode_logs_batch(&logbytes[..cut]).is_err());
    }
    assert!(decode_logs_batch(&logbytes).is_ok());
}

#[test]
fn tlv_recursion_depth_cap_64_enforced() {
    // Depth 64 nested arrays should succeed; depth 65 MUST be rejected.
    let mut val_ok = OwnedAnyValue::Int(1);
    for _ in 0..64 {
        val_ok = OwnedAnyValue::Array(vec![val_ok]);
    }
    let mut encoded = Vec::new();
    encode_owned_any_value(&mut encoded, &val_ok).unwrap();
    let mut r = SliceReader::new(&encoded);
    assert!(decode_any_value(&mut r).is_ok());

    // Hand-craft depth 65 wire bytes: 65x (tag=10 ARRAY, count=1) + tag=0 EMPTY
    let mut deep = Vec::with_capacity(65 * 3 + 1);
    for _ in 0..65 {
        deep.push(10);
        deep.extend_from_slice(&1u16.to_le_bytes());
    }
    deep.push(0);
    let mut r2 = SliceReader::new(&deep);
    assert_eq!(
        decode_any_value(&mut r2),
        Err(ProtocolError::MaxDepthExceeded(64))
    );
}

#[test]
fn adversarial_header_lane_and_columnar_rejections() {
    // Unknown feature flag bit
    let mut hdr = FileConfig::minimal_conformance().compute_layout().unwrap();
    assert_eq!(hdr.dict_offset, 13_312);
    let mut raw_hdr = FileHeader {
        magic: *b"OTLPMMP2",
        version: 2,
        feature_flags: 0x0000_0080, // reserved bit 7 (bit 5=HAS_BACKPRESSURE_WAKEUP, bit 6=HAS_FILE_PRIORITY)
        start_time_unix_nano: 1,
        lane_dir_offset: 256,
        dict_offset: 13_312,
        max_dict_bytes: 0,
        file_generation: 1,
        producer_pid: 1,
        reserved_0: 0,
        producer_heartbeat_ns: 0,
        producer_state: 1,
        collector_pid: 0,
        collector_heartbeat_ns: 0,
        dropped_frames: 0,
        dropped_bytes: 0,
        backpressure_waits: 0,
        shed_frames: 0,
        wait_state: 0,
        wake_epoch: 0,
        producer_waiters: 0,
        space_epoch: 0,
    }
    .encode();
    assert!(matches!(
        FileHeader::decode(&raw_hdr),
        Err(ProtocolError::UnknownFlags(_))
    ));
    raw_hdr[0] = b'X';
    assert_eq!(
        FileHeader::decode(&raw_hdr),
        Err(ProtocolError::InvalidMagic)
    );

    // Lane max_frame_size > min_cap / 8 rejected
    hdr.lanes[0].max_frame_size = 520; // > 4096 / 8 = 512
    assert!(hdr.lanes[0].validate().is_err());
    let bad_lane = hdr.lanes[0].encode();
    assert!(LaneDescriptor::decode(&bad_lane, 0).is_err());

    // Columnar invalid UTF-8 in string_arena rejected
    let mut mb = MetricsBatchBuilder::new(8192);
    mb.try_push(
        288,
        1000,
        MetricValue::Int(1),
        false,
        None,
        None,
        &[TlvAttrRef::new(64, AnyValueRef::String("abc"))],
    )
    .unwrap();
    let mut buf = [0u8; 512];
    let len = mb.finish(&mut buf).unwrap();
    let mut corrupted = buf[..len].to_vec();
    let last = corrupted.len() - 1;
    corrupted[last] = 0xFF; // invalid UTF-8 byte at end of string_arena
    assert_eq!(
        decode_metrics_batch(&corrupted).unwrap_err(),
        ProtocolError::InvalidUtf8
    );

    // Non-monotonic CSR attr_offsets rejected
    let mut mb2 = MetricsBatchBuilder::new(8192);
    mb2.try_push(
        288,
        1000,
        MetricValue::Int(1),
        false,
        None,
        None,
        &[TlvAttrRef::new(64, AnyValueRef::Int(1))],
    )
    .unwrap();
    mb2.try_push(
        288,
        1001,
        MetricValue::Int(2),
        false,
        None,
        None,
        &[TlvAttrRef::new(64, AnyValueRef::Int(2))],
    )
    .unwrap();
    let len2 = mb2.finish(&mut buf).unwrap();
    let mut bad_csr = buf[..len2].to_vec();
    // Corrupt attr_offsets[1] (which is 1) to 2, and attr_offsets[2] (2) to 1 -> non-monotonic
    // Layout: 32 hdr + 16 vals + 8 ts + 2 flags + 2 pad + 8 keys + 8 vals_u32 = 76 -> offsets[0..3] at 76..82
    bad_csr[78..80].copy_from_slice(&2u16.to_le_bytes());
    bad_csr[80..82].copy_from_slice(&1u16.to_le_bytes());
    assert!(matches!(
        decode_metrics_batch(&bad_csr),
        Err(ProtocolError::InvalidColumnarBatch(_))
    ));
}

#[test]
fn all_7_span_event_kinds_and_all_5_metric_aggregations_round_trip() {
    let mut buf = [0u8; 1024];
    let attrs = [TlvAttrRef::new(64, AnyValueRef::String("val"))];
    let links = [LinkRecordWrite {
        trace_id: [0x11; 16],
        span_id: [0x22; 8],
        flags: 3,
        dropped_attributes_count: 1,
        trace_state: "k=v",
        attrs: &attrs,
    }];

    let events = [
        SpanEventBodyWrite::StartSpan {
            span_kind: 3,
            flags: 1,
            parent_span_id: Some([0x33; 8]),
            dropped_attributes_count: Some(2),
            name: "client.call",
            trace_state: Some("ts=1"),
            attrs: &attrs,
        },
        SpanEventBodyWrite::ChangeSpanName {
            name: "client.renamed",
        },
        SpanEventBodyWrite::UpdateAttributes {
            dropped_attributes_count: Some(1),
            attrs: &attrs,
        },
        SpanEventBodyWrite::AddLink { links: &links },
        SpanEventBodyWrite::SetStatus {
            status_code: 2,
            status_message: Some("boom"),
        },
        SpanEventBodyWrite::AddEvent {
            dropped_attributes_count: Some(0),
            name: "exception",
            attrs: &attrs,
        },
        SpanEventBodyWrite::EndSpan {
            status_code: 2,
            dropped_counts: Some((1, 2, 3)),
            status_message: Some("failed"),
        },
    ];

    for (idx, body) in events.into_iter().enumerate() {
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: 256,
                trace_id: [0xAA; 16],
                span_id: [0xBB; 8],
                timestamp_ns: 1000 + idx as u64,
                body,
            },
        )
        .unwrap();
        let view = decode_span_event(&buf[..len]).unwrap();
        assert_eq!(view.timestamp_ns, 1000 + idx as u64);
        if let SpanEventBodyView::AddLink { .. } = view.body {
            let l: Vec<_> = view.body.links().unwrap().map(|r| r.unwrap()).collect();
            assert_eq!(l.len(), 1);
            assert_eq!(l[0].trace_state, "k=v");
            assert_eq!(l[0].flags, 3);
        }
    }

    // All 5 MetricRef aggregations + Resource EntityRefs
    let aggs = [
        AggregationConfig::Gauge,
        AggregationConfig::Sum {
            is_monotonic: false,
        },
        AggregationConfig::ExplicitHistogram {
            no_min_max: true,
            boundaries: vec![1.0, 5.0, 10.0, 50.0],
        },
        AggregationConfig::ExponentialHistogram {
            no_min_max: false,
            max_buckets: 160,
            max_scale: 20,
            zero_threshold: 0.0,
        },
        AggregationConfig::Summary {
            quantiles: vec![0.5, 0.9, 0.99],
        },
    ];
    for agg in aggs {
        let entry = MetricRefEntry {
            scope_ref: 256,
            name_ref: 64,
            description_ref: 88,
            unit_ref: 112,
            start_time_unix_nano: 1_700_000_000_000_000_000,
            temporality: Temporality::Delta,
            aggregation: agg,
            is_async: false,
            allowed_attr_key_refs: vec![64, 88],
            metadata_attrs: vec![OwnedTlvAttr {
                key_ref: 64,
                value: OwnedAnyValue::Bool(true),
            }],
        };
        let enc = encode_metric_ref_entry(&entry).unwrap();
        let (dec, _) = decode_dict_entry(&enc).unwrap();
        assert_eq!(dec, DictEntry::MetricRef(entry));
    }

    let res_with_entity = ResourceEntry {
        schema_url_ref: 64,
        dropped_attributes_count: 1,
        attributes: vec![],
        entity_refs: vec![EntityRefEntry {
            schema_url_ref: 64,
            type_ref: 88,
            id_key_refs: vec![112],
            desc_key_refs: vec![128, 152],
        }],
    };
    let enc = encode_resource_entry(&res_with_entity).unwrap();
    let (dec, _) = decode_dict_entry(&enc).unwrap();
    assert_eq!(dec, DictEntry::Resource(res_with_entity));
}

#[test]
fn codec02_traces_and_logs_round_trip() {
    let mut buf = [0u8; 4096];
    let attrs = [TlvAttrRef::new(64, AnyValueRef::String("ok"))];

    let mut tb = TracesBatchBuilder::new(4096);
    tb.push_row(
        10_000,
        256,
        1,
        "GET /items",
        [1; 16],
        [2; 8],
        SpanEventKind::StartSpan,
        2,
        &attrs,
        Some(TraceAuxWrite::StartAux {
            row_idx: 0,
            parent_span_id: [9; 8],
            trace_state: "vendor=1",
            dropped_attributes_count: 0,
        }),
    )
    .unwrap();
    tb.push_row(
        10_500,
        256,
        0,
        "ok",
        [1; 16],
        [2; 8],
        SpanEventKind::EndSpan,
        1,
        &[],
        Some(TraceAuxWrite::EndDroppedAux {
            row_idx: 1,
            dropped_attributes_count: 1,
            dropped_events_count: 2,
            dropped_links_count: 3,
        }),
    )
    .unwrap();
    let tlen = tb.finish(&mut buf).unwrap();
    let tview = decode_traces_batch(&buf[..tlen]).unwrap();
    assert_eq!(tview.row_count(), 2);
    assert_eq!(tview.name(0), "GET /items");
    assert_eq!(tview.timestamp_ns(1), 10_500);
    let aux: Vec<_> = tview.aux_iter().map(|r| r.unwrap()).collect();
    assert_eq!(aux.len(), 2);
    assert!(matches!(
        aux[0],
        TraceAuxView::StartAux {
            trace_state: "vendor=1",
            ..
        }
    ));
    assert!(matches!(
        aux[1],
        TraceAuxView::EndDroppedAux {
            dropped_events_count: 2,
            ..
        }
    ));

    let mut lb = LogsBatchBuilder::new(4096);
    lb.push_row(
        20_000,
        256,
        128,
        9,
        AnyValueRef::String("hello columnar"),
        Some(20_010),
        Some("INFO"),
        None,
        Some(0),
        &attrs,
    )
    .unwrap();
    let llen = lb.finish(&mut buf).unwrap();
    let lview = decode_logs_batch(&buf[..llen]).unwrap();
    assert_eq!(lview.row_count(), 1);
    assert_eq!(
        lview.body(0).unwrap(),
        AnyValueView::String("hello columnar")
    );
    let laux: Vec<_> = lview.aux_iter().map(|r| r.unwrap()).collect();
    assert_eq!(laux.len(), 1);
    assert_eq!(laux[0].severity_text, Some("INFO"));
    assert_eq!(laux[0].observed_time_unix_nano, Some(20_010));
}

#[test]
fn all_four_presets_and_oversized_frame_drop_no_dict_spill() {
    for preset in [
        SizingPreset::Edge2MiB,
        SizingPreset::Standard8MiB,
        SizingPreset::HighThroughput32MiB,
        SizingPreset::Extreme128MiB,
    ] {
        let layout = FileConfig::from_preset(preset).compute_layout().unwrap();
        assert_eq!(layout.dict_offset % 64, 0);
    }

    let dir = tempdir().unwrap();
    let path = dir.path().join("oversize.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let dict_end_before = writer.dict().current_end();

    let too_big = vec![0xABu8; 600]; // > max_frame_size = 512
    let err = writer.write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &too_big);
    assert!(matches!(err, Err(RingWriteError::MessageTooLarge { .. })));
    // Zero dictionary spilling invariant!
    assert_eq!(writer.dict().current_end(), dict_end_before);
    let stats = writer.stats();
    assert_eq!(stats.dropped_frames, 1);
    assert_eq!(stats.dropped_bytes, 600);
    assert_eq!(stats.lane_dropped_frames[2], 1);
}

#[test]
fn multi_threaded_hybrid_spsc_and_mpsc_spill_stress() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("hybrid_stress.otlp");
    let cfg = FileConfig {
        metrics: LaneConfig {
            num_spsc_shards: 4,
            spsc_shard_capacity: 8192,
            mpsc_capacity: 65_536,
            max_frame_size: 512,
            default_codec: CodecId::CompactBinary,
        },
        traces: LaneConfig {
            num_spsc_shards: 2,
            spsc_shard_capacity: 8192,
            mpsc_capacity: 16_384,
            max_frame_size: 512,
            default_codec: CodecId::CompactBinary,
        },
        logs: LaneConfig {
            num_spsc_shards: 0,
            spsc_shard_capacity: 0,
            mpsc_capacity: 16_384,
            max_frame_size: 512,
            default_codec: CodecId::CompactBinary,
        },
        initial_dict_capacity: 4096,
        max_dict_bytes: 1024 * 1024,
        feature_flags: feature_flags::HAS_FUTEX_WAKEUP | feature_flags::HAS_COLUMNAR_SOA,
        tombstone_timeout_ms: 50,
        file_priority: otlp_mmap_core::FilePriority::Normal,
        request_collector_backpressure_block: false,
    };

    let writer = Arc::new(MmapWriter::create(&path, cfg).unwrap());
    let mut reader = MmapReader::open(&path).unwrap();

    // 8 producer threads contend on 4 SPSC shards + MPSC overflow (4 get SPSC, 4 use MPSC + spill)
    let threads = 8usize;
    let msgs_per_thread = 1500usize;
    let expected_total = threads * msgs_per_thread;
    let written = Arc::new(AtomicUsize::new(0));

    let consumer_handle = std::thread::spawn(move || {
        let mut received = 0usize;
        let deadline = Instant::now() + Duration::from_secs(10);
        while received < expected_total && Instant::now() < deadline {
            let n = reader
                .drain_lane(
                    SignalKind::Metrics,
                    512,
                    128 * 1024,
                    |codec, sig, payload| {
                        assert_eq!(codec, CodecId::CompactBinary);
                        assert_eq!(sig, SignalKind::Metrics);
                        assert_eq!(payload.len(), 16);
                        received += 1;
                    },
                )
                .unwrap();
            if n == 0 {
                reader.wait_for_data();
            }
        }
        received
    });

    let mut handles = Vec::new();
    for tid in 0..threads {
        let w = Arc::clone(&writer);
        let cnt = Arc::clone(&written);
        handles.push(std::thread::spawn(move || {
            let mut lease = w.lease_spsc_shard(SignalKind::Metrics);
            let mut payload = [0u8; 16];
            payload[0..8].copy_from_slice(&(tid as u64).to_le_bytes());
            for seq in 0..msgs_per_thread {
                payload[8..16].copy_from_slice(&(seq as u64).to_le_bytes());
                loop {
                    match w.write_hybrid(
                        lease.as_mut(),
                        SignalKind::Metrics,
                        CodecId::CompactBinary,
                        &payload,
                    ) {
                        Ok(()) => {
                            cnt.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        Err(RingWriteError::Full) => std::thread::yield_now(),
                        Err(e) => panic!("unexpected write error: {e}"),
                    }
                }
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    writer.close();
    let received = consumer_handle.join().unwrap();
    assert_eq!(written.load(Ordering::Relaxed), expected_total);
    assert_eq!(received, expected_total);
}

#[test]
fn dictionary_dynamic_growth_remap_and_budget_cap() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("dict_grow.otlp");
    let mut cfg = FileConfig::minimal_conformance();
    cfg.initial_dict_capacity = 256;
    cfg.max_dict_bytes = 8192;

    let writer = MmapWriter::create(&path, cfg).unwrap();
    let reader = MmapReader::open(&path).unwrap();

    // Write enough strings to trigger multiple ftruncate growths & reader remaps
    let mut refs = Vec::new();
    for i in 0..150 {
        let s = format!("metric.attr.key.number.{i:04}");
        let r = writer.dict().intern_string(&s).unwrap();
        refs.push((r, s));
    }

    // Reader must soundly remap and read every single entry
    for (r, expected) in &refs {
        assert_eq!(reader.dict().get_string(*r).unwrap().as_str(), expected);
        // Second call hits wait-free L1 cache
        assert_eq!(reader.dict().get_string_l1(*r), Some(expected.as_str()));
    }

    // Continuing past 8192 bytes must return BudgetExceeded cleanly
    let mut hit_budget = false;
    for i in 150..2000 {
        let s = format!("overflow.key.number.{i:05}");
        match writer.dict().intern_string(&s) {
            Ok(_) => {}
            Err(DictError::BudgetExceeded { max_bytes }) => {
                assert_eq!(max_bytes, 8192);
                hit_budget = true;
                break;
            }
            Err(e) => panic!("unexpected dict error: {e}"),
        }
    }
    assert!(hit_budget, "expected dictionary budget cap to trigger");
}

#[test]
fn spsc_mmap_staged_soa_salvage_on_producer_close() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("staged_salvage.otlp");
    let mut cfg = FileConfig::from_preset(SizingPreset::Standard8MiB);
    cfg.feature_flags |= feature_flags::HAS_MMAP_STAGED_SOA;

    let writer = MmapWriter::create(&path, cfg).unwrap();
    let mut reader = MmapReader::open(&path).unwrap();
    let lease = writer.lease_spsc_shard(SignalKind::Metrics).unwrap();

    // Build a Codec 0x02 batch and stage it without committing to main SPSC ring
    let mut mb = MetricsBatchBuilder::new(4096);
    mb.try_push(288, 12345, MetricValue::Int(77), false, None, None, &[])
        .unwrap();
    let mut payload = [0u8; 512];
    let plen = mb.finish(&mut payload).unwrap();
    let mut framed = [0u8; 512];
    let flen = encode_framed(
        &mut framed,
        CodecId::ColumnarSoa,
        SignalKind::Metrics,
        &payload[..plen],
    )
    .unwrap();
    assert!(lease.write_staging_snapshot(&framed[..flen]));

    // Close producer (simulating exit/death) and verify collector salvages staged batch
    drop(lease);
    writer.close();
    assert_eq!(reader.producer_state(), Some(ProducerState::Closed));

    let mut salvaged_vals = Vec::new();
    let count = reader
        .salvage_staged_blocks(|codec, sig, p| {
            assert_eq!(codec, CodecId::ColumnarSoa);
            assert_eq!(sig, SignalKind::Metrics);
            let view = decode_metrics_batch(p).unwrap();
            salvaged_vals.push(view.value(0));
        })
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(salvaged_vals, vec![MetricValue::Int(77)]);
}

#[test]
fn mpsc_tombstone_timeout_recovery_skips_stalled_writer() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("tombstone.otlp");
    let mut cfg = FileConfig::minimal_conformance();
    cfg.tombstone_timeout_ms = 25;

    let writer = MmapWriter::create(&path, cfg).unwrap();
    let mut reader = MmapReader::open(&path).unwrap();

    // Write frame 1 (committed), then inject uncommitted negative-length reservation (tombstone),
    // then write frame 2 (committed after tombstone).
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, b"before-crash")
        .unwrap();
    writer
        .inject_mpsc_tombstone_for_test(SignalKind::Logs, 24)
        .unwrap();
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, b"after-crash!")
        .unwrap();

    let mut got: Vec<Vec<u8>> = Vec::new();
    let n1 = reader
        .drain_lane(SignalKind::Logs, 16, 4096, |_, _, p| got.push(p.to_vec()))
        .unwrap();
    assert_eq!(n1, 1);
    assert_eq!(got[0], b"before-crash");
    assert_eq!(reader.tombstones_skipped(), 0);

    // Wait past tombstone_timeout_ms (25ms) -> consumer skips stalled negative slot and reads frame 2!
    std::thread::sleep(Duration::from_millis(40));
    let n2 = reader
        .drain_lane(SignalKind::Logs, 16, 4096, |_, _, p| got.push(p.to_vec()))
        .unwrap();
    assert_eq!(n2, 1);
    assert_eq!(got[1], b"after-crash!");
    assert_eq!(reader.tombstones_skipped(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn cross_process_fork_shared_futex_wakeup_and_dead_pid_tombstone() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fork_futex.otlp");

    // Pre-create file in child so `producer_pid` belongs to the child process!
    // SAFETY: Single-threaded child executes minimal POSIX-safe logic and calls `_exit(0)`.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0, "fork failed");
    if pid == 0 {
        let mut cfg = FileConfig::minimal_conformance();
        cfg.tombstone_timeout_ms = 5_000; // long timeout so dead-PID detection is what skips tombstone!
        let writer = MmapWriter::create(&path, cfg).unwrap();
        // Wait 40ms so parent enters kernel FUTEX_WAIT sleep, then write and wake via shared futex!
        std::thread::sleep(Duration::from_millis(40));
        writer
            .write_mpsc(
                SignalKind::Traces,
                CodecId::CompactBinary,
                b"wake-from-child",
            )
            .unwrap();
        // Also leave a tombstone + committed frame behind and immediately die (simulating SIGKILL)
        writer
            .inject_mpsc_tombstone_for_test(SignalKind::Traces, 16)
            .unwrap();
        writer
            .write_mpsc(
                SignalKind::Traces,
                CodecId::CompactBinary,
                b"survived-death!",
            )
            .unwrap();
        // Exit immediately WITHOUT closing writer (`producer_state` remains ACTIVE)
        unsafe { libc::_exit(0) };
    }

    // Parent: wait for file to appear and open reader
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut reader = loop {
        if let Ok(r) = MmapReader::open_with_options(&path, Duration::from_millis(50), Some(250)) {
            break r;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for child file"
        );
        std::thread::sleep(Duration::from_millis(2));
    };

    // Wait via shared cross-process futex (should wake well below 250ms timeout!)
    let t0 = Instant::now();
    reader.wait_for_data();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(200),
        "shared futex wakeup took {elapsed:?}, expected < 200ms"
    );

    // Reap child so its PID is guaranteed ESRCH (dead)
    let mut status: libc::c_int = 0;
    let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
    assert_eq!(waited, pid);
    assert!(reader.is_producer_dead_or_closed());

    // Drain should immediately skip the tombstone via dead-PID detection (despite 5000ms timeout!)
    // and recover BOTH frames.
    let mut frames = Vec::new();
    let drain_t0 = Instant::now();
    reader
        .drain_lane(SignalKind::Traces, 16, 4096, |_, _, p| {
            frames.push(p.to_vec())
        })
        .unwrap();
    assert!(drain_t0.elapsed() < Duration::from_millis(200));
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0], b"wake-from-child");
    assert_eq!(frames[1], b"survived-death!");
    assert_eq!(reader.tombstones_skipped(), 1);
}

#[test]
fn scope_and_resource_dict_round_trip_helpers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("scope_rt.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let reader = MmapReader::open(&path).unwrap();

    let k = writer.dict().intern_string("k").unwrap();
    let r = writer
        .dict()
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![OwnedTlvAttr {
                key_ref: k as u64,
                value: OwnedAnyValue::Int(42),
            }],
            entity_refs: vec![],
        })
        .unwrap();
    let s = writer
        .dict()
        .write_scope(&ScopeEntry {
            resource_ref: r,
            name_ref: k,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    assert_eq!(reader.dict().get_scope(s).unwrap().resource_ref, r);
}
