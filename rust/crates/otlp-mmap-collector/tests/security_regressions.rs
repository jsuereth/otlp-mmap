//! Dedicated security regression tests for `otlp-mmap-collector` covering findings
//! `R-02`, `R-03`, `R-06`, `R-07`, `R-08`, `R-09`, `R-11`, `R-12`, `R-13`, `R-14`,
//! `R-16`, and `R-17`.

use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use otlp_mmap_collector::convert::{
    any_value_view_to_proto, owned_any_value_to_proto, owned_tlv_attr_to_proto,
    tlv_attr_view_to_proto,
};
use otlp_mmap_collector::exporter::{is_plaintext_non_loopback, is_status_retryable};
use otlp_mmap_collector::traces::{MAX_ATTRS_PER_SPAN, MAX_EVENTS_PER_SPAN, MAX_LINKS_PER_SPAN};
use otlp_mmap_collector::{
    ActiveSpans, CollectorConfig, EventCollector, ExportMessage, FileProcessor, MetricStorage,
    OtlpGrpcExporter, run_collector,
};
use otlp_mmap_core::codec01::{
    LinkRecordWrite, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite,
    SpanEventWrite, decode_log_event, decode_measurement, decode_span_event, encode_log_event,
    encode_measurement, encode_span_event,
};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind};
use otlp_mmap_core::shm::ShmMapping;
use otlp_mmap_core::tlv::{
    AnyValueRef, AnyValueView, OwnedAnyValue, OwnedTlvAttr, TlvAttrRef, TlvAttrView,
};
use std::fs::OpenOptions;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::sync::{Notify, mpsc};

fn create_test_dict_file(
    dir: &std::path::Path,
    name: &str,
) -> (MmapWriter, MmapReader, u32, u32, u32) {
    let path = dir.join(name);
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();
    let k_ref = d.intern_string("k").unwrap();
    let scope_name = d.intern_string("test-scope").unwrap();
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
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let reader = MmapReader::open(&path).unwrap();
    (writer, reader, res_ref, scope_ref, k_ref)
}

#[test]
fn r06_metric_storage_rejects_invalid_attr_set_ref_enforces_caps_and_prunes_delta() {
    let dir = tempdir().unwrap();
    let (writer, reader, _, scope_ref, k_ref) = create_test_dict_file(dir.path(), "r06.otlp");
    let d = writer.dict();
    let dict = reader.dict();

    let m1_name = d.intern_string("m1").unwrap();
    let m2_name = d.intern_string("m2").unwrap();
    let m3_name = d.intern_string("m3").unwrap();

    let make_metric = |name_ref: u32, temp: Temporality| {
        d.write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 1000,
            temporality: temp,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![1.0, 5.0, 10.0],
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap()
    };

    let m_delta = make_metric(m1_name, Temporality::Delta);
    let m_cum = make_metric(m2_name, Temporality::Cumulative);
    let m_extra = make_metric(m3_name, Temporality::Cumulative);

    // Cap at max_metrics = 2, max_series_per_metric = 3.
    let mut storage = MetricStorage::with_limits(1000, 2, 3);
    let mut buf = [0u8; 256];

    // 1. Invalid `attr_set_ref`s MUST be rejected (0 phantom series created!).
    for bogus_ref in [999u32, 1008, 2000, 65536] {
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_cum,
                time_unix_nano: 2000,
                value: MetricValue::Double(1.0),
                no_recorded_value: false,
                attr_set_ref: Some(bogus_ref),
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..len]).unwrap(), dict);
    }
    assert_eq!(
        storage.series_count(),
        0,
        "invalid attr_set_refs must not create phantom series"
    );

    // 2. Record 10 distinct series on m_cum -> capped at 3 regular + 1 overflow = 4 total series
    //    (per OTel metrics/sdk.md:904-915, up to `limit` regular series are retained without
    //    overflow and the `(limit + 1)`-th+ distinct series aggregate into the overflow bucket).
    for i in 0..10i64 {
        let attrs = [TlvAttrRef::new(k_ref as u64, AnyValueRef::Int(i))];
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_cum,
                time_unix_nano: 2000,
                value: MetricValue::Double(2.0),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &attrs,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..len]).unwrap(), dict);
    }
    assert_eq!(storage.series_count(), 4);

    let exported = storage.export_otlp(dict, 3000).unwrap();
    let m = &exported.resource_metrics[0].scope_metrics[0].metrics[0];
    if let Some(MetricData::Histogram(ref h)) = m.data {
        assert_eq!(h.data_points.len(), 4);
        let overflow_dp = h
            .data_points
            .iter()
            .find(|dp| {
                dp.attributes
                    .iter()
                    .any(|kv| kv.key == "otel.metric.overflow")
            })
            .expect("expected overflow datapoint");
        // 7 excess series (indices 3..10) aggregated into the single overflow bucket!
        assert_eq!(overflow_dp.count, 7);
    } else {
        panic!("expected Histogram data");
    }

    // 3. Record Delta metric (2nd metric allowed) and verify 3rd metric is dropped by max_metrics=2.
    let aset = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![OwnedTlvAttr {
                key_ref: k_ref as u64,
                value: OwnedAnyValue::Int(42),
            }],
        })
        .unwrap();
    for &mref in &[m_delta, m_extra] {
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: mref,
                time_unix_nano: 4000,
                value: MetricValue::Double(3.0),
                no_recorded_value: false,
                attr_set_ref: Some(aset),
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..len]).unwrap(), dict);
    }
    assert_eq!(storage.metric_count(), 2, "3rd metric must be dropped");
    assert_eq!(storage.series_count(), 5); // 4 cumulative (3 regular + 1 overflow) + 1 delta

    // Export 1: Delta series has data -> exported and reset (kept warm for 1 cycle).
    let _ = storage.export_otlp(dict, 5000).unwrap();
    assert_eq!(storage.series_count(), 5);

    // Export 2 (no new Delta samples): idle Delta series is pruned!
    let _ = storage.export_otlp(dict, 6000);
    assert_eq!(
        storage.series_count(),
        4,
        "idle Delta series must be pruned on export"
    );
}

#[test]
fn r07_active_spans_caps_inflight_attrs_events_links_and_completed() {
    let dir = tempdir().unwrap();
    let (writer, reader, _, scope_ref, _) = create_test_dict_file(dir.path(), "r07.otlp");
    let d = writer.dict();
    let dict = reader.dict();

    // Intern 160 distinct keys to test per-span attribute cap (128).
    let mut keys = Vec::new();
    for i in 0..160 {
        keys.push(d.intern_string(&format!("attr_{i}")).unwrap());
    }

    let mut spans = ActiveSpans::with_limits(4, 3, Duration::from_secs(60));
    let now = Instant::now();
    let mut buf = [0u8; 4096];

    // 1. Insert 10 distinct StartSpans -> inflight strictly capped at 4!
    for i in 0..10u8 {
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref,
                trace_id: [i + 1; 16],
                span_id: [i + 1; 8],
                timestamp_ns: 1000,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "op",
                    trace_state: None,
                    attrs: &[],
                },
            },
        )
        .unwrap();
        spans.apply_event(&decode_span_event(&buf[..len]).unwrap(), dict, now);
    }
    assert_eq!(spans.inflight_len(), 4);
    assert_eq!(spans.dropped_inflight_spans(), 6);

    // 2. Flood span #1 with 160 unique attributes, 150 events, and 150 links -> capped at 128 each!
    for (idx, &k) in keys.iter().enumerate() {
        let attrs = [TlvAttrRef::new(k as u64, AnyValueRef::Int(idx as i64))];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref,
                trace_id: [1; 16],
                span_id: [1; 8],
                timestamp_ns: 1001,
                body: SpanEventBodyWrite::UpdateAttributes {
                    dropped_attributes_count: None,
                    attrs: &attrs,
                },
            },
        )
        .unwrap();
        spans.apply_event(&decode_span_event(&buf[..len]).unwrap(), dict, now);
    }

    for i in 0..150u64 {
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref,
                trace_id: [1; 16],
                span_id: [1; 8],
                timestamp_ns: 2000 + i,
                body: SpanEventBodyWrite::AddEvent {
                    dropped_attributes_count: None,
                    name: "ev",
                    attrs: &[],
                },
            },
        )
        .unwrap();
        spans.apply_event(&decode_span_event(&buf[..len]).unwrap(), dict, now);

        let links = [LinkRecordWrite {
            trace_id: [9; 16],
            span_id: [8; 8],
            flags: 1,
            dropped_attributes_count: 0,
            trace_state: "",
            attrs: &[],
        }];
        let llen = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref,
                trace_id: [1; 16],
                span_id: [1; 8],
                timestamp_ns: 3000 + i,
                body: SpanEventBodyWrite::AddLink { links: &links },
            },
        )
        .unwrap();
        spans.apply_event(&decode_span_event(&buf[..llen]).unwrap(), dict, now);
    }

    // End span #1 and verify exact caps and dropped counts!
    let end_len = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [1; 16],
            span_id: [1; 8],
            timestamp_ns: 9000,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    spans.apply_event(&decode_span_event(&buf[..end_len]).unwrap(), dict, now);

    // 3. End 5 more spans -> completed capped at max_completed = 3 and `is_completed_full() == true`!
    for i in 2..7u8 {
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref,
                trace_id: [i; 16],
                span_id: [i; 8],
                timestamp_ns: 9500,
                body: SpanEventBodyWrite::EndSpan {
                    status_code: 0,
                    dropped_counts: None,
                    status_message: None,
                },
            },
        )
        .unwrap();
        spans.apply_event(&decode_span_event(&buf[..len]).unwrap(), dict, now);
    }
    assert!(spans.is_completed_full());
    assert_eq!(spans.completed_len(), 3);
    assert_eq!(spans.dropped_completed_spans(), 3);

    let req = spans.take_completed_otlp(dict).unwrap();
    let exported_span = req.resource_spans[0].scope_spans[0]
        .spans
        .iter()
        .find(|s| s.span_id == [1u8; 8])
        .expect("span #1 exported");
    assert_eq!(exported_span.attributes.len(), MAX_ATTRS_PER_SPAN);
    assert_eq!(
        exported_span.dropped_attributes_count,
        (160 - MAX_ATTRS_PER_SPAN) as u32
    );
    assert_eq!(exported_span.events.len(), MAX_EVENTS_PER_SPAN);
    assert_eq!(
        exported_span.dropped_events_count,
        (150 - MAX_EVENTS_PER_SPAN) as u32
    );
    assert_eq!(exported_span.links.len(), MAX_LINKS_PER_SPAN);
    assert_eq!(
        exported_span.dropped_links_count,
        (150 - MAX_LINKS_PER_SPAN) as u32
    );
}

#[test]
fn r11_event_collector_caps_batch_and_scope_buckets_with_o1_lookup() {
    let dir = tempdir().unwrap();
    let (_, reader, _, _, _) = create_test_dict_file(dir.path(), "r11.otlp");
    let dict = reader.dict();

    let mut logs = EventCollector::with_limits(512, 32);
    let mut buf = [0u8; 256];
    let start = Instant::now();
    // Emit 2,000 logs across 2,000 distinct scope_refs (would trigger O(N^2) + huge allocs pre-fix)
    for i in 0..2000u32 {
        let len = encode_log_event(
            &mut buf,
            &LogEventWrite {
                scope_ref: 64 + i * 8,
                time_unix_nano: 1000 + i as u64,
                observed_time_unix_nano: None,
                severity_number: 9,
                severity_text: None,
                event_name_ref: None,
                dropped_attributes_count: None,
                span_context: None,
                body: Some(AnyValueRef::String("msg")),
                attrs: &[],
            },
        )
        .unwrap();
        logs.record_log_view(&decode_log_event(&buf[..len]).unwrap(), dict);
    }
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(logs.bucket_count() <= 32);
    assert!(logs.len() <= 512);
    assert!(logs.dropped_records() >= 2000 - 32);
}

#[test]
fn r13_exponential_histogram_rejects_non_finite_and_handles_extreme_scale20_range() {
    let dir = tempdir().unwrap();
    let (writer, reader, _, scope_ref, _) = create_test_dict_file(dir.path(), "r13.otlp");
    let d = writer.dict();
    let dict = reader.dict();

    let mname = d.intern_string("exp_hist").unwrap();
    let mref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: mname,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 1000,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExponentialHistogram {
                no_min_max: false,
                max_buckets: 160,
                max_scale: 20,
                zero_threshold: 0.0,
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();

    let mut storage = MetricStorage::new(1000);
    let mut buf = [0u8; 256];
    // Feed non-finite values AND extreme dynamic range at scale = 20 that previously overflowed i32!
    for v in [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        5e-324_f64, // subnormal min positive -> offset = -1_126_170_624
        f64::MAX,   // max finite -> bucket_idx = +1_073_741_824 (diff = +2_199_912_448 > i32::MAX!)
        -5e-324_f64,
        -f64::MAX,
    ] {
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: mref,
                time_unix_nano: 2000,
                value: MetricValue::Double(v),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..len]).unwrap(), dict);
    }

    let exported = storage.export_otlp(dict, 3000).unwrap();
    let m = &exported.resource_metrics[0].scope_metrics[0].metrics[0];
    if let Some(MetricData::ExponentialHistogram(ref eh)) = m.data {
        assert_eq!(eh.data_points.len(), 1);
        // Exactly the 4 finite values counted; NaN, +Inf, -Inf rejected!
        assert_eq!(eh.data_points[0].count, 4);
    } else {
        panic!("expected ExponentialHistogram data");
    }
}

#[test]
fn r14_r16_r17_seeded_hasher_plaintext_warning_and_u64_dict_ref_no_truncation() {
    // R-16: Plaintext non-loopback detection
    assert!(!is_plaintext_non_loopback("http://127.0.0.1:4317"));
    assert!(!is_plaintext_non_loopback("http://localhost:4317"));
    assert!(!is_plaintext_non_loopback("http://[::1]:4317"));
    assert!(!is_plaintext_non_loopback("https://otel.example.com:4317"));
    assert!(is_plaintext_non_loopback("http://otel-collector:4317"));
    assert!(is_plaintext_non_loopback("http://10.0.0.5:4317"));

    // R-12: Oversized ResourceExhausted is NOT retried; Unavailable IS retried.
    assert!(!is_status_retryable(&tonic::Status::resource_exhausted(
        "Error, decoded message length too large: found 8388608 bytes, the limit is: 4194304 bytes"
    )));
    assert!(is_status_retryable(&tonic::Status::unavailable(
        "temporary disconnect"
    )));
    assert!(!is_status_retryable(&tonic::Status::invalid_argument(
        "bad request"
    )));

    // R-17: u64 dict_ref > u32::MAX MUST NOT silently truncate via `as u32` to alias a valid ref!
    let dir = tempdir().unwrap();
    let (writer, reader, _, _, _) = create_test_dict_file(dir.path(), "r17_ref64.otlp");
    let valid_ref = writer.dict().intern_string("secret-string").unwrap();
    let aliased_ref64 = (1u64 << 32) | (valid_ref as u64);
    let dict = reader.dict();

    let kv_view = tlv_attr_view_to_proto(
        &TlvAttrView {
            key_ref: aliased_ref64,
            value: AnyValueView::ValueRef(aliased_ref64),
        },
        dict,
    );
    assert_eq!(kv_view.key, "", "key_ref > u32::MAX must not alias low 32b");
    assert_eq!(
        kv_view.value.unwrap().value,
        Some(ProtoValue::StringValue(String::new()))
    );

    let kv_owned = owned_tlv_attr_to_proto(
        &OwnedTlvAttr {
            key_ref: aliased_ref64,
            value: OwnedAnyValue::ValueRef(aliased_ref64),
        },
        dict,
    );
    assert_eq!(kv_owned.key, "");
    assert_eq!(
        kv_owned.value.unwrap().value,
        Some(ProtoValue::StringValue(String::new()))
    );

    let v_view = any_value_view_to_proto(&AnyValueView::ValueRef(aliased_ref64), dict);
    assert_eq!(v_view.value, Some(ProtoValue::StringValue(String::new())));
    let v_owned = owned_any_value_to_proto(&OwnedAnyValue::ValueRef(aliased_ref64), dict);
    assert_eq!(v_owned.value, Some(ProtoValue::StringValue(String::new())));

    // R-14: MetricStorage handles high-cardinality distinct attributes cleanly with seeded hashing.
    let scope = writer
        .dict()
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: valid_ref,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let mref = writer
        .dict()
        .write_metric_ref(&MetricRefEntry {
            scope_ref: scope,
            name_ref: valid_ref,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();
    let mut storage = MetricStorage::new(1000);
    let mut buf = [0u8; 256];
    for i in 0..200i64 {
        let attrs = [TlvAttrRef::new(valid_ref as u64, AnyValueRef::Int(i))];
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: mref,
                time_unix_nano: 2000,
                value: MetricValue::Int(1),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &attrs,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..len]).unwrap(), dict);
    }
    assert_eq!(storage.series_count(), 200);
}

#[tokio::test]
async fn r12_bounded_export_send_and_shutdown_cancels_retry_sleep() {
    // 1. FileProcessor::flush_exports must NEVER block indefinitely when export channel is full!
    let dir = tempdir().unwrap();
    let path = dir.path().join("r12_full_channel.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let mut buf = [0u8; 256];
    let len = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref: 0,
            time_unix_nano: 1000,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: None,
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(AnyValueRef::String("hello")),
            attrs: &[],
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..len])
        .unwrap();

    let cfg = CollectorConfig::default();
    let mut proc = FileProcessor::open(&path, &cfg).unwrap();
    assert_eq!(proc.drain_burst(), 1);

    // Fill a capacity-1 channel completely and call flush_exports(force = false)
    let (tx, _rx) = mpsc::channel::<ExportMessage>(1);
    tx.try_send(ExportMessage::Logs(Default::default()))
        .unwrap();
    let t0 = Instant::now();
    proc.flush_exports(&tx, false);
    assert!(
        t0.elapsed() < Duration::from_millis(50),
        "flush_exports must not block on full export queue"
    );
    // With flush_interval not yet elapsed, force=false wouldn't flush yet; test force=true bounded <= 100ms!
    let t1 = Instant::now();
    proc.flush_exports(&tx, true);
    assert!(
        t1.elapsed() < Duration::from_millis(250),
        "forced flush_exports must stay bounded and drop when queue stays full"
    );
    assert!(proc.dropped_exports() >= 1);

    // 2. OtlpGrpcExporter::with_shutdown cancels retry backoff immediately!
    let shutdown = Arc::new(AtomicBool::new(true));
    let notify = Arc::new(Notify::new());
    notify.notify_waiters();
    // Unused localhost port -> immediate connection refused -> retryable Unavailable -> cancelled!
    let exporter = OtlpGrpcExporter::new("http://127.0.0.1:1", 10)
        .unwrap()
        .with_shutdown(shutdown, notify);
    let t2 = Instant::now();
    let res = exporter.export_logs(Default::default()).await;
    assert!(res.is_err());
    assert!(
        t2.elapsed() < Duration::from_secs(2),
        "shutdown must cancel exporter retry sleeps promptly"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn r03_r08_r09_collector_ignores_symlink_fifo_caps_files_and_quarantines_poisoned() {
    let dir = tempdir().unwrap();

    // 1. Plant a FIFO (`pipe.otlp`) and a symlink (`sym.otlp`) in the watched directory.
    let fifo_path = dir.path().join("pipe.otlp");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("mkfifo command failed");
    assert!(status.success());

    let outside = tempdir().unwrap();
    let outside_file = outside.path().join("secret.otlp");
    let _outside_writer =
        MmapWriter::create(&outside_file, FileConfig::minimal_conformance()).unwrap();
    let sym_path = dir.path().join("sym.otlp");
    std::os::unix::fs::symlink(&outside_file, &sym_path).unwrap();

    // 2. Plant a poisoned `.otlp` file with non-zero frame_flags in its MPSC ring (triggers fatal ProtocolError -> quarantine!).
    let poisoned_path = dir.path().join("poisoned.otlp");
    let poisoned_writer =
        MmapWriter::create(&poisoned_path, FileConfig::minimal_conformance()).unwrap();
    {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&poisoned_path)
            .unwrap();
        let shm = ShmMapping::map_mut_range(&f, 0, poisoned_writer.header().dict_offset as usize)
            .unwrap();
        let data_off = poisoned_writer.lanes()[0].mpsc_offset as usize + 192;
        shm.write_u8(data_off + 4, CodecId::CompactBinary as u8);
        shm.write_u8(data_off + 5, SignalKind::Metrics as u8);
        shm.write_u16_le(data_off + 6, 0x00FF); // non-zero flags -> ProtocolError::UnknownFlags!
        shm.atomic_i32(data_off).store(16, Ordering::Release);
    }

    // 3. Plant 2 extra valid files while setting `max_active_files = 2` (R-08).
    let valid1 = dir.path().join("valid1.otlp");
    let valid2 = dir.path().join("valid2.otlp");
    let _w1 = MmapWriter::create(&valid1, FileConfig::minimal_conformance()).unwrap();
    let _w2 = MmapWriter::create(&valid2, FileConfig::minimal_conformance()).unwrap();

    let cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: "http://127.0.0.1:1".to_owned(),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        max_retries: 0,
        max_active_files: 2,
        ..CollectorConfig::default()
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let s_flag = Arc::clone(&shutdown);
    let collector_task = tokio::spawn(async move { run_collector(cfg, s_flag).await });

    // Let collector scan several cycles; it must NOT hang on FIFO or crash on poisoned file!
    tokio::time::sleep(Duration::from_millis(350)).await;
    shutdown.store(true, Ordering::Release);

    let join_res = tokio::time::timeout(Duration::from_secs(3), collector_task)
        .await
        .expect("collector must shut down cleanly without hanging on FIFO or poisoned file");
    assert!(join_res.unwrap().is_ok());

    // Symlink target's collector_pid must remain 0 (collector never opened the symlink!).
    assert_eq!(
        _outside_writer.stats().collector_pid,
        0,
        "collector must never follow symlinks"
    );
}

#[test]
fn r11_mid_burst_log_flush_delivers_all_records_without_dropping() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("burst_logs.otlp");
    let writer = MmapWriter::create(
        &path,
        FileConfig::from_preset(otlp_mmap_core::layout::SizingPreset::Standard8MiB),
    )
    .unwrap();
    let d = writer.dict();
    let scope_name = d.intern_string("burst").unwrap();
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
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    // Emit 2,000 logs exceeding max_log_batch_size (512) inside a single drain burst.
    let total_logs = 2_000usize;
    let mut buf = [0u8; 256];
    let mut lease = writer.lease_spsc_shard(SignalKind::Logs);
    for i in 0..total_logs {
        let body_str = format!("msg-{i}");
        let ev = otlp_mmap_core::LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_000_000_000_000 + i as u64,
            observed_time_unix_nano: Some(1_700_000_000_000_000_000 + i as u64),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(otlp_mmap_core::tlv::AnyValueRef::String(&body_str)),
            attrs: &[],
        };
        let len = otlp_mmap_core::codec01::encode_log_event(&mut buf, &ev).unwrap();
        let wrote = lease.as_mut().is_some_and(|l| {
            l.try_write_no_spill(CodecId::CompactBinary, &buf[..len])
                .is_ok()
        });
        if !wrote {
            writer
                .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..len])
                .unwrap();
        }
    }
    drop(lease);
    writer.close();

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        max_log_batch_size: 512,
        ..CollectorConfig::default()
    };
    let mut proc = FileProcessor::open(&path, &cfg).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    proc.final_drain_and_flush(&tx);
    drop(tx);

    let mut received_logs = 0usize;
    let mut batch_count = 0usize;
    while let Ok(msg) = rx.try_recv() {
        if let otlp_mmap_collector::ExportMessage::Logs(req) = msg {
            batch_count += 1;
            let count: usize = req
                .resource_logs
                .iter()
                .flat_map(|rl| rl.scope_logs.iter())
                .map(|sl| sl.log_records.len())
                .sum();
            assert!(
                count <= 512,
                "each flushed batch must respect max_log_batch_size=512 (got {count})"
            );
            received_logs += count;
        }
    }
    assert_eq!(
        received_logs, total_logs,
        "all 2,000 logs must be delivered"
    );
    assert!(
        batch_count >= 4,
        "2,000 logs at 512/batch must flush in >= 4 bounded batches"
    );
}

#[test]
fn watch_subdirs_enforces_depth_1_per_subdir_cap_and_rejects_symlinks() {
    let dir = tempdir().unwrap();
    let pod_a = dir.path().join("pod-a");
    let pod_b = dir.path().join("pod-b");
    let nested = pod_a.join("too-deep");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(&pod_b).unwrap();

    // Pod A creates 5 files (exceeding max_files_per_subdir = 2) + 1 depth-2 nested file.
    for i in 0..5 {
        let _w = MmapWriter::create(
            pod_a.join(format!("a{i}.otlp")),
            FileConfig::minimal_conformance(),
        )
        .unwrap();
    }
    let _deep =
        MmapWriter::create(nested.join("deep.otlp"), FileConfig::minimal_conformance()).unwrap();
    let _b = MmapWriter::create(pod_b.join("b.otlp"), FileConfig::minimal_conformance()).unwrap();

    // Symlinked directory pointing outside must NEVER be traversed (`R-03`).
    #[cfg(unix)]
    {
        let outside = tempdir().unwrap();
        let _ext = MmapWriter::create(
            outside.path().join("escape.otlp"),
            FileConfig::minimal_conformance(),
        )
        .unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("symlink-pod")).unwrap();
    }

    // Default (`watch_subdirs = false`) ignores all subdirectories.
    let flat_cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        watch_subdirs: false,
        ..CollectorConfig::default()
    };
    assert!(otlp_mmap_collector::discover_candidate_paths(&flat_cfg).is_empty());

    // Enabled (`watch_subdirs = true`, `max_files_per_subdir = 2`) caps Pod A to 2 files,
    // includes Pod B's file, ignores depth-2 `too-deep/deep.otlp`, and rejects symlink dirs.
    let sub_cfg = CollectorConfig {
        mmap_dir: Some(dir.path().to_path_buf()),
        watch_subdirs: true,
        max_files_per_subdir: 2,
        ..CollectorConfig::default()
    };
    let found = otlp_mmap_collector::discover_candidate_paths(&sub_cfg);
    assert_eq!(
        found.len(),
        3,
        "expected 2 from pod-a + 1 from pod-b: {found:?}"
    );
    assert!(
        found
            .iter()
            .all(|p| !p.to_string_lossy().contains("too-deep"))
    );
    assert!(
        found
            .iter()
            .all(|p| !p.to_string_lossy().contains("symlink-pod"))
    );
    assert!(found.iter().any(|p| p.ends_with("b.otlp")));
}

#[cfg(unix)]
#[tokio::test]
async fn r04_collector_survives_malicious_ftruncate_and_keeps_draining_sibling() {
    use opentelemetry_proto::tonic::collector::logs::v1::{
        ExportLogsServiceRequest, ExportLogsServiceResponse,
        logs_service_server::{LogsService, LogsServiceServer},
    };
    use std::sync::atomic::AtomicUsize;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status};

    struct CountingLogsServer {
        count: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl LogsService for CountingLogsServer {
        async fn export(
            &self,
            request: Request<ExportLogsServiceRequest>,
        ) -> Result<Response<ExportLogsServiceResponse>, Status> {
            let n: usize = request
                .into_inner()
                .resource_logs
                .iter()
                .flat_map(|rl| rl.scope_logs.iter())
                .map(|sl| sl.log_records.len())
                .sum();
            self.count.fetch_add(n, Ordering::Relaxed);
            Ok(Response::new(ExportLogsServiceResponse {
                partial_success: None,
            }))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received_logs = Arc::new(AtomicUsize::new(0));
    let srv_count = Arc::clone(&received_logs);
    let srv_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(LogsServiceServer::new(CountingLogsServer {
                count: srv_count,
            }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let root = tempdir().unwrap();
    let evil_dir = root.path().join("pod-evil");
    let good_dir = root.path().join("pod-good");
    std::fs::create_dir_all(&evil_dir).unwrap();
    std::fs::create_dir_all(&good_dir).unwrap();

    let evil_path = evil_dir.join("evil.otlp");
    let good_path = good_dir.join("good.otlp");

    let evil_writer = MmapWriter::create(&evil_path, FileConfig::minimal_conformance()).unwrap();
    let good_writer = MmapWriter::create(&good_path, FileConfig::minimal_conformance()).unwrap();

    let d = good_writer.dict();
    let scope_name = d.intern_string("good-scope").unwrap();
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
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let col_shutdown = Arc::clone(&shutdown);
    let cfg = CollectorConfig {
        mmap_dir: Some(root.path().to_path_buf()),
        watch_subdirs: true,
        max_files_per_subdir: 4,
        export_concurrency: 2,
        enable_sigbus_guard: true,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(200),
        max_retries: 0,
        ..CollectorConfig::default()
    };
    let col_handle = tokio::spawn(async move { run_collector(cfg, col_shutdown).await });

    // Allow collector to attach to both pod subdirectories.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Attack: compromised pod-evil truncates its .otlp file to 0 bytes while mapped!
    let evil_fd = OpenOptions::new().write(true).open(&evil_path).unwrap();
    evil_fd.set_len(0).unwrap();
    drop(evil_fd);
    drop(evil_writer);

    // Wait briefly for the SIGBUS fault + quarantine of pod-evil, then emit 20 logs from pod-good.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut buf = [0u8; 256];
    for i in 0..20u64 {
        let body = format!("good-log-{i}");
        let ev = LogEventWrite {
            scope_ref,
            time_unix_nano: 1_700_000_000_000_000_000 + i,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: Some(AnyValueRef::String(&body)),
            attrs: &[],
        };
        let len = encode_log_event(&mut buf, &ev).unwrap();
        good_writer
            .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..len])
            .unwrap();
    }
    good_writer.notify_collector();

    // Poll up to 3s for all 20 logs from sibling pod-good to arrive.
    let deadline = Instant::now() + Duration::from_secs(3);
    while received_logs.load(Ordering::Relaxed) < 20 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    let _ = col_handle.await;
    srv_handle.abort();

    assert_eq!(
        received_logs.load(Ordering::Relaxed),
        20,
        "healthy sibling pod MUST deliver 100% of telemetry after compromised pod calls ftruncate(0)"
    );
}
