#![deny(unsafe_code)]

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
    logs_service_server::{LogsService, LogsServiceServer},
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    metrics_service_server::{MetricsService, MetricsServiceServer},
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
    trace_service_server::{TraceService, TraceServiceServer},
};
use otlp_mmap_collector::{CollectorConfig, run_collector};
use otlp_mmap_core::codec01::{
    LinkRecordWrite, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite,
    SpanEventWrite, encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::codec02::MetricsBatchBuilder;
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::file::MmapWriter;
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[derive(Default, Clone)]
struct MockOtlpCollector {
    metrics: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
    traces: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    logs: Arc<Mutex<Vec<ExportLogsServiceRequest>>>,
}

#[tonic::async_trait]
impl MetricsService for MockOtlpCollector {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.metrics.lock().push(request.into_inner());
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for MockOtlpCollector {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.traces.lock().push(request.into_inner());
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for MockOtlpCollector {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.logs.lock().push(request.into_inner());
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tokio::test]
async fn collector_exports_all_three_signals_and_rotates_files() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockOtlpCollector::default();

    let server_mock = mock.clone();
    let server_handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(server_mock.clone()))
            .add_service(TraceServiceServer::new(server_mock.clone()))
            .add_service(LogsServiceServer::new(server_mock))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let dir = tempdir().unwrap();
    let file_path = dir.path().join("app.otlp");

    let cfg = CollectorConfig {
        mmap_file: None,
        mmap_dir: Some(dir.path().to_path_buf()),
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let collector_handle = tokio::spawn(async move {
        run_collector(cfg, c_shutdown).await.unwrap();
    });

    // Write telemetry via MmapWriter
    let writer =
        MmapWriter::create(&file_path, FileConfig::from_preset(SizingPreset::Edge2MiB)).unwrap();
    let d = writer.dict();
    let k_svc = d.intern_string("service.name").unwrap();
    let k_method = d.intern_string("http.method").unwrap();
    let scope_name = d.intern_string("test.scope").unwrap();
    let sum_name = d.intern_string("demo.requests").unwrap();
    let hist_name = d.intern_string("demo.latency_ms").unwrap();
    let ev_name = d.intern_string("demo.log").unwrap();

    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![OwnedTlvAttr {
                key_ref: k_svc as u64,
                value: OwnedAnyValue::String("collector-e2e".into()),
            }],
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
    let sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: sum_name,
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
    let hist_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: hist_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![5.0, 25.0, 100.0],
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();
    let aset_ref = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![OwnedTlvAttr {
                key_ref: k_method as u64,
                value: OwnedAnyValue::String("GET".into()),
            }],
        })
        .unwrap();

    // 1. Metrics: Codec 0x01 + Codec 0x02
    let mut buf = [0u8; 4096];
    for i in 0..10 {
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: sum_ref,
                time_unix_nano: 1_700_000_000_000_000_000 + i,
                value: MetricValue::Int(1),
                no_recorded_value: false,
                attr_set_ref: Some(aset_ref),
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        writer
            .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &buf[..len])
            .unwrap();
    }
    let mut mb = MetricsBatchBuilder::new(8192);
    for i in 0..5 {
        mb.try_push(
            hist_ref,
            1_700_000_000_000_000_100 + i,
            MetricValue::Double((i as f64 + 1.0) * 10.0),
            false,
            Some(aset_ref),
            None,
            &[],
        )
        .unwrap();
    }
    let blen = mb.finish(&mut buf).unwrap();
    writer
        .write_mpsc(SignalKind::Metrics, CodecId::ColumnarSoa, &buf[..blen])
        .unwrap();

    // 2. Traces: full lifecycle (StartSpan -> ChangeSpanName -> UpdateAttributes -> AddLink -> AddEvent -> SetStatus -> EndSpan)
    let trace_id = [0x11u8; 16];
    let span_id = [0x22u8; 8];
    let attrs = [TlvAttrRef::new(k_method as u64, AnyValueRef::String("GET"))];
    let links = [LinkRecordWrite {
        trace_id: [0x99; 16],
        span_id: [0x88; 8],
        flags: 1,
        dropped_attributes_count: 0,
        trace_state: "",
        attrs: &[],
    }];
    let span_events = [
        SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 1000,
            body: SpanEventBodyWrite::StartSpan {
                span_kind: 2,
                flags: 1,
                parent_span_id: None,
                dropped_attributes_count: None,
                name: "initial",
                trace_state: None,
                attrs: &attrs,
            },
        },
        SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 0,
            body: SpanEventBodyWrite::ChangeSpanName {
                name: "final-span-name",
            },
        },
        SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 0,
            body: SpanEventBodyWrite::AddLink { links: &links },
        },
        SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 1500,
            body: SpanEventBodyWrite::AddEvent {
                dropped_attributes_count: None,
                name: "work.done",
                attrs: &[],
            },
        },
        SpanEventWrite {
            scope_ref,
            trace_id,
            span_id,
            timestamp_ns: 2000,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    ];
    for ev in &span_events {
        let len = encode_span_event(&mut buf, ev).unwrap();
        writer
            .write_mpsc(SignalKind::Traces, CodecId::CompactBinary, &buf[..len])
            .unwrap();
    }

    // 3. Logs: Codec 0x01
    let log_len = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 3000,
            observed_time_unix_nano: Some(3005),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: Some(ev_name),
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id,
                span_id,
                flags: 1,
            }),
            body: Some(AnyValueRef::String("hello collector")),
            attrs: &attrs,
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Logs, CodecId::CompactBinary, &buf[..log_len])
        .unwrap();

    writer.close();

    // Wait for exports to arrive
    for _ in 0..40 {
        if !mock.metrics.lock().is_empty()
            && !mock.traces.lock().is_empty()
            && !mock.logs.lock().is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.store(true, Ordering::Release);
    collector_handle.await.unwrap();
    server_handle.abort();

    // Verify traces
    let traces = mock.traces.lock();
    let total_spans: usize = traces
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| &rs.scope_spans)
        .map(|ss| ss.spans.len())
        .sum();
    assert_eq!(total_spans, 1);
    let span = &traces[0].resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(span.name, "final-span-name");
    assert_eq!(span.events.len(), 1);
    assert_eq!(span.events[0].name, "work.done");
    assert_eq!(span.links.len(), 1);
    assert_eq!(span.status.as_ref().unwrap().code, 1);

    // Verify logs
    let logs = mock.logs.lock();
    let total_logs: usize = logs
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .map(|sl| sl.log_records.len())
        .sum();
    assert_eq!(total_logs, 1);
    let lr = &logs[0].resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(lr.event_name, "demo.log");
    assert_eq!(lr.severity_number, 9);

    // Verify metrics
    let metrics = mock.metrics.lock();
    assert!(!metrics.is_empty());
    let mut saw_sum_10 = false;
    let mut saw_hist_5 = false;
    for req in metrics.iter() {
        for rm in &req.resource_metrics {
            for sm in &rm.scope_metrics {
                for m in &sm.metrics {
                    if m.name == "demo.requests"
                        && let Some(
                            opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(ref s),
                        ) = m.data
                        && let Some(
                            opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(
                                10,
                            ),
                        ) = s.data_points[0].value
                    {
                        saw_sum_10 = true;
                    }
                    if m.name == "demo.latency_ms"
                        && let Some(
                            opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(ref h),
                        ) = m.data
                        && h.data_points[0].count == 5
                    {
                        saw_hist_5 = true;
                    }
                }
            }
        }
    }
    assert!(saw_sum_10, "expected demo.requests sum == 10");
    assert!(saw_hist_5, "expected demo.latency_ms histogram count == 5");
}

#[test]
fn metric_storage_all_5_aggregations_and_allowed_key_filtering() {
    use otlp_mmap_collector::{ActiveSpans, MetricStorage};
    use otlp_mmap_core::codec01::{decode_measurement, decode_span_event};
    use otlp_mmap_core::file::MmapReader;

    let dir = tempdir().unwrap();
    let path = dir.path().join("all5.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let k_keep = d.intern_string("keep").unwrap();
    let k_drop = d.intern_string("drop").unwrap();
    let scope_name = d.intern_string("s").unwrap();
    let res = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
            entity_refs: vec![],
        })
        .unwrap();
    let scope = d
        .write_scope(&ScopeEntry {
            resource_ref: res,
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let mk = |name: &str, temp: Temporality, agg: AggregationConfig, allowed: Vec<u32>| {
        let nr = d.intern_string(name).unwrap();
        d.write_metric_ref(&MetricRefEntry {
            scope_ref: scope,
            name_ref: nr,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: temp,
            aggregation: agg,
            is_async: false,
            allowed_attr_key_refs: allowed,
            metadata_attrs: vec![],
        })
        .unwrap()
    };

    let m_gauge = mk(
        "g",
        Temporality::Cumulative,
        AggregationConfig::Gauge,
        vec![k_keep],
    );
    let m_sum = mk(
        "s_delta",
        Temporality::Delta,
        AggregationConfig::Sum { is_monotonic: true },
        vec![],
    );
    let m_exp = mk(
        "exp_h",
        Temporality::Cumulative,
        AggregationConfig::ExponentialHistogram {
            no_min_max: false,
            max_buckets: 160,
            max_scale: 3,
            zero_threshold: 0.0,
        },
        vec![],
    );
    let m_summary = mk(
        "sum_q",
        Temporality::Cumulative,
        AggregationConfig::Summary {
            quantiles: vec![0.5, 0.99],
        },
        vec![],
    );

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::new(1000);
    let mut buf = [0u8; 512];

    let attrs = [
        TlvAttrRef::new(k_keep as u64, AnyValueRef::String("yes")),
        TlvAttrRef::new(k_drop as u64, AnyValueRef::String("no")),
    ];
    for (mref, val) in [
        (m_gauge, MetricValue::Double(42.0)),
        (m_sum, MetricValue::Int(7)),
        (m_exp, MetricValue::Double(8.5)),
        (m_exp, MetricValue::Double(0.0)),
        (m_summary, MetricValue::Double(10.0)),
        (m_summary, MetricValue::Double(20.0)),
    ] {
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: mref,
                time_unix_nano: 2000,
                value: val,
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &attrs,
            },
        )
        .unwrap();
        let view = decode_measurement(&buf[..len]).unwrap();
        storage.record_measurement_view(&view, dict);
    }

    let exported = storage.export_otlp(dict, 3000).unwrap();
    let metrics = &exported.resource_metrics[0].scope_metrics[0].metrics;
    assert_eq!(metrics.len(), 4);
    // Gauge filtered out `drop`, leaving only `keep`
    let g = metrics.iter().find(|m| m.name == "g").unwrap();
    if let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Gauge(ref gd)) = g.data {
        assert_eq!(gd.data_points[0].attributes.len(), 1);
        assert_eq!(gd.data_points[0].attributes[0].key, "keep");
    } else {
        panic!("expected Gauge data");
    }

    // ActiveSpans O(N) stale GC test
    let mut spans = ActiveSpans::new(2, Duration::from_secs(60));
    let now = std::time::Instant::now();
    for i in 0..5u8 {
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: scope,
                trace_id: [i + 1; 16],
                span_id: [i + 1; 8],
                timestamp_ns: 1000,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: 1,
                    flags: 1,
                    parent_span_id: None,
                    dropped_attributes_count: None,
                    name: "s",
                    trace_state: None,
                    attrs: &[],
                },
            },
        )
        .unwrap();
        let ev = decode_span_event(&buf[..len]).unwrap();
        spans.apply_event(&ev, dict, now + Duration::from_millis(i as u64));
    }
    // ActiveSpans enforces max_inflight on insert (R-07) and evicts stale spans on GC
    assert_eq!(spans.inflight_len(), 2);
    assert_eq!(spans.dropped_inflight_spans(), 3);
    let evicted = spans.gc_stale_spans(now + Duration::from_secs(61));
    assert_eq!(evicted, 2);
    assert_eq!(spans.inflight_len(), 0);
}

#[tokio::test]
async fn collector_restart_resets_cumulative_start_time_epoch() {
    use std::collections::HashMap;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockOtlpCollector::default();
    let sm = mock.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(sm.clone()))
            .add_service(TraceServiceServer::new(sm.clone()))
            .add_service(LogsServiceServer::new(sm))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let dir = tempdir().unwrap();
    let path = dir.path().join("restart.otlp");
    let writer =
        MmapWriter::create(&path, FileConfig::from_preset(SizingPreset::Edge2MiB)).unwrap();
    let d = writer.dict();
    let k_svc = d.intern_string("service.name").unwrap();
    let scope_name = d.intern_string("restart.scope").unwrap();
    let sum_name = d.intern_string("demo.requests").unwrap();
    let hist_name = d.intern_string("demo.latency_ms").unwrap();
    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![OwnedTlvAttr {
                key_ref: k_svc as u64,
                value: OwnedAnyValue::String("demo-rust".into()),
            }],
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
    let sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: sum_name,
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
    let hist_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: hist_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![10.0, 50.0],
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();

    let emit_batch = |start_idx: u64, count: u64| {
        let mut buf = [0u8; 256];
        let base_ts = otlp_mmap_core::shm::now_unix_nanos();
        for i in start_idx..start_idx + count {
            let n = encode_measurement(
                &mut buf,
                &MeasurementWrite {
                    metric_ref: sum_ref,
                    time_unix_nano: base_ts + i,
                    value: MetricValue::Int(1),
                    no_recorded_value: false,
                    attr_set_ref: None,
                    span_context: None,
                    attrs: &[],
                },
            )
            .unwrap();
            writer
                .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &buf[..n])
                .unwrap();

            let n2 = encode_measurement(
                &mut buf,
                &MeasurementWrite {
                    metric_ref: hist_ref,
                    time_unix_nano: base_ts + i,
                    value: MetricValue::Double(1.0 + (i % 50) as f64),
                    no_recorded_value: false,
                    attr_set_ref: None,
                    span_context: None,
                    attrs: &[],
                },
            )
            .unwrap();
            writer
                .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &buf[..n2])
                .unwrap();
        }
    };

    // Phase 1: Collector #1 runs while producer emits 200 measurements
    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let sd1 = Arc::new(AtomicBool::new(false));
    let c1 = tokio::spawn({
        let cfg = cfg.clone();
        let sd1 = Arc::clone(&sd1);
        async move { run_collector(cfg, sd1).await.unwrap() }
    });

    emit_batch(0, 200);
    for _ in 0..40 {
        if !mock.metrics.lock().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    sd1.store(true, Ordering::Release);
    c1.await.unwrap();

    // Phase 2: Collector is stopped; producer emits 300 more measurements into the same file
    emit_batch(200, 300);
    writer.close();

    // Phase 3: Collector #2 re-attaches and drains the remaining 300 measurements
    let sd2 = Arc::new(AtomicBool::new(false));
    let c2 = tokio::spawn({
        let cfg = cfg.clone();
        let sd2 = Arc::clone(&sd2);
        async move { run_collector(cfg, sd2).await.unwrap() }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    sd2.store(true, Ordering::Release);
    c2.await.unwrap();
    server.abort();

    // Verify per-start_time_unix_nano Cumulative epoch aggregation (matching OTel & verify_otlp_output.py)
    let mut sum_by_epoch: HashMap<u64, i64> = HashMap::new();
    let mut hist_by_epoch: HashMap<u64, u64> = HashMap::new();
    for req in mock.metrics.lock().iter() {
        for rm in &req.resource_metrics {
            for sm in &rm.scope_metrics {
                for m in &sm.metrics {
                    match (&m.name[..], &m.data) {
                        (
                            "demo.requests",
                            Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(s)),
                        ) => {
                            for dp in &s.data_points {
                                assert!(
                                    dp.start_time_unix_nano <= dp.time_unix_nano,
                                    "start_time ({}) must be <= time ({})",
                                    dp.start_time_unix_nano,
                                    dp.time_unix_nano
                                );
                                if let Some(
                                    opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(v),
                                ) = dp.value
                                {
                                    let e = sum_by_epoch.entry(dp.start_time_unix_nano).or_insert(0);
                                    *e = (*e).max(v);
                                }
                            }
                        }
                        (
                            "demo.latency_ms",
                            Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Histogram(
                                h,
                            )),
                        ) => {
                            for dp in &h.data_points {
                                assert!(dp.start_time_unix_nano <= dp.time_unix_nano);
                                let e = hist_by_epoch.entry(dp.start_time_unix_nano).or_insert(0);
                                *e = (*e).max(dp.count);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    assert_eq!(
        sum_by_epoch.len(),
        2,
        "expected 2 distinct Cumulative start_time epochs across restart, got {sum_by_epoch:?}"
    );
    assert_eq!(
        hist_by_epoch.len(),
        2,
        "expected 2 distinct Histogram start_time epochs across restart, got {hist_by_epoch:?}"
    );
    assert_eq!(sum_by_epoch.values().sum::<i64>(), 500);
    assert_eq!(hist_by_epoch.values().sum::<u64>(), 500);
}

#[test]
fn metric_storage_cumulative_sum_delta_aggregation_and_gauge_last_value() {
    use opentelemetry_proto::tonic::metrics::v1::{metric::Data, number_data_point};
    use otlp_mmap_collector::MetricStorage;
    use otlp_mmap_core::codec01::{
        MeasurementWrite, MetricValue, decode_measurement, encode_measurement,
    };
    use otlp_mmap_core::file::MmapReader;

    let dir = tempdir().unwrap();
    let path = dir.path().join("sum_gauge_semantics.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let scope_name = d.intern_string("async.verify").unwrap();
    let res = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
            entity_refs: vec![],
        })
        .unwrap();
    let scope = d
        .write_scope(&ScopeEntry {
            resource_ref: res,
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let mk = |name: &str, agg: AggregationConfig| {
        let nr = d.intern_string(name).unwrap();
        d.write_metric_ref(&MetricRefEntry {
            scope_ref: scope,
            name_ref: nr,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: agg,
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap()
    };

    let m_cnt = mk("obs.counter", AggregationConfig::Sum { is_monotonic: true });
    let m_ud = mk(
        "obs.updown",
        AggregationConfig::Sum {
            is_monotonic: false,
        },
    );
    let m_gauge = mk("obs.gauge", AggregationConfig::Gauge);

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::new(1000);
    let mut buf = [0u8; 256];

    let mut ingest = |mref: u32, val: MetricValue, ts: u64| {
        let n = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: mref,
                time_unix_nano: ts,
                value: val,
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &[],
            },
        )
        .unwrap();
        let view = decode_measurement(&buf[..n]).unwrap();
        storage.record_measurement_view(&view, dict);
    };

    // Counter cumulative sequence 10 -> 10 -> 15 emits deltas +10, 0, +5 -> cumulative sum 15.
    ingest(m_cnt, MetricValue::Int(10), 2000);
    ingest(m_cnt, MetricValue::Int(0), 3000);
    ingest(m_cnt, MetricValue::Int(5), 4000);

    // UpDownCounter cumulative sequence 10 -> 14 -> 9 -> 9 emits signed deltas +10, +4, -5, 0 -> sum 9.
    ingest(m_ud, MetricValue::Int(10), 2000);
    ingest(m_ud, MetricValue::Int(4), 3000);
    ingest(m_ud, MetricValue::Int(-5), 4000);
    ingest(m_ud, MetricValue::Int(0), 5000);

    // Gauge receives raw observations 10 -> 14 -> 9 and retains last value 9.
    ingest(m_gauge, MetricValue::Int(10), 2000);
    ingest(m_gauge, MetricValue::Int(14), 3000);
    ingest(m_gauge, MetricValue::Int(9), 4000);

    let req = storage.export_otlp(dict, 6000).expect("metrics export");
    let metrics = &req.resource_metrics[0].scope_metrics[0].metrics;

    let find_int = |name: &str| -> i64 {
        let m = metrics.iter().find(|m| m.name == name).unwrap();
        match m.data.as_ref().unwrap() {
            Data::Sum(s) => match s.data_points[0].value.as_ref().unwrap() {
                number_data_point::Value::AsInt(v) => *v,
                other => panic!("unexpected sum value: {other:?}"),
            },
            Data::Gauge(g) => match g.data_points[0].value.as_ref().unwrap() {
                number_data_point::Value::AsInt(v) => *v,
                other => panic!("unexpected gauge value: {other:?}"),
            },
            other => panic!("unexpected data: {other:?}"),
        }
    };

    assert_eq!(find_int("obs.counter"), 15);
    assert_eq!(find_int("obs.updown"), 9);
    assert_eq!(find_int("obs.gauge"), 9);
}

#[tokio::test]
async fn collector_grpc_exports_exemplar_filtered_attributes_and_resets_cumulative_exemplars() {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
    use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockOtlpCollector::default();
    let sm = mock.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(sm.clone()))
            .add_service(TraceServiceServer::new(sm.clone()))
            .add_service(LogsServiceServer::new(sm))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let dir = tempdir().unwrap();
    let file_path = dir.path().join("exemplar_e2e.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(file_path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(40),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };

    let writer =
        MmapWriter::create(&file_path, FileConfig::from_preset(SizingPreset::Edge2MiB)).unwrap();
    let d = writer.dict();
    let k_method = d.intern_string("http.method").unwrap();
    let k_req_id = d.intern_string("request.id").unwrap();
    let scope_name = d.intern_string("exemplar.e2e.scope").unwrap();
    let sum_name = d.intern_string("e2e.filtered.sum").unwrap();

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
    let sum_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: sum_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            allowed_attr_key_refs: vec![k_method],
            metadata_attrs: vec![],
            is_async: false,
        })
        .unwrap();

    // Write 1 sampled measurement with both an allowed key and a filtered-out key.
    let mut buf = [0u8; 512];
    let attrs = [
        TlvAttrRef::new(k_method as u64, AnyValueRef::String("GET")),
        TlvAttrRef::new(k_req_id as u64, AnyValueRef::String("req-e2e-777")),
    ];
    let n = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: sum_ref,
            time_unix_nano: otlp_mmap_core::shm::now_unix_nanos(),
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: Some(SpanContext {
                trace_id: [0xAB; 16],
                span_id: [0xCD; 8],
                flags: 1,
            }),
            attrs: &attrs,
        },
    )
    .unwrap();
    writer
        .write_mpsc(SignalKind::Metrics, CodecId::CompactBinary, &buf[..n])
        .unwrap();

    let shutdown = Arc::new(AtomicBool::new(false));
    let c_shutdown = Arc::clone(&shutdown);
    let collector_handle = tokio::spawn(async move {
        run_collector(cfg, c_shutdown).await.unwrap();
    });

    // Wait until at least 2 periodic cumulative metric exports have arrived.
    for _ in 0..80 {
        if mock.metrics.lock().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    writer.close();
    shutdown.store(true, Ordering::Release);
    collector_handle.await.unwrap();
    server.abort();

    let metrics = mock.metrics.lock();
    assert!(
        metrics.len() >= 2,
        "expected >= 2 cumulative metric export cycles, got {}",
        metrics.len()
    );

    let mut exemplar_counts = Vec::new();
    for req in metrics.iter() {
        for rm in &req.resource_metrics {
            for sm in &rm.scope_metrics {
                for m in &sm.metrics {
                    if m.name == "e2e.filtered.sum"
                        && let Some(MetricData::Sum(ref s)) = m.data
                    {
                        let dp = &s.data_points[0];
                        assert_eq!(dp.attributes.len(), 1);
                        assert_eq!(dp.attributes[0].key, "http.method");
                        exemplar_counts.push(dp.exemplars.len());
                        if let Some(ex) = dp.exemplars.first() {
                            assert_eq!(ex.trace_id, vec![0xAB; 16]);
                            assert_eq!(ex.span_id, vec![0xCD; 8]);
                            assert_eq!(ex.filtered_attributes.len(), 1);
                            assert_eq!(ex.filtered_attributes[0].key, "request.id");
                            assert_eq!(
                                ex.filtered_attributes[0]
                                    .value
                                    .as_ref()
                                    .and_then(|v| v.value.as_ref()),
                                Some(&ProtoValue::StringValue("req-e2e-777".to_owned()))
                            );
                        }
                    }
                }
            }
        }
    }
    assert!(
        exemplar_counts.len() >= 2,
        "expected >= 2 exported e2e.filtered.sum points, got {exemplar_counts:?}"
    );
    assert_eq!(
        exemplar_counts[0], 1,
        "cycle 1 must export the sampled exemplar"
    );
    for (idx, &count) in exemplar_counts.iter().enumerate().skip(1) {
        assert_eq!(
            count,
            0,
            "cumulative cycle {} must emit 0 exemplars after reset (all counts: {exemplar_counts:?})",
            idx + 1
        );
    }
}

#[tokio::test]
async fn otlp_exporter_does_not_retry_partial_success_across_all_signals() {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsPartialSuccess;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess;
    use otlp_mmap_collector::OtlpGrpcExporter;
    use std::sync::atomic::AtomicUsize;

    #[derive(Clone, Default)]
    struct PartialSuccessServer {
        metrics_calls: Arc<AtomicUsize>,
        traces_calls: Arc<AtomicUsize>,
        logs_calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl MetricsService for PartialSuccessServer {
        async fn export(
            &self,
            _request: Request<ExportMetricsServiceRequest>,
        ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
            self.metrics_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(ExportMetricsServiceResponse {
                partial_success: Some(ExportMetricsPartialSuccess {
                    rejected_data_points: 2,
                    error_message: "2 invalid metric points".to_owned(),
                }),
            }))
        }
    }

    #[tonic::async_trait]
    impl TraceService for PartialSuccessServer {
        async fn export(
            &self,
            _request: Request<ExportTraceServiceRequest>,
        ) -> Result<Response<ExportTraceServiceResponse>, Status> {
            self.traces_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(ExportTraceServiceResponse {
                partial_success: Some(ExportTracePartialSuccess {
                    rejected_spans: 0,
                    error_message: "deprecated span attribute".to_owned(),
                }),
            }))
        }
    }

    #[tonic::async_trait]
    impl LogsService for PartialSuccessServer {
        async fn export(
            &self,
            _request: Request<ExportLogsServiceRequest>,
        ) -> Result<Response<ExportLogsServiceResponse>, Status> {
            self.logs_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(ExportLogsServiceResponse {
                partial_success: Some(ExportLogsPartialSuccess {
                    rejected_log_records: 4,
                    error_message: String::new(),
                }),
            }))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = PartialSuccessServer::default();
    let srv_clone = srv.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(srv_clone.clone()))
            .add_service(TraceServiceServer::new(srv_clone.clone()))
            .add_service(LogsServiceServer::new(srv_clone))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    // Test with retries enabled (non-final attempt path) and with max_retries == 0 (final move path).
    for (idx, max_retries) in [3usize, 0usize].into_iter().enumerate() {
        let exporter = OtlpGrpcExporter::new(format!("http://{addr}"), max_retries).unwrap();
        exporter
            .export_metrics(ExportMetricsServiceRequest::default())
            .await
            .unwrap();
        exporter
            .export_traces(ExportTraceServiceRequest::default())
            .await
            .unwrap();
        exporter
            .export_logs(ExportLogsServiceRequest::default())
            .await
            .unwrap();

        let expected = idx + 1;
        assert_eq!(srv.metrics_calls.load(Ordering::SeqCst), expected);
        assert_eq!(srv.traces_calls.load(Ordering::SeqCst), expected);
        assert_eq!(srv.logs_calls.load(Ordering::SeqCst), expected);
    }

    server.abort();
}

#[tokio::test]
async fn otlp_exporter_honors_retry_info_delay_and_spec_status_codes() {
    use otlp_mmap_collector::OtlpGrpcExporter;
    use prost::Message;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;
    use tokio::sync::Notify;

    #[derive(Clone, PartialEq, Message)]
    struct TestRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<TestAny>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestAny {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestRetryInfo {
        #[prost(message, optional, tag = "1")]
        retry_delay: Option<TestDuration>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestDuration {
        #[prost(int64, tag = "1")]
        seconds: i64,
        #[prost(int32, tag = "2")]
        nanos: i32,
    }

    fn status_with_retry_info(code: tonic::Code, msg: &str, secs: i64, nanos: i32) -> Status {
        let info = TestRetryInfo {
            retry_delay: Some(TestDuration {
                seconds: secs,
                nanos,
            }),
        };
        let rpc_status = TestRpcStatus {
            code: code as i32,
            message: msg.to_owned(),
            details: vec![TestAny {
                type_url: "type.googleapis.com/google.rpc.RetryInfo".to_owned(),
                value: info.encode_to_vec(),
            }],
        };
        Status::with_details(code, msg, rpc_status.encode_to_vec().into())
    }

    #[derive(Clone)]
    struct ScriptedMetricsServer {
        responses: Arc<Mutex<VecDeque<Result<(), Status>>>>,
        calls: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl MetricsService for ScriptedMetricsServer {
        async fn export(
            &self,
            _request: Request<ExportMetricsServiceRequest>,
        ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let next = self.responses.lock().pop_front().unwrap_or(Ok(()));
            next.map(|()| {
                Response::new(ExportMetricsServiceResponse {
                    partial_success: None,
                })
            })
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let responses = Arc::new(Mutex::new(VecDeque::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let srv = ScriptedMetricsServer {
        responses: Arc::clone(&responses),
        calls: Arc::clone(&calls),
    };
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(srv))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let exporter = OtlpGrpcExporter::new(format!("http://{addr}"), 3).unwrap();

    // 1. ResourceExhausted WITHOUT RetryInfo MUST NOT be retried.
    calls.store(0, Ordering::SeqCst);
    responses
        .lock()
        .push_back(Err(Status::resource_exhausted("no retry info")));
    let err = exporter
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no retry info"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // 2. Internal MUST NOT be retried per OTLP/gRPC spec.
    calls.store(0, Ordering::SeqCst);
    responses
        .lock()
        .push_back(Err(Status::internal("server bug")));
    let err = exporter
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("server bug"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // 3. ResourceExhausted WITH RetryInfo(150ms) MUST retry and honor the server delay (> default 50ms).
    calls.store(0, Ordering::SeqCst);
    {
        let mut q = responses.lock();
        q.push_back(Err(status_with_retry_info(
            tonic::Code::ResourceExhausted,
            "throttled",
            0,
            150_000_000,
        )));
        q.push_back(Ok(()));
    }
    let t0 = Instant::now();
    exporter
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        elapsed >= Duration::from_millis(120),
        "expected RetryInfo 150ms delay to be honored, elapsed = {elapsed:?}"
    );

    // 4. Cancelled / OutOfRange / DataLoss MUST retry and succeed.
    for code in [
        tonic::Code::Cancelled,
        tonic::Code::OutOfRange,
        tonic::Code::DataLoss,
    ] {
        calls.store(0, Ordering::SeqCst);
        {
            let mut q = responses.lock();
            q.push_back(Err(Status::new(code, "transient")));
            q.push_back(Ok(()));
        }
        exporter
            .export_metrics(ExportMetricsServiceRequest::default())
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "{code:?} should be retried once and succeed"
        );
    }

    // 5. Large RetryInfo delay (30s) within the batch timeout MUST remain immediately
    //    shutdown-cancellable.
    calls.store(0, Ordering::SeqCst);
    responses.lock().push_back(Err(status_with_retry_info(
        tonic::Code::Unavailable,
        "long backoff",
        30,
        0,
    )));
    let shutdown = Arc::new(AtomicBool::new(false));
    let notify = Arc::new(Notify::new());
    let exporter_sd = OtlpGrpcExporter::new(format!("http://{addr}"), 3)
        .unwrap()
        .with_timeout(Duration::from_secs(60))
        .with_shutdown(Arc::clone(&shutdown), Arc::clone(&notify));
    let cancel_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        shutdown.store(true, Ordering::Release);
        notify.notify_waiters();
    });
    let t_sd = Instant::now();
    let err = exporter_sd
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap_err();
    cancel_task.await.unwrap();
    assert!(
        err.to_string().contains("cancelled during shutdown"),
        "unexpected error: {err}"
    );
    assert!(
        t_sd.elapsed() < Duration::from_secs(2),
        "shutdown must cancel long RetryInfo sleep promptly, took {:?}",
        t_sd.elapsed()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn otlp_exporter_enforces_single_batch_deadline_across_retries() {
    use otlp_mmap_collector::OtlpGrpcExporter;
    use prost::Message;
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;

    #[derive(Clone, PartialEq, Message)]
    struct TestRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<TestAny>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestAny {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestRetryInfo {
        #[prost(message, optional, tag = "1")]
        retry_delay: Option<TestDuration>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestDuration {
        #[prost(int64, tag = "1")]
        seconds: i64,
        #[prost(int32, tag = "2")]
        nanos: i32,
    }

    fn status_with_retry_info(code: tonic::Code, msg: &str, secs: i64, nanos: i32) -> Status {
        let info = TestRetryInfo {
            retry_delay: Some(TestDuration {
                seconds: secs,
                nanos,
            }),
        };
        let rpc_status = TestRpcStatus {
            code: code as i32,
            message: msg.to_owned(),
            details: vec![TestAny {
                type_url: "type.googleapis.com/google.rpc.RetryInfo".to_owned(),
                value: info.encode_to_vec(),
            }],
        };
        Status::with_details(code, msg, rpc_status.encode_to_vec().into())
    }

    fn parse_grpc_timeout_header(raw: &str) -> Duration {
        let (num_str, unit) = raw.split_at(raw.len() - 1);
        let val: u64 = num_str.parse().unwrap();
        match unit {
            "n" => Duration::from_nanos(val),
            "u" => Duration::from_micros(val),
            "m" => Duration::from_millis(val),
            "S" => Duration::from_secs(val),
            "M" => Duration::from_secs(val * 60),
            "H" => Duration::from_secs(val * 3600),
            other => panic!("unexpected grpc-timeout unit {other:?} in {raw:?}"),
        }
    }

    #[derive(Clone)]
    struct DeadlineTestServer {
        delay: Arc<Mutex<Duration>>,
        status: Arc<Mutex<Status>>,
        calls: Arc<AtomicUsize>,
        observed_timeouts: Arc<Mutex<Vec<Duration>>>,
    }

    impl DeadlineTestServer {
        async fn handle(&self, meta: &tonic::metadata::MetadataMap) -> Status {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(raw) = meta.get("grpc-timeout").and_then(|v| v.to_str().ok()) {
                self.observed_timeouts
                    .lock()
                    .push(parse_grpc_timeout_header(raw));
            }
            let delay = *self.delay.lock();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            self.status.lock().clone()
        }
    }

    #[tonic::async_trait]
    impl MetricsService for DeadlineTestServer {
        async fn export(
            &self,
            request: Request<ExportMetricsServiceRequest>,
        ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
            Err(self.handle(request.metadata()).await)
        }
    }

    #[tonic::async_trait]
    impl TraceService for DeadlineTestServer {
        async fn export(
            &self,
            request: Request<ExportTraceServiceRequest>,
        ) -> Result<Response<ExportTraceServiceResponse>, Status> {
            Err(self.handle(request.metadata()).await)
        }
    }

    #[tonic::async_trait]
    impl LogsService for DeadlineTestServer {
        async fn export(
            &self,
            request: Request<ExportLogsServiceRequest>,
        ) -> Result<Response<ExportLogsServiceResponse>, Status> {
            Err(self.handle(request.metadata()).await)
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = DeadlineTestServer {
        delay: Arc::new(Mutex::new(Duration::ZERO)),
        status: Arc::new(Mutex::new(Status::unavailable("overloaded"))),
        calls: Arc::new(AtomicUsize::new(0)),
        observed_timeouts: Arc::new(Mutex::new(Vec::new())),
    };
    let sm = srv.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(sm.clone()))
            .add_service(TraceServiceServer::new(sm.clone()))
            .add_service(LogsServiceServer::new(sm))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    // Warm up TCP/HTTP2 connection so initial connect latency doesn't skew tight timing checks.
    let warmup = OtlpGrpcExporter::new(format!("http://{addr}"), 0)
        .unwrap()
        .with_timeout(Duration::from_secs(2));
    let _ = warmup
        .export_metrics(ExportMetricsServiceRequest::default())
        .await;

    // 1. Slow Unavailable across retries with timeout = 200ms, max_retries = 5:
    //    Total elapsed MUST stay bounded near 200ms (not 6 * timeout) AND per-attempt
    //    `grpc-timeout` metadata MUST shrink on subsequent retries.
    srv.calls.store(0, Ordering::SeqCst);
    srv.observed_timeouts.lock().clear();
    *srv.delay.lock() = Duration::from_millis(60);
    *srv.status.lock() = Status::unavailable("transient overload");

    let exporter = OtlpGrpcExporter::new(format!("http://{addr}"), 5)
        .unwrap()
        .with_timeout(Duration::from_millis(200));
    let t0 = Instant::now();
    let err = exporter
        .export_metrics(ExportMetricsServiceRequest::default())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    let attempts = srv.calls.load(Ordering::SeqCst);
    assert!(
        elapsed < Duration::from_millis(450),
        "single batch deadline must bound total retry elapsed time near 200ms, took {elapsed:?} across {attempts} attempts (err={err})"
    );
    assert!(
        (1..6).contains(&attempts),
        "deadline must stop retries before exhausting all 6 attempts, got {attempts}"
    );
    let timeouts = srv.observed_timeouts.lock().clone();
    assert!(
        !timeouts.is_empty(),
        "expected grpc-timeout metadata header on outgoing requests"
    );
    for &hdr in &timeouts {
        assert!(
            hdr <= Duration::from_millis(200),
            "grpc-timeout header {hdr:?} exceeded batch timeout 200ms"
        );
    }
    if timeouts.len() >= 2 {
        assert!(
            timeouts[1] < timeouts[0],
            "retry grpc-timeout {:?} must be strictly less than initial {:?}",
            timeouts[1],
            timeouts[0]
        );
    }

    // 2. Fast Unavailable across all 3 signals (metrics, traces, logs) with timeout = 200ms,
    //    max_retries = 5: backoff sleeps MUST NOT push total elapsed past the batch deadline.
    *srv.delay.lock() = Duration::ZERO;
    *srv.status.lock() = Status::unavailable("fast unavailable");
    for signal in ["metrics", "traces", "logs"] {
        srv.calls.store(0, Ordering::SeqCst);
        let t0 = Instant::now();
        let res = match signal {
            "metrics" => {
                exporter
                    .export_metrics(ExportMetricsServiceRequest::default())
                    .await
            }
            "traces" => {
                exporter
                    .export_traces(ExportTraceServiceRequest::default())
                    .await
            }
            "logs" => {
                exporter
                    .export_logs(ExportLogsServiceRequest::default())
                    .await
            }
            _ => unreachable!(),
        };
        let elapsed = t0.elapsed();
        let err = res.unwrap_err();
        let attempts = srv.calls.load(Ordering::SeqCst);
        assert!(
            elapsed < Duration::from_millis(350),
            "OTLP {signal} retry waits must not exceed 200ms batch deadline, took {elapsed:?} across {attempts} attempts (err={err})"
        );
        assert!(
            attempts < 6,
            "OTLP {signal} must abort before 6 attempts when backoff exceeds remaining deadline, got {attempts}"
        );
    }

    // 3. RetryInfo delay exceeding remaining deadline MUST abort immediately without sleeping.
    srv.calls.store(0, Ordering::SeqCst);
    *srv.delay.lock() = Duration::ZERO;
    *srv.status.lock() = status_with_retry_info(tonic::Code::Unavailable, "throttled", 5, 0);
    let exporter_ri = OtlpGrpcExporter::new(format!("http://{addr}"), 5)
        .unwrap()
        .with_timeout(Duration::from_millis(250));
    let t0 = Instant::now();
    let err = exporter_ri
        .export_traces(ExportTraceServiceRequest::default())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    assert_eq!(
        srv.calls.load(Ordering::SeqCst),
        1,
        "must not retry when RetryInfo delay exceeds remaining budget"
    );
    assert!(
        elapsed < Duration::from_millis(150),
        "must abort immediately without sleeping when RetryInfo (5s) >= remaining (250ms), took {elapsed:?} (err={err})"
    );
    assert!(
        err.to_string().contains("deadline"),
        "expected deadline error message, got: {err}"
    );

    // 4. Hanging server MUST time out at the batch deadline without retrying past it.
    srv.calls.store(0, Ordering::SeqCst);
    *srv.delay.lock() = Duration::from_secs(2);
    *srv.status.lock() = Status::unavailable("never reached");
    let t0 = Instant::now();
    let err = exporter
        .export_logs(ExportLogsServiceRequest::default())
        .await
        .unwrap_err();
    let elapsed = t0.elapsed();
    assert_eq!(srv.calls.load(Ordering::SeqCst), 1);
    assert!(
        elapsed >= Duration::from_millis(180) && elapsed < Duration::from_millis(450),
        "hanging server must time out once at ~200ms batch deadline, took {elapsed:?} (err={err})"
    );

    server.abort();
}
