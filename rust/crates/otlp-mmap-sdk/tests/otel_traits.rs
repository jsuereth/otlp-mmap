#![deny(unsafe_code)]

//! Thorough unit & collector round-trip tests for `otlp-mmap-sdk`'s official
//! OpenTelemetry Rust API trait implementations (`TracerProvider`, `MeterProvider`,
//! `LoggerProvider`).

use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{
    Span, SpanContext, SpanId, SpanKind, Status as SpanStatus, TraceContextExt, TraceFlags,
    TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Array, Context, InstrumentationScope, Key, KeyValue, StringValue, Value};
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
use opentelemetry_proto::tonic::common::v1::any_value;
use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point};
use otlp_mmap_collector::{CollectorConfig, run_collector};
use otlp_mmap_core::dict_codec::{DictEntry, decode_dict_entry};
use otlp_mmap_core::layout::{DICT_HEADER_SIZE, SizingPreset};
use otlp_mmap_sdk::otel::{EntityRefConfig, OtlpMmapProvider};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};
use tempfile::tempdir;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

#[derive(Default, Clone)]
struct MockReceiver {
    metrics: Arc<Mutex<Vec<ExportMetricsServiceRequest>>>,
    traces: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    logs: Arc<Mutex<Vec<ExportLogsServiceRequest>>>,
}

#[tonic::async_trait]
impl MetricsService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.metrics.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl TraceService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.traces.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: None,
        }))
    }
}

#[tonic::async_trait]
impl LogsService for MockReceiver {
    async fn export(
        &self,
        req: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        self.logs.lock().unwrap().push(req.into_inner());
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: None,
        }))
    }
}

async fn start_mock_server() -> (
    std::net::SocketAddr,
    MockReceiver,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = MockReceiver::default();
    let sm = mock.clone();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let handle = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(MetricsServiceServer::new(sm.clone()))
            .add_service(TraceServiceServer::new(sm.clone()))
            .add_service(LogsServiceServer::new(sm))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    (addr, mock, handle)
}

#[derive(Debug)]
struct SampleErr(&'static str);

impl std::fmt::Display for SampleErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SampleErr {}

#[tokio::test]
async fn otel_traces_full_lifecycle_status_precedence_and_immutability() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("otel_traces.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("otel-traces-test")
        .with_resource_schema_url("https://opentelemetry.io/schemas/1.28.0")
        .with_entity_ref(EntityRefConfig {
            schema_url: "https://opentelemetry.io/schemas/1.28.0".to_owned(),
            entity_type: "service".to_owned(),
            id_keys: vec!["service.name".to_owned()],
            description_keys: vec![],
        })
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    let scope = InstrumentationScope::builder("test.tracer")
        .with_version("1.2.3")
        .with_schema_url("https://opentelemetry.io/schemas/1.28.0")
        .with_attributes([KeyValue::new("scope.k", "scope.v")])
        .build();
    let tracer = provider.tracer_with_scope(scope);

    // 1. Remote parent + TraceState + SpanKind::Server
    let remote_ts = TraceState::from_str("vendor1=a,vendor2=b").unwrap();
    let remote_sc = SpanContext::new(
        TraceId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
        SpanId::from_bytes([1, 2, 3, 4, 5, 6, 7, 8]),
        TraceFlags::SAMPLED,
        true,
        remote_ts,
    );
    let parent_cx = Context::new().with_remote_span_context(remote_sc);

    let mut s1 = tracer
        .span_builder("initial.name")
        .with_kind(SpanKind::Server)
        .with_start_time(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000))
        .with_attributes([KeyValue::new("k", "initial")])
        .start_with_context(&tracer, &parent_cx);
    s1.update_name("final.name");
    s1.set_attributes([
        KeyValue::new("k", "updated"),
        KeyValue::new(
            "arr",
            Value::Array(Array::String(vec![
                StringValue::from("a"),
                StringValue::from("b"),
            ])),
        ),
    ]);
    s1.add_event_with_timestamp(
        "custom.event",
        UNIX_EPOCH + Duration::from_nanos(1_700_000_000_100_000_000),
        vec![KeyValue::new("ev.seq", 1_i64)],
    );
    s1.record_error(&SampleErr("disk full"));
    let link_sc = SpanContext::new(
        TraceId::from_bytes([0x10; 16]),
        SpanId::from_bytes([0x20; 8]),
        TraceFlags::SAMPLED,
        true,
        TraceState::from_str("lk=1").unwrap(),
    );
    s1.add_link(link_sc, vec![KeyValue::new("link.k", "link.v")]);
    // Status precedence: Unset -> Error -> Error -> Unset -> Ok -> Error (Ok wins, empty message)
    s1.set_status(SpanStatus::Unset);
    s1.set_status(SpanStatus::error("first err"));
    s1.set_status(SpanStatus::error("second err"));
    s1.set_status(SpanStatus::Unset);
    s1.set_status(SpanStatus::Ok);
    s1.set_status(SpanStatus::error("too late"));
    s1.end_with_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_500_000_000));

    // Post-End immutability: all subsequent mutations & duplicate end MUST be ignored.
    assert!(!s1.is_recording());
    s1.update_name("mutated.after.end");
    s1.set_attribute(KeyValue::new("late", "forbidden"));
    s1.add_event("late.event", vec![]);
    s1.set_status(SpanStatus::error("late error"));
    s1.end();

    // 2. Default SpanKind (must be Internal = 1, not Unspecified) + Error status persistence
    let mut s2 = tracer.start("default.internal");
    s2.set_status(SpanStatus::error("db timeout"));
    s2.set_status(SpanStatus::error("retry failed"));
    s2.set_status(SpanStatus::Unset);
    s2.end();

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(250)).await;
    shutdown.store(true, Ordering::Release);
    let _ = collector.await;
    server.abort();

    let traces = mock.traces.lock().unwrap();
    let all_spans: Vec<_> = traces
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| &rs.scope_spans)
        .flat_map(|ss| &ss.spans)
        .collect();
    assert_eq!(all_spans.len(), 2, "expected exactly 2 spans");

    let sp1 = all_spans.iter().find(|s| s.name == "final.name").unwrap();
    assert_eq!(sp1.kind, 2, "Server = 2");
    assert_eq!(sp1.trace_state, "vendor1=a,vendor2=b");
    assert_eq!(
        sp1.flags & 0x301,
        0x301,
        "remote parent must set HAS_IS_REMOTE|IS_REMOTE|SAMPLED"
    );
    assert_eq!(sp1.start_time_unix_nano, 1_700_000_000_000_000_000);
    assert_eq!(sp1.end_time_unix_nano, 1_700_000_000_500_000_000);
    let st1 = sp1.status.as_ref().unwrap();
    assert_eq!(st1.code, 1, "Status::Ok = 1");
    assert!(st1.message.is_empty());
    assert!(
        !sp1.attributes.iter().any(|a| a.key == "late"),
        "post-end attr must be dropped"
    );
    assert!(
        sp1.events.iter().any(|e| {
            e.name == "exception"
                && e.attributes.iter().any(|a| a.key == "exception.type")
                && e.attributes.iter().any(|a| a.key == "exception.message")
        }),
        "record_error must emit exception.type and exception.message"
    );
    assert_eq!(sp1.links.len(), 1);
    assert_eq!(sp1.links[0].trace_state, "lk=1");
    assert_eq!(sp1.links[0].flags & 0x301, 0x301);

    let sp2 = all_spans
        .iter()
        .find(|s| s.name == "default.internal")
        .unwrap();
    assert_eq!(sp2.kind, 1, "default SpanKind must be Internal = 1");
    let st2 = sp2.status.as_ref().unwrap();
    assert_eq!(st2.code, 2, "Status::Error = 2");
    assert_eq!(st2.message, "retry failed");

    // Verify Resource EntityRef was written and exported
    let res = traces[0].resource_spans[0].resource.as_ref().unwrap();
    assert!(res.entity_refs.iter().any(|e| e.r#type == "service"));
}

#[tokio::test]
async fn otel_metrics_sync_and_async_delta_tracking_and_is_async_flag() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("otel_metrics.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(80),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("otel-metrics-test")
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    let meter = provider.meter("test.meter");

    // Sync instruments
    let u64_ctr = meter.u64_counter("sync.u64.ctr").build();
    let f64_ctr = meter.f64_counter("sync.f64.ctr").build();
    let i64_ud = meter.i64_up_down_counter("sync.i64.ud").build();
    let f64_gauge = meter.f64_gauge("sync.f64.gauge").build();
    let f64_hist = meter
        .f64_histogram("sync.f64.hist")
        .with_boundaries(vec![10.0, 50.0, 100.0])
        .build();

    // Duplicate key dedup (last wins)
    u64_ctr.add(
        5,
        &[KeyValue::new("k", "first"), KeyValue::new("k", "second")],
    );
    u64_ctr.add(7, &[KeyValue::new("k", "second")]);
    f64_ctr.add(1.5, &[]);
    f64_ctr.add(f64::NAN, &[]);
    f64_ctr.add(-99.0, &[]); // monotonic ignores negative
    f64_ctr.add(2.5, &[]);
    i64_ud.add(10, &[]);
    i64_ud.add(-13, &[]);
    f64_gauge.record(42.0, &[]);
    f64_gauge.record(f64::NAN, &[]);
    f64_gauge.record(17.5, &[]);
    f64_hist.record(5.0, &[]);
    f64_hist.record(50.0, &[]);
    f64_hist.record(f64::NAN, &[]);
    f64_hist.record(f64::INFINITY, &[]);

    // Async instruments with cumulative-to-delta tracking
    let async_ctr_val = Arc::new(AtomicU64::new(100));
    let c_ref = Arc::clone(&async_ctr_val);
    let _obs_ctr = meter
        .u64_observable_counter("async.u64.ctr")
        .with_callback(move |obs| {
            obs.observe(
                c_ref.load(Ordering::Relaxed),
                &[KeyValue::new("src", "proc")],
            );
        })
        .build();

    let async_ud_val = Arc::new(AtomicI64::new(50));
    let u_ref = Arc::clone(&async_ud_val);
    let _obs_ud = meter
        .i64_observable_up_down_counter("async.i64.ud")
        .with_callback(move |obs| {
            obs.observe(
                u_ref.load(Ordering::Relaxed),
                &[KeyValue::new("src", "proc")],
            );
        })
        .build();

    let gauge_cycle = Arc::new(AtomicU64::new(1));
    let g_ref = Arc::clone(&gauge_cycle);
    let _obs_gauge = meter
        .i64_observable_gauge("async.i64.gauge")
        .with_callback(move |obs| match g_ref.load(Ordering::Relaxed) {
            1 => {
                obs.observe(10, &[KeyValue::new("host", "a")]);
                obs.observe(20, &[KeyValue::new("host", "b")]);
            }
            _ => {
                obs.observe(15, &[KeyValue::new("host", "a")]);
            }
        })
        .build();

    // Verify IS_ASYNCHRONOUS = 0x04 bit is set in Dictionary v2 MetricRef entries for async instruments
    {
        let file_bytes = std::fs::read(&path).unwrap();
        let dict_off = provider.writer().header().dict_offset as usize + DICT_HEADER_SIZE;
        let dict_end = provider.writer().header().dict_offset as usize
            + provider.writer().dict().current_end() as usize;
        let mut pos = dict_off;
        let mut async_flags_found = 0usize;
        while pos < dict_end {
            let (entry, next) = decode_dict_entry(&file_bytes[pos..dict_end]).unwrap();
            if let DictEntry::MetricRef(m) = entry
                && m.is_async
            {
                async_flags_found += 1;
            }
            pos += next;
        }
        assert_eq!(
            async_flags_found, 3,
            "all 3 observable instruments must set IS_ASYNCHRONOUS (0x04)"
        );
    }

    // Cycle 1: 100, 50, gauge {a:10, b:20}
    provider.flush();
    tokio::time::sleep(Duration::from_millis(180)).await;

    // Cycle 2: 130, 35, gauge {a:15} (b absent -> pruned!)
    async_ctr_val.store(130, Ordering::Relaxed);
    async_ud_val.store(35, Ordering::Relaxed);
    gauge_cycle.store(2, Ordering::Relaxed);
    provider.flush();
    tokio::time::sleep(Duration::from_millis(180)).await;

    // Cycle 3: 130 (unchanged), 45
    async_ctr_val.store(130, Ordering::Relaxed);
    async_ud_val.store(45, Ordering::Relaxed);
    provider.flush();
    tokio::time::sleep(Duration::from_millis(180)).await;

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
    shutdown.store(true, Ordering::Release);
    let _ = collector.await;
    server.abort();

    let metrics_reqs = mock.metrics.lock().unwrap();
    let latest_value = |name: &str| -> Option<number_data_point::Value> {
        for req in metrics_reqs.iter().rev() {
            for rm in &req.resource_metrics {
                for sm in &rm.scope_metrics {
                    for m in &sm.metrics {
                        if m.name == name {
                            match &m.data {
                                Some(metric::Data::Sum(s)) => {
                                    if let Some(dp) = s.data_points.first() {
                                        return dp.value;
                                    }
                                }
                                Some(metric::Data::Gauge(g)) => {
                                    if let Some(dp) = g.data_points.first() {
                                        return dp.value;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        None
    };

    assert_eq!(
        latest_value("sync.u64.ctr"),
        Some(number_data_point::Value::AsInt(12))
    );
    assert_eq!(
        latest_value("sync.f64.ctr"),
        Some(number_data_point::Value::AsDouble(4.0))
    );
    assert_eq!(
        latest_value("sync.i64.ud"),
        Some(number_data_point::Value::AsInt(-3))
    );
    assert_eq!(
        latest_value("sync.f64.gauge"),
        Some(number_data_point::Value::AsDouble(17.5))
    );
    assert_eq!(
        latest_value("async.u64.ctr"),
        Some(number_data_point::Value::AsInt(130)),
        "async counter must report exact cumulative 130 (no double-counting)"
    );
    assert_eq!(
        latest_value("async.i64.ud"),
        Some(number_data_point::Value::AsInt(45)),
        "async updown counter must report exact cumulative 45"
    );
}

#[tokio::test]
async fn otel_logs_anyvalue_bodies_and_trace_correlation_8bit_flags() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("otel_logs.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("otel-logs-test")
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    let tracer = provider.tracer("test.logs");
    let logger = provider.logger("test.logs");

    // 1. Nested Map + ListAny + Bytes body correlated with active sampled span
    tracer.in_span("active.span", |_cx| {
        let mut inner_map = HashMap::new();
        inner_map.insert(Key::new("ok"), AnyValue::Boolean(true));
        let mut root_map = HashMap::new();
        root_map.insert(Key::new("msg"), AnyValue::String("nested".into()));
        root_map.insert(
            Key::new("tags"),
            AnyValue::ListAny(Box::new(vec![
                AnyValue::String("vip".into()),
                AnyValue::Int(7),
            ])),
        );
        root_map.insert(
            Key::new("raw"),
            AnyValue::Bytes(Box::new(vec![0xDE, 0xAD, 0xBE, 0xEF])),
        );
        root_map.insert(Key::new("inner"), AnyValue::Map(Box::new(inner_map)));

        let mut rec = logger.create_log_record();
        rec.set_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_000_000_000));
        rec.set_observed_timestamp(UNIX_EPOCH + Duration::from_nanos(1_700_000_000_500_000_000));
        rec.set_severity_number(Severity::Warn);
        rec.set_severity_text("WARN");
        rec.set_event_name("order.checkout");
        rec.set_body(AnyValue::Map(Box::new(root_map)));
        rec.add_attribute("order.id", 42_i64);
        logger.emit(rec);
    });

    // 2. Unspecified severity (0) without span context
    let mut rec2 = logger.create_log_record();
    rec2.set_event_name("plain.event");
    rec2.set_body(AnyValue::String("no span".into()));
    logger.emit(rec2);

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(250)).await;
    shutdown.store(true, Ordering::Release);
    let _ = collector.await;
    server.abort();

    let logs = mock.logs.lock().unwrap();
    let all_logs: Vec<_> = logs
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .flat_map(|sl| &sl.log_records)
        .collect();
    assert_eq!(all_logs.len(), 2);

    let l1 = all_logs
        .iter()
        .find(|l| l.event_name == "order.checkout")
        .unwrap();
    assert_eq!(l1.time_unix_nano, 1_700_000_000_000_000_000);
    assert_eq!(l1.observed_time_unix_nano, 1_700_000_000_500_000_000);
    assert_eq!(l1.severity_number, 13);
    assert_eq!(l1.severity_text, "WARN");
    assert_eq!(l1.trace_id.len(), 16);
    assert_eq!(l1.span_id.len(), 8);
    assert_eq!(
        l1.flags, 0x03,
        "LogRecord.flags must be 8-bit W3C trace flags (SAMPLED | RANDOM for root span)"
    );
    assert!(matches!(
        l1.body.as_ref().and_then(|b| b.value.as_ref()),
        Some(any_value::Value::KvlistValue(_))
    ));

    let l2 = all_logs
        .iter()
        .find(|l| l.event_name == "plain.event")
        .unwrap();
    assert_eq!(l2.severity_number, 0);
    assert!(l2.trace_id.is_empty());
    assert!(l2.span_id.is_empty());
    assert_eq!(l2.flags, 0);
    assert!(
        l2.time_unix_nano > 0,
        "unspecified timestamp must be populated with current time"
    );
    assert_eq!(
        l2.time_unix_nano, l2.observed_time_unix_nano,
        "when both timestamps are unspecified, Timestamp must equal ObservedTimestamp"
    );
}

#[tokio::test]
async fn otel_logs_timestamps_consistent_all_four_combinations() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("otel_log_timestamps.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("otel-log-ts-test")
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    let logger = provider.logger("test.log.ts");
    let explicit_ts_ns: u64 = 1_700_000_000_111_000_000;
    let explicit_obs_ns: u64 = 1_700_000_000_222_000_000;

    let before = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;

    // 1. Neither specified -> both populated with the same current timestamp
    let mut r_neither = logger.create_log_record();
    r_neither.set_event_name("ts.neither");
    r_neither.set_body(AnyValue::String("neither".into()));
    logger.emit(r_neither);

    // 2. Timestamp only -> preserve Timestamp, set ObservedTimestamp = now
    let mut r_ts_only = logger.create_log_record();
    r_ts_only.set_event_name("ts.only");
    r_ts_only.set_timestamp(UNIX_EPOCH + Duration::from_nanos(explicit_ts_ns));
    r_ts_only.set_body(AnyValue::String("ts-only".into()));
    logger.emit(r_ts_only);

    // 3. ObservedTimestamp only -> set Timestamp = now, preserve ObservedTimestamp
    let mut r_obs_only = logger.create_log_record();
    r_obs_only.set_event_name("obs.only");
    r_obs_only.set_observed_timestamp(UNIX_EPOCH + Duration::from_nanos(explicit_obs_ns));
    r_obs_only.set_body(AnyValue::String("obs-only".into()));
    logger.emit(r_obs_only);

    // 4. Both specified -> preserve both untouched
    let mut r_both = logger.create_log_record();
    r_both.set_event_name("ts.both");
    r_both.set_timestamp(UNIX_EPOCH + Duration::from_nanos(explicit_ts_ns));
    r_both.set_observed_timestamp(UNIX_EPOCH + Duration::from_nanos(explicit_obs_ns));
    r_both.set_body(AnyValue::String("both".into()));
    logger.emit(r_both);

    let after = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(250)).await;
    shutdown.store(true, Ordering::Release);
    let _ = collector.await;
    server.abort();

    let logs = mock.logs.lock().unwrap();
    let all_logs: Vec<_> = logs
        .iter()
        .flat_map(|r| &r.resource_logs)
        .flat_map(|rl| &rl.scope_logs)
        .flat_map(|sl| &sl.log_records)
        .collect();
    assert_eq!(all_logs.len(), 4);

    let find = |name: &str| {
        all_logs
            .iter()
            .find(|l| l.event_name == name)
            .unwrap_or_else(|| panic!("missing log {name}"))
    };

    let neither = find("ts.neither");
    assert!(neither.time_unix_nano >= before && neither.time_unix_nano <= after);
    assert_eq!(neither.time_unix_nano, neither.observed_time_unix_nano);

    let ts_only = find("ts.only");
    assert_eq!(ts_only.time_unix_nano, explicit_ts_ns);
    assert!(ts_only.observed_time_unix_nano >= before && ts_only.observed_time_unix_nano <= after);

    let obs_only = find("obs.only");
    assert!(obs_only.time_unix_nano >= before && obs_only.time_unix_nano <= after);
    assert_eq!(obs_only.observed_time_unix_nano, explicit_obs_ns);

    let both = find("ts.both");
    assert_eq!(both.time_unix_nano, explicit_ts_ns);
    assert_eq!(both.observed_time_unix_nano, explicit_obs_ns);
}

#[tokio::test]
async fn otel_w3c_trace_flags_random_root_and_parent_propagation() {
    let (addr, mock, server) = start_mock_server().await;
    let dir = tempdir().unwrap();
    let path = dir.path().join("otel_w3c_flags.otlp");

    let cfg = CollectorConfig {
        mmap_file: Some(path.clone()),
        mmap_dir: None,
        otlp_endpoint: format!("http://{addr}"),
        flush_interval: Duration::from_millis(50),
        metric_interval: Duration::from_millis(50),
        ..CollectorConfig::default()
    };
    let shutdown = Arc::new(AtomicBool::new(false));
    let c_sd = Arc::clone(&shutdown);
    let collector = tokio::spawn(async move {
        run_collector(cfg, c_sd).await.unwrap();
    });

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("otel-w3c-flags-test")
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    let tracer = provider.tracer("w3c.flags.tracer");

    // 1. Root span with freshly generated random TraceId -> SAMPLED | RANDOM (0x03), wire 0x103.
    let mut root = tracer.start_with_context("root.random", &Context::new());
    assert_eq!(root.span_context().trace_flags().to_u8(), 0x03);
    assert!(root.span_context().is_sampled());
    let root_cx = Context::new().with_remote_span_context(SpanContext::new(
        root.span_context().trace_id(),
        root.span_context().span_id(),
        root.span_context().trace_flags(),
        false,
        TraceState::NONE,
    ));
    let mut child_of_root = tracer.start_with_context("child.of.root.0x03", &root_cx);
    assert_eq!(child_of_root.span_context().trace_flags().to_u8(), 0x03);
    child_of_root.end();
    root.end();

    // 2. Child of valid sampled parent WITHOUT RANDOM (0x01) -> must inherit 0x01 (never fabricate 0x02).
    let sampled_local_parent = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes([1; 16]),
        SpanId::from_bytes([1; 8]),
        TraceFlags::new(0x01),
        false,
        TraceState::NONE,
    ));
    let mut child_01_local = tracer.start_with_context("child.local.0x01", &sampled_local_parent);
    assert_eq!(child_01_local.span_context().trace_flags().to_u8(), 0x01);
    child_01_local.end();

    let sampled_remote_parent = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes([2; 16]),
        SpanId::from_bytes([2; 8]),
        TraceFlags::new(0x01),
        true,
        TraceState::NONE,
    ));
    let mut child_01_remote =
        tracer.start_with_context("child.remote.0x01", &sampled_remote_parent);
    assert_eq!(child_01_remote.span_context().trace_flags().to_u8(), 0x01);
    child_01_remote.end();

    // 3. Child of valid sampled+random remote parent (0x03) -> inherits 0x03 (wire 0x303).
    let sampled_random_remote = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes([3; 16]),
        SpanId::from_bytes([3; 8]),
        TraceFlags::new(0x03),
        true,
        TraceState::NONE,
    ));
    let mut child_03_remote =
        tracer.start_with_context("child.remote.0x03", &sampled_random_remote);
    assert_eq!(child_03_remote.span_context().trace_flags().to_u8(), 0x03);
    child_03_remote.end();

    // 4. Child of valid unsampled parent (0x00 and 0x02) -> MUST NOT force SAMPLED (0x01).
    let unsampled_local_00 = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes([4; 16]),
        SpanId::from_bytes([4; 8]),
        TraceFlags::new(0x00),
        false,
        TraceState::NONE,
    ));
    let mut child_00_local = tracer.start_with_context("child.local.0x00", &unsampled_local_00);
    assert_eq!(child_00_local.span_context().trace_flags().to_u8(), 0x00);
    assert!(!child_00_local.span_context().is_sampled());
    child_00_local.end();

    let unsampled_remote_02 = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_bytes([5; 16]),
        SpanId::from_bytes([5; 8]),
        TraceFlags::new(0x02),
        true,
        TraceState::NONE,
    ));
    let mut child_02_remote = tracer.start_with_context("child.remote.0x02", &unsampled_remote_02);
    assert_eq!(child_02_remote.span_context().trace_flags().to_u8(), 0x02);
    assert!(!child_02_remote.span_context().is_sampled());
    child_02_remote.end();

    provider.shutdown();
    tokio::time::sleep(Duration::from_millis(250)).await;
    shutdown.store(true, Ordering::Release);
    let _ = collector.await;
    server.abort();

    let traces = mock.traces.lock().unwrap();
    let flags_by_name: HashMap<String, u32> = traces
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|rs| &rs.scope_spans)
        .flat_map(|ss| &ss.spans)
        .map(|s| (s.name.clone(), s.flags))
        .collect();

    assert_eq!(flags_by_name.get("root.random"), Some(&0x103));
    assert_eq!(flags_by_name.get("child.of.root.0x03"), Some(&0x103));
    assert_eq!(flags_by_name.get("child.local.0x01"), Some(&0x101));
    assert_eq!(flags_by_name.get("child.remote.0x01"), Some(&0x301));
    assert_eq!(flags_by_name.get("child.remote.0x03"), Some(&0x303));
    assert_eq!(flags_by_name.get("child.local.0x00"), Some(&0x100));
    assert_eq!(flags_by_name.get("child.remote.0x02"), Some(&0x302));
}

#[test]
fn otel_provider_writes_default_sdk_resource_attributes_to_dictionary() {
    use otlp_mmap_core::tlv::OwnedAnyValue;

    let read_res_attrs =
        |path: &std::path::Path, provider: &OtlpMmapProvider| -> HashMap<String, OwnedAnyValue> {
            let file_bytes = std::fs::read(path).unwrap();
            let dict_base = provider.writer().header().dict_offset as usize;
            let dict_end = dict_base + provider.writer().dict().current_end() as usize;
            let mut strings: HashMap<u32, String> = HashMap::new();
            let mut resource_entry = None;
            let mut rel_off = DICT_HEADER_SIZE;
            while dict_base + rel_off < dict_end {
                let (entry, consumed) =
                    decode_dict_entry(&file_bytes[dict_base + rel_off..dict_end]).unwrap();
                match entry {
                    DictEntry::String(s) => {
                        strings.insert(rel_off as u32, s);
                    }
                    DictEntry::Resource(r) => {
                        resource_entry = Some(r);
                    }
                    _ => {}
                }
                rel_off += consumed;
            }
            let res = resource_entry.expect("ResourceEntry must be present in Dictionary v2");
            let mut map = HashMap::new();
            for attr in res.attributes {
                let key = strings
                    .get(&(attr.key_ref as u32))
                    .expect("key_ref must exist in string table")
                    .clone();
                assert!(
                    map.insert(key.clone(), attr.value).is_none(),
                    "duplicate resource attribute key '{key}'"
                );
            }
            map
        };

    let dir = tempdir().unwrap();

    // 1. Default provider with no explicit service_name
    let p1 = dir.path().join("res_defaults.otlp");
    let prov1 = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_observable_interval(Duration::ZERO)
        .build(&p1)
        .unwrap();
    let m1 = read_res_attrs(&p1, &prov1);
    prov1.shutdown();

    assert_eq!(
        m1.get("telemetry.sdk.name"),
        Some(&OwnedAnyValue::String("otlp-mmap".to_owned()))
    );
    assert_eq!(
        m1.get("telemetry.sdk.language"),
        Some(&OwnedAnyValue::String("rust".to_owned()))
    );
    assert_eq!(
        m1.get("telemetry.sdk.version"),
        Some(&OwnedAnyValue::String(
            otlp_mmap_sdk::TELEMETRY_SDK_VERSION.to_owned()
        ))
    );
    assert!(
        matches!(m1.get("service.name"), Some(OwnedAnyValue::String(s)) if !s.is_empty()),
        "service.name must be populated by default, got {:?}",
        m1.get("service.name")
    );

    // 2. Explicit service_name & resource_attribute override defaults without duplicate keys
    let p2 = dir.path().join("res_override.otlp");
    let prov2 = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("rust-explicit-svc")
        .with_resource_attribute(KeyValue::new("custom.env", "staging"))
        .with_observable_interval(Duration::ZERO)
        .build(&p2)
        .unwrap();
    let m2 = read_res_attrs(&p2, &prov2);
    prov2.shutdown();
    assert_eq!(
        m2.get("service.name"),
        Some(&OwnedAnyValue::String("rust-explicit-svc".to_owned()))
    );
    assert_eq!(
        m2.get("custom.env"),
        Some(&OwnedAnyValue::String("staging".to_owned()))
    );
    assert_eq!(
        m2.get("telemetry.sdk.name"),
        Some(&OwnedAnyValue::String("otlp-mmap".to_owned()))
    );
    assert_eq!(
        m2.get("telemetry.sdk.language"),
        Some(&OwnedAnyValue::String("rust".to_owned()))
    );
}

#[tokio::test]
async fn drops_empty_attribute_keys_and_preserves_empty_values_across_all_signals() {
    use otlp_mmap_collector::{ActiveSpans, EventCollector, MetricStorage};
    use otlp_mmap_core::codec01::{decode_log_event, decode_measurement, decode_span_event};
    use otlp_mmap_core::codec02::decode_metrics_batch;
    use otlp_mmap_core::file::MmapReader;
    use otlp_mmap_core::layout::{CodecId, SignalKind};
    use otlp_mmap_sdk::{AttrValue, OtlpMmapSdk, SdkConfig};

    let dir = tempdir().unwrap();
    let path = dir.path().join("empty_attr_keys_otel.otlp");

    let provider = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Edge2MiB)
        .with_service_name("empty-key-svc")
        .with_resource_attributes([
            KeyValue::new("", "drop-res"),
            KeyValue::new("res.empty_val", ""),
        ])
        .with_observable_interval(Duration::ZERO)
        .build(&path)
        .unwrap();

    // 1. Traces: Scope, Span start, Span set_attribute/set_attributes, Event, Link
    let scope = InstrumentationScope::builder("scope.empty_key")
        .with_attributes([
            KeyValue::new("", "drop-scope"),
            KeyValue::new("scope.empty_val", ""),
        ])
        .build();
    let tracer = provider.tracer_with_scope(scope.clone());
    let link_sc = SpanContext::new(
        TraceId::from_bytes([0x11; 16]),
        SpanId::from_bytes([0x22; 8]),
        TraceFlags::SAMPLED,
        false,
        TraceState::NONE,
    );
    let mut span = tracer
        .span_builder("op.empty_keys")
        .with_attributes([
            KeyValue::new("", "drop-start"),
            KeyValue::new("start.empty_val", ""),
        ])
        .start(&tracer);
    span.set_attribute(KeyValue::new("", "drop-single"));
    span.set_attributes([
        KeyValue::new("", "drop-batch"),
        KeyValue::new("update.empty_val", ""),
    ]);
    span.add_event(
        "ev",
        vec![
            KeyValue::new("", "drop-event"),
            KeyValue::new("ev.empty_val", ""),
        ],
    );
    span.add_link(
        link_sc,
        vec![
            KeyValue::new("", "drop-link"),
            KeyValue::new("link.empty_val", ""),
        ],
    );
    span.end();

    // 2. Metrics: Sync counter + Async observable counter (empty-only attrs & mixed attrs)
    let meter = provider.meter_with_scope(scope.clone());
    let counter = meter.u64_counter("empty.key.counter").build();
    counter.add(3, &[KeyValue::new("", "drop-metric-only")]);
    counter.add(
        5,
        &[
            KeyValue::new("", "drop-metric"),
            KeyValue::new("metric.empty_val", ""),
        ],
    );
    let _obs = meter
        .u64_observable_counter("empty.key.async_counter")
        .with_callback(|obs| {
            obs.observe(
                7,
                &[
                    KeyValue::new("", "drop-async"),
                    KeyValue::new("async.empty_val", ""),
                ],
            );
        })
        .build();

    // 3. Logs: top-level empty key dropped, empty value kept, nested Map empty key preserved!
    let logger = provider.logger_with_scope(scope);
    let mut rec = logger.create_log_record();
    rec.set_severity_number(Severity::Info);
    rec.set_body(AnyValue::Map(Box::new(HashMap::from([
        (
            Key::from(""),
            AnyValue::String("nested-empty-key-ok".into()),
        ),
        (Key::from("inner"), AnyValue::String("".into())),
    ]))));
    rec.add_attribute("", "drop-log");
    rec.add_attribute("log.empty_val", "");
    logger.emit(rec);

    provider.flush();
    provider.shutdown();

    let mut reader = MmapReader::open(&path).unwrap();
    let dict = Arc::clone(reader.dict());
    let mut active_spans = ActiveSpans::new(64, Duration::from_secs(60));
    let mut log_col = EventCollector::new(64);
    let mut metrics_store = MetricStorage::new(reader.header().start_time_unix_nano);

    reader
        .drain_lane(SignalKind::Traces, 64, 65536, |_, _, payload| {
            let ev = decode_span_event(payload).unwrap();
            active_spans.apply_event(&ev, &dict, std::time::Instant::now());
        })
        .unwrap();
    reader
        .drain_lane(SignalKind::Logs, 64, 65536, |_, _, payload| {
            let ev = decode_log_event(payload).unwrap();
            log_col.record_log_view(&ev, &dict);
        })
        .unwrap();
    reader
        .drain_lane(SignalKind::Metrics, 64, 65536, |codec, _, payload| {
            if codec == CodecId::ColumnarSoa {
                let b = decode_metrics_batch(payload).unwrap();
                metrics_store.record_metrics_batch(&b, &dict);
            } else {
                let m = decode_measurement(payload).unwrap();
                metrics_store.record_measurement_view(&m, &dict);
            }
        })
        .unwrap();

    // Verify Resource, Scope, Span, Event, Link
    let trace_req = active_spans.take_completed_otlp(&dict).unwrap();
    let rs = &trace_req.resource_spans[0];
    let res = rs.resource.as_ref().unwrap();
    assert_eq!(res.dropped_attributes_count, 0);
    assert!(!res.attributes.iter().any(|kv| kv.key.is_empty()));
    assert!(res.attributes.iter().any(|kv| {
        kv.key == "res.empty_val"
            && kv.value.as_ref().and_then(|v| v.value.as_ref())
                == Some(&any_value::Value::StringValue(String::new()))
    }));

    let ss = &rs.scope_spans[0];
    let sc = ss.scope.as_ref().unwrap();
    assert_eq!(sc.dropped_attributes_count, 0);
    assert_eq!(sc.attributes.len(), 1);
    assert_eq!(sc.attributes[0].key, "scope.empty_val");

    let sp = &ss.spans[0];
    assert_eq!(sp.dropped_attributes_count, 0);
    assert!(!sp.attributes.iter().any(|kv| kv.key.is_empty()));
    assert_eq!(sp.attributes.len(), 2);
    assert!(sp.attributes.iter().any(|kv| kv.key == "start.empty_val"));
    assert!(sp.attributes.iter().any(|kv| kv.key == "update.empty_val"));

    assert_eq!(sp.events.len(), 1);
    assert_eq!(sp.events[0].dropped_attributes_count, 0);
    assert_eq!(sp.events[0].attributes.len(), 1);
    assert_eq!(sp.events[0].attributes[0].key, "ev.empty_val");

    assert_eq!(sp.links.len(), 1);
    assert_eq!(sp.links[0].dropped_attributes_count, 0);
    assert_eq!(sp.links[0].attributes.len(), 1);
    assert_eq!(sp.links[0].attributes[0].key, "link.empty_val");

    // Verify Logs + nested Map body preserving "" key
    let log_req = log_col.take_batch_otlp(&dict).unwrap();
    let lr = &log_req.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(lr.dropped_attributes_count, 0);
    assert_eq!(lr.attributes.len(), 1);
    assert_eq!(lr.attributes[0].key, "log.empty_val");
    assert_eq!(
        lr.attributes[0]
            .value
            .as_ref()
            .and_then(|v| v.value.as_ref()),
        Some(&any_value::Value::StringValue(String::new()))
    );
    let Some(any_value::Value::KvlistValue(body_map)) =
        lr.body.as_ref().and_then(|b| b.value.as_ref())
    else {
        panic!("expected KvlistValue log body");
    };
    assert!(body_map.values.iter().any(|kv| kv.key.is_empty()));

    // Verify Metrics
    let metric_req = metrics_store
        .export_otlp(&dict, 1_700_000_000_000_000_000)
        .unwrap();
    let metrics = &metric_req.resource_metrics[0].scope_metrics[0].metrics;
    for m in metrics {
        let Some(metric::Data::Sum(sum)) = m.data.as_ref() else {
            panic!("expected Sum metric");
        };
        for dp in &sum.data_points {
            assert!(!dp.attributes.iter().any(|kv| kv.key.is_empty()));
        }
        if m.name == "empty.key.counter" {
            assert_eq!(sum.data_points.len(), 2);
            assert!(sum.data_points.iter().any(|dp| dp.attributes.is_empty()
                && dp.value == Some(number_data_point::Value::AsInt(3))));
            assert!(sum.data_points.iter().any(|dp| {
                dp.attributes.len() == 1
                    && dp.attributes[0].key == "metric.empty_val"
                    && dp.value == Some(number_data_point::Value::AsInt(5))
            }));
        } else if m.name == "empty.key.async_counter" {
            assert_eq!(sum.data_points.len(), 1);
            assert_eq!(sum.data_points[0].attributes.len(), 1);
            assert_eq!(sum.data_points[0].attributes[0].key, "async.empty_val");
        }
    }

    // 4. Native OtlpMmapSdk API check
    let native_path = dir.path().join("empty_attr_keys_native.otlp");
    let mut sdk_cfg = SdkConfig::with_preset(SizingPreset::Edge2MiB, "native-svc");
    sdk_cfg.resource_attributes = vec![
        ("".to_owned(), AttrValue::from("drop-native-res")),
        ("native.empty_val".to_owned(), AttrValue::from("")),
    ];
    let sdk = OtlpMmapSdk::create(&native_path, sdk_cfg).unwrap();
    assert_eq!(
        sdk.intern_attribute_set(&[("", AttrValue::from("drop"))])
            .unwrap(),
        0
    );
    let aset_ref = sdk
        .intern_attribute_set(&[("", AttrValue::from("drop")), ("k", AttrValue::from(""))])
        .unwrap();
    assert_ne!(aset_ref, 0);
    let n_tracer = sdk.tracer("native.scope", "1.0").unwrap();
    let n_span = n_tracer
        .start_span(
            "native.op",
            otlp_mmap_sdk::SpanKind::Internal,
            None,
            &[("", AttrValue::from("drop")), ("s", AttrValue::from(""))],
        )
        .unwrap();
    n_span
        .set_attributes(&[("", AttrValue::from("drop-only"))])
        .unwrap();
    n_span
        .add_event(
            "nev",
            &[("", AttrValue::from("drop")), ("e", AttrValue::from(""))],
        )
        .unwrap();
    n_span.end().unwrap();
    let n_meter = sdk.meter("native.scope", "1.0").unwrap();
    let n_counter = n_meter.u64_counter("native.c", "", "").unwrap();
    n_counter
        .add(
            1,
            &[("", AttrValue::from("drop")), ("m", AttrValue::from(""))],
        )
        .unwrap();
    n_counter.add_with_attr_set(2, 0).unwrap();
    let n_logger = sdk.logger("native.scope", "1.0").unwrap();
    n_logger
        .emit(
            None,
            9,
            Some("INFO"),
            Some(&AttrValue::from("ok")),
            None,
            &[("", AttrValue::from("drop")), ("l", AttrValue::from(""))],
        )
        .unwrap();
    sdk.shutdown();

    let mut n_reader = MmapReader::open(&native_path).unwrap();
    let n_dict = Arc::clone(n_reader.dict());
    let mut n_spans = ActiveSpans::new(64, Duration::from_secs(60));
    n_reader
        .drain_lane(SignalKind::Traces, 64, 65536, |_, _, p| {
            n_spans.apply_event(
                &decode_span_event(p).unwrap(),
                &n_dict,
                std::time::Instant::now(),
            );
        })
        .unwrap();
    let n_req = n_spans.take_completed_otlp(&n_dict).unwrap();
    assert!(
        !n_req.resource_spans[0]
            .resource
            .as_ref()
            .unwrap()
            .attributes
            .iter()
            .any(|kv| kv.key.is_empty())
    );
    let n_sp = &n_req.resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(n_sp.attributes.len(), 1);
    assert_eq!(n_sp.attributes[0].key, "s");
    assert_eq!(n_sp.events[0].attributes.len(), 1);
    assert_eq!(n_sp.events[0].attributes[0].key, "e");
}
