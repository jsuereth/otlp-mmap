//! Comprehensive functional, security, Entity-merge, View, Policy, and CLI tests for
//! OpenTelemetry Declarative Configuration (`file_format: "1.0"`) in `otlp-mmap-collector`.

use opentelemetry_proto::tonic::metrics::v1::{AggregationTemporality, metric::Data};
use otlp_mmap_collector::config::{
    DEFAULT_CONFIG_YAML, HeaderPriorityPrecedence, MAX_SAFE_ATTR_COUNT, MAX_SAFE_SERIES_PER_METRIC,
    load_config_from_path, parse_config_str, parse_config_str_with_env,
};
use otlp_mmap_collector::{
    ActiveSpans, EventCollector, ExportBackpressure, ExportProtocol, MetricStorage,
};
use otlp_mmap_core::codec01::{
    LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite, SpanEventWrite,
    decode_log_event, decode_measurement, decode_span_event, encode_log_event, encode_measurement,
    encode_span_event,
};
use otlp_mmap_core::codec02::{LogsBatchBuilder, decode_logs_batch};
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, EntityRefEntry, MetricRefEntry, ResourceEntry,
    ScopeEntry, Temporality,
};
use otlp_mmap_core::file::{MmapReader, MmapWriter};
use otlp_mmap_core::layout::{FileConfig, FilePriority};
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::tempdir;

fn env_map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn embedded_default_config_parses_and_substitutes_env_vars() {
    let empty_env = env_map(&[]);
    let cfg = parse_config_str_with_env(DEFAULT_CONFIG_YAML, &empty_env).unwrap();
    assert_eq!(
        cfg.mmap_dir.as_deref(),
        Some(std::path::Path::new("/otlp/export"))
    );
    assert_eq!(cfg.mmap_file, None);
    assert_eq!(
        cfg.effective_metrics_exporter().protocol,
        ExportProtocol::Otlp
    );
    assert_eq!(
        cfg.effective_metrics_exporter().endpoint,
        "http://127.0.0.1:4317"
    );
    assert_eq!(cfg.metric_interval, Duration::from_millis(1000));
    assert_eq!(
        cfg.effective_trace_flush_interval(),
        Duration::from_millis(1000)
    );
    assert!(!cfg.watch_subdirs);
    assert!(cfg.enable_sigbus_guard);
    assert_eq!(cfg.shutdown_drain_grace, Duration::ZERO);

    let custom_env = env_map(&[
        ("OTLP_MMAP_DIR", "/otlp/pods"),
        ("OTLP_MMAP_WATCH_SUBDIRS", "true"),
        ("OTLP_MMAP_EXPORT_PROTOCOL", "otap"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://gateway:4317"),
        ("OTLP_MMAP_METRIC_INTERVAL_MS", "5000"),
        ("OTLP_MMAP_EXPORT_BACKPRESSURE", "block"),
        ("OTLP_MMAP_PRIORITY_SIGNALS", "metrics,logs"),
        ("OTLP_MMAP_EXPORT_CONCURRENCY", "4"),
        ("OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS", "3000"),
    ]);
    let cfg2 = parse_config_str_with_env(DEFAULT_CONFIG_YAML, &custom_env).unwrap();
    assert_eq!(
        cfg2.mmap_dir.as_deref(),
        Some(std::path::Path::new("/otlp/pods"))
    );
    assert!(cfg2.watch_subdirs);
    assert_eq!(
        cfg2.effective_metrics_exporter().protocol,
        ExportProtocol::Otap
    );
    assert_eq!(
        cfg2.effective_traces_exporter().endpoint,
        "http://gateway:4317"
    );
    assert_eq!(cfg2.metric_interval, Duration::from_millis(5000));
    assert_eq!(cfg2.export_backpressure, ExportBackpressure::Block);
    assert!(
        cfg2.priority_signals.metrics
            && cfg2.priority_signals.logs
            && !cfg2.priority_signals.traces
    );
    assert_eq!(cfg2.export_concurrency, 4);
    assert_eq!(cfg2.shutdown_drain_grace, Duration::from_millis(3000));
}

#[test]
fn validation_rejects_multiple_readers_and_non_otlp_otap_readers() {
    let multi_reader = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
    - periodic:
        exporter:
          otap_grpc:
            endpoint: http://127.0.0.1:4318
"#;
    let err = parse_config_str(multi_reader).unwrap_err().to_string();
    assert!(
        err.contains("at most 1 periodic reader"),
        "unexpected error: {err}"
    );

    let prom_reader = r#"
file_format: "1.0"
meter_provider:
  readers:
    - pull:
        exporter:
          prometheus: {}
"#;
    assert!(parse_config_str(prom_reader).is_err());

    let http_exporter = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_http:
            endpoint: http://127.0.0.1:4318/v1/metrics
"#;
    let err_http = parse_config_str(http_exporter).unwrap_err().to_string();
    assert!(
        err_http.contains("otlp_http"),
        "unexpected error: {err_http}"
    );

    let console_exporter = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          console: {}
"#;
    assert!(parse_config_str(console_exporter).is_err());

    let bad_major = r#"
file_format: "2.0"
"#;
    assert!(parse_config_str(bad_major).is_err());
}

#[test]
fn sampler_boundary_validation_and_post_sampling() {
    let head_sampler_yaml = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    trace_id_ratio_based:
      ratio: 0.25
"#;
    let err = parse_config_str(head_sampler_yaml).unwrap_err().to_string();
    assert!(err.contains("head sampling"), "unexpected error: {err}");

    // Allowed when shared_sdk_config: true (SDK owns head sampling -> collector passes through).
    let shared_yaml = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    parent_based:
      root:
        trace_id_ratio_based:
          ratio: 0.25
distribution:
  otlp_mmap:
    shared_sdk_config: true
"#;
    let cfg_shared = parse_config_str(shared_yaml).unwrap();
    assert!(cfg_shared.trace_sampler.should_keep(&[0xFF; 16]));

    // Allowed when allow_collector_post_sampling: true (deterministic trace_id post-filter).
    let post_yaml = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    trace_id_ratio_based:
      ratio: 0.0
distribution:
  otlp_mmap:
    allow_collector_post_sampling: true
"#;
    let cfg_post = parse_config_str(post_yaml).unwrap();
    assert!(!cfg_post.trace_sampler.should_keep(&[0x11; 16]));
}

#[test]
fn security_hardening_yaml_bombs_injection_symlinks_redaction_and_clamps() {
    // 1. YAML alias bomb (exponential expansion) rejected by Budget.
    let alias_bomb = r#"
file_format: "1.0"
a: &a ["x","x","x","x","x","x","x","x"]
b: &b [*a,*a,*a,*a,*a,*a,*a,*a]
c: &c [*b,*b,*b,*b,*b,*b,*b,*b]
d: &d [*c,*c,*c,*c,*c,*c,*c,*c]
e: &e [*d,*d,*d,*d,*d,*d,*d,*d]
"#;
    assert!(parse_config_str(alias_bomb).is_err());

    // 2. Deep nesting (> 32) rejected by Budget.
    let deep = format!(
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      value: {}{}",
        "[".repeat(40),
        "]".repeat(40)
    );
    assert!(parse_config_str(&deep).is_err());

    // 3. Env var containing YAML newline injection CANNOT inject new YAML keys.
    let yaml_inj = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: ${EP}
"#;
    let evil_env = env_map(&[(
        "EP",
        "http://good:4317\n            compression: gzip\n      - periodic:",
    )]);
    let cfg = parse_config_str_with_env(yaml_inj, &evil_env).unwrap();
    // Stays strictly inside the endpoint scalar, never injected compression: gzip!
    assert_eq!(
        cfg.effective_metrics_exporter().otlp_compression,
        otlp_mmap_collector::OtlpCompression::None
    );
    assert!(
        cfg.effective_metrics_exporter()
            .endpoint
            .contains("http://good:4317")
    );

    // 4. Single-pass non-recursive env expansion (`A=${B}`, `B=${A}` does not loop!).
    let rec_yaml = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: ${A}
"#;
    let rec_env = env_map(&[("A", "${B}"), ("B", "${A}")]);
    let rec_cfg = parse_config_str_with_env(rec_yaml, &rec_env).unwrap();
    assert_eq!(rec_cfg.effective_metrics_exporter().endpoint, "${B}");

    // 5. Unsupported prefix `${file:/etc/passwd}` rejected.
    let file_prefix = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: ${file:/etc/passwd}
"#;
    assert!(parse_config_str(file_prefix).is_err());

    // 6. Secret headers are redacted in Debug/Display and over-ceiling limits are clamped.
    let secret_and_clamp = r#"
file_format: "1.0"
attribute_limits:
  attribute_count_limit: 999999
meter_provider:
  readers:
    - periodic:
        cardinality_limits:
          default: 99999999
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            headers:
              - name: Authorization
                value: "Bearer super-secret-token-12345"
"#;
    let cfg = parse_config_str(secret_and_clamp).unwrap();
    let dbg_str = format!("{:?}", cfg.effective_metrics_exporter().headers);
    assert!(!dbg_str.contains("super-secret-token-12345"));
    assert!(dbg_str.contains("authorization=<REDACTED>"));
    assert_eq!(cfg.cardinality_limits.default, MAX_SAFE_SERIES_PER_METRIC);
    assert_eq!(cfg.trace_limits.attribute_count_limit, MAX_SAFE_ATTR_COUNT);

    // 7. File-level hardening: symlink, directory, and > 1 MiB file rejected.
    let dir = tempdir().unwrap();
    assert!(load_config_from_path(dir.path()).is_err());

    let real = dir.path().join("real.yaml");
    std::fs::write(&real, "file_format: \"1.0\"\n").unwrap();
    #[cfg(unix)]
    {
        let link = dir.path().join("link.yaml");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(load_config_from_path(&link).is_err());
    }

    let huge = dir.path().join("huge.yaml");
    let mut big = String::from("file_format: \"1.0\"\n# ");
    big.push_str(&"a".repeat(1024 * 1024 + 64));
    std::fs::write(&huge, big).unwrap();
    assert!(load_config_from_path(&huge).is_err());
}

#[test]
fn entity_friendly_resource_merge_fill_missing_override_and_sdk_only() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("entity_merge.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let svc_type = d.intern_string("service").unwrap();
    let svc_name_k = d.intern_string("service.name").unwrap();
    let svc_ver_k = d.intern_string("service.version").unwrap();
    let schema_sdk = d
        .intern_string("https://opentelemetry.io/schemas/1.28.0")
        .unwrap();
    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: schema_sdk,
            dropped_attributes_count: 0,
            attributes: vec![
                OwnedTlvAttr {
                    key_ref: svc_name_k as u64,
                    value: OwnedAnyValue::String("checkout-api".into()),
                },
                OwnedTlvAttr {
                    key_ref: svc_ver_k as u64,
                    value: OwnedAnyValue::String("1.0.0".into()),
                },
            ],
            entity_refs: vec![EntityRefEntry {
                schema_url_ref: schema_sdk,
                type_ref: svc_type,
                id_key_refs: vec![svc_name_k],
                desc_key_refs: vec![svc_ver_k],
            }],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let sdk_res = dict.get_resource(res_ref).unwrap();

    // 1. `fill_missing` (default): keeps SDK `service` entity intact, fills missing descriptive
    // attr (`service.namespace`), and adds non-conflicting `k8s.cluster` entity atomically!
    let fill_yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: service.name
      value: "collector-clobber-attempt"
    - name: deployment.environment.name
      value: "prod"
  entities:
    - type: service
      identifying_attributes:
        - name: service.name
          value: "wrong-service"
      descriptive_attributes:
        - name: service.namespace
          value: "payments"
    - type: k8s.cluster
      schema_url: "https://opentelemetry.io/schemas/1.28.0"
      identifying_attributes:
        - name: k8s.cluster.name
          value: "prod-east"
      descriptive_attributes:
        - name: cloud.region
          value: "us-east-1"
distribution:
  otlp_mmap:
    resource_merge_mode: fill_missing
"#;
    let cfg_fill = parse_config_str(fill_yaml).unwrap();
    let (merged, _) = cfg_fill.resource_merger.merge_proto(Some(&sdk_res), dict);
    let merged = merged.unwrap();
    let attr_map: HashMap<&str, String> = merged
        .attributes
        .iter()
        .map(|kv| {
            let v = match kv.value.as_ref().and_then(|a| a.value.as_ref()) {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(s)) => {
                    s.clone()
                }
                _ => String::new(),
            };
            (kv.key.as_str(), v)
        })
        .collect();
    assert_eq!(
        attr_map.get("service.name").map(String::as_str),
        Some("checkout-api")
    );
    assert_eq!(
        attr_map.get("service.namespace").map(String::as_str),
        Some("payments")
    );
    assert_eq!(
        attr_map.get("k8s.cluster.name").map(String::as_str),
        Some("prod-east")
    );
    assert_eq!(
        attr_map
            .get("deployment.environment.name")
            .map(String::as_str),
        Some("prod")
    );
    assert_eq!(merged.entity_refs.len(), 2);
    let svc_ent = merged
        .entity_refs
        .iter()
        .find(|e| e.r#type == "service")
        .unwrap();
    assert_eq!(svc_ent.id_keys, vec!["service.name"]);
    assert!(
        svc_ent
            .description_keys
            .contains(&"service.version".to_owned())
    );
    assert!(
        svc_ent
            .description_keys
            .contains(&"service.namespace".to_owned())
    );
    let k8s_ent = merged
        .entity_refs
        .iter()
        .find(|e| e.r#type == "k8s.cluster")
        .unwrap();
    assert_eq!(k8s_ent.id_keys, vec!["k8s.cluster.name"]);
    assert_eq!(k8s_ent.description_keys, vec!["cloud.region"]);

    // 2. `override` mode: plain attribute CANNOT partially clobber unreplaced SDK entity `id_keys`,
    // while an explicit collector entity of type `service` replaces it atomically.
    let override_plain_yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: service.name
      value: "attempted-partial-clobber"
    - name: service.version
      value: "2.0.0"
distribution:
  otlp_mmap:
    resource_merge_mode: override
"#;
    let cfg_ov = parse_config_str(override_plain_yaml).unwrap();
    let (ov_res, _) = cfg_ov.resource_merger.merge_proto(Some(&sdk_res), dict);
    let ov_res = ov_res.unwrap();
    let get_s = |k: &str| {
        ov_res
            .attributes
            .iter()
            .find(|a| a.key == k)
            .and_then(|a| a.value.as_ref())
            .and_then(|v| match &v.value {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(s)) => {
                    Some(s.as_str())
                }
                _ => None,
            })
    };
    assert_eq!(get_s("service.name"), Some("checkout-api"));
    assert_eq!(get_s("service.version"), Some("2.0.0"));

    // 3. `sdk_only` mode: completely ignores collector resource attributes.
    let sdk_only_yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: extra.key
      value: "ignored"
distribution:
  otlp_mmap:
    resource_merge_mode: sdk_only
"#;
    let cfg_sdk = parse_config_str(sdk_only_yaml).unwrap();
    let (sdk_out, _) = cfg_sdk.resource_merger.merge_proto(Some(&sdk_res), dict);
    let sdk_out = sdk_out.unwrap();
    assert!(sdk_out.attributes.iter().all(|a| a.key != "extra.key"));
    assert_eq!(sdk_out.entity_refs.len(), 1);
}

#[test]
fn precompiled_metric_views_drop_rename_exp_hist_attr_set_dedup_fanout_and_exemplars() {
    let yaml = r#"
file_format: "1.0"
meter_provider:
  exemplar_filter: trace_based
  readers:
    - periodic:
        interval: 1000
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            temporality_preference: delta
  views:
    - selector:
        instrument_name: "debug.*"
      stream:
        aggregation:
          drop: {}
    - selector:
        instrument_name: "http.server.duration"
        instrument_type: histogram
      stream:
        name: "http.server.duration.exp"
        description: "Exponential view"
        aggregation:
          base2_exponential_bucket_histogram:
            max_size: 160
            max_scale: 4
        attribute_keys:
          included:
            - http.method
            - http.status
          excluded:
            - http.status
    - selector:
        instrument_name: "http.server.duration"
      stream:
        name: "http.server.duration.explicit"
        aggregation:
          explicit_bucket_histogram:
            boundaries: [10.0, 50.0, 100.0]
        attribute_keys:
          included:
            - http.method
"#;
    let cfg = parse_config_str(yaml).unwrap();

    let dir = tempdir().unwrap();
    let path = dir.path().join("views.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let k_method = d.intern_string("http.method").unwrap();
    let k_status = d.intern_string("http.status").unwrap();
    let k_user = d.intern_string("user.id").unwrap();
    let scope_name = d.intern_string("http.lib").unwrap();
    let scope_ref = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: scope_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let drop_name = d.intern_string("debug.internal.counter").unwrap();
    let m_drop = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: drop_name,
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

    let hist_name = d.intern_string("http.server.duration").unwrap();
    let m_hist = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: hist_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries: vec![1.0, 5.0],
            },
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();

    // Two DISTINCT `attr_set_ref`s differing ONLY in dropped keys (`http.status`, `user.id`).
    // Both MUST collapse into ONE single series (`http.method=GET`) with count == 2!
    let aset1 = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![
                OwnedTlvAttr {
                    key_ref: k_method as u64,
                    value: OwnedAnyValue::String("GET".into()),
                },
                OwnedTlvAttr {
                    key_ref: k_status as u64,
                    value: OwnedAnyValue::Int(200),
                },
                OwnedTlvAttr {
                    key_ref: k_user as u64,
                    value: OwnedAnyValue::String("u1".into()),
                },
            ],
        })
        .unwrap();
    let aset2 = d
        .write_attribute_set(&AttributeSetEntry {
            attributes: vec![
                OwnedTlvAttr {
                    key_ref: k_method as u64,
                    value: OwnedAnyValue::String("GET".into()),
                },
                OwnedTlvAttr {
                    key_ref: k_status as u64,
                    value: OwnedAnyValue::Int(500),
                },
                OwnedTlvAttr {
                    key_ref: k_user as u64,
                    value: OwnedAnyValue::String("u2".into()),
                },
            ],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::with_policies(
        1_700_000_000_000_000_000,
        None,
        Arc::clone(&cfg.views),
        cfg.exemplar_filter,
        cfg.temporality_preference,
        cfg.default_histogram_aggregation,
        cfg.cardinality_limits,
        Arc::clone(&cfg.resource_merger),
    );

    let mut buf = [0u8; 256];
    // Dropped metric
    let n = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: m_drop,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Int(42),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &[],
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n]).unwrap(), dict);

    // Sample 1 with unsampled exemplar (flags=0 -> filtered out by trace_based!)
    let n1 = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: m_hist,
            time_unix_nano: 1_700_000_001_000_000_000,
            value: MetricValue::Double(25.0),
            no_recorded_value: false,
            attr_set_ref: Some(aset1),
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [2; 8],
                flags: 0x00,
            }),
            attrs: &[],
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n1]).unwrap(), dict);

    // Sample 2 with sampled exemplar (flags=1 -> kept!) and DIFFERENT attr_set_ref `aset2`
    let n2 = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: m_hist,
            time_unix_nano: 1_700_000_002_000_000_000,
            value: MetricValue::Double(75.0),
            no_recorded_value: false,
            attr_set_ref: Some(aset2),
            span_context: Some(SpanContext {
                trace_id: [3; 16],
                span_id: [4; 8],
                flags: 0x01,
            }),
            attrs: &[],
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n2]).unwrap(), dict);

    let req = storage
        .export_otlp(dict, 1_700_000_003_000_000_000)
        .expect("expected exported metrics");
    let metrics = &req.resource_metrics[0].scope_metrics[0].metrics;
    // Dropped metric is absent; 2 fan-out views exist!
    assert_eq!(metrics.len(), 2);
    assert!(metrics.iter().all(|m| m.name != "debug.internal.counter"));

    let exp_m = metrics
        .iter()
        .find(|m| m.name == "http.server.duration.exp")
        .unwrap();
    assert_eq!(exp_m.description, "Exponential view");
    let Data::ExponentialHistogram(eh) = exp_m.data.as_ref().unwrap() else {
        panic!("expected ExponentialHistogram");
    };
    assert_eq!(
        eh.aggregation_temporality,
        AggregationTemporality::Delta as i32
    );
    // CRITICAL: aset1 and aset2 collapsed into ONE series with count == 2 and only `http.method`!
    assert_eq!(eh.data_points.len(), 1);
    assert_eq!(eh.data_points[0].count, 2);
    assert_eq!(eh.data_points[0].attributes.len(), 1);
    assert_eq!(eh.data_points[0].attributes[0].key, "http.method");
    assert_eq!(eh.data_points[0].exemplars.len(), 1);
    assert_eq!(eh.data_points[0].exemplars[0].trace_id, vec![3u8; 16]);

    let expl_m = metrics
        .iter()
        .find(|m| m.name == "http.server.duration.explicit")
        .unwrap();
    let Data::Histogram(h) = expl_m.data.as_ref().unwrap() else {
        panic!("expected ExplicitHistogram");
    };
    assert_eq!(h.data_points.len(), 1);
    assert_eq!(h.data_points[0].explicit_bounds, vec![10.0, 50.0, 100.0]);
    assert_eq!(h.data_points[0].count, 2);
}

#[test]
fn logger_configurator_limits_utf8_truncation_and_named_policies() {
    let yaml = r#"
file_format: "1.0"
attribute_limits:
  attribute_value_length_limit: 5
  attribute_count_limit: 2
tracer_provider:
  limits:
    attribute_count_limit: 2
    event_count_limit: 1
logger_provider:
  logger_configurator/development:
    default_config:
      enabled: true
      minimum_severity: info
      trace_based: false
    loggers:
      - name: "noisy.*"
        config:
          enabled: true
          minimum_severity: warn
          trace_based: true
      - name: "muted.*"
        config:
          enabled: false
distribution:
  otlp_mmap:
    input:
      default_policy: standard
      policy_rules:
        - file_starts_with: "audit-"
          policy: audit_lossless
          header_priority_precedence: policy_overrides_header
        - subdir_regex: "^payments-"
          file_glob: "*.otlp"
          policy: high_shed
    policies:
      standard:
        priority: normal
        export_backpressure: drop
        queue_cap: 64
      audit_lossless:
        priority: critical
        export_backpressure: block
        queue_cap: 128
        priority_signals: [logs]
      high_shed:
        priority: high
        export_backpressure: drop
        queue_cap: 32
        lanes:
          logs:
            backpressure: shed
            shed_watermark_pct: 70
            min_severity: error
          traces:
            backpressure: shed
            shed_watermark_pct: 70
            trace_sample_rate: 0.0
"#;
    let cfg = parse_config_str(yaml).unwrap();

    // Policy matching checks
    let mut audit_pol = cfg.policy_engine.resolve("audit-app.otlp", "pod-a", None);
    assert_eq!(audit_pol.policy_name, "audit_lossless");
    assert_eq!(audit_pol.priority, FilePriority::Critical);
    assert_eq!(audit_pol.export_backpressure, ExportBackpressure::Block);
    assert_eq!(audit_pol.queue_cap, 128);
    assert_eq!(
        audit_pol.header_priority_precedence,
        HeaderPriorityPrecedence::PolicyOverridesHeader
    );
    // Header trying to downgrade priority is ignored under `policy_overrides_header`.
    audit_pol.apply_header_hints(FilePriority::BestEffort, false);
    assert_eq!(audit_pol.priority, FilePriority::Critical);

    let pay_pol = cfg
        .policy_engine
        .resolve("svc.otlp", "payments-prod-1", None);
    assert_eq!(pay_pol.policy_name, "high_shed");
    assert_eq!(pay_pol.priority, FilePriority::High);

    let fallback_pol = cfg.policy_engine.resolve("other.otlp", "default", None);
    assert_eq!(fallback_pol.policy_name, "standard");

    // Verify logger_configurator + UTF-8 truncation + attribute_count_limit + queue shedding!
    let dir = tempdir().unwrap();
    let path = dir.path().join("logs_traces.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let noisy_name = d.intern_string("noisy.http").unwrap();
    let muted_name = d.intern_string("muted.debug").unwrap();
    let k1 = d.intern_string("k1").unwrap();
    let k2 = d.intern_string("k2").unwrap();
    let k3 = d.intern_string("k3").unwrap();

    let s_noisy = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: noisy_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let s_muted = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: muted_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut logs = EventCollector::with_policies(
        64,
        16,
        cfg.log_limits,
        Arc::clone(&cfg.logger_configurator),
        pay_pol.logs_lane,
        Arc::clone(&cfg.resource_merger),
    );

    let mut buf = [0u8; 512];
    // 1. Muted scope -> filtered
    let n = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref: s_muted,
            time_unix_nano: 1,
            observed_time_unix_nano: None,
            severity_number: 17,
            severity_text: Some("ERROR"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            body: None,
            attrs: &[],
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);
    assert_eq!(logs.len(), 0);

    // 2. Noisy scope with unsampled trace -> filtered by trace_based
    let n = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref: s_noisy,
            time_unix_nano: 2,
            observed_time_unix_nano: None,
            severity_number: 17,
            severity_text: Some("ERROR"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [1; 8],
                flags: 0x00,
            }),
            body: None,
            attrs: &[],
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);
    assert_eq!(logs.len(), 0);

    // 3. Noisy scope WARN with sampled trace + 3 attrs + multibyte UTF-8 -> kept, truncated by char count!
    let attrs = [
        TlvAttrRef::new(k1 as u64, AnyValueRef::String("héllo_world")), // 5 Unicode chars -> "héllo" (6 UTF-8 bytes)
        TlvAttrRef::new(k2 as u64, AnyValueRef::String("ok")),
        TlvAttrRef::new(k3 as u64, AnyValueRef::String("dropped")),
    ];
    let n = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref: s_noisy,
            time_unix_nano: 3,
            observed_time_unix_nano: None,
            severity_number: 13,
            severity_text: Some("WARN"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [1; 16],
                span_id: [1; 8],
                flags: 0x01,
            }),
            body: None,
            attrs: &attrs,
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);
    assert_eq!(logs.len(), 1);

    // 4. Activate queue pressure shedding (`fill_pct = 80 >= 70`): WARN (< ERROR) is shed, ERROR kept!
    logs.set_queue_fill_pct(80);
    logs.record_log_view(&decode_log_event(&buf[..n]).unwrap(), dict);
    assert_eq!(logs.len(), 1);
    assert_eq!(logs.shed_records(), 1);

    let batch = logs.take_batch_otlp(dict).unwrap();
    let rec = &batch.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(rec.attributes.len(), 2);
    assert_eq!(rec.dropped_attributes_count, 1);
    let Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(s)) = rec
        .attributes[0]
        .value
        .as_ref()
        .and_then(|v| v.value.as_ref())
    else {
        panic!("expected string");
    };
    assert_eq!(s, "héllo");

    // 5. Trace lane shedding preserves ERROR spans while shedding OK/UNSET spans!
    let mut traces = ActiveSpans::with_policies(
        64,
        64,
        Duration::from_secs(60),
        cfg.trace_limits,
        cfg.trace_sampler,
        pay_pol.traces_lane,
        Arc::clone(&cfg.resource_merger),
    );
    traces.set_queue_fill_pct(80);
    let now = Instant::now();
    // OK span -> shed
    let n_end_ok = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref: s_noisy,
            trace_id: [9; 16],
            span_id: [1; 8],
            timestamp_ns: 100,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    traces.apply_event(&decode_span_event(&buf[..n_end_ok]).unwrap(), dict, now);
    assert_eq!(traces.completed_len(), 0);
    assert_eq!(traces.shed_spans(), 1);

    // ERROR span -> preserved!
    let n_end_err = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref: s_noisy,
            trace_id: [9; 16],
            span_id: [2; 8],
            timestamp_ns: 101,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 2,
                dropped_counts: None,
                status_message: Some("boom"),
            },
        },
    )
    .unwrap();
    traces.apply_event(&decode_span_event(&buf[..n_end_err]).unwrap(), dict, now);
    assert_eq!(traces.completed_len(), 1);
}

#[test]
fn cli_print_default_config_and_validate_config_smoke() {
    let bin = env!("CARGO_BIN_EXE_otlp-mmap-collector");
    let out = std::process::Command::new(bin)
        .arg("--print-default-config")
        .output()
        .expect("run --print-default-config");
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("file_format: \"1.0\""));
    assert!(stdout.contains("OTLP_MMAP_DIR"));

    let out_val = std::process::Command::new(bin)
        .arg("--validate-config")
        .output()
        .expect("run --validate-config");
    assert!(out_val.status.success());
    let val_stdout = String::from_utf8(out_val.stdout).unwrap();
    assert!(val_stdout.contains("Configuration valid."));

    // Legacy CLI flags must be rejected (config-first CLI).
    let out_legacy = std::process::Command::new(bin)
        .args(["--dir", "/tmp"])
        .output()
        .expect("run with removed legacy flag");
    assert!(!out_legacy.status.success());
}

// ===========================================================================
// OTel 1.0 Declarative Config Compliance Regressions (P0-4, P0-5, P0-7, P0-8,
// P0-9, P1-4, P1-6)
// ===========================================================================

#[test]
fn p0_4_root_log_level_validation_and_cli_acceptance() {
    for (input, expected) in [
        ("trace", "trace"),
        ("DEBUG", "debug"),
        ("Info", "info"),
        ("WARN", "warn"),
        ("error", "error"),
        ("OFF", "off"),
    ] {
        let yaml = format!("file_format: \"1.0\"\nlog_level: {input}\n");
        let cfg = parse_config_str(&yaml).unwrap();
        assert_eq!(cfg.log_level.as_deref(), Some(expected));
    }

    let empty_level = "file_format: \"1.0\"\nlog_level: \"\"\n";
    assert_eq!(parse_config_str(empty_level).unwrap().log_level, None);

    let invalid = "file_format: \"1.0\"\nlog_level: verbose\n";
    let err = parse_config_str(invalid).unwrap_err().to_string();
    assert!(err.contains("log_level"), "unexpected error: {err}");

    // Smoke-test CLI --validate-config with a file containing root `log_level`.
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("otel.yaml");
    std::fs::write(&cfg_path, "file_format: \"1.0\"\nlog_level: warn\n").unwrap();
    let bin = env!("CARGO_BIN_EXE_otlp-mmap-collector");
    let out = std::process::Command::new(bin)
        .args(["--config", cfg_path.to_str().unwrap(), "--validate-config"])
        .output()
        .expect("run --validate-config with log_level");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("log_level: warn"), "stdout: {stdout}");
}

#[test]
fn p0_5_grpc_tls_schema_validation_and_fail_fast() {
    // 1. Standard OTel 1.0 `tls: { insecure: true }` accepted on both otlp_grpc and otap_grpc.
    let valid_insecure = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            tls:
              insecure: true
tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: http://127.0.0.1:4317
            tls:
              insecure: true
logger_provider:
  processors:
    - batch:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            insecure: true
"#;
    let cfg = parse_config_str(valid_insecure).unwrap();
    assert_eq!(cfg.effective_metrics_exporter().tls.insecure, Some(true));
    assert_eq!(cfg.effective_traces_exporter().tls.insecure, Some(true));
    assert_eq!(cfg.effective_logs_exporter().tls.insecure, Some(true));

    // 2. Conflicting top-level `insecure` vs `tls.insecure` rejected.
    let conflict_insecure = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
            insecure: true
            tls:
              insecure: false
"#;
    assert!(
        parse_config_str(conflict_insecure)
            .unwrap_err()
            .to_string()
            .contains("conflicting")
    );

    // 3. Unpaired cert_file without key_file (and vice versa) rejected cleanly.
    let unpaired_cert = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: https://collector:4317
            tls:
              cert_file: /etc/certs/client.pem
"#;
    let err = parse_config_str(unpaired_cert).unwrap_err().to_string();
    assert!(
        err.contains("cert_file") && err.contains("key_file"),
        "unexpected error: {err}"
    );

    // 4. `insecure: true` combined with `ca_file` or `https://` rejected.
    let insecure_with_ca = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://collector:4317
            tls:
              insecure: true
              ca_file: /etc/certs/ca.pem
"#;
    assert!(parse_config_str(insecure_with_ca).is_err());

    let insecure_with_https = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otap_grpc:
            endpoint: https://collector:4317
            tls:
              insecure: true
"#;
    assert!(parse_config_str(insecure_with_https).is_err());

    // 5. `https://` with `ca_file`, paired `cert_file`/`key_file`, and `server_name` parses
    //    cleanly into `GrpcTlsConfig`, and constructing the exporter fails fast on missing PEMs.
    let https_with_mtls = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: https://collector:4317
            tls:
              ca_file: /nonexistent/certs/ca.pem
              cert_file: /nonexistent/certs/client.pem
              key_file: /nonexistent/certs/client.key
              server_name: collector.internal
"#;
    let parsed_mtls = parse_config_str(https_with_mtls).unwrap();
    let m_spec = parsed_mtls.effective_metrics_exporter();
    assert!(m_spec.tls.uses_tls(&m_spec.endpoint));
    assert!(m_spec.tls.is_mtls());
    assert_eq!(
        m_spec.tls.server_name.as_deref(),
        Some("collector.internal")
    );
    assert!(
        otlp_mmap_collector::TelemetryExporter::from_spec(&m_spec, 0).is_err(),
        "constructing exporter with missing CA/client PEM files must fail fast"
    );

    let otap_https = r#"
file_format: "1.0"
tracer_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: https://collector:4317
"#;
    let parsed_otap = parse_config_str(otap_https).unwrap();
    let t_spec = parsed_otap.effective_traces_exporter();
    assert!(t_spec.tls.uses_tls(&t_spec.endpoint));
    assert!(!t_spec.tls.is_mtls());

    // 6. Default embedded YAML interpolates standard OTEL_EXPORTER_OTLP_* TLS and header env vars.
    let tls_env = env_map(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://otel.internal:4317"),
        ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/etc/tls/ca.crt"),
        ("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "/etc/tls/tls.crt"),
        ("OTEL_EXPORTER_OTLP_CLIENT_KEY", "/etc/tls/tls.key"),
        ("OTLP_MMAP_TLS_SERVER_NAME", "otel.internal"),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "Authorization=Bearer%20tok+1%3D%3D,X-Tenant-Id=prod",
        ),
    ]);
    let default_tls_cfg =
        parse_config_str_with_env(otlp_mmap_collector::DEFAULT_CONFIG_YAML, &tls_env).unwrap();
    let dm = default_tls_cfg.effective_metrics_exporter();
    assert_eq!(dm.endpoint, "https://otel.internal:4317");
    assert!(dm.tls.is_mtls());
    assert_eq!(
        dm.tls.ca_file.as_deref(),
        Some(std::path::Path::new("/etc/tls/ca.crt"))
    );
    assert_eq!(dm.tls.server_name.as_deref(), Some("otel.internal"));
    assert_eq!(
        dm.headers.entries(),
        &[
            ("authorization".to_owned(), "Bearer tok+1==".to_owned()),
            ("x-tenant-id".to_owned(), "prod".to_owned()),
        ]
    );
}

#[test]
fn p0_7_env_substitution_allows_leading_underscore() {
    let yaml = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: ${_OTEL_ENDPOINT}
resource:
  attributes:
    - name: custom.tag
      value: ${env:_PRIVATE_TAG:-fallback_val}
"#;
    let env = env_map(&[("_OTEL_ENDPOINT", "http://127.0.0.1:4319")]);
    let cfg = parse_config_str_with_env(yaml, &env).unwrap();
    assert_eq!(
        cfg.effective_metrics_exporter().endpoint,
        "http://127.0.0.1:4319"
    );
    assert_eq!(cfg.resource_merger.attributes[0].key.as_str(), "custom.tag");

    // Leading digit is still rejected per ABNF `[A-Za-z_][A-Za-z0-9_]*`.
    let bad_digit = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: ${1INVALID_ENV:-http://127.0.0.1:4317}
"#;
    assert!(parse_config_str(bad_digit).is_err());
}

#[test]
fn p0_8_resource_merge_schema_url_conflict_clears_url() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("schema_merge.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let schema_sdk = d
        .intern_string("https://opentelemetry.io/schemas/1.28.0")
        .unwrap();
    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: schema_sdk,
            dropped_attributes_count: 0,
            attributes: vec![],
            entity_refs: vec![],
        })
        .unwrap();
    let empty_schema_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
            entity_refs: vec![],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let sdk_res = dict.get_resource(res_ref).unwrap();
    let sdk_empty_schema = dict.get_resource(empty_schema_ref).unwrap();

    // 1. Conflicting non-empty schema URLs MUST clear merged schema_url in both fill_missing & override.
    for mode in ["fill_missing", "override"] {
        let yaml = format!(
            r#"
file_format: "1.0"
resource:
  schema_url: "https://opentelemetry.io/schemas/1.29.0"
distribution:
  otlp_mmap:
    resource_merge_mode: {mode}
"#
        );
        let cfg = parse_config_str(&yaml).unwrap();
        let (_, merged_url) = cfg.resource_merger.merge_proto(Some(&sdk_res), dict);
        assert_eq!(
            merged_url, "",
            "mode={mode} must clear conflicting non-empty schema_url"
        );
    }

    // 2. Equal non-empty schema URLs MUST keep the shared URL.
    let same_yaml = r#"
file_format: "1.0"
resource:
  schema_url: "https://opentelemetry.io/schemas/1.28.0"
"#;
    let cfg_same = parse_config_str(same_yaml).unwrap();
    let (_, same_url) = cfg_same.resource_merger.merge_proto(Some(&sdk_res), dict);
    assert_eq!(same_url, "https://opentelemetry.io/schemas/1.28.0");

    // 3. Empty SDK schema_url + non-empty YAML schema_url -> takes YAML URL.
    let (_, filled_url) = cfg_same
        .resource_merger
        .merge_proto(Some(&sdk_empty_schema), dict);
    assert_eq!(filled_url, "https://opentelemetry.io/schemas/1.28.0");

    // 4. Non-empty SDK schema_url + empty YAML schema_url -> keeps SDK URL.
    let no_url_yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: env
      value: prod
"#;
    let cfg_no_url = parse_config_str(no_url_yaml).unwrap();
    let (_, kept_url) = cfg_no_url.resource_merger.merge_proto(Some(&sdk_res), dict);
    assert_eq!(kept_url, "https://opentelemetry.io/schemas/1.28.0");
}

#[test]
fn p0_9_gauge_to_sum_non_monotonic_cardinality_exact_parent_based_always_off_and_explicit_protocol()
{
    // 1. `default_protocol: otap` MUST NOT hijack explicit `otlp_grpc:` blocks,
    //    while implicit/omitted exporter selection inherits `default_protocol`.
    let proto_yaml = r#"
file_format: "1.0"
meter_provider:
  readers:
    - periodic:
        exporter:
          otlp_grpc:
            endpoint: http://otlp-metrics:4317
tracer_provider:
  processors:
    - batch: {}
logger_provider:
  processors:
    - batch:
        exporter:
          otap_grpc:
            endpoint: http://otap-logs:4317
distribution:
  otlp_mmap:
    export:
      default_protocol: otap
      default_endpoint: http://default-otap:4317
"#;
    let proto_cfg = parse_config_str(proto_yaml).unwrap();
    assert_eq!(
        proto_cfg.effective_metrics_exporter().protocol,
        ExportProtocol::Otlp,
        "explicit otlp_grpc must not be hijacked by default_protocol: otap"
    );
    assert_eq!(
        proto_cfg.effective_traces_exporter().protocol,
        ExportProtocol::Otap,
        "implicit exporter selection should inherit default_protocol: otap"
    );
    assert_eq!(
        proto_cfg.effective_traces_exporter().endpoint,
        "http://default-otap:4317"
    );
    assert_eq!(
        proto_cfg.effective_logs_exporter().protocol,
        ExportProtocol::Otap
    );

    // 2. `parent_based.root: always_off` under `allow_collector_post_sampling: true` must drop all spans (0.0).
    let pb_off_yaml = r#"
file_format: "1.0"
tracer_provider:
  sampler:
    parent_based:
      root:
        always_off: {}
distribution:
  otlp_mmap:
    allow_collector_post_sampling: true
"#;
    let pb_off_cfg = parse_config_str(pb_off_yaml).unwrap();
    assert_eq!(
        pb_off_cfg.trace_sampler,
        otlp_mmap_collector::config::TraceSamplerPolicy::AlwaysOff
    );
    assert!(!pb_off_cfg.trace_sampler.should_keep(&[0x01; 16]));
    assert!(!pb_off_cfg.trace_sampler.should_keep(&[0xFF; 16]));

    // 3. `Gauge -> Sum` View override MUST produce non-monotonic Sum (`is_monotonic: false`),
    //    and `cardinality_limit` (3 and 1) MUST keep `limit` regular series before overflowing
    //    subsequent distinct series to `{otel.metric.overflow: true}` (`metrics/sdk.md:904-915`).
    let metrics_yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector:
        instrument_name: "cpu.temp"
      stream:
        aggregation:
          sum: {}
        aggregation_cardinality_limit: 3
    - selector:
        instrument_name: "tiny.cap"
      stream:
        aggregation_cardinality_limit: 1
"#;
    let m_cfg = parse_config_str(metrics_yaml).unwrap();

    let dir = tempdir().unwrap();
    let path = dir.path().join("p0_9_metrics.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let s_name = d.intern_string("test.meter").unwrap();
    let scope_ref = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: s_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let k_host = d.intern_string("host").unwrap();
    let gauge_name = d.intern_string("cpu.temp").unwrap();
    let m_gauge = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: gauge_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Gauge,
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })
        .unwrap();
    let tiny_name = d.intern_string("tiny.cap").unwrap();
    let m_tiny = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: tiny_name,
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

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::with_policies(
        1_000,
        None,
        Arc::clone(&m_cfg.views),
        m_cfg.exemplar_filter,
        m_cfg.temporality_preference,
        m_cfg.default_histogram_aggregation,
        m_cfg.cardinality_limits,
        Arc::clone(&m_cfg.resource_merger),
    );

    let mut buf = [0u8; 256];
    for i in 0..5i64 {
        let attrs = [TlvAttrRef::new(k_host as u64, AnyValueRef::Int(i))];
        let n = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_gauge,
                time_unix_nano: 2_000,
                value: MetricValue::Int(10),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &attrs,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n]).unwrap(), dict);

        let n2 = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref: m_tiny,
                time_unix_nano: 2_000,
                value: MetricValue::Int(1),
                no_recorded_value: false,
                attr_set_ref: None,
                span_context: None,
                attrs: &attrs,
            },
        )
        .unwrap();
        storage.record_measurement_view(&decode_measurement(&buf[..n2]).unwrap(), dict);
    }

    let exported = storage.export_otlp(dict, 3_000).unwrap();
    let metrics = &exported.resource_metrics[0].scope_metrics[0].metrics;

    let gauge_as_sum = metrics.iter().find(|m| m.name == "cpu.temp").unwrap();
    let Data::Sum(sum_data) = gauge_as_sum.data.as_ref().unwrap() else {
        panic!("expected Sum data for Gauge -> Sum view");
    };
    assert!(
        !sum_data.is_monotonic,
        "Gauge -> Sum View override must be non-monotonic"
    );
    assert_eq!(
        sum_data.data_points.len(),
        4,
        "cardinality_limit=3 with 5 distinct series must emit 3 regular + 1 overflow = 4 points total"
    );
    let overflow_count = sum_data
        .data_points
        .iter()
        .filter(|dp| {
            dp.attributes
                .iter()
                .any(|kv| kv.key == "otel.metric.overflow")
        })
        .count();
    assert_eq!(overflow_count, 1);

    let tiny = metrics.iter().find(|m| m.name == "tiny.cap").unwrap();
    let Data::Sum(tiny_sum) = tiny.data.as_ref().unwrap() else {
        panic!("expected Sum data for tiny.cap");
    };
    assert_eq!(
        tiny_sum.data_points.len(),
        2,
        "cardinality_limit=1 with 5 distinct series must emit 1 regular + 1 overflow = 2 points total"
    );
    assert_eq!(
        tiny_sum
            .data_points
            .iter()
            .filter(|dp| {
                dp.attributes
                    .iter()
                    .any(|kv| kv.key == "otel.metric.overflow")
            })
            .count(),
        1
    );
}

#[test]
fn p1_4_view_attribute_keys_overrides_instrument_advisory_allowed_keys() {
    let yaml = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector:
        instrument_name: "req.count"
      stream:
        attribute_keys:
          included:
            - "http.route"
"#;
    let cfg = parse_config_str(yaml).unwrap();

    let dir = tempdir().unwrap();
    let path = dir.path().join("p1_4_view_override.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let s_name = d.intern_string("http").unwrap();
    let scope_ref = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: s_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();
    let k_method = d.intern_string("http.method").unwrap();
    let k_route = d.intern_string("http.route").unwrap();
    let m_name = d.intern_string("req.count").unwrap();

    // Instrument advisory allows ONLY `http.method`, NOT `http.route`.
    // The View explicitly selects `http.route`, which MUST replace (not intersect) the advisory!
    let m_ref = d
        .write_metric_ref(&MetricRefEntry {
            scope_ref,
            name_ref: m_name,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Sum { is_monotonic: true },
            is_async: false,
            allowed_attr_key_refs: vec![k_method],
            metadata_attrs: vec![],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut storage = MetricStorage::with_policies(
        1_000,
        None,
        Arc::clone(&cfg.views),
        cfg.exemplar_filter,
        cfg.temporality_preference,
        cfg.default_histogram_aggregation,
        cfg.cardinality_limits,
        Arc::clone(&cfg.resource_merger),
    );

    let attrs = [
        TlvAttrRef::new(k_method as u64, AnyValueRef::String("GET")),
        TlvAttrRef::new(k_route as u64, AnyValueRef::String("/checkout")),
    ];
    let mut buf = [0u8; 256];
    let n = encode_measurement(
        &mut buf,
        &MeasurementWrite {
            metric_ref: m_ref,
            time_unix_nano: 2_000,
            value: MetricValue::Int(1),
            no_recorded_value: false,
            attr_set_ref: None,
            span_context: None,
            attrs: &attrs,
        },
    )
    .unwrap();
    storage.record_measurement_view(&decode_measurement(&buf[..n]).unwrap(), dict);

    let exported = storage.export_otlp(dict, 3_000).unwrap();
    let Data::Sum(sum) = exported.resource_metrics[0].scope_metrics[0].metrics[0]
        .data
        .as_ref()
        .unwrap()
    else {
        panic!("expected Sum");
    };
    let dp_attrs = &sum.data_points[0].attributes;
    assert_eq!(dp_attrs.len(), 1);
    assert_eq!(
        dp_attrs[0].key, "http.route",
        "View attribute_keys must override instrument advisory allowed_attr_key_refs"
    );
}

#[test]
fn p1_6_zero_limits_batch_max_queue_size_log_observed_ts_trace_based_and_service_name_policy() {
    // 1. Zero limits (`0`) and `batch.max_queue_size` wiring.
    let yaml = r#"
file_format: "1.0"
attribute_limits:
  attribute_value_length_limit: 0
  attribute_count_limit: 0
tracer_provider:
  limits:
    attribute_value_length_limit: 0
    attribute_count_limit: 0
    event_count_limit: 0
    link_count_limit: 0
    event_attribute_count_limit: 0
    link_attribute_count_limit: 0
  processors:
    - batch:
        max_queue_size: 256
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
logger_provider:
  limits:
    attribute_value_length_limit: 0
    attribute_count_limit: 0
  logger_configurator:
    default_config:
      enabled: true
      trace_based: true
  processors:
    - batch:
        max_queue_size: 128
        exporter:
          otlp_grpc:
            endpoint: http://127.0.0.1:4317
"#;
    let cfg = parse_config_str(yaml).unwrap();
    assert_eq!(cfg.trace_limits.attribute_value_length_limit, Some(0));
    assert_eq!(cfg.trace_limits.attribute_count_limit, 0);
    assert_eq!(cfg.trace_limits.event_count_limit, 0);
    assert_eq!(cfg.trace_limits.link_count_limit, 0);
    assert_eq!(cfg.trace_limits.event_attribute_count_limit, 0);
    assert_eq!(cfg.trace_limits.link_attribute_count_limit, 0);
    assert_eq!(cfg.log_limits.attribute_value_length_limit, Some(0));
    assert_eq!(cfg.log_limits.attribute_count_limit, 0);
    assert_eq!(
        cfg.per_file_export_queue_cap, 256,
        "batch.max_queue_size must wire into per_file_export_queue_cap"
    );

    // 2. Backfill `observed_time_unix_nano` when 0/None, require valid SpanContext for `trace_based`,
    //    and verify `attribute_count_limit = 0` drops all attributes with accurate dropped count.
    let dir = tempdir().unwrap();
    let path = dir.path().join("p1_6_logs.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();

    let s_name = d.intern_string("app.log").unwrap();
    let k1 = d.intern_string("k1").unwrap();
    let scope_ref = d
        .write_scope(&ScopeEntry {
            resource_ref: 0,
            name_ref: s_name,
            version_ref: 0,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })
        .unwrap();

    let reader = MmapReader::open(&path).unwrap();
    let dict = reader.dict();
    let mut logs = EventCollector::with_policies(
        64,
        16,
        cfg.log_limits,
        Arc::clone(&cfg.logger_configurator),
        Default::default(),
        Arc::clone(&cfg.resource_merger),
    );

    let mut buf = [0u8; 512];
    let attrs = [TlvAttrRef::new(k1 as u64, AnyValueRef::String("val"))];

    // 2a. Zeroed trace_id & span_id with flags=0 is an INVALID SpanContext -> trace_based MUST keep it!
    let n_invalid_ctx = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 100,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [0; 16],
                span_id: [0; 8],
                flags: 0x00,
            }),
            body: None,
            attrs: &attrs,
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n_invalid_ctx]).unwrap(), dict);
    assert_eq!(
        logs.len(),
        1,
        "trace_based must NOT drop log with invalid zero SpanContext"
    );

    // 2b. Non-zero trace_id + zero span_id is also invalid -> MUST keep!
    let n_zero_span = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 101,
            observed_time_unix_nano: Some(555_555),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [7; 16],
                span_id: [0; 8],
                flags: 0x00,
            }),
            body: None,
            attrs: &[],
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n_zero_span]).unwrap(), dict);
    assert_eq!(logs.len(), 2);

    // 2c. Valid non-zero trace_id & span_id with flags=0 (unsampled) -> MUST drop!
    let n_valid_unsampled = encode_log_event(
        &mut buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 102,
            observed_time_unix_nano: None,
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: Some(SpanContext {
                trace_id: [7; 16],
                span_id: [8; 8],
                flags: 0x00,
            }),
            body: None,
            attrs: &[],
        },
    )
    .unwrap();
    logs.record_log_view(&decode_log_event(&buf[..n_valid_unsampled]).unwrap(), dict);
    assert_eq!(logs.len(), 2);
    assert_eq!(logs.filtered_records(), 1);

    let batch = logs.take_batch_otlp(dict).unwrap();
    let recs = &batch.resource_logs[0].scope_logs[0].log_records;
    assert_eq!(recs.len(), 2);
    // First record had observed_time_unix_nano = None -> backfilled to non-zero current timestamp!
    assert!(
        recs[0].observed_time_unix_nano > 0,
        "observed_time_unix_nano must be backfilled when unset/0"
    );
    // Attribute count limit = 0 dropped the 1 attribute cleanly.
    assert_eq!(recs[0].attributes.len(), 0);
    assert_eq!(recs[0].dropped_attributes_count, 1);
    // Second record preserved explicit non-zero observed_time_unix_nano.
    assert_eq!(recs[1].observed_time_unix_nano, 555_555);

    // 2d. Codec 0x02 batch also backfills observed_time_unix_nano when unset/0.
    let mut lb = LogsBatchBuilder::new(4096);
    lb.push_row(
        200,
        scope_ref,
        0,
        9,
        AnyValueRef::String("hello"),
        None,
        Some("INFO"),
        None,
        None,
        &attrs,
    )
    .unwrap();
    let mut soa_buf = [0u8; 4096];
    let soa_len = lb.finish(&mut soa_buf).unwrap();
    logs.record_logs_batch(&decode_logs_batch(&soa_buf[..soa_len]).unwrap(), dict);
    let batch2 = logs.take_batch_otlp(dict).unwrap();
    let rec2 = &batch2.resource_logs[0].scope_logs[0].log_records[0];
    assert!(
        rec2.observed_time_unix_nano > 0,
        "Codec 0x02 observed_time_unix_nano must be backfilled when unset"
    );
    assert_eq!(rec2.attributes.len(), 0);
    assert_eq!(rec2.dropped_attributes_count, 1);

    // 2e. ActiveSpans with 0 attribute/event limits drops all attributes & events with accurate counts.
    let mut traces = ActiveSpans::with_policies(
        64,
        64,
        Duration::from_secs(60),
        cfg.trace_limits,
        cfg.trace_sampler,
        Default::default(),
        Arc::clone(&cfg.resource_merger),
    );
    let now = Instant::now();
    let n_start = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [5; 16],
            span_id: [6; 8],
            timestamp_ns: 10,
            body: SpanEventBodyWrite::StartSpan {
                parent_span_id: None,
                span_kind: 1,
                flags: 1,
                name: "zero-limits-span",
                trace_state: None,
                dropped_attributes_count: None,
                attrs: &attrs,
            },
        },
    )
    .unwrap();
    traces.apply_event(&decode_span_event(&buf[..n_start]).unwrap(), dict, now);
    let n_ev = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [5; 16],
            span_id: [6; 8],
            timestamp_ns: 15,
            body: SpanEventBodyWrite::AddEvent {
                name: "ev",
                dropped_attributes_count: None,
                attrs: &attrs,
            },
        },
    )
    .unwrap();
    traces.apply_event(&decode_span_event(&buf[..n_ev]).unwrap(), dict, now);
    let n_end = encode_span_event(
        &mut buf,
        &SpanEventWrite {
            scope_ref,
            trace_id: [5; 16],
            span_id: [6; 8],
            timestamp_ns: 20,
            body: SpanEventBodyWrite::EndSpan {
                status_code: 1,
                dropped_counts: None,
                status_message: None,
            },
        },
    )
    .unwrap();
    traces.apply_event(&decode_span_event(&buf[..n_end]).unwrap(), dict, now);
    let trace_batch = traces.take_completed_otlp(dict).unwrap();
    let span = &trace_batch.resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(span.attributes.len(), 0);
    assert_eq!(span.dropped_attributes_count, 1);
    assert_eq!(span.events.len(), 0);
    assert_eq!(span.dropped_events_count, 1);

    // 3. `policy_rules.service_name` end-to-end wiring via FileProcessor::open.
    let svc_yaml = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    input:
      default_policy: standard
      policy_rules:
        - service_name: "payments-*"
          policy: payments_critical
    policies:
      standard:
        priority: normal
        queue_cap: 32
      payments_critical:
        priority: critical
        export_backpressure: block
        queue_cap: 128
"#;
    let svc_cfg = parse_config_str(svc_yaml).unwrap();

    let svc_path = dir.path().join("svc_policy.otlp");
    let svc_writer = MmapWriter::create(&svc_path, FileConfig::minimal_conformance()).unwrap();
    let sd = svc_writer.dict();
    let svc_k = sd.intern_string("service.name").unwrap();
    sd.write_resource(&ResourceEntry {
        schema_url_ref: 0,
        dropped_attributes_count: 0,
        attributes: vec![OwnedTlvAttr {
            key_ref: svc_k as u64,
            value: OwnedAnyValue::String("payments-checkout".into()),
        }],
        entity_refs: vec![],
    })
    .unwrap();

    let proc = otlp_mmap_collector::FileProcessor::open(&svc_path, &svc_cfg).unwrap();
    assert_eq!(
        proc.policy_name(),
        "payments_critical",
        "policy_rules.service_name must match SDK Resource service.name"
    );
    assert_eq!(
        proc.discover_service_name().as_deref(),
        Some("payments-checkout")
    );
}

#[test]
fn all_equivalence_configs_parse_with_generated_otel_schema() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("collector crate resides at <repo>/rust/crates/otlp-mmap-collector");
    let configs_dir = repo_root.join("tests/equivalence/configs");
    let mut entries: Vec<_> = std::fs::read_dir(&configs_dir)
        .expect("read tests/equivalence/configs")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "yaml"))
        .collect();
    entries.sort();
    assert!(
        entries.len() >= 31,
        "expected at least 31 equivalence YAML configs, found {}",
        entries.len()
    );

    let env = env_map(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
        ("OTLP_EQ_ENV_SVC", "env-test-svc"),
        ("_OTLP_EQ_LEAD", "leading-underscore-ok"),
        ("OTLP_EQ_INT", "42"),
        ("OTLP_EQ_BOOL", "true"),
        ("OTLP_EQ_DOUBLE", "3.5"),
    ]);

    for path in &entries {
        let raw = std::fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        parse_config_str_with_env(&raw, &env)
            .unwrap_or_else(|e| panic!("failed to parse {}: {e:#}", path.display()));
    }
}

#[test]
fn generated_schema_supports_null_valued_unions_and_strict_root_keys() {
    // OTel 1.0 YAML allows null-valued union keys (`always_off:`, `drop:`) as well as `{}`.
    let null_unions = r#"
file_format: "1.0"
meter_provider:
  views:
    - selector:
        instrument_name: "noisy.*"
      stream:
        aggregation:
          drop:
tracer_provider:
  sampler:
    always_off:
"#;
    let cfg = parse_config_str(null_unions).unwrap();
    assert_eq!(
        cfg.trace_sampler,
        otlp_mmap_collector::config::TraceSamplerPolicy::AlwaysOff
    );
    assert_eq!(cfg.views.views.len(), 1);

    // Unknown top-level keys are rejected by default, allowed when `shared_sdk_config: true`,
    // and dot-prefixed YAML anchor blocks (`.anchors:`) are always permitted.
    let unknown_root = r#"
file_format: "1.0"
unknown_typo_section:
  foo: bar
"#;
    assert!(parse_config_str(unknown_root).is_err());

    let shared_root = r#"
file_format: "1.0"
future_sdk_extension:
  foo: bar
distribution:
  otlp_mmap:
    shared_sdk_config: true
"#;
    assert!(parse_config_str(shared_root).is_ok());

    let anchor_root = r#"
file_format: "1.0"
.shared_defaults:
  timeout: 5000
"#;
    assert!(parse_config_str(anchor_root).is_ok());
}

// ---------------------------------------------------------------------------
// Issue #172: Collector Declarative Config & OTel Spec Polish Tests
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
    type Writer = CapturedLogs;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn capture_tracing_warnings<F, R>(f: F) -> (R, String)
where
    F: FnOnce() -> R,
{
    let buf = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(buf.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let result = tracing::subscriber::with_default(subscriber, f);
    let output = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    (result, output)
}

#[test]
fn issue_172_item1_resource_typed_arrays_strict_bool_and_unknown_type_validation() {
    use otlp_mmap_collector::compact::CompactAnyValue;

    let valid_yaml = r#"
file_format: "1.0"
resource:
  attributes:
    - name: attr.str
      type: string
      value: "hello"
    - name: attr.bool_yaml
      type: bool
      value: true
    - name: attr.bool_str_true
      type: bool
      value: "true"
    - name: attr.bool_str_false
      type: bool
      value: "false"
    - name: attr.int_hex
      type: int
      value: "0x2a"
    - name: attr.int_oct
      type: int
      value: "0o52"
    - name: attr.double
      type: double
      value: 3
    - name: attr.str_arr
      type: string_array
      value: ["a", "b", "c"]
    - name: attr.bool_arr
      type: bool_array
      value: [true, false, "true", "false"]
    - name: attr.int_arr
      type: int_array
      value: [1, -2, 0x10, 0o10, "0x20"]
    - name: attr.double_arr
      type: double_array
      value: [1, 2.5, -3.25]
"#;
    let cfg = parse_config_str(valid_yaml).unwrap();
    let map: HashMap<&str, &CompactAnyValue> = cfg
        .resource_merger
        .attributes
        .iter()
        .map(|a| (a.key.as_str(), &a.value))
        .collect();

    assert_eq!(
        map.get("attr.str"),
        Some(&&CompactAnyValue::String("hello".into()))
    );
    assert_eq!(
        map.get("attr.bool_yaml"),
        Some(&&CompactAnyValue::Bool(true))
    );
    assert_eq!(
        map.get("attr.bool_str_true"),
        Some(&&CompactAnyValue::Bool(true))
    );
    assert_eq!(
        map.get("attr.bool_str_false"),
        Some(&&CompactAnyValue::Bool(false))
    );
    assert_eq!(map.get("attr.int_hex"), Some(&&CompactAnyValue::Int(42)));
    assert_eq!(map.get("attr.int_oct"), Some(&&CompactAnyValue::Int(42)));
    assert_eq!(map.get("attr.double"), Some(&&CompactAnyValue::Double(3.0)));
    assert_eq!(
        map.get("attr.str_arr"),
        Some(&&CompactAnyValue::Array(vec![
            CompactAnyValue::String("a".into()),
            CompactAnyValue::String("b".into()),
            CompactAnyValue::String("c".into()),
        ]))
    );
    assert_eq!(
        map.get("attr.bool_arr"),
        Some(&&CompactAnyValue::Array(vec![
            CompactAnyValue::Bool(true),
            CompactAnyValue::Bool(false),
            CompactAnyValue::Bool(true),
            CompactAnyValue::Bool(false),
        ]))
    );
    assert_eq!(
        map.get("attr.int_arr"),
        Some(&&CompactAnyValue::Array(vec![
            CompactAnyValue::Int(1),
            CompactAnyValue::Int(-2),
            CompactAnyValue::Int(16),
            CompactAnyValue::Int(8),
            CompactAnyValue::Int(32),
        ]))
    );
    assert_eq!(
        map.get("attr.double_arr"),
        Some(&&CompactAnyValue::Array(vec![
            CompactAnyValue::Double(1.0),
            CompactAnyValue::Double(2.5),
            CompactAnyValue::Double(-3.25),
        ]))
    );

    // Negative validation tests: unknown `type:`, invalid strict bools, wrong array element types, non-seq arrays.
    let invalid_cases = [
        // Unknown type
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bogus_type\n      value: \"abc\"\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bytes\n      value: \"abc\"\n",
        // Non-boolean strings for `type: bool` must NOT silently coerce to false
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool\n      value: \"yes\"\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool\n      value: \"invalid\"\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool\n      value: \"1\"\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool\n      value: \"TRUE\"\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool\n      value: 1\n",
        // Non-sequence for typed array
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: int_array\n      value: 42\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: string_array\n      value: \"not-a-seq\"\n",
        // Invalid element inside typed array
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: bool_array\n      value: [true, \"yes\"]\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: int_array\n      value: [1, \"nope\"]\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: double_array\n      value: [1.5, \"not-a-float\"]\n",
        "file_format: \"1.0\"\nresource:\n  attributes:\n    - name: x\n      type: string_array\n      value: [\"ok\", [\"nested\"]]\n",
    ];
    for (idx, bad_yaml) in invalid_cases.iter().enumerate() {
        assert!(
            parse_config_str(bad_yaml).is_err(),
            "invalid case #{idx} should fail validation:\n{bad_yaml}"
        );
    }
}

#[test]
fn issue_172_item2_env_substitution_dollar_escaping_hex_octal_and_scalar_typing() {
    use otlp_mmap_collector::compact::CompactAnyValue;

    let yaml = r#"
file_format: "1.0"
attribute_limits:
  attribute_count_limit: ${HEX_LIMIT}
meter_provider:
  readers:
    - periodic:
        interval: ${OCT_INTERVAL}
resource:
  attributes:
    - name: unquoted.int
      value: ${REPLICAS:-3}
    - name: double_quoted.int
      value: "${REPLICAS:-3}"
    - name: single_quoted.int
      value: '${REPLICAS:-3}'
    - name: explicit_str_tag.int
      value: !!str ${REPLICAS:-3}
    - name: unquoted.bool
      value: ${FLAG:-true}
    - name: quoted.bool
      value: "${FLAG:-true}"
    - name: unquoted.float
      value: ${RATE:-2.5}
    - name: quoted.float
      value: "${RATE:-2.5}"
    - name: unquoted.hex
      value: ${HEX_ATTR:-0x1f}
    - name: quoted.hex
      value: "${HEX_ATTR:-0x1f}"
    - name: unquoted.oct
      value: ${OCT_ATTR:-0o755}
    - name: quoted.oct
      value: "${OCT_ATTR:-0o755}"
    - name: unquoted.unset_null
      value: ${UNSET_VAR}
    - name: quoted.unset_empty
      value: "${UNSET_VAR}"
    - name: unquoted.yaml12_yes_is_str
      value: ${YAML12_YES:-yes}
    - name: escape.literal_ref
      value: $${FOO}
    - name: escape.dollar_then_sub
      value: $$${FOO}
    - name: escape.double_dollar_ref
      value: $$$${FOO}
    - name: escape.nested_unset
      value: ${UNSET_VAR:-$${UNSET_VAR}}
    - name: escape.mixed
      value: a$$b${FOO}c$$d
    - name: escape.quad_dollar
      value: $$$$
"#;
    let env = env_map(&[
        ("FOO", "bar"),
        ("HEX_LIMIT", "0x40"),     // 64
        ("OCT_INTERVAL", "0o400"), // 256 ms
    ]);
    let cfg = parse_config_str_with_env(yaml, &env).unwrap();

    assert_eq!(cfg.trace_limits.attribute_count_limit, 64);
    assert_eq!(cfg.log_limits.attribute_count_limit, 64);
    assert_eq!(cfg.metric_interval, Duration::from_millis(256));

    let map: HashMap<&str, &CompactAnyValue> = cfg
        .resource_merger
        .attributes
        .iter()
        .map(|a| (a.key.as_str(), &a.value))
        .collect();

    assert_eq!(map.get("unquoted.int"), Some(&&CompactAnyValue::Int(3)));
    assert_eq!(
        map.get("double_quoted.int"),
        Some(&&CompactAnyValue::String("3".into()))
    );
    assert_eq!(
        map.get("single_quoted.int"),
        Some(&&CompactAnyValue::String("3".into()))
    );
    assert_eq!(
        map.get("explicit_str_tag.int"),
        Some(&&CompactAnyValue::String("3".into()))
    );
    assert_eq!(
        map.get("unquoted.bool"),
        Some(&&CompactAnyValue::Bool(true))
    );
    assert_eq!(
        map.get("quoted.bool"),
        Some(&&CompactAnyValue::String("true".into()))
    );
    assert_eq!(
        map.get("unquoted.float"),
        Some(&&CompactAnyValue::Double(2.5))
    );
    assert_eq!(
        map.get("quoted.float"),
        Some(&&CompactAnyValue::String("2.5".into()))
    );
    assert_eq!(map.get("unquoted.hex"), Some(&&CompactAnyValue::Int(0x1f)));
    assert_eq!(
        map.get("quoted.hex"),
        Some(&&CompactAnyValue::String("0x1f".into()))
    );
    assert_eq!(map.get("unquoted.oct"), Some(&&CompactAnyValue::Int(0o755)));
    assert_eq!(
        map.get("quoted.oct"),
        Some(&&CompactAnyValue::String("0o755".into()))
    );
    assert_eq!(
        map.get("unquoted.unset_null"),
        Some(&&CompactAnyValue::Empty)
    );
    assert_eq!(
        map.get("quoted.unset_empty"),
        Some(&&CompactAnyValue::String(String::new()))
    );
    assert_eq!(
        map.get("unquoted.yaml12_yes_is_str"),
        Some(&&CompactAnyValue::String("yes".into()))
    );
    assert_eq!(
        map.get("escape.literal_ref"),
        Some(&&CompactAnyValue::String("${FOO}".into()))
    );
    assert_eq!(
        map.get("escape.dollar_then_sub"),
        Some(&&CompactAnyValue::String("$bar".into()))
    );
    assert_eq!(
        map.get("escape.double_dollar_ref"),
        Some(&&CompactAnyValue::String("$${FOO}".into()))
    );
    assert_eq!(
        map.get("escape.nested_unset"),
        Some(&&CompactAnyValue::String(
            "${UNSET_VAR:-${UNSET_VAR}}".into()
        ))
    );
    assert_eq!(
        map.get("escape.mixed"),
        Some(&&CompactAnyValue::String("a$bbarc$d".into()))
    );
    assert_eq!(
        map.get("escape.quad_dollar"),
        Some(&&CompactAnyValue::String("$$".into()))
    );

    // Non-finite float via unquoted env substitution is rejected; quoted stays string.
    let bad_inf = r#"
file_format: "1.0"
resource:
  attributes:
    - name: bad
      value: ${BAD_INF:-.inf}
"#;
    assert!(parse_config_str(bad_inf).is_err());

    let ok_quoted_inf = r#"
file_format: "1.0"
resource:
  attributes:
    - name: ok
      value: "${BAD_INF:-.inf}"
"#;
    let ok_cfg = parse_config_str(ok_quoted_inf).unwrap();
    assert_eq!(
        ok_cfg.resource_merger.attributes[0].value,
        CompactAnyValue::String(".inf".into())
    );
}

#[test]
fn issue_172_item3_warns_on_resource_detection_when_shared_sdk_config_false() {
    let yaml_unshared = r#"
file_format: "1.0"
resource:
  detection/development:
    detectors:
      - host: {}
"#;
    let (res, warn_out) = capture_tracing_warnings(|| parse_config_str(yaml_unshared));
    assert!(res.is_ok());
    assert!(
        warn_out.contains("resource.detection/development") && warn_out.contains("process-local"),
        "expected warning about resource.detection/development, got: {warn_out}"
    );

    let yaml_shared = r#"
file_format: "1.0"
resource:
  detection/development:
    detectors:
      - host: {}
distribution:
  otlp_mmap:
    shared_sdk_config: true
"#;
    let (res_shared, warn_shared) = capture_tracing_warnings(|| parse_config_str(yaml_shared));
    assert!(res_shared.is_ok());
    assert!(
        !warn_shared.contains("resource.detection/development"),
        "shared_sdk_config: true must silence resource.detection/development warning, got: {warn_shared}"
    );
}

#[test]
fn issue_172_item5_trace_id_ratio_56bit_big_endian_boundaries_and_nesting() {
    use otlp_mmap_collector::config::deterministic_trace_keep;

    let make_tid = |hi9: [u8; 9], low56: u64| -> [u8; 16] {
        let mut tid = [0u8; 16];
        tid[..9].copy_from_slice(&hi9);
        let be = low56.to_be_bytes();
        tid[9..16].copy_from_slice(&be[1..8]);
        tid
    };

    // Exact 0.0 / 1.0 / NaN / out-of-range boundaries
    assert!(!deterministic_trace_keep(&[0xFF; 16], 0.0));
    assert!(!deterministic_trace_keep(&[0xFF; 16], -0.5));
    assert!(!deterministic_trace_keep(&[0xFF; 16], f64::NAN));
    assert!(deterministic_trace_keep(&[0x00; 16], 1.0));
    assert!(deterministic_trace_keep(&[0x00; 16], 2.0));

    // Exact 56-bit big-endian threshold at rate = 0.5: T = 0x0080_0000_0000_0000
    let just_below_half = make_tid([0xAA; 9], 0x007F_FFFF_FFFF_FFFF);
    let exact_half = make_tid([0x00; 9], 0x0080_0000_0000_0000);
    let exact_half_diff_hi = make_tid([0xFF; 9], 0x0080_0000_0000_0000);
    assert!(!deterministic_trace_keep(&just_below_half, 0.5));
    assert!(deterministic_trace_keep(&exact_half, 0.5));
    // High 9 bytes (including byte 8!) must NOT affect the decision
    assert_eq!(
        deterministic_trace_keep(&exact_half, 0.5),
        deterministic_trace_keep(&exact_half_diff_hi, 0.5)
    );
    assert_eq!(
        deterministic_trace_keep(&make_tid([0x00; 9], 0x007F_FFFF_FFFF_FFFF), 0.5),
        deterministic_trace_keep(&make_tid([0xFF; 9], 0x007F_FFFF_FFFF_FFFF), 0.5)
    );

    // Exact 56-bit big-endian threshold at rate = 0.25: T = 0x00C0_0000_0000_0000
    assert!(!deterministic_trace_keep(
        &make_tid([0; 9], 0x00BF_FFFF_FFFF_FFFF),
        0.25
    ));
    assert!(deterministic_trace_keep(
        &make_tid([0; 9], 0x00C0_0000_0000_0000),
        0.25
    ));

    // Fine-grained ratio below 1e-4 works (old `% 10_000` floored this to 0!)
    assert!(deterministic_trace_keep(&[0xFF; 16], 0.00005));
    assert!(!deterministic_trace_keep(&[0x00; 16], 0.00005));

    // Monotonic nested sampling guarantee: p1 <= p2 => keep(p1) implies keep(p2)
    let ratios = [0.0, 0.0001, 0.01, 0.1, 0.25, 0.5, 0.75, 0.99, 1.0];
    for step in 0..256u64 {
        let low56 = step << 48;
        let tid = make_tid([step as u8; 9], low56);
        let mut prev_kept = false;
        for &r in &ratios {
            let kept = deterministic_trace_keep(&tid, r);
            if prev_kept {
                assert!(
                    kept,
                    "nested sampling violated at low56={low56:#x}, ratio={r}"
                );
            }
            prev_kept = kept;
        }
    }
}

#[test]
fn issue_172_item6_rejects_dual_logger_configurator_keys() {
    // Only `logger_configurator` works
    let only_stable = r#"
file_format: "1.0"
logger_provider:
  logger_configurator:
    default_config:
      minimum_severity: warn
"#;
    let cfg_s = parse_config_str(only_stable).unwrap();
    assert_eq!(cfg_s.logger_configurator.default_config.min_severity, 13);

    // Only `logger_configurator/development` works
    let only_dev = r#"
file_format: "1.0"
logger_provider:
  logger_configurator/development:
    default_config:
      minimum_severity: error
"#;
    let cfg_d = parse_config_str(only_dev).unwrap();
    assert_eq!(cfg_d.logger_configurator.default_config.min_severity, 17);

    // BOTH specified -> clear validation error!
    let both = r#"
file_format: "1.0"
logger_provider:
  logger_configurator:
    default_config:
      minimum_severity: warn
  logger_configurator/development:
    default_config:
      minimum_severity: error
"#;
    let err = parse_config_str(both).unwrap_err().to_string();
    assert!(
        err.contains("logger_configurator") && err.contains("logger_configurator/development"),
        "expected clear dual logger_configurator error, got: {err}"
    );
}

#[test]
fn issue_172_item7_oversized_bytes_policy_config_chars_and_depth_limits() {
    use otlp_mmap_collector::compact::{AttributeValueLimits, CompactAnyValue};
    use otlp_mmap_collector::config::{
        DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT, OversizedBytesPolicy, truncate_chars,
    };
    use otlp_mmap_core::tlv::{
        SliceReader, SliceWriter, decode_any_value, encode_any_value_ref, encode_owned_any_value,
    };

    // 1. Config parsing for `distribution.otlp_mmap.oversized_bytes_policy`
    let default_cfg = parse_config_str("file_format: \"1.0\"\n").unwrap();
    assert_eq!(
        default_cfg.trace_limits.oversized_bytes_policy,
        OversizedBytesPolicy::Redact
    );
    assert_eq!(
        default_cfg.log_limits.oversized_bytes_policy,
        OversizedBytesPolicy::Redact
    );
    assert_eq!(
        default_cfg.trace_limits.attribute_value_depth_limit,
        DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT
    );
    assert_eq!(
        default_cfg.log_limits.attribute_value_depth_limit,
        DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT
    );

    let trunc_cfg = parse_config_str(
        r#"
file_format: "1.0"
attribute_limits:
  attribute_value_length_limit: 4
distribution:
  otlp_mmap:
    oversized_bytes_policy: truncate
"#,
    )
    .unwrap();
    assert_eq!(
        trunc_cfg.trace_limits.oversized_bytes_policy,
        OversizedBytesPolicy::Truncate
    );
    assert_eq!(
        trunc_cfg.log_limits.oversized_bytes_policy,
        OversizedBytesPolicy::Truncate
    );

    let bad_policy = r#"
file_format: "1.0"
distribution:
  otlp_mmap:
    oversized_bytes_policy: drop
"#;
    let err = parse_config_str(bad_policy).unwrap_err().to_string();
    assert!(
        err.contains("oversized_bytes_policy"),
        "unexpected error: {err}"
    );

    // 2. Unicode scalar (`char`) truncation
    assert_eq!(truncate_chars("héllo_world", 5), "héllo");
    assert_eq!(truncate_chars("🚀🎉🔥abc", 3), "🚀🎉🔥");
    assert_eq!(truncate_chars("日本語テスト", 3), "日本語");
    assert_eq!(truncate_chars("日本語", 3), "日本語");
    assert_eq!(truncate_chars("日本語", 0), "");

    // 3. Nested Array & KvList depth limit (starting at 1 for top-level attribute value)
    //    AND multi-byte UTF-8 truncation inside nested containers + DictStr fast path
    let dir = tempdir().unwrap();
    let path = dir.path().join("depth_and_bytes.otlp");
    let writer = MmapWriter::create(&path, FileConfig::minimal_conformance()).unwrap();
    let d = writer.dict();
    let k_nested = d.intern_string("nested").unwrap();
    let k_bytes = d.intern_string("payload").unwrap();
    let v_cjk_short = d.intern_string("日本語").unwrap();
    let v_cjk_long = d.intern_string("日本語テスト").unwrap();
    let res_ref = d
        .write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![OwnedTlvAttr {
                key_ref: k_nested as u64,
                value: OwnedAnyValue::String("very_long_resource_attribute_untouched".into()),
            }],
            entity_refs: vec![],
        })
        .unwrap();
    let scope_name = d.intern_string("depth.scope").unwrap();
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
    let dict = reader.dict();

    // DictStr within char limit stays DictStr (zero-copy); over char limit truncates cleanly
    let mut tlv_buf = [0u8; 4096];
    let n1 = {
        let mut w = SliceWriter::new(&mut tlv_buf);
        encode_any_value_ref(&mut w, &AnyValueRef::ValueRef(v_cjk_short as u64)).unwrap();
        w.pos()
    };
    let v1 = CompactAnyValue::from_tlv_view_with_limit(
        &decode_any_value(&mut SliceReader::new(&tlv_buf[..n1])).unwrap(),
        dict,
        Some(3),
    );
    assert!(matches!(v1, CompactAnyValue::DictStr(ref a) if a.as_str() == "日本語"));

    let n2 = {
        let mut w = SliceWriter::new(&mut tlv_buf);
        encode_any_value_ref(&mut w, &AnyValueRef::ValueRef(v_cjk_long as u64)).unwrap();
        w.pos()
    };
    let v2 = CompactAnyValue::from_tlv_view_with_limit(
        &decode_any_value(&mut SliceReader::new(&tlv_buf[..n2])).unwrap(),
        dict,
        Some(3),
    );
    assert_eq!(v2, CompactAnyValue::String("日本語".into()));

    // Depth 3 nested Array with max_depth = 2 -> depth 3 replaced with Empty!
    let lvl3 = [AnyValueRef::String("deep")];
    let lvl2 = [
        AnyValueRef::String("🚀🎉🔥extra"),
        AnyValueRef::Array(&lvl3),
    ];
    let lvl1 = [AnyValueRef::Array(&lvl2)];
    let n_arr = {
        let mut w = SliceWriter::new(&mut tlv_buf);
        encode_any_value_ref(&mut w, &AnyValueRef::Array(&lvl1)).unwrap();
        w.pos()
    };
    let arr_val = CompactAnyValue::from_tlv_view_with_limits(
        &decode_any_value(&mut SliceReader::new(&tlv_buf[..n_arr])).unwrap(),
        dict,
        AttributeValueLimits {
            max_len: Some(3),
            max_depth: 2,
            oversized_bytes_policy: OversizedBytesPolicy::Redact,
        },
    );
    assert_eq!(
        arr_val,
        CompactAnyValue::Array(vec![CompactAnyValue::Array(vec![
            CompactAnyValue::String("🚀🎉🔥".into()),
            CompactAnyValue::Empty,
        ])])
    );

    // Depth 3 nested KvList with max_depth = 2 -> depth 3 KvList replaced with Empty!
    let kv_lvl3 = [TlvAttrRef::new(
        k_nested as u64,
        AnyValueRef::String("deep"),
    )];
    let kv_lvl2 = [
        TlvAttrRef::new(k_bytes as u64, AnyValueRef::String("🚀🎉🔥extra")),
        TlvAttrRef::new(k_nested as u64, AnyValueRef::KvList(&kv_lvl3)),
    ];
    let kv_lvl1 = [TlvAttrRef::new(
        k_nested as u64,
        AnyValueRef::KvList(&kv_lvl2),
    )];
    let n_kv = {
        let mut w = SliceWriter::new(&mut tlv_buf);
        encode_any_value_ref(&mut w, &AnyValueRef::KvList(&kv_lvl1)).unwrap();
        w.pos()
    };
    let kv_val = CompactAnyValue::from_tlv_view_with_limits(
        &decode_any_value(&mut SliceReader::new(&tlv_buf[..n_kv])).unwrap(),
        dict,
        AttributeValueLimits {
            max_len: Some(3),
            max_depth: 2,
            oversized_bytes_policy: OversizedBytesPolicy::Redact,
        },
    );
    match kv_val {
        CompactAnyValue::KvList(l1) => {
            assert_eq!(l1.len(), 1);
            match &l1[0].value {
                CompactAnyValue::KvList(l2) => {
                    assert_eq!(l2.len(), 2);
                    assert_eq!(l2[0].value, CompactAnyValue::String("🚀🎉🔥".into()));
                    assert_eq!(l2[1].value, CompactAnyValue::Empty);
                }
                other => panic!("expected level-2 KvList, got {other:?}"),
            }
        }
        other => panic!("expected level-1 KvList, got {other:?}"),
    }

    // Default depth 64:
    // - 64 nested arrays (depths 1..=64) are fully preserved
    // - 65th nested array (depth 65 > 64) is replaced with Empty
    let mut deep64_owned = OwnedAnyValue::Array(vec![]);
    for _ in 0..63 {
        deep64_owned = OwnedAnyValue::Array(vec![deep64_owned]);
    }
    let mut deep64_bytes = Vec::new();
    encode_owned_any_value(&mut deep64_bytes, &deep64_owned).unwrap();
    let deep64_view = decode_any_value(&mut SliceReader::new(&deep64_bytes)).unwrap();
    let mut preserved = CompactAnyValue::from_tlv_view_with_limits(
        &deep64_view,
        dict,
        AttributeValueLimits::default(),
    );
    let mut preserved_depth = 0usize;
    while let CompactAnyValue::Array(mut items) = preserved {
        preserved_depth += 1;
        if items.is_empty() {
            break;
        }
        preserved = items.pop().unwrap();
    }
    assert_eq!(
        preserved_depth, DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT,
        "all 64 nested levels must be preserved under default limit 64"
    );

    // Depth limit 0 replaces top-level Array (depth 1 > 0) with Empty
    let zero_depth_val = CompactAnyValue::from_tlv_view_with_limits(
        &deep64_view,
        dict,
        AttributeValueLimits {
            max_depth: 0,
            ..AttributeValueLimits::default()
        },
    );
    assert_eq!(zero_depth_val, CompactAnyValue::Empty);

    // Depth limit 63 on 64-level nested Array preserves 63 levels and replaces 64th (> 63) with Empty
    let mut deep_compact = CompactAnyValue::from_tlv_view_with_limits(
        &deep64_view,
        dict,
        AttributeValueLimits {
            max_depth: DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT - 1,
            ..AttributeValueLimits::default()
        },
    );
    let mut observed_depth = 0usize;
    while let CompactAnyValue::Array(mut items) = deep_compact {
        observed_depth += 1;
        assert_eq!(items.len(), 1);
        deep_compact = items.pop().unwrap();
    }
    assert_eq!(
        observed_depth,
        DEFAULT_ATTRIBUTE_VALUE_DEPTH_LIMIT - 1,
        "must preserve exactly max_depth levels of nesting"
    );
    assert_eq!(
        deep_compact,
        CompactAnyValue::Empty,
        "container at depth > max_depth must be replaced with Empty"
    );

    // 4. Oversized AnyValue::Bytes: `redact` (default) vs `truncate` + LogRecord.body & Resource untouched!
    let blob = [0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04];
    let log_attrs = [
        TlvAttrRef::new(k_bytes as u64, AnyValueRef::Bytes(&blob)),
        TlvAttrRef::new(k_nested as u64, AnyValueRef::Bytes(&blob[..4])),
    ];
    let mut log_buf = [0u8; 512];
    let log_len = encode_log_event(
        &mut log_buf,
        &LogEventWrite {
            scope_ref,
            time_unix_nano: 100,
            observed_time_unix_nano: Some(100),
            severity_number: 9,
            severity_text: Some("INFO"),
            event_name_ref: None,
            dropped_attributes_count: None,
            span_context: None,
            // Body exceeds attribute_value_length_limit (4) — MUST NOT be truncated or redacted!
            body: Some(AnyValueRef::Bytes(&blob)),
            attrs: &log_attrs,
        },
    )
    .unwrap();

    // Redact mode (default): oversized bytes -> Empty + warning emitted once per record
    let redact_cfg = parse_config_str(
        r#"
file_format: "1.0"
attribute_limits:
  attribute_value_length_limit: 4
"#,
    )
    .unwrap();
    let mut logs_redact = EventCollector::with_policies(
        64,
        16,
        redact_cfg.log_limits,
        Arc::clone(&redact_cfg.logger_configurator),
        Default::default(),
        Arc::clone(&redact_cfg.resource_merger),
    );
    let (_, warn_msg) = capture_tracing_warnings(|| {
        logs_redact.record_log_view(&decode_log_event(&log_buf[..log_len]).unwrap(), dict);
    });
    assert!(
        warn_msg.contains("oversized_bytes_policy=redact"),
        "expected redaction warning, got: {warn_msg}"
    );
    let batch_r = logs_redact.take_batch_otlp(dict).unwrap();
    // Resource attribute untouched!
    assert_eq!(
        batch_r.resource_logs[0]
            .resource
            .as_ref()
            .unwrap()
            .attributes[0]
            .value
            .as_ref()
            .unwrap()
            .value,
        Some(
            opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                "very_long_resource_attribute_untouched".into()
            )
        )
    );
    let rec_r = &batch_r.resource_logs[0].scope_logs[0].log_records[0];
    // LogRecord.body untouched!
    assert_eq!(
        rec_r.body.as_ref().unwrap().value,
        Some(opentelemetry_proto::tonic::common::v1::any_value::Value::BytesValue(blob.to_vec()))
    );
    // Oversized bytes attribute -> Empty (value: None)
    assert_eq!(rec_r.attributes[0].value.as_ref().unwrap().value, None);
    // Exact-limit (4 bytes) bytes attribute -> preserved!
    assert_eq!(
        rec_r.attributes[1].value.as_ref().unwrap().value,
        Some(
            opentelemetry_proto::tonic::common::v1::any_value::Value::BytesValue(
                blob[..4].to_vec()
            )
        )
    );

    // Truncate mode: oversized bytes -> truncated to 4 bytes, NO redaction warning!
    let mut logs_trunc = EventCollector::with_policies(
        64,
        16,
        trunc_cfg.log_limits,
        Arc::clone(&trunc_cfg.logger_configurator),
        Default::default(),
        Arc::clone(&trunc_cfg.resource_merger),
    );
    let (_, trunc_warn) = capture_tracing_warnings(|| {
        logs_trunc.record_log_view(&decode_log_event(&log_buf[..log_len]).unwrap(), dict);
    });
    assert!(
        !trunc_warn.contains("oversized_bytes_policy=redact"),
        "truncate mode must not emit redaction warning, got: {trunc_warn}"
    );
    let batch_t = logs_trunc.take_batch_otlp(dict).unwrap();
    let rec_t = &batch_t.resource_logs[0].scope_logs[0].log_records[0];
    assert_eq!(
        rec_t.attributes[0].value.as_ref().unwrap().value,
        Some(
            opentelemetry_proto::tonic::common::v1::any_value::Value::BytesValue(
                blob[..4].to_vec()
            )
        )
    );
}
