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

    // 3. Noisy scope WARN with sampled trace + 3 attrs + multibyte UTF-8 -> kept, truncated cleanly!
    let attrs = [
        TlvAttrRef::new(k1 as u64, AnyValueRef::String("héllo_world")), // "héllo" is 6 bytes -> truncates to "héll" (5 bytes? 'h'=1,'é'=2,'l'=1,'l'=1 = 5 bytes!)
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
    assert_eq!(s, "héll");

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
