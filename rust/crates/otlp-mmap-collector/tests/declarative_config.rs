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

    let custom_env = env_map(&[
        ("OTLP_MMAP_DIR", "/otlp/pods"),
        ("OTLP_MMAP_WATCH_SUBDIRS", "true"),
        ("OTLP_MMAP_EXPORT_PROTOCOL", "otap"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://gateway:4317"),
        ("OTLP_MMAP_METRIC_INTERVAL_MS", "5000"),
        ("OTLP_MMAP_EXPORT_BACKPRESSURE", "block"),
        ("OTLP_MMAP_PRIORITY_SIGNALS", "metrics,logs"),
        ("OTLP_MMAP_EXPORT_CONCURRENCY", "4"),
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
