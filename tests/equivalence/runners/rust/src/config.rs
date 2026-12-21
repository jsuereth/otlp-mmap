//! Minimal OpenTelemetry Declarative Configuration (`file_format: "1.0"`) parser
//! for Reference Mode in the Rust differential equivalence runner.

use anyhow::{Context, Result};
use opentelemetry::logs::Severity;
use opentelemetry::{Array, KeyValue, StringValue, Value};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Default, Deserialize)]
pub struct Document {
    #[serde(default)]
    pub disabled: Option<bool>,
    #[serde(default)]
    pub resource: Option<ResourceCfg>,
    #[serde(default)]
    pub attribute_limits: Option<AttributeLimitsCfg>,
    #[serde(default)]
    pub tracer_provider: Option<TracerProviderCfg>,
    #[serde(default)]
    pub meter_provider: Option<MeterProviderCfg>,
    #[serde(default)]
    pub logger_provider: Option<LoggerProviderCfg>,
    #[serde(default)]
    pub distribution: Option<DistributionCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct DistributionCfg {
    #[serde(default)]
    pub otlp_mmap: Option<OtlpMmapDistCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct OtlpMmapDistCfg {
    #[serde(default)]
    pub resource_merge_mode: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ResourceCfg {
    #[serde(default)]
    pub schema_url: Option<String>,
    #[serde(default)]
    pub attributes: Vec<ResourceAttrCfg>,
    #[serde(default)]
    pub attributes_list: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ResourceAttrCfg {
    pub name: String,
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    #[serde(rename = "type", default)]
    pub attr_type: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct AttributeLimitsCfg {
    #[serde(default)]
    pub attribute_count_limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
pub struct TracerProviderCfg {
    #[serde(default)]
    pub limits: Option<SpanLimitsCfg>,
    #[serde(default)]
    pub sampler: Option<SamplerUnionCfg>,
    #[serde(default)]
    pub processors: Vec<ProcessorUnionCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct SpanLimitsCfg {
    #[serde(default)]
    pub attribute_count_limit: Option<usize>,
    #[serde(default)]
    pub event_count_limit: Option<usize>,
    #[serde(default)]
    pub link_count_limit: Option<usize>,
    #[serde(default)]
    pub event_attribute_count_limit: Option<usize>,
    #[serde(default)]
    pub link_attribute_count_limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
pub struct SamplerUnionCfg {
    #[serde(default)]
    pub always_on: Option<serde_json::Value>,
    #[serde(default)]
    pub always_off: Option<serde_json::Value>,
    #[serde(default)]
    pub trace_id_ratio_based: Option<TraceIdRatioCfg>,
    #[serde(default)]
    pub parent_based: Option<Box<ParentBasedCfg>>,
}

#[derive(Debug, Default, Deserialize)]
pub struct TraceIdRatioCfg {
    #[serde(default)]
    pub ratio: Option<f64>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ParentBasedCfg {
    #[serde(default)]
    pub root: Option<SamplerUnionCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ProcessorUnionCfg {
    #[serde(default)]
    pub batch: Option<BatchProcessorCfg>,
    #[serde(default)]
    pub simple: Option<serde_json::Value>,
}

#[derive(Debug, Default, Deserialize)]
pub struct BatchProcessorCfg {
    #[serde(default)]
    pub schedule_delay: Option<u64>,
    #[serde(default)]
    pub max_queue_size: Option<usize>,
    #[serde(default)]
    pub max_export_batch_size: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
pub struct MeterProviderCfg {
    #[serde(default)]
    pub readers: Vec<MetricReaderCfg>,
    #[serde(default)]
    pub views: Vec<ViewCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct MetricReaderCfg {
    #[serde(default)]
    pub periodic: Option<PeriodicReaderCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct PeriodicReaderCfg {
    #[serde(default)]
    pub exporter: Option<ExporterUnionCfg>,
    #[serde(default)]
    pub cardinality_limits: Option<CardinalityLimitCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ExporterUnionCfg {
    #[serde(default)]
    pub otlp_grpc: Option<OtlpGrpcExporterCfg>,
    #[serde(default)]
    pub otap_grpc: Option<OtlpGrpcExporterCfg>,
}

#[derive(Debug, Default, Deserialize)]
pub struct OtlpGrpcExporterCfg {
    #[serde(default)]
    pub temporality_preference: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct CardinalityLimitCfg {
    #[serde(default)]
    pub default: Option<usize>,
    #[serde(default)]
    pub counter: Option<usize>,
    #[serde(default)]
    pub up_down_counter: Option<usize>,
    #[serde(default)]
    pub histogram: Option<usize>,
    #[serde(default)]
    pub gauge: Option<usize>,
    #[serde(default)]
    pub observable_counter: Option<usize>,
    #[serde(default)]
    pub observable_up_down_counter: Option<usize>,
    #[serde(default)]
    pub observable_gauge: Option<usize>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ViewCfg {
    #[serde(default)]
    pub selector: ViewSelectorCfg,
    #[serde(default)]
    pub stream: ViewStreamCfg,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ViewSelectorCfg {
    #[serde(default)]
    pub instrument_name: Option<String>,
    #[serde(default)]
    pub instrument_type: Option<String>,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub meter_name: Option<String>,
    #[serde(default)]
    pub meter_version: Option<String>,
    #[serde(default)]
    pub meter_schema_url: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ViewStreamCfg {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub attribute_keys: Option<AttributeKeysCfg>,
    #[serde(default)]
    pub aggregation: Option<ViewAggregationCfg>,
    #[serde(default)]
    pub aggregation_cardinality_limit: Option<usize>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct AttributeKeysCfg {
    #[serde(default)]
    pub included: Vec<String>,
    #[serde(default)]
    pub excluded: Vec<String>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ViewAggregationCfg {
    #[serde(default)]
    pub drop: Option<serde_json::Value>,
    #[serde(default)]
    pub sum: Option<serde_json::Value>,
    #[serde(default)]
    pub last_value: Option<serde_json::Value>,
    #[serde(default)]
    pub explicit_bucket_histogram: Option<ExplicitHistCfg>,
    #[serde(default)]
    pub base2_exponential_bucket_histogram: Option<ExponentialHistCfg>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ExplicitHistCfg {
    #[serde(default)]
    pub boundaries: Option<Vec<f64>>,
    #[serde(default)]
    pub record_min_max: Option<bool>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ExponentialHistCfg {
    #[serde(default)]
    pub max_size: Option<u32>,
    #[serde(default)]
    pub max_scale: Option<i8>,
    #[serde(default)]
    pub record_min_max: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
pub struct LoggerProviderCfg {
    #[serde(default)]
    pub logger_configurator: Option<LoggerConfiguratorCfg>,
    #[serde(rename = "logger_configurator/development", default)]
    pub logger_configurator_dev: Option<LoggerConfiguratorCfg>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct LoggerConfiguratorCfg {
    #[serde(default)]
    pub default_config: Option<LoggerRuleCfg>,
    #[serde(default)]
    pub loggers: Vec<NamedLoggerRuleCfg>,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct NamedLoggerRuleCfg {
    pub name: String,
    #[serde(default)]
    pub config: LoggerRuleCfg,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct LoggerRuleCfg {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub minimum_severity: Option<String>,
    #[serde(default)]
    pub trace_based: Option<bool>,
}

/// Loads an OTel 1.0 YAML config file with single-pass `${ENV:-default}` & `$$` substitution.
pub fn load_file(path: &Path) -> Result<Document> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config '{}'", path.display()))?;
    let expanded = expand_env_vars(&raw);
    let doc: Document = serde_saphyr::from_str(&expanded)
        .with_context(|| format!("failed to parse YAML config '{}'", path.display()))?;
    Ok(doc)
}

/// Single-pass OTel Declarative Configuration env substitution:
/// - `$$` -> literal `$`
/// - `${VAR}` / `${env:VAR}` / `${VAR:-default}`
/// - Never re-expands substituted values (prevents double-substitution).
pub fn expand_env_vars(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                out.push('$');
                i += 2;
                continue;
            }
            if i + 1 < bytes.len()
                && bytes[i + 1] == b'{'
                && let Some(rel_end) = input[i + 2..].find('}')
            {
                let expr = &input[i + 2..i + 2 + rel_end];
                let (var_part, default_part) = match expr.split_once(":-") {
                    Some((v, d)) => (v, Some(d)),
                    None => (expr, None),
                };
                let var_name = var_part.strip_prefix("env:").unwrap_or(var_part);
                let replacement = match std::env::var(var_name) {
                    Ok(val) if !val.is_empty() => val,
                    _ => default_part.unwrap_or("").to_owned(),
                };
                let in_quotes = i > 0 && (bytes[i - 1] == b'"' || bytes[i - 1] == b'\'');
                if !in_quotes && replacement.contains("${") {
                    out.push('"');
                    out.push_str(&replacement.replace('"', "\\\""));
                    out.push('"');
                } else {
                    out.push_str(&replacement);
                }
                i = i + 2 + rel_end + 1;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

impl ResourceCfg {
    pub fn parse_attributes(&self) -> Vec<KeyValue> {
        let mut by_key: Vec<(String, KeyValue)> = Vec::new();
        let mut set_kv = |kv: KeyValue| {
            let k = kv.key.as_str().to_owned();
            if let Some(pos) = by_key.iter().position(|(ek, _)| ek == &k) {
                by_key[pos].1 = kv;
            } else {
                by_key.push((k, kv));
            }
        };

        // Parse attributes_list first (attributes takes precedence).
        if let Some(list) = &self.attributes_list {
            for part in list.split(',') {
                let part = part.trim();
                if part.is_empty() {
                    continue;
                }
                if let Some((k, v)) = part.split_once('=') {
                    let key = k.trim();
                    let val = percent_decode(v.trim());
                    if !key.is_empty() {
                        set_kv(KeyValue::new(key.to_owned(), val));
                    }
                }
            }
        }

        for attr in &self.attributes {
            if let Some(val) = coerce_resource_attr(&attr.value, attr.attr_type.as_deref()) {
                set_kv(KeyValue::new(attr.name.clone(), val));
            }
        }

        by_key.into_iter().map(|(_, kv)| kv).collect()
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn coerce_resource_attr(val: &Option<serde_json::Value>, typ: Option<&str>) -> Option<Value> {
    let v = val.as_ref()?;
    match typ.map(|s| s.to_ascii_lowercase()).as_deref() {
        Some("string") => Some(Value::String(json_scalar_to_string(v).into())),
        Some("bool") => {
            if let Some(b) = v.as_bool() {
                Some(Value::Bool(b))
            } else if let Some(s) = v.as_str() {
                s.parse::<bool>().ok().map(Value::Bool)
            } else {
                None
            }
        }
        Some("int") => {
            if let Some(i) = v.as_i64() {
                Some(Value::I64(i))
            } else if let Some(s) = v.as_str() {
                s.parse::<i64>().ok().map(Value::I64)
            } else {
                None
            }
        }
        Some("double") => {
            if let Some(d) = v.as_f64() {
                Some(Value::F64(d))
            } else if let Some(s) = v.as_str() {
                s.parse::<f64>().ok().map(Value::F64)
            } else {
                None
            }
        }
        Some("string_array") => v.as_array().map(|arr| {
            Value::Array(Array::String(
                arr.iter()
                    .map(|x| StringValue::from(json_scalar_to_string(x)))
                    .collect(),
            ))
        }),
        Some("bool_array") => v.as_array().map(|arr| {
            Value::Array(Array::Bool(
                arr.iter().filter_map(serde_json::Value::as_bool).collect(),
            ))
        }),
        Some("int_array") => v.as_array().map(|arr| {
            Value::Array(Array::I64(
                arr.iter().filter_map(serde_json::Value::as_i64).collect(),
            ))
        }),
        Some("double_array") => v.as_array().map(|arr| {
            Value::Array(Array::F64(
                arr.iter().filter_map(serde_json::Value::as_f64).collect(),
            ))
        }),
        _ => match v {
            serde_json::Value::String(s) => Some(Value::String(s.clone().into())),
            serde_json::Value::Bool(b) => Some(Value::Bool(*b)),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Some(Value::I64(i))
                } else {
                    n.as_f64().map(Value::F64)
                }
            }
            _ => None,
        },
    }
}

fn json_scalar_to_string(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Glob matching supporting `*` (0+ chars) and `?` (1 char).
pub fn match_glob(pattern: &str, text: &str, case_insensitive: bool) -> bool {
    let p_chars: Vec<char> = if case_insensitive {
        pattern.to_ascii_lowercase().chars().collect()
    } else {
        pattern.chars().collect()
    };
    let t_chars: Vec<char> = if case_insensitive {
        text.to_ascii_lowercase().chars().collect()
    } else {
        text.chars().collect()
    };
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t_chars.len() {
        if pi < p_chars.len() && (p_chars[pi] == '?' || p_chars[pi] == t_chars[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p_chars.len() && p_chars[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p_chars.len() && p_chars[pi] == '*' {
        pi += 1;
    }
    pi == p_chars.len()
}

pub fn parse_severity(s: &str) -> Option<Severity> {
    match s.trim().to_ascii_lowercase().as_str() {
        "trace" => Some(Severity::Trace),
        "trace2" => Some(Severity::Trace2),
        "trace3" => Some(Severity::Trace3),
        "trace4" => Some(Severity::Trace4),
        "debug" => Some(Severity::Debug),
        "debug2" => Some(Severity::Debug2),
        "debug3" => Some(Severity::Debug3),
        "debug4" => Some(Severity::Debug4),
        "info" => Some(Severity::Info),
        "info2" => Some(Severity::Info2),
        "info3" => Some(Severity::Info3),
        "info4" => Some(Severity::Info4),
        "warn" | "warning" => Some(Severity::Warn),
        "warn2" => Some(Severity::Warn2),
        "warn3" => Some(Severity::Warn3),
        "warn4" => Some(Severity::Warn4),
        "error" => Some(Severity::Error),
        "error2" => Some(Severity::Error2),
        "error3" => Some(Severity::Error3),
        "error4" => Some(Severity::Error4),
        "fatal" => Some(Severity::Fatal),
        "fatal2" => Some(Severity::Fatal2),
        "fatal3" => Some(Severity::Fatal3),
        "fatal4" => Some(Severity::Fatal4),
        _ => None,
    }
}
