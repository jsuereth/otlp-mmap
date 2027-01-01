#![deny(unsafe_code)]

//! Structural semantic OTLP comparator and normative OpenTelemetry specification assertions.

use crate::capture::CapturedTelemetry;
use crate::normalize::{
    NormalizedAnyValue, NormalizedAttr, NormalizedExemplar, NormalizedExpHistogramDataPoint,
    NormalizedHistogramDataPoint, NormalizedLogRecord, NormalizedMetric, NormalizedMetricData,
    NormalizedNumber, NormalizedNumberDataPoint, NormalizedResource, NormalizedResourceLogs,
    NormalizedResourceMetrics, NormalizedResourceSpans, NormalizedScope, NormalizedSpan,
    NormalizedSummaryDataPoint, NormalizedTelemetry, TimestampRepr, normalize,
};
use crate::scenarios::ScenarioDef;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fmt;

/// Relative / absolute tolerance for floating-point comparisons.
pub const FLOAT_TOLERANCE: f64 = 1e-9;

/// Classification of an equivalence discrepancy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffCategory {
    MissingInCandidate,
    ExtraInCandidate,
    ValueMismatch,
    TypeMismatch,
    CountMismatch,
    TemporalityMismatch,
    ExemplarMismatch,
    TimestampInvariant,
    NormativeViolation,
    RuntimeError,
}

impl fmt::Display for DiffCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::MissingInCandidate => "missing_in_candidate",
            Self::ExtraInCandidate => "extra_in_candidate",
            Self::ValueMismatch => "value_mismatch",
            Self::TypeMismatch => "type_mismatch",
            Self::CountMismatch => "count_mismatch",
            Self::TemporalityMismatch => "temporality_mismatch",
            Self::ExemplarMismatch => "exemplar_mismatch",
            Self::TimestampInvariant => "timestamp_invariant",
            Self::NormativeViolation => "normative_violation",
            Self::RuntimeError => "runtime_error",
        };
        f.write_str(label)
    }
}

/// Single structured discrepancy discovered between Baseline A and Candidate B (or normative spec).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffItem {
    pub path: String,
    pub category: DiffCategory,
    pub baseline: String,
    pub candidate: String,
    pub note: String,
}

/// Output of normalizing and comparing one scenario.
#[derive(Debug, Clone)]
pub struct ComparisonOutput {
    pub normalized_baseline: Option<NormalizedTelemetry>,
    pub normalized_candidate: NormalizedTelemetry,
    pub diffs: Vec<DiffItem>,
}

/// Normalizes captures, runs differential comparison (when Baseline A is present), and
/// enforces scenario-specific normative OpenTelemetry specification assertions on Candidate B.
pub fn compare_scenario(
    scenario: &ScenarioDef,
    baseline: Option<&CapturedTelemetry>,
    candidate: &CapturedTelemetry,
) -> ComparisonOutput {
    compare_scenario_with_language(scenario, None, baseline, candidate)
}

/// Normalizes captures, runs differential comparison (when Baseline A is present), and
/// enforces scenario-specific normative OpenTelemetry specification assertions (including
/// expected `telemetry.sdk.language` when provided) on Candidate B.
pub fn compare_scenario_with_language(
    scenario: &ScenarioDef,
    language: Option<&str>,
    baseline: Option<&CapturedTelemetry>,
    candidate: &CapturedTelemetry,
) -> ComparisonOutput {
    let norm_baseline = baseline.map(|b| normalize(b, scenario.multi_cycle));
    let norm_candidate = normalize(candidate, scenario.multi_cycle);
    let mut diffs = Vec::new();

    if let Some(ref base) = norm_baseline {
        compare_traces(scenario, &base.traces, &norm_candidate.traces, &mut diffs);
        if scenario.multi_cycle {
            compare_metric_cycles(
                scenario,
                &base.metric_cycles,
                &norm_candidate.metric_cycles,
                &mut diffs,
            );
        } else {
            compare_metrics_at(
                scenario,
                "metrics",
                &base.metrics,
                &norm_candidate.metrics,
                &mut diffs,
            );
        }
        compare_logs(&base.logs, &norm_candidate.logs, &mut diffs);
    }

    run_normative_assertions(scenario, language, &norm_candidate, &mut diffs);

    ComparisonOutput {
        normalized_baseline: norm_baseline,
        normalized_candidate: norm_candidate,
        diffs,
    }
}

// ---------------------------------------------------------------------------
// Numeric / Value Helpers
// ---------------------------------------------------------------------------

pub fn approx_eq(a: f64, b: f64) -> bool {
    if a.is_nan() || b.is_nan() {
        return false;
    }
    if a.is_infinite() || b.is_infinite() {
        return a == b;
    }
    let scale = a.abs().max(b.abs());
    (a - b).abs() <= FLOAT_TOLERANCE.max(FLOAT_TOLERANCE * scale)
}

fn any_value_eq(a: &NormalizedAnyValue, b: &NormalizedAnyValue) -> bool {
    match (a, b) {
        (NormalizedAnyValue::String(x), NormalizedAnyValue::String(y)) => x == y,
        (NormalizedAnyValue::Bool(x), NormalizedAnyValue::Bool(y)) => x == y,
        (NormalizedAnyValue::Int(x), NormalizedAnyValue::Int(y)) => x == y,
        (NormalizedAnyValue::Double(x), NormalizedAnyValue::Double(y)) => approx_eq(*x, *y),
        (NormalizedAnyValue::Bytes(x), NormalizedAnyValue::Bytes(y)) => x == y,
        (NormalizedAnyValue::Empty, NormalizedAnyValue::Empty) => true,
        (NormalizedAnyValue::Array(xs), NormalizedAnyValue::Array(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys.iter()).all(|(x, y)| any_value_eq(x, y))
        }
        (NormalizedAnyValue::KvList(xs), NormalizedAnyValue::KvList(ys)) => {
            xs.len() == ys.len()
                && xs
                    .iter()
                    .zip(ys.iter())
                    .all(|(x, y)| x.key == y.key && any_value_eq(&x.value, &y.value))
        }
        _ => false,
    }
}

fn number_eq(a: &NormalizedNumber, b: &NormalizedNumber) -> bool {
    match (a, b) {
        (NormalizedNumber::Int(x), NormalizedNumber::Int(y)) => x == y,
        (NormalizedNumber::Double(x), NormalizedNumber::Double(y)) => approx_eq(*x, *y),
        (NormalizedNumber::None, NormalizedNumber::None) => true,
        _ => false,
    }
}

fn opt_f64_eq(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => approx_eq(x, y),
        _ => false,
    }
}

fn format_attrs(attrs: &[NormalizedAttr]) -> String {
    serde_json::to_string(attrs).unwrap_or_default()
}

fn compare_attrs(
    path: &str,
    base: &[NormalizedAttr],
    cand: &[NormalizedAttr],
    diffs: &mut Vec<DiffItem>,
) {
    let b_map: BTreeMap<&str, &NormalizedAnyValue> =
        base.iter().map(|a| (a.key.as_str(), &a.value)).collect();
    let c_map: BTreeMap<&str, &NormalizedAnyValue> =
        cand.iter().map(|a| (a.key.as_str(), &a.value)).collect();

    for (k, bv) in &b_map {
        match c_map.get(k) {
            None => diffs.push(DiffItem {
                path: format!("{path}.attributes[{k}]"),
                category: DiffCategory::MissingInCandidate,
                baseline: serde_json::to_string(bv).unwrap_or_default(),
                candidate: "<missing>".to_owned(),
                note: format!("attribute '{k}' present in baseline but missing in candidate"),
            }),
            Some(cv) => {
                if !any_value_eq(bv, cv) {
                    let cat = if std::mem::discriminant(*bv) != std::mem::discriminant(*cv) {
                        DiffCategory::TypeMismatch
                    } else {
                        DiffCategory::ValueMismatch
                    };
                    diffs.push(DiffItem {
                        path: format!("{path}.attributes[{k}]"),
                        category: cat,
                        baseline: serde_json::to_string(bv).unwrap_or_default(),
                        candidate: serde_json::to_string(cv).unwrap_or_default(),
                        note: format!("attribute '{k}' differs between baseline and candidate"),
                    });
                }
            }
        }
    }
    for (k, cv) in &c_map {
        if !b_map.contains_key(k) {
            diffs.push(DiffItem {
                path: format!("{path}.attributes[{k}]"),
                category: DiffCategory::ExtraInCandidate,
                baseline: "<missing>".to_owned(),
                candidate: serde_json::to_string(cv).unwrap_or_default(),
                note: format!("unexpected attribute '{k}' present in candidate"),
            });
        }
    }
}

fn compare_resource(
    path: &str,
    base: &NormalizedResource,
    cand: &NormalizedResource,
    diffs: &mut Vec<DiffItem>,
) {
    if base.schema_url != cand.schema_url {
        diffs.push(DiffItem {
            path: format!("{path}.schema_url"),
            category: DiffCategory::ValueMismatch,
            baseline: base.schema_url.clone(),
            candidate: cand.schema_url.clone(),
            note: "resource schema_url mismatch".to_owned(),
        });
    }
    compare_attrs(path, &base.attributes, &cand.attributes, diffs);
    if base.entity_refs != cand.entity_refs {
        diffs.push(DiffItem {
            path: format!("{path}.entity_refs"),
            category: DiffCategory::ValueMismatch,
            baseline: serde_json::to_string(&base.entity_refs).unwrap_or_default(),
            candidate: serde_json::to_string(&cand.entity_refs).unwrap_or_default(),
            note: "resource entity_refs mismatch".to_owned(),
        });
    }
}

fn compare_scope(
    path: &str,
    base: &NormalizedScope,
    cand: &NormalizedScope,
    diffs: &mut Vec<DiffItem>,
) {
    if base.name != cand.name {
        diffs.push(DiffItem {
            path: format!("{path}.name"),
            category: DiffCategory::ValueMismatch,
            baseline: base.name.clone(),
            candidate: cand.name.clone(),
            note: "scope name mismatch".to_owned(),
        });
    }
    if base.version != cand.version {
        diffs.push(DiffItem {
            path: format!("{path}.version"),
            category: DiffCategory::ValueMismatch,
            baseline: base.version.clone(),
            candidate: cand.version.clone(),
            note: "scope version mismatch".to_owned(),
        });
    }
    if base.schema_url != cand.schema_url {
        diffs.push(DiffItem {
            path: format!("{path}.schema_url"),
            category: DiffCategory::ValueMismatch,
            baseline: base.schema_url.clone(),
            candidate: cand.schema_url.clone(),
            note: "scope schema_url mismatch".to_owned(),
        });
    }
    compare_attrs(path, &base.attributes, &cand.attributes, diffs);
}

fn compare_timestamps(
    path: &str,
    base: TimestampRepr,
    cand: TimestampRepr,
    diffs: &mut Vec<DiffItem>,
) {
    if base != cand {
        diffs.push(DiffItem {
            path: path.to_owned(),
            category: DiffCategory::TimestampInvariant,
            baseline: format!("{base:?}"),
            candidate: format!("{cand:?}"),
            note: "timestamp representation mismatch".to_owned(),
        });
    }
}

// ---------------------------------------------------------------------------
// Traces Comparison
// ---------------------------------------------------------------------------

fn compare_traces(
    _scenario: &ScenarioDef,
    base: &[NormalizedResourceSpans],
    cand: &[NormalizedResourceSpans],
    diffs: &mut Vec<DiffItem>,
) {
    if base.len() != cand.len() {
        diffs.push(DiffItem {
            path: "traces.resource_spans".to_owned(),
            category: DiffCategory::CountMismatch,
            baseline: base.len().to_string(),
            candidate: cand.len().to_string(),
            note: "number of distinct ResourceSpans differs".to_owned(),
        });
    }
    for (ri, (brs, crs)) in base.iter().zip(cand.iter()).enumerate() {
        let rpath = format!("traces[{ri}]");
        compare_resource(
            &format!("{rpath}.resource"),
            &brs.resource,
            &crs.resource,
            diffs,
        );

        let b_scopes: BTreeMap<(&str, &str, &str), _> = brs
            .scope_spans
            .iter()
            .map(|ss| {
                (
                    (
                        ss.scope.name.as_str(),
                        ss.scope.version.as_str(),
                        ss.scope.schema_url.as_str(),
                    ),
                    ss,
                )
            })
            .collect();
        let c_scopes: BTreeMap<(&str, &str, &str), _> = crs
            .scope_spans
            .iter()
            .map(|ss| {
                (
                    (
                        ss.scope.name.as_str(),
                        ss.scope.version.as_str(),
                        ss.scope.schema_url.as_str(),
                    ),
                    ss,
                )
            })
            .collect();

        for (skey, bss) in &b_scopes {
            let spath = format!("{rpath}.scope[{}@{}]", skey.0, skey.1);
            let Some(css) = c_scopes.get(skey) else {
                diffs.push(DiffItem {
                    path: spath,
                    category: DiffCategory::MissingInCandidate,
                    baseline: format!("{} spans", bss.spans.len()),
                    candidate: "<missing scope>".to_owned(),
                    note: "scope missing from candidate traces".to_owned(),
                });
                continue;
            };
            compare_scope(&spath, &bss.scope, &css.scope, diffs);
            if bss.spans.len() != css.spans.len() {
                diffs.push(DiffItem {
                    path: format!("{spath}.spans"),
                    category: DiffCategory::CountMismatch,
                    baseline: bss.spans.len().to_string(),
                    candidate: css.spans.len().to_string(),
                    note: "span count differs in scope".to_owned(),
                });
            }
            for (si, (bsp, csp)) in bss.spans.iter().zip(css.spans.iter()).enumerate() {
                compare_span(
                    &format!("{spath}.spans[{si}:{}]", bsp.name),
                    bsp,
                    csp,
                    diffs,
                );
            }
        }
        for (skey, css) in &c_scopes {
            if !b_scopes.contains_key(skey) {
                diffs.push(DiffItem {
                    path: format!("{rpath}.scope[{}@{}]", skey.0, skey.1),
                    category: DiffCategory::ExtraInCandidate,
                    baseline: "<missing scope>".to_owned(),
                    candidate: format!("{} spans", css.spans.len()),
                    note: "unexpected scope in candidate traces".to_owned(),
                });
            }
        }
    }
}

fn compare_span(
    path: &str,
    base: &NormalizedSpan,
    cand: &NormalizedSpan,
    diffs: &mut Vec<DiffItem>,
) {
    let check_eq = |field: &str, bv: &str, cv: &str, diffs: &mut Vec<DiffItem>| {
        if bv != cv {
            diffs.push(DiffItem {
                path: format!("{path}.{field}"),
                category: DiffCategory::ValueMismatch,
                baseline: bv.to_owned(),
                candidate: cv.to_owned(),
                note: format!("span field '{field}' mismatch"),
            });
        }
    };

    check_eq("name", &base.name, &cand.name, diffs);
    check_eq("kind", &base.kind, &cand.kind, diffs);
    check_eq("trace_id", &base.trace_id, &cand.trace_id, diffs);
    check_eq(
        "parent_span_id",
        &base.parent_span_id,
        &cand.parent_span_id,
        diffs,
    );
    check_eq("trace_state", &base.trace_state, &cand.trace_state, diffs);
    if base.flags != cand.flags {
        diffs.push(DiffItem {
            path: format!("{path}.flags"),
            category: DiffCategory::ValueMismatch,
            baseline: base.flags.to_string(),
            candidate: cand.flags.to_string(),
            note: "span flags mismatch".to_owned(),
        });
    }
    compare_timestamps(
        &format!("{path}.start_time"),
        base.start_time,
        cand.start_time,
        diffs,
    );
    compare_timestamps(
        &format!("{path}.end_time"),
        base.end_time,
        cand.end_time,
        diffs,
    );
    if cand.raw_start_time_unix_nano == 0
        || cand.raw_end_time_unix_nano < cand.raw_start_time_unix_nano
    {
        diffs.push(DiffItem {
            path: format!("{path}.timestamps"),
            category: DiffCategory::TimestampInvariant,
            baseline: "0 < start <= end".to_owned(),
            candidate: format!(
                "start={}, end={}",
                cand.raw_start_time_unix_nano, cand.raw_end_time_unix_nano
            ),
            note: "candidate span violates 0 < start_time <= end_time".to_owned(),
        });
    }
    compare_attrs(path, &base.attributes, &cand.attributes, diffs);
    if base.dropped_attributes_count != cand.dropped_attributes_count {
        diffs.push(DiffItem {
            path: format!("{path}.dropped_attributes_count"),
            category: DiffCategory::CountMismatch,
            baseline: base.dropped_attributes_count.to_string(),
            candidate: cand.dropped_attributes_count.to_string(),
            note: "dropped_attributes_count mismatch".to_owned(),
        });
    }
    if base.events.len() != cand.events.len() {
        diffs.push(DiffItem {
            path: format!("{path}.events"),
            category: DiffCategory::CountMismatch,
            baseline: base.events.len().to_string(),
            candidate: cand.events.len().to_string(),
            note: "span event count mismatch".to_owned(),
        });
    }
    for (ei, (bev, cev)) in base.events.iter().zip(cand.events.iter()).enumerate() {
        let epath = format!("{path}.events[{ei}]");
        if bev.name != cev.name {
            diffs.push(DiffItem {
                path: format!("{epath}.name"),
                category: DiffCategory::ValueMismatch,
                baseline: bev.name.clone(),
                candidate: cev.name.clone(),
                note: "event name mismatch".to_owned(),
            });
        }
        compare_timestamps(&format!("{epath}.time"), bev.time, cev.time, diffs);
        compare_attrs(&epath, &bev.attributes, &cev.attributes, diffs);
        if bev.dropped_attributes_count != cev.dropped_attributes_count {
            diffs.push(DiffItem {
                path: format!("{epath}.dropped_attributes_count"),
                category: DiffCategory::CountMismatch,
                baseline: bev.dropped_attributes_count.to_string(),
                candidate: cev.dropped_attributes_count.to_string(),
                note: "event dropped_attributes_count mismatch".to_owned(),
            });
        }
    }
    if base.dropped_events_count != cand.dropped_events_count {
        diffs.push(DiffItem {
            path: format!("{path}.dropped_events_count"),
            category: DiffCategory::CountMismatch,
            baseline: base.dropped_events_count.to_string(),
            candidate: cand.dropped_events_count.to_string(),
            note: "dropped_events_count mismatch".to_owned(),
        });
    }
    if base.links.len() != cand.links.len() {
        diffs.push(DiffItem {
            path: format!("{path}.links"),
            category: DiffCategory::CountMismatch,
            baseline: base.links.len().to_string(),
            candidate: cand.links.len().to_string(),
            note: "span link count mismatch".to_owned(),
        });
    }
    for (li, (blk, clk)) in base.links.iter().zip(cand.links.iter()).enumerate() {
        let lpath = format!("{path}.links[{li}]");
        if blk.trace_id != clk.trace_id {
            diffs.push(DiffItem {
                path: format!("{lpath}.trace_id"),
                category: DiffCategory::ValueMismatch,
                baseline: blk.trace_id.clone(),
                candidate: clk.trace_id.clone(),
                note: "link trace_id mismatch".to_owned(),
            });
        }
        if blk.span_id != clk.span_id {
            diffs.push(DiffItem {
                path: format!("{lpath}.span_id"),
                category: DiffCategory::ValueMismatch,
                baseline: blk.span_id.clone(),
                candidate: clk.span_id.clone(),
                note: "link span_id mismatch".to_owned(),
            });
        }
        if blk.trace_state != clk.trace_state {
            diffs.push(DiffItem {
                path: format!("{lpath}.trace_state"),
                category: DiffCategory::ValueMismatch,
                baseline: blk.trace_state.clone(),
                candidate: clk.trace_state.clone(),
                note: "link trace_state mismatch".to_owned(),
            });
        }
        compare_attrs(&lpath, &blk.attributes, &clk.attributes, diffs);
        if blk.dropped_attributes_count != clk.dropped_attributes_count {
            diffs.push(DiffItem {
                path: format!("{lpath}.dropped_attributes_count"),
                category: DiffCategory::CountMismatch,
                baseline: blk.dropped_attributes_count.to_string(),
                candidate: clk.dropped_attributes_count.to_string(),
                note: "link dropped_attributes_count mismatch".to_owned(),
            });
        }
    }
    if base.dropped_links_count != cand.dropped_links_count {
        diffs.push(DiffItem {
            path: format!("{path}.dropped_links_count"),
            category: DiffCategory::CountMismatch,
            baseline: base.dropped_links_count.to_string(),
            candidate: cand.dropped_links_count.to_string(),
            note: "dropped_links_count mismatch".to_owned(),
        });
    }
    check_eq("status.code", &base.status_code, &cand.status_code, diffs);
    check_eq(
        "status.message",
        &base.status_message,
        &cand.status_message,
        diffs,
    );
}

// ---------------------------------------------------------------------------
// Metrics Comparison & Multi-Cycle Alignment
// ---------------------------------------------------------------------------

fn metric_is_delta(m: &NormalizedMetric) -> bool {
    match &m.data {
        NormalizedMetricData::Sum {
            aggregation_temporality,
            ..
        }
        | NormalizedMetricData::Histogram {
            aggregation_temporality,
            ..
        }
        | NormalizedMetricData::ExponentialHistogram {
            aggregation_temporality,
            ..
        } => aggregation_temporality == "DELTA",
        NormalizedMetricData::Gauge { .. }
        | NormalizedMetricData::Summary { .. }
        | NormalizedMetricData::Empty => false,
    }
}

fn attrs_semantically_eq(a: &[NormalizedAttr], b: &[NormalizedAttr]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| x.key == y.key && any_value_eq(&x.value, &y.value))
}

fn resource_semantically_eq(a: &NormalizedResource, b: &NormalizedResource) -> bool {
    a.schema_url == b.schema_url
        && a.dropped_attributes_count == b.dropped_attributes_count
        && a.entity_refs == b.entity_refs
        && attrs_semantically_eq(&a.attributes, &b.attributes)
}

fn scope_semantically_eq(a: &NormalizedScope, b: &NormalizedScope) -> bool {
    a.name == b.name
        && a.version == b.version
        && a.schema_url == b.schema_url
        && a.dropped_attributes_count == b.dropped_attributes_count
        && attrs_semantically_eq(&a.attributes, &b.attributes)
}

fn exemplars_semantically_eq(a: &[NormalizedExemplar], b: &[NormalizedExemplar]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            x.trace_id == y.trace_id
                && x.span_id == y.span_id
                && number_eq(&x.value, &y.value)
                && attrs_semantically_eq(&x.filtered_attributes, &y.filtered_attributes)
        })
}

fn number_dps_semantically_eq(
    a: &[NormalizedNumberDataPoint],
    b: &[NormalizedNumberDataPoint],
) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            attrs_semantically_eq(&x.attributes, &y.attributes)
                && number_eq(&x.value, &y.value)
                && exemplars_semantically_eq(&x.exemplars, &y.exemplars)
        })
}

fn histogram_dps_semantically_eq(
    a: &[NormalizedHistogramDataPoint],
    b: &[NormalizedHistogramDataPoint],
) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            attrs_semantically_eq(&x.attributes, &y.attributes)
                && x.count == y.count
                && opt_f64_eq(x.sum, y.sum)
                && opt_f64_eq(x.min, y.min)
                && opt_f64_eq(x.max, y.max)
                && x.bucket_counts == y.bucket_counts
                && x.explicit_bounds.len() == y.explicit_bounds.len()
                && x.explicit_bounds
                    .iter()
                    .zip(y.explicit_bounds.iter())
                    .all(|(bx, by)| approx_eq(*bx, *by))
                && exemplars_semantically_eq(&x.exemplars, &y.exemplars)
        })
}

fn exp_histogram_dps_semantically_eq(
    a: &[NormalizedExpHistogramDataPoint],
    b: &[NormalizedExpHistogramDataPoint],
) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            attrs_semantically_eq(&x.attributes, &y.attributes)
                && x.count == y.count
                && opt_f64_eq(x.sum, y.sum)
                && opt_f64_eq(x.min, y.min)
                && opt_f64_eq(x.max, y.max)
                && x.scale == y.scale
                && x.zero_count == y.zero_count
                && approx_eq(x.zero_threshold, y.zero_threshold)
                && x.positive == y.positive
                && x.negative == y.negative
                && exemplars_semantically_eq(&x.exemplars, &y.exemplars)
        })
}

fn summary_dps_semantically_eq(
    a: &[NormalizedSummaryDataPoint],
    b: &[NormalizedSummaryDataPoint],
) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            attrs_semantically_eq(&x.attributes, &y.attributes)
                && x.count == y.count
                && approx_eq(x.sum, y.sum)
                && x.quantiles.len() == y.quantiles.len()
                && x.quantiles
                    .iter()
                    .zip(y.quantiles.iter())
                    .all(|((q1, v1), (q2, v2))| approx_eq(*q1, *q2) && approx_eq(*v1, *v2))
        })
}

fn metric_semantically_eq(a: &NormalizedMetric, b: &NormalizedMetric) -> bool {
    if a.name != b.name || a.description != b.description || a.unit != b.unit {
        return false;
    }
    match (&a.data, &b.data) {
        (
            NormalizedMetricData::Sum {
                aggregation_temporality: at,
                is_monotonic: am,
                data_points: adps,
            },
            NormalizedMetricData::Sum {
                aggregation_temporality: bt,
                is_monotonic: bm,
                data_points: bdps,
            },
        ) => at == bt && am == bm && number_dps_semantically_eq(adps, bdps),
        (
            NormalizedMetricData::Gauge { data_points: adps },
            NormalizedMetricData::Gauge { data_points: bdps },
        ) => number_dps_semantically_eq(adps, bdps),
        (
            NormalizedMetricData::Histogram {
                aggregation_temporality: at,
                data_points: adps,
            },
            NormalizedMetricData::Histogram {
                aggregation_temporality: bt,
                data_points: bdps,
            },
        ) => at == bt && histogram_dps_semantically_eq(adps, bdps),
        (
            NormalizedMetricData::ExponentialHistogram {
                aggregation_temporality: at,
                data_points: adps,
            },
            NormalizedMetricData::ExponentialHistogram {
                aggregation_temporality: bt,
                data_points: bdps,
            },
        ) => at == bt && exp_histogram_dps_semantically_eq(adps, bdps),
        (
            NormalizedMetricData::Summary { data_points: adps },
            NormalizedMetricData::Summary { data_points: bdps },
        ) => summary_dps_semantically_eq(adps, bdps),
        (NormalizedMetricData::Empty, NormalizedMetricData::Empty) => true,
        _ => false,
    }
}

/// Returns `true` iff `curr` is a pure non-DELTA carryover of `prev`:
/// - `curr` is non-empty and contains zero `DELTA` metrics, AND
/// - every `(Resource, Scope, Metric)` in `curr` exists in `prev` with semantically
///   identical metadata, data-point attributes, values, histogram stats/buckets, and exemplars
///   (ignoring dynamic wall-clock timestamps).
pub(crate) fn is_carryover_of(
    prev: &[NormalizedResourceMetrics],
    curr: &[NormalizedResourceMetrics],
) -> bool {
    if curr.is_empty() {
        return false;
    }
    let mut saw_metric = false;
    for crm in curr {
        let Some(prm) = prev
            .iter()
            .find(|p| resource_semantically_eq(&p.resource, &crm.resource))
        else {
            return false;
        };
        for csm in &crm.scope_metrics {
            let Some(psm) = prm
                .scope_metrics
                .iter()
                .find(|p| scope_semantically_eq(&p.scope, &csm.scope))
            else {
                return false;
            };
            for cm in &csm.metrics {
                saw_metric = true;
                if metric_is_delta(cm) {
                    return false;
                }
                let Some(pm) = psm.metrics.iter().find(|p| p.name == cm.name) else {
                    return false;
                };
                if !metric_semantically_eq(pm, cm) {
                    return false;
                }
            }
        }
    }
    saw_metric
}

/// Collapses consecutive non-DELTA carryover cycles (idle periodic cumulative re-exports and
/// trailing shutdown duplicates) while preserving every `DELTA` export and every changed state.
pub(crate) fn collapse_carryover_cycles(
    cycles: &[Vec<NormalizedResourceMetrics>],
) -> Vec<&Vec<NormalizedResourceMetrics>> {
    let Some(first) = cycles.first() else {
        return Vec::new();
    };
    let mut kept = vec![first];
    for curr in &cycles[1..] {
        if !is_carryover_of(kept[kept.len() - 1], curr) {
            kept.push(curr);
        }
    }
    kept
}

fn compare_metric_cycles(
    scenario: &ScenarioDef,
    base_cycles: &[Vec<NormalizedResourceMetrics>],
    cand_cycles: &[Vec<NormalizedResourceMetrics>],
    diffs: &mut Vec<DiffItem>,
) {
    let (b_aligned, c_aligned) = if scenario.id.eq_ignore_ascii_case("F4")
        && base_cycles.len() >= 2
        && cand_cycles.len() >= 2
    {
        (
            vec![&base_cycles[0], base_cycles.last().unwrap()],
            vec![&cand_cycles[0], cand_cycles.last().unwrap()],
        )
    } else {
        (
            collapse_carryover_cycles(base_cycles),
            collapse_carryover_cycles(cand_cycles),
        )
    };

    if b_aligned.len() != c_aligned.len() {
        diffs.push(DiffItem {
            path: "metric_cycles.len".to_owned(),
            category: DiffCategory::CountMismatch,
            baseline: b_aligned.len().to_string(),
            candidate: c_aligned.len().to_string(),
            note: "number of aligned metric export cycles differs".to_owned(),
        });
    }

    for (ci, (bc, cc)) in b_aligned.iter().zip(c_aligned.iter()).enumerate() {
        compare_metrics_at(scenario, &format!("metric_cycles[{ci}]"), bc, cc, diffs);
    }
}

fn compare_metrics_at(
    scenario: &ScenarioDef,
    prefix: &str,
    base: &[NormalizedResourceMetrics],
    cand: &[NormalizedResourceMetrics],
    diffs: &mut Vec<DiffItem>,
) {
    if base.len() != cand.len() {
        diffs.push(DiffItem {
            path: format!("{prefix}.resource_metrics"),
            category: DiffCategory::CountMismatch,
            baseline: base.len().to_string(),
            candidate: cand.len().to_string(),
            note: "number of distinct ResourceMetrics differs".to_owned(),
        });
    }
    for (ri, (brm, crm)) in base.iter().zip(cand.iter()).enumerate() {
        let rpath = format!("{prefix}[{ri}]");
        compare_resource(
            &format!("{rpath}.resource"),
            &brm.resource,
            &crm.resource,
            diffs,
        );

        let b_scopes: BTreeMap<(&str, &str, &str), _> = brm
            .scope_metrics
            .iter()
            .map(|sm| {
                (
                    (
                        sm.scope.name.as_str(),
                        sm.scope.version.as_str(),
                        sm.scope.schema_url.as_str(),
                    ),
                    sm,
                )
            })
            .collect();
        let c_scopes: BTreeMap<(&str, &str, &str), _> = crm
            .scope_metrics
            .iter()
            .map(|sm| {
                (
                    (
                        sm.scope.name.as_str(),
                        sm.scope.version.as_str(),
                        sm.scope.schema_url.as_str(),
                    ),
                    sm,
                )
            })
            .collect();

        for (skey, bsm) in &b_scopes {
            let spath = format!("{rpath}.scope[{}@{}]", skey.0, skey.1);
            let Some(csm) = c_scopes.get(skey) else {
                diffs.push(DiffItem {
                    path: spath,
                    category: DiffCategory::MissingInCandidate,
                    baseline: format!("{} metrics", bsm.metrics.len()),
                    candidate: "<missing scope>".to_owned(),
                    note: "scope missing from candidate metrics".to_owned(),
                });
                continue;
            };
            compare_scope(&spath, &bsm.scope, &csm.scope, diffs);

            let b_metrics: BTreeMap<&str, &NormalizedMetric> =
                bsm.metrics.iter().map(|m| (m.name.as_str(), m)).collect();
            let c_metrics: BTreeMap<&str, &NormalizedMetric> =
                csm.metrics.iter().map(|m| (m.name.as_str(), m)).collect();

            for (mname, bm) in &b_metrics {
                let mpath = format!("{spath}.metric[{mname}]");
                let Some(cm) = c_metrics.get(mname) else {
                    diffs.push(DiffItem {
                        path: mpath,
                        category: DiffCategory::MissingInCandidate,
                        baseline: mname.to_string(),
                        candidate: "<missing metric>".to_owned(),
                        note: format!("metric '{mname}' missing in candidate"),
                    });
                    continue;
                };
                compare_metric(scenario, &mpath, bm, cm, diffs);
            }
            for mname in c_metrics.keys() {
                if !b_metrics.contains_key(mname) {
                    diffs.push(DiffItem {
                        path: format!("{spath}.metric[{mname}]"),
                        category: DiffCategory::ExtraInCandidate,
                        baseline: "<missing metric>".to_owned(),
                        candidate: (*mname).to_owned(),
                        note: format!("unexpected metric '{mname}' in candidate"),
                    });
                }
            }
        }
        for (skey, csm) in &c_scopes {
            if !b_scopes.contains_key(skey) {
                diffs.push(DiffItem {
                    path: format!("{rpath}.scope[{}@{}]", skey.0, skey.1),
                    category: DiffCategory::ExtraInCandidate,
                    baseline: "<missing scope>".to_owned(),
                    candidate: format!("{} metrics", csm.metrics.len()),
                    note: "unexpected scope in candidate metrics".to_owned(),
                });
            }
        }
    }
}

fn compare_metric(
    scenario: &ScenarioDef,
    path: &str,
    base: &NormalizedMetric,
    cand: &NormalizedMetric,
    diffs: &mut Vec<DiffItem>,
) {
    if base.description != cand.description {
        diffs.push(DiffItem {
            path: format!("{path}.description"),
            category: DiffCategory::ValueMismatch,
            baseline: base.description.clone(),
            candidate: cand.description.clone(),
            note: "metric description mismatch".to_owned(),
        });
    }
    if base.unit != cand.unit {
        diffs.push(DiffItem {
            path: format!("{path}.unit"),
            category: DiffCategory::ValueMismatch,
            baseline: base.unit.clone(),
            candidate: cand.unit.clone(),
            note: "metric unit mismatch".to_owned(),
        });
    }

    // For E5 (cardinality overflow), verify total sum conservation and overflow presence
    // rather than brittle hash-order-dependent key membership.
    let is_e5 = scenario.id.eq_ignore_ascii_case("E5");
    // For F3 & F4 (randomized reservoir sizing), compare exemplar counts rather than exact sampled values.
    let randomized_reservoir =
        scenario.id.eq_ignore_ascii_case("F3") || scenario.id.eq_ignore_ascii_case("F4");

    match (&base.data, &cand.data) {
        (
            NormalizedMetricData::Sum {
                aggregation_temporality: bt,
                is_monotonic: bm,
                data_points: bdps,
            },
            NormalizedMetricData::Sum {
                aggregation_temporality: ct,
                is_monotonic: cm,
                data_points: cdps,
            },
        ) => {
            if bt != ct {
                diffs.push(DiffItem {
                    path: format!("{path}.temporality"),
                    category: DiffCategory::TemporalityMismatch,
                    baseline: bt.clone(),
                    candidate: ct.clone(),
                    note: "sum aggregation_temporality mismatch".to_owned(),
                });
            }
            if bm != cm {
                diffs.push(DiffItem {
                    path: format!("{path}.is_monotonic"),
                    category: DiffCategory::ValueMismatch,
                    baseline: bm.to_string(),
                    candidate: cm.to_string(),
                    note: "sum is_monotonic mismatch".to_owned(),
                });
            }
            if is_e5 {
                compare_e5_overflow_dps(path, bdps, cdps, diffs);
            } else {
                compare_number_dps(path, bdps, cdps, randomized_reservoir, diffs);
            }
        }
        (
            NormalizedMetricData::Gauge { data_points: bdps },
            NormalizedMetricData::Gauge { data_points: cdps },
        ) => {
            compare_number_dps(path, bdps, cdps, randomized_reservoir, diffs);
        }
        (
            NormalizedMetricData::Histogram {
                aggregation_temporality: bt,
                data_points: bdps,
            },
            NormalizedMetricData::Histogram {
                aggregation_temporality: ct,
                data_points: cdps,
            },
        ) => {
            if bt != ct {
                diffs.push(DiffItem {
                    path: format!("{path}.temporality"),
                    category: DiffCategory::TemporalityMismatch,
                    baseline: bt.clone(),
                    candidate: ct.clone(),
                    note: "histogram aggregation_temporality mismatch".to_owned(),
                });
            }
            compare_histogram_dps(path, bdps, cdps, randomized_reservoir, diffs);
        }
        (
            NormalizedMetricData::ExponentialHistogram {
                aggregation_temporality: bt,
                data_points: bdps,
            },
            NormalizedMetricData::ExponentialHistogram {
                aggregation_temporality: ct,
                data_points: cdps,
            },
        ) => {
            if bt != ct {
                diffs.push(DiffItem {
                    path: format!("{path}.temporality"),
                    category: DiffCategory::TemporalityMismatch,
                    baseline: bt.clone(),
                    candidate: ct.clone(),
                    note: "exponential histogram aggregation_temporality mismatch".to_owned(),
                });
            }
            compare_exp_histogram_dps(path, bdps, cdps, randomized_reservoir, diffs);
        }
        _ => {
            diffs.push(DiffItem {
                path: format!("{path}.data"),
                category: DiffCategory::TypeMismatch,
                baseline: format!("{:?}", std::mem::discriminant(&base.data)),
                candidate: format!("{:?}", std::mem::discriminant(&cand.data)),
                note: "metric aggregation data kind mismatch".to_owned(),
            });
        }
    }
}

fn compare_e5_overflow_dps(
    path: &str,
    base: &[NormalizedNumberDataPoint],
    cand: &[NormalizedNumberDataPoint],
    diffs: &mut Vec<DiffItem>,
) {
    let sum_of = |dps: &[NormalizedNumberDataPoint]| -> f64 {
        dps.iter().filter_map(|d| d.value.as_f64()).sum()
    };
    let b_sum = sum_of(base);
    let c_sum = sum_of(cand);
    if !approx_eq(b_sum, c_sum) {
        diffs.push(DiffItem {
            path: format!("{path}.total_sum"),
            category: DiffCategory::ValueMismatch,
            baseline: format!("{b_sum}"),
            candidate: format!("{c_sum}"),
            note: "total conserved sum across regular + overflow points differs".to_owned(),
        });
    }
    let has_overflow = |dps: &[NormalizedNumberDataPoint]| {
        dps.iter().any(|dp| {
            dp.attributes.iter().any(|a| {
                a.key == "otel.metric.overflow" && a.value == NormalizedAnyValue::Bool(true)
            })
        })
    };
    if has_overflow(base) != has_overflow(cand) {
        diffs.push(DiffItem {
            path: format!("{path}.overflow_bucket"),
            category: DiffCategory::ValueMismatch,
            baseline: has_overflow(base).to_string(),
            candidate: has_overflow(cand).to_string(),
            note: "presence of {otel.metric.overflow: true} bucket differs".to_owned(),
        });
    }
}

fn compare_exemplars(
    path: &str,
    base: &[NormalizedExemplar],
    cand: &[NormalizedExemplar],
    randomized_reservoir: bool,
    diffs: &mut Vec<DiffItem>,
) {
    if randomized_reservoir {
        // Algorithm R reservoirs: compare count & trace correlation presence.
        if base.len() != cand.len() {
            diffs.push(DiffItem {
                path: format!("{path}.exemplars.len"),
                category: DiffCategory::ExemplarMismatch,
                baseline: base.len().to_string(),
                candidate: cand.len().to_string(),
                note: "exemplar reservoir cardinality mismatch".to_owned(),
            });
        }
        return;
    }

    if base.len() != cand.len() {
        diffs.push(DiffItem {
            path: format!("{path}.exemplars.len"),
            category: DiffCategory::ExemplarMismatch,
            baseline: base.len().to_string(),
            candidate: cand.len().to_string(),
            note: "exemplar count mismatch".to_owned(),
        });
        return;
    }
    for (i, (be, ce)) in base.iter().zip(cand.iter()).enumerate() {
        let epath = format!("{path}.exemplars[{i}]");
        if be.trace_id != ce.trace_id {
            diffs.push(DiffItem {
                path: format!("{epath}.trace_id"),
                category: DiffCategory::ExemplarMismatch,
                baseline: be.trace_id.clone(),
                candidate: ce.trace_id.clone(),
                note: "exemplar trace_id mismatch".to_owned(),
            });
        }
        if be.span_id != ce.span_id {
            diffs.push(DiffItem {
                path: format!("{epath}.span_id"),
                category: DiffCategory::ExemplarMismatch,
                baseline: be.span_id.clone(),
                candidate: ce.span_id.clone(),
                note: "exemplar span_id mismatch".to_owned(),
            });
        }
        if !number_eq(&be.value, &ce.value) {
            diffs.push(DiffItem {
                path: format!("{epath}.value"),
                category: DiffCategory::ExemplarMismatch,
                baseline: format!("{:?}", be.value),
                candidate: format!("{:?}", ce.value),
                note: "exemplar value mismatch".to_owned(),
            });
        }
        compare_attrs(
            &format!("{epath}.filtered"),
            &be.filtered_attributes,
            &ce.filtered_attributes,
            diffs,
        );
    }
}

fn compare_number_dps(
    path: &str,
    base: &[NormalizedNumberDataPoint],
    cand: &[NormalizedNumberDataPoint],
    randomized_reservoir: bool,
    diffs: &mut Vec<DiffItem>,
) {
    let b_map: BTreeMap<String, &NormalizedNumberDataPoint> = base
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();
    let c_map: BTreeMap<String, &NormalizedNumberDataPoint> = cand
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();

    for (akey, bdp) in &b_map {
        let dpath = format!("{path}.dp[{akey}]");
        let Some(cdp) = c_map.get(akey) else {
            diffs.push(DiffItem {
                path: dpath,
                category: DiffCategory::MissingInCandidate,
                baseline: format!("{:?}", bdp.value),
                candidate: "<missing series>".to_owned(),
                note: "metric data point missing in candidate".to_owned(),
            });
            continue;
        };
        if !number_eq(&bdp.value, &cdp.value) {
            diffs.push(DiffItem {
                path: format!("{dpath}.value"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.value),
                candidate: format!("{:?}", cdp.value),
                note: "metric numeric value mismatch".to_owned(),
            });
        }
        compare_exemplars(
            &dpath,
            &bdp.exemplars,
            &cdp.exemplars,
            randomized_reservoir,
            diffs,
        );
    }
    for (akey, cdp) in &c_map {
        if !b_map.contains_key(akey) {
            diffs.push(DiffItem {
                path: format!("{path}.dp[{akey}]"),
                category: DiffCategory::ExtraInCandidate,
                baseline: "<missing series>".to_owned(),
                candidate: format!("{:?}", cdp.value),
                note: "unexpected metric data point in candidate".to_owned(),
            });
        }
    }
}

fn compare_histogram_dps(
    path: &str,
    base: &[NormalizedHistogramDataPoint],
    cand: &[NormalizedHistogramDataPoint],
    randomized_reservoir: bool,
    diffs: &mut Vec<DiffItem>,
) {
    let b_map: BTreeMap<String, &NormalizedHistogramDataPoint> = base
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();
    let c_map: BTreeMap<String, &NormalizedHistogramDataPoint> = cand
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();

    for (akey, bdp) in &b_map {
        let dpath = format!("{path}.hist[{akey}]");
        let Some(cdp) = c_map.get(akey) else {
            diffs.push(DiffItem {
                path: dpath,
                category: DiffCategory::MissingInCandidate,
                baseline: format!("count={}", bdp.count),
                candidate: "<missing series>".to_owned(),
                note: "histogram data point missing in candidate".to_owned(),
            });
            continue;
        };
        if bdp.count != cdp.count {
            diffs.push(DiffItem {
                path: format!("{dpath}.count"),
                category: DiffCategory::ValueMismatch,
                baseline: bdp.count.to_string(),
                candidate: cdp.count.to_string(),
                note: "histogram count mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.sum, cdp.sum) {
            diffs.push(DiffItem {
                path: format!("{dpath}.sum"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.sum),
                candidate: format!("{:?}", cdp.sum),
                note: "histogram sum mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.min, cdp.min) {
            diffs.push(DiffItem {
                path: format!("{dpath}.min"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.min),
                candidate: format!("{:?}", cdp.min),
                note: "histogram min mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.max, cdp.max) {
            diffs.push(DiffItem {
                path: format!("{dpath}.max"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.max),
                candidate: format!("{:?}", cdp.max),
                note: "histogram max mismatch".to_owned(),
            });
        }
        if bdp.explicit_bounds.len() != cdp.explicit_bounds.len()
            || !bdp
                .explicit_bounds
                .iter()
                .zip(cdp.explicit_bounds.iter())
                .all(|(a, b)| approx_eq(*a, *b))
        {
            diffs.push(DiffItem {
                path: format!("{dpath}.explicit_bounds"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.explicit_bounds),
                candidate: format!("{:?}", cdp.explicit_bounds),
                note: "histogram explicit_bounds mismatch".to_owned(),
            });
        }
        if bdp.bucket_counts != cdp.bucket_counts {
            diffs.push(DiffItem {
                path: format!("{dpath}.bucket_counts"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.bucket_counts),
                candidate: format!("{:?}", cdp.bucket_counts),
                note: "histogram bucket_counts mismatch".to_owned(),
            });
        }
        compare_exemplars(
            &dpath,
            &bdp.exemplars,
            &cdp.exemplars,
            randomized_reservoir,
            diffs,
        );
    }
    for (akey, cdp) in &c_map {
        if !b_map.contains_key(akey) {
            diffs.push(DiffItem {
                path: format!("{path}.hist[{akey}]"),
                category: DiffCategory::ExtraInCandidate,
                baseline: "<missing series>".to_owned(),
                candidate: format!("count={}", cdp.count),
                note: "unexpected histogram data point in candidate".to_owned(),
            });
        }
    }
}

fn compare_exp_histogram_dps(
    path: &str,
    base: &[NormalizedExpHistogramDataPoint],
    cand: &[NormalizedExpHistogramDataPoint],
    randomized_reservoir: bool,
    diffs: &mut Vec<DiffItem>,
) {
    let b_map: BTreeMap<String, &NormalizedExpHistogramDataPoint> = base
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();
    let c_map: BTreeMap<String, &NormalizedExpHistogramDataPoint> = cand
        .iter()
        .map(|dp| (format_attrs(&dp.attributes), dp))
        .collect();

    for (akey, bdp) in &b_map {
        let dpath = format!("{path}.exp_hist[{akey}]");
        let Some(cdp) = c_map.get(akey) else {
            diffs.push(DiffItem {
                path: dpath,
                category: DiffCategory::MissingInCandidate,
                baseline: format!("count={}", bdp.count),
                candidate: "<missing series>".to_owned(),
                note: "exponential histogram data point missing in candidate".to_owned(),
            });
            continue;
        };
        if bdp.count != cdp.count {
            diffs.push(DiffItem {
                path: format!("{dpath}.count"),
                category: DiffCategory::ValueMismatch,
                baseline: bdp.count.to_string(),
                candidate: cdp.count.to_string(),
                note: "exponential histogram count mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.sum, cdp.sum) {
            diffs.push(DiffItem {
                path: format!("{dpath}.sum"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.sum),
                candidate: format!("{:?}", cdp.sum),
                note: "exponential histogram sum mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.min, cdp.min) {
            diffs.push(DiffItem {
                path: format!("{dpath}.min"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.min),
                candidate: format!("{:?}", cdp.min),
                note: "exponential histogram min mismatch".to_owned(),
            });
        }
        if !opt_f64_eq(bdp.max, cdp.max) {
            diffs.push(DiffItem {
                path: format!("{dpath}.max"),
                category: DiffCategory::ValueMismatch,
                baseline: format!("{:?}", bdp.max),
                candidate: format!("{:?}", cdp.max),
                note: "exponential histogram max mismatch".to_owned(),
            });
        }
        if bdp.zero_count != cdp.zero_count {
            diffs.push(DiffItem {
                path: format!("{dpath}.zero_count"),
                category: DiffCategory::ValueMismatch,
                baseline: bdp.zero_count.to_string(),
                candidate: cdp.zero_count.to_string(),
                note: "exponential histogram zero_count mismatch".to_owned(),
            });
        }
        let b_pos_total: u64 = bdp.positive.bucket_counts.iter().sum();
        let c_pos_total: u64 = cdp.positive.bucket_counts.iter().sum();
        if b_pos_total != c_pos_total {
            diffs.push(DiffItem {
                path: format!("{dpath}.positive.total"),
                category: DiffCategory::ValueMismatch,
                baseline: b_pos_total.to_string(),
                candidate: c_pos_total.to_string(),
                note: "exponential histogram positive bucket count sum mismatch".to_owned(),
            });
        }
        let b_neg_total: u64 = bdp.negative.bucket_counts.iter().sum();
        let c_neg_total: u64 = cdp.negative.bucket_counts.iter().sum();
        if b_neg_total != c_neg_total {
            diffs.push(DiffItem {
                path: format!("{dpath}.negative.total"),
                category: DiffCategory::ValueMismatch,
                baseline: b_neg_total.to_string(),
                candidate: c_neg_total.to_string(),
                note: "exponential histogram negative bucket count sum mismatch".to_owned(),
            });
        }
        if bdp.scale == cdp.scale {
            if bdp.positive != cdp.positive {
                diffs.push(DiffItem {
                    path: format!("{dpath}.positive"),
                    category: DiffCategory::ValueMismatch,
                    baseline: format!("{:?}", bdp.positive),
                    candidate: format!("{:?}", cdp.positive),
                    note: "exponential histogram positive buckets differ at identical scale"
                        .to_owned(),
                });
            }
            if bdp.negative != cdp.negative {
                diffs.push(DiffItem {
                    path: format!("{dpath}.negative"),
                    category: DiffCategory::ValueMismatch,
                    baseline: format!("{:?}", bdp.negative),
                    candidate: format!("{:?}", cdp.negative),
                    note: "exponential histogram negative buckets differ at identical scale"
                        .to_owned(),
                });
            }
        }
        compare_exemplars(
            &dpath,
            &bdp.exemplars,
            &cdp.exemplars,
            randomized_reservoir,
            diffs,
        );
    }
    for (akey, cdp) in &c_map {
        if !b_map.contains_key(akey) {
            diffs.push(DiffItem {
                path: format!("{path}.exp_hist[{akey}]"),
                category: DiffCategory::ExtraInCandidate,
                baseline: "<missing series>".to_owned(),
                candidate: format!("count={}", cdp.count),
                note: "unexpected exponential histogram data point in candidate".to_owned(),
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Logs Comparison
// ---------------------------------------------------------------------------

fn compare_logs(
    base: &[NormalizedResourceLogs],
    cand: &[NormalizedResourceLogs],
    diffs: &mut Vec<DiffItem>,
) {
    if base.len() != cand.len() {
        diffs.push(DiffItem {
            path: "logs.resource_logs".to_owned(),
            category: DiffCategory::CountMismatch,
            baseline: base.len().to_string(),
            candidate: cand.len().to_string(),
            note: "number of distinct ResourceLogs differs".to_owned(),
        });
    }
    for (ri, (brl, crl)) in base.iter().zip(cand.iter()).enumerate() {
        let rpath = format!("logs[{ri}]");
        compare_resource(
            &format!("{rpath}.resource"),
            &brl.resource,
            &crl.resource,
            diffs,
        );

        let b_scopes: BTreeMap<(&str, &str, &str), _> = brl
            .scope_logs
            .iter()
            .map(|sl| {
                (
                    (
                        sl.scope.name.as_str(),
                        sl.scope.version.as_str(),
                        sl.scope.schema_url.as_str(),
                    ),
                    sl,
                )
            })
            .collect();
        let c_scopes: BTreeMap<(&str, &str, &str), _> = crl
            .scope_logs
            .iter()
            .map(|sl| {
                (
                    (
                        sl.scope.name.as_str(),
                        sl.scope.version.as_str(),
                        sl.scope.schema_url.as_str(),
                    ),
                    sl,
                )
            })
            .collect();

        for (skey, bsl) in &b_scopes {
            let spath = format!("{rpath}.scope[{}@{}]", skey.0, skey.1);
            let Some(csl) = c_scopes.get(skey) else {
                diffs.push(DiffItem {
                    path: spath,
                    category: DiffCategory::MissingInCandidate,
                    baseline: format!("{} logs", bsl.log_records.len()),
                    candidate: "<missing scope>".to_owned(),
                    note: "scope missing from candidate logs".to_owned(),
                });
                continue;
            };
            compare_scope(&spath, &bsl.scope, &csl.scope, diffs);
            if bsl.log_records.len() != csl.log_records.len() {
                diffs.push(DiffItem {
                    path: format!("{spath}.log_records"),
                    category: DiffCategory::CountMismatch,
                    baseline: bsl.log_records.len().to_string(),
                    candidate: csl.log_records.len().to_string(),
                    note: "log record count mismatch in scope".to_owned(),
                });
            }
            for (li, (bl, cl)) in bsl
                .log_records
                .iter()
                .zip(csl.log_records.iter())
                .enumerate()
            {
                compare_log_record(&format!("{spath}.logs[{li}]"), bl, cl, diffs);
            }
        }
        for (skey, csl) in &c_scopes {
            if !b_scopes.contains_key(skey) {
                diffs.push(DiffItem {
                    path: format!("{rpath}.scope[{}@{}]", skey.0, skey.1),
                    category: DiffCategory::ExtraInCandidate,
                    baseline: "<missing scope>".to_owned(),
                    candidate: format!("{} logs", csl.log_records.len()),
                    note: "unexpected scope in candidate logs".to_owned(),
                });
            }
        }
    }
}

fn compare_log_record(
    path: &str,
    base: &NormalizedLogRecord,
    cand: &NormalizedLogRecord,
    diffs: &mut Vec<DiffItem>,
) {
    compare_timestamps(&format!("{path}.time"), base.time, cand.time, diffs);
    compare_timestamps(
        &format!("{path}.observed_time"),
        base.observed_time,
        cand.observed_time,
        diffs,
    );
    if base.severity_number != cand.severity_number {
        diffs.push(DiffItem {
            path: format!("{path}.severity_number"),
            category: DiffCategory::ValueMismatch,
            baseline: base.severity_number.to_string(),
            candidate: cand.severity_number.to_string(),
            note: "log severity_number mismatch".to_owned(),
        });
    }
    if base.severity_text != cand.severity_text {
        diffs.push(DiffItem {
            path: format!("{path}.severity_text"),
            category: DiffCategory::ValueMismatch,
            baseline: base.severity_text.clone(),
            candidate: cand.severity_text.clone(),
            note: "log severity_text mismatch".to_owned(),
        });
    }
    if base.event_name != cand.event_name {
        diffs.push(DiffItem {
            path: format!("{path}.event_name"),
            category: DiffCategory::ValueMismatch,
            baseline: base.event_name.clone(),
            candidate: cand.event_name.clone(),
            note: "log event_name mismatch".to_owned(),
        });
    }
    if base.trace_id != cand.trace_id {
        diffs.push(DiffItem {
            path: format!("{path}.trace_id"),
            category: DiffCategory::ValueMismatch,
            baseline: base.trace_id.clone(),
            candidate: cand.trace_id.clone(),
            note: "log trace_id mismatch".to_owned(),
        });
    }
    if base.span_id != cand.span_id {
        diffs.push(DiffItem {
            path: format!("{path}.span_id"),
            category: DiffCategory::ValueMismatch,
            baseline: base.span_id.clone(),
            candidate: cand.span_id.clone(),
            note: "log span_id mismatch".to_owned(),
        });
    }
    if base.flags != cand.flags {
        diffs.push(DiffItem {
            path: format!("{path}.flags"),
            category: DiffCategory::ValueMismatch,
            baseline: base.flags.to_string(),
            candidate: cand.flags.to_string(),
            note: "log trace flags mismatch".to_owned(),
        });
    }
    if !any_value_eq(&base.body, &cand.body) {
        diffs.push(DiffItem {
            path: format!("{path}.body"),
            category: DiffCategory::ValueMismatch,
            baseline: serde_json::to_string(&base.body).unwrap_or_default(),
            candidate: serde_json::to_string(&cand.body).unwrap_or_default(),
            note: "log body mismatch".to_owned(),
        });
    }
    compare_attrs(path, &base.attributes, &cand.attributes, diffs);
    if base.dropped_attributes_count != cand.dropped_attributes_count {
        diffs.push(DiffItem {
            path: format!("{path}.dropped_attributes_count"),
            category: DiffCategory::CountMismatch,
            baseline: base.dropped_attributes_count.to_string(),
            candidate: cand.dropped_attributes_count.to_string(),
            note: "log dropped_attributes_count mismatch".to_owned(),
        });
    }
}

// ---------------------------------------------------------------------------
// Normative OpenTelemetry Spec Assertions (Direct Checks on Candidate B)
// ---------------------------------------------------------------------------

fn first_resource(t: &NormalizedTelemetry) -> Option<&NormalizedResource> {
    t.traces
        .first()
        .map(|r| &r.resource)
        .or_else(|| t.metrics.first().map(|r| &r.resource))
        .or_else(|| t.logs.first().map(|r| &r.resource))
}

fn all_spans(t: &NormalizedTelemetry) -> Vec<&NormalizedSpan> {
    t.traces
        .iter()
        .flat_map(|r| &r.scope_spans)
        .flat_map(|s| &s.spans)
        .collect()
}

fn all_metrics(t: &NormalizedTelemetry) -> Vec<&NormalizedMetric> {
    t.metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .collect()
}

fn find_metric<'a>(t: &'a NormalizedTelemetry, name: &str) -> Option<&'a NormalizedMetric> {
    all_metrics(t).into_iter().find(|m| m.name == name)
}

fn find_metric_in_cycle<'a>(
    cycle: &'a [NormalizedResourceMetrics],
    name: &str,
) -> Option<&'a NormalizedMetric> {
    cycle
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .find(|m| m.name == name)
}

fn has_string_attr(attrs: &[NormalizedAttr], key: &str, expected: &str) -> bool {
    attrs
        .iter()
        .any(|a| a.key == key && matches!(&a.value, NormalizedAnyValue::String(s) if s == expected))
}

fn find_number_dp<'a>(
    dps: &'a [NormalizedNumberDataPoint],
    key: &str,
    val: &str,
) -> Option<&'a NormalizedNumberDataPoint> {
    dps.iter()
        .find(|dp| has_string_attr(&dp.attributes, key, val))
}

fn find_hist_dp<'a>(
    dps: &'a [NormalizedHistogramDataPoint],
    key: &str,
    val: &str,
) -> Option<&'a NormalizedHistogramDataPoint> {
    dps.iter()
        .find(|dp| has_string_attr(&dp.attributes, key, val))
}

fn find_exp_hist_dp<'a>(
    dps: &'a [NormalizedExpHistogramDataPoint],
    key: &str,
    val: &str,
) -> Option<&'a NormalizedExpHistogramDataPoint> {
    dps.iter()
        .find(|dp| has_string_attr(&dp.attributes, key, val))
}

fn assert_sdk_resource_attrs(
    scenario: &ScenarioDef,
    language: Option<&str>,
    cand: &NormalizedTelemetry,
    diffs: &mut Vec<DiffItem>,
) {
    if matches!(scenario.id, "H1_disabled" | "B6_post_sample_off") {
        return;
    }
    if cand.traces.is_empty() && cand.metrics.is_empty() && cand.logs.is_empty() {
        return;
    }

    assert_norm(
        diffs,
        cand.had_sdk_resource_attrs,
        "normative.resource.telemetry_sdk",
        "all emitted resources carry non-empty telemetry.sdk.{name,language,version}",
        format!("{:?}", cand.sdk_resource_attrs),
        "every emitted OTLP Resource MUST include telemetry.sdk.name, telemetry.sdk.language, and telemetry.sdk.version",
    );

    let expected_lang = language
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.eq_ignore_ascii_case("unknown"));

    for (idx, attrs) in cand.sdk_resource_attrs.iter().enumerate() {
        assert_norm(
            diffs,
            attrs.name.as_deref() == Some("otlp-mmap"),
            &format!("normative.resource.telemetry_sdk[{idx}].name"),
            "otlp-mmap",
            attrs.name.as_deref().unwrap_or("<missing>"),
            "telemetry.sdk.name MUST equal 'otlp-mmap'",
        );
        assert_norm(
            diffs,
            attrs.version.as_deref().is_some_and(|v| !v.is_empty()),
            &format!("normative.resource.telemetry_sdk[{idx}].version"),
            "non-empty version",
            attrs.version.as_deref().unwrap_or("<missing>"),
            "telemetry.sdk.version MUST be a non-empty string",
        );
        if let Some(lang) = expected_lang {
            assert_norm(
                diffs,
                attrs.language.as_deref() == Some(lang),
                &format!("normative.resource.telemetry_sdk[{idx}].language"),
                lang,
                attrs.language.as_deref().unwrap_or("<missing>"),
                "telemetry.sdk.language MUST match the candidate SDK language",
            );
        } else {
            assert_norm(
                diffs,
                attrs.language.as_deref().is_some_and(|v| !v.is_empty()),
                &format!("normative.resource.telemetry_sdk[{idx}].language"),
                "non-empty language",
                attrs.language.as_deref().unwrap_or("<missing>"),
                "telemetry.sdk.language MUST be a non-empty string",
            );
        }
    }
}

fn all_logs_with_scope(t: &NormalizedTelemetry) -> Vec<(&str, &NormalizedLogRecord)> {
    t.logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .flat_map(|s| {
            s.log_records
                .iter()
                .map(move |lr| (s.scope.name.as_str(), lr))
        })
        .collect()
}

fn assert_norm(
    diffs: &mut Vec<DiffItem>,
    cond: bool,
    path: &str,
    expected: impl Into<String>,
    actual: impl Into<String>,
    note: impl Into<String>,
) {
    if !cond {
        diffs.push(DiffItem {
            path: path.to_owned(),
            category: DiffCategory::NormativeViolation,
            baseline: expected.into(),
            candidate: actual.into(),
            note: note.into(),
        });
    }
}

fn assert_res_attr(
    diffs: &mut Vec<DiffItem>,
    res: &NormalizedResource,
    key: &str,
    expected: &NormalizedAnyValue,
) {
    let actual = res.get_attr(key);
    let ok = actual.is_some_and(|v| any_value_eq(v, expected));
    assert_norm(
        diffs,
        ok,
        &format!("normative.resource.attributes[{key}]"),
        serde_json::to_string(expected).unwrap_or_default(),
        actual
            .map(|v| serde_json::to_string(v).unwrap_or_default())
            .unwrap_or_else(|| "<missing>".to_owned()),
        format!("expected resource attribute '{key}' to match normative value"),
    );
}

fn run_normative_assertions(
    scenario: &ScenarioDef,
    language: Option<&str>,
    cand: &NormalizedTelemetry,
    diffs: &mut Vec<DiffItem>,
) {
    assert_sdk_resource_attrs(scenario, language, cand, diffs);

    match scenario.id {
        "A3_fill_missing" => {
            if let Some(res) = first_resource(cand) {
                assert_res_attr(
                    diffs,
                    res,
                    "service.name",
                    &NormalizedAnyValue::String("conformance-svc".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "sdk.only.attr",
                    &NormalizedAnyValue::String("from-sdk".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "deployment.environment.name",
                    &NormalizedAnyValue::String("staging".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "host.arch",
                    &NormalizedAnyValue::String("amd64".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "cloud.region",
                    &NormalizedAnyValue::String("us east,1".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "team.owner",
                    &NormalizedAnyValue::String("observability".to_owned()),
                );
                assert_norm(
                    diffs,
                    res.schema_url == "https://opentelemetry.io/schemas/1.28.0",
                    "normative.resource.schema_url",
                    "https://opentelemetry.io/schemas/1.28.0",
                    res.schema_url.clone(),
                    "resource schema_url must preserve matching URL",
                );
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.A3_fill_missing",
                    "non-empty telemetry",
                    "empty",
                    "expected telemetry to verify resource enrichment",
                );
            }
        }
        "A3_override" => {
            if let Some(res) = first_resource(cand) {
                assert_res_attr(
                    diffs,
                    res,
                    "service.name",
                    &NormalizedAnyValue::String("yaml-svc".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "sdk.only.attr",
                    &NormalizedAnyValue::String("from-sdk".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "deployment.environment.name",
                    &NormalizedAnyValue::String("staging".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "cloud.region",
                    &NormalizedAnyValue::String("us east,1".to_owned()),
                );
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.A3_override",
                    "non-empty telemetry",
                    "empty",
                    "expected telemetry to verify resource override",
                );
            }
        }
        "A3_sdk_only" => {
            if let Some(res) = first_resource(cand) {
                assert_res_attr(
                    diffs,
                    res,
                    "service.name",
                    &NormalizedAnyValue::String("conformance-svc".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "sdk.only.attr",
                    &NormalizedAnyValue::String("from-sdk".to_owned()),
                );
                for forbidden in [
                    "deployment.environment.name",
                    "host.arch",
                    "cloud.region",
                    "team.owner",
                ] {
                    assert_norm(
                        diffs,
                        res.get_attr(forbidden).is_none(),
                        &format!("normative.resource.attributes[{forbidden}]"),
                        "<absent>",
                        format!("{:?}", res.get_attr(forbidden)),
                        "sdk_only merge mode must ignore YAML resource attributes",
                    );
                }
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.A3_sdk_only",
                    "non-empty telemetry",
                    "empty",
                    "expected telemetry to verify sdk_only mode",
                );
            }
        }
        "A4" => {
            if let Some(res) = first_resource(cand) {
                assert_res_attr(
                    diffs,
                    res,
                    "service.name",
                    &NormalizedAnyValue::String("conformance-svc".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "cloud.provider",
                    &NormalizedAnyValue::String("gcp".to_owned()),
                );
                let has_k8s_entity = res
                    .entity_refs
                    .iter()
                    .any(|e| e.entity_type == "k8s.cluster");
                assert_norm(
                    diffs,
                    has_k8s_entity,
                    "normative.resource.entity_refs[k8s.cluster]",
                    "present",
                    format!("{:?}", res.entity_refs),
                    "collector entity k8s.cluster must be attached to resource entity_refs",
                );
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.A4",
                    "non-empty telemetry",
                    "empty",
                    "expected telemetry for A4 entity verification",
                );
            }
        }
        "A5" => {
            if let Some(res) = first_resource(cand) {
                assert_res_attr(
                    diffs,
                    res,
                    "env.svc",
                    &NormalizedAnyValue::String("env-service".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "env.fallback",
                    &NormalizedAnyValue::String("fallback-val".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "env.escaped",
                    &NormalizedAnyValue::String("$LITERAL".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "env.leading_underscore",
                    &NormalizedAnyValue::String("underscore-ok".to_owned()),
                );
                assert_res_attr(
                    diffs,
                    res,
                    "env.no_double_sub",
                    &NormalizedAnyValue::String("${OTLP_EQ_ENV_SVC}".to_owned()),
                );
                assert_res_attr(diffs, res, "env.int", &NormalizedAnyValue::Int(42));
                assert_res_attr(diffs, res, "env.bool", &NormalizedAnyValue::Bool(true));
                assert_res_attr(diffs, res, "env.double", &NormalizedAnyValue::Double(3.25));
                assert_res_attr(
                    diffs,
                    res,
                    "env.str_coerced",
                    &NormalizedAnyValue::String("42".to_owned()),
                );
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.A5",
                    "non-empty telemetry",
                    "empty",
                    "expected telemetry for A5 env substitution verification",
                );
            }
        }
        "B3" => {
            let spans = all_spans(cand);
            assert_norm(
                diffs,
                spans.len() >= 3,
                "normative.B3.spans",
                ">= 3 spans",
                spans.len().to_string(),
                "expected 3 spans for B3 status precedence matrix",
            );
            if let Some(sp) = spans.iter().find(|s| s.name == "b3.ok_precedence") {
                assert_norm(
                    diffs,
                    sp.status_code == "STATUS_CODE_OK" && sp.status_message.is_empty(),
                    "normative.B3.ok_precedence",
                    "STATUS_CODE_OK with empty message",
                    format!("{} ({:?})", sp.status_code, sp.status_message),
                    "Ok must take precedence over Error/Unset and clear status message",
                );
            }
            if let Some(sp) = spans.iter().find(|s| s.name == "b3.error_stays") {
                assert_norm(
                    diffs,
                    sp.status_code == "STATUS_CODE_ERROR" && sp.status_message == "retry failed",
                    "normative.B3.error_stays",
                    "STATUS_CODE_ERROR (\"retry failed\")",
                    format!("{} ({:?})", sp.status_code, sp.status_message),
                    "Unset must not overwrite Error and latest Error description must win",
                );
            }
            if let Some(sp) = spans.iter().find(|s| s.name == "b3.unset_only") {
                assert_norm(
                    diffs,
                    sp.status_code == "STATUS_CODE_UNSET" && sp.status_message.is_empty(),
                    "normative.B3.unset_only",
                    "STATUS_CODE_UNSET with empty message",
                    format!("{} ({:?})", sp.status_code, sp.status_message),
                    "Unset must ignore status message",
                );
            }
        }
        "B4" => {
            let spans = all_spans(cand);
            assert_norm(
                diffs,
                spans.len() == 1,
                "normative.B4.span_count",
                "1",
                spans.len().to_string(),
                "duplicate End() must not emit a second span",
            );
            if let Some(sp) = spans.first() {
                assert_norm(
                    diffs,
                    sp.name != "mutated.after.end",
                    "normative.B4.name",
                    "pre-End name",
                    sp.name.clone(),
                    "SetName after End() must be ignored",
                );
                assert_norm(
                    diffs,
                    sp.status_code != "STATUS_CODE_ERROR",
                    "normative.B4.status",
                    "non-Error pre-End status",
                    sp.status_code.clone(),
                    "SetStatus(Error) after End() must be ignored",
                );
            }
        }
        "B5" => {
            let spans = all_spans(cand);
            assert_norm(
                diffs,
                !spans.is_empty(),
                "normative.B5.spans",
                ">= 1 span",
                "0",
                "expected span for B5 limits",
            );
            if let Some(sp) = spans.first() {
                assert_norm(
                    diffs,
                    sp.attributes.len() <= 3 && sp.dropped_attributes_count > 0,
                    "normative.B5.attributes",
                    "len <= 3 && dropped > 0",
                    format!(
                        "len={}, dropped={}",
                        sp.attributes.len(),
                        sp.dropped_attributes_count
                    ),
                    "span attribute_count_limit=3 must cap attrs and record dropped count",
                );
                assert_norm(
                    diffs,
                    sp.events.len() <= 2 && sp.dropped_events_count > 0,
                    "normative.B5.events",
                    "len <= 2 && dropped > 0",
                    format!(
                        "len={}, dropped={}",
                        sp.events.len(),
                        sp.dropped_events_count
                    ),
                    "span event_count_limit=2 must cap events and record dropped count",
                );
                assert_norm(
                    diffs,
                    sp.links.len() <= 2 && sp.dropped_links_count > 0,
                    "normative.B5.links",
                    "len <= 2 && dropped > 0",
                    format!("len={}, dropped={}", sp.links.len(), sp.dropped_links_count),
                    "span link_count_limit=2 must cap links and record dropped count",
                );
                for attr in &sp.attributes {
                    if let NormalizedAnyValue::String(ref s) = attr.value {
                        assert_norm(
                            diffs,
                            s.len() <= 8,
                            &format!("normative.B5.attr[{}].len", attr.key),
                            "<= 8",
                            s.len().to_string(),
                            "attribute_value_length_limit=8 must truncate string values",
                        );
                    }
                }
            }
        }
        "B6_shared_sdk" | "B6_post_sample_on" => {
            let count = all_spans(cand).len();
            assert_norm(
                diffs,
                count > 0,
                &format!("normative.{}.spans", scenario.id),
                "> 0",
                count.to_string(),
                "expected spans to be exported",
            );
        }
        "B6_post_sample_off" => {
            let count = all_spans(cand).len();
            assert_norm(
                diffs,
                count == 0,
                "normative.B6_post_sample_off.spans",
                "0",
                count.to_string(),
                "allow_collector_post_sampling with always_off must drop all spans",
            );
        }
        "B7" => {
            let count = all_spans(cand).len();
            assert_norm(
                diffs,
                count == 50,
                "normative.B7.span_count",
                "50",
                count.to_string(),
                "all 50 spans must be delivered during clean shutdown drain",
            );
        }
        "C1" | "C2" => {
            let expected_monotonic = scenario.id == "C1";
            let metrics = all_metrics(cand);
            assert_norm(
                diffs,
                !metrics.is_empty(),
                &format!("normative.{}.metrics", scenario.id),
                ">= 1 metric",
                "0",
                "expected metrics to be exported",
            );
            for m in metrics {
                if let NormalizedMetricData::Sum {
                    is_monotonic,
                    data_points,
                    ..
                } = &m.data
                {
                    assert_norm(
                        diffs,
                        *is_monotonic == expected_monotonic,
                        &format!("normative.{}.{}.is_monotonic", scenario.id, m.name),
                        expected_monotonic.to_string(),
                        is_monotonic.to_string(),
                        "Sum monotonicity must match instrument kind",
                    );
                    for dp in data_points {
                        let finite = dp.value.as_f64().is_some_and(f64::is_finite);
                        assert_norm(
                            diffs,
                            finite,
                            &format!("normative.{}.{}.finite", scenario.id, m.name),
                            "finite number (NaN ignored)",
                            format!("{:?}", dp.value),
                            "NaN measurements MUST be ignored and never poison Sum values",
                        );
                    }
                }
            }
        }
        "C3" => {
            for m in all_metrics(cand) {
                if let NormalizedMetricData::Gauge { data_points } = &m.data {
                    for dp in data_points {
                        let finite = dp.value.as_f64().is_some_and(f64::is_finite);
                        assert_norm(
                            diffs,
                            finite,
                            &format!("normative.C3.{}.finite", m.name),
                            "finite number (NaN ignored)",
                            format!("{:?}", dp.value),
                            "NaN measurements MUST be ignored by Gauge",
                        );
                    }
                }
            }
        }
        "C4" => {
            for m in all_metrics(cand) {
                if let NormalizedMetricData::Histogram { data_points, .. } = &m.data {
                    for dp in data_points {
                        let finite_ok = dp.sum.is_none_or(f64::is_finite)
                            && dp.min.is_none_or(f64::is_finite)
                            && dp.max.is_none_or(f64::is_finite);
                        assert_norm(
                            diffs,
                            finite_ok,
                            &format!("normative.C4.{}.finite", m.name),
                            "finite sum/min/max (NaN/±Inf ignored)",
                            format!("sum={:?}, min={:?}, max={:?}", dp.sum, dp.min, dp.max),
                            "non-finite histogram measurements MUST be ignored",
                        );
                        if let Some(min_v) = dp.min
                            && min_v < 0.0
                        {
                            assert_norm(
                                diffs,
                                dp.sum.is_none(),
                                &format!("normative.C4.{}.sum", m.name),
                                "None",
                                format!("{:?}", dp.sum),
                                "histogram sum MUST be omitted when negative values are recorded",
                            );
                        }
                    }
                }
            }
        }
        "C5" => {
            let mut found_exp = false;
            for m in all_metrics(cand) {
                if let NormalizedMetricData::ExponentialHistogram { data_points, .. } = &m.data {
                    found_exp = true;
                    for dp in data_points {
                        let finite_ok = dp.sum.is_none_or(f64::is_finite)
                            && dp.min.is_none_or(f64::is_finite)
                            && dp.max.is_none_or(f64::is_finite);
                        assert_norm(
                            diffs,
                            finite_ok,
                            &format!("normative.C5.{}.finite", m.name),
                            "finite sum/min/max (NaN/±Inf ignored)",
                            format!("sum={:?}, min={:?}, max={:?}", dp.sum, dp.min, dp.max),
                            "non-finite exponential histogram measurements MUST be ignored",
                        );
                        assert_norm(
                            diffs,
                            dp.positive.bucket_counts.len() <= 20,
                            &format!("normative.C5.{}.positive.len", m.name),
                            "<= 20",
                            dp.positive.bucket_counts.len().to_string(),
                            "exponential histogram must downscale to fit max_size=20",
                        );
                        if dp.min.is_some_and(|v| v < 0.0) {
                            assert_norm(
                                diffs,
                                dp.sum.is_none(),
                                &format!("normative.C5.{}.negative.sum", m.name),
                                "None",
                                format!("{:?}", dp.sum),
                                "exponential histogram sum MUST be omitted when negative values are recorded",
                            );
                            let neg_total: u64 = dp.negative.bucket_counts.iter().sum();
                            assert_norm(
                                diffs,
                                neg_total > 0,
                                &format!("normative.C5.{}.negative.buckets", m.name),
                                "> 0",
                                neg_total.to_string(),
                                "negative observations must populate negative buckets",
                            );
                        }
                    }
                }
            }
            assert_norm(
                diffs,
                found_exp,
                "normative.C5.exp_histogram",
                "present",
                "absent",
                "expected at least one Base2ExponentialBucketHistogram metric",
            );
        }
        "C6" => {
            let aligned = collapse_carryover_cycles(&cand.metric_cycles);
            assert_norm(
                diffs,
                aligned.len() == 3,
                "normative.C6.aligned_cycles",
                "3",
                aligned.len().to_string(),
                "C6 must produce 3 aligned async observation cycles",
            );
            let expected_cycles = [
                (0usize, 100_i64, 50_i64, Some((10_i64, 5_i64))),
                (1, 130, 35, None),
                (2, 130, 45, Some((25, 2))),
            ];
            for (ci, exp_ctr, exp_ud, exp_eph) in expected_cycles {
                let Some(cycle) = aligned.get(ci) else {
                    continue;
                };
                match find_metric_in_cycle(cycle, "c6.async.counter").map(|m| &m.data) {
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality,
                        is_monotonic,
                        data_points,
                    }) => {
                        assert_norm(
                            diffs,
                            aggregation_temporality == "CUMULATIVE" && *is_monotonic,
                            &format!("normative.C6.cycle[{ci}].counter.meta"),
                            "CUMULATIVE monotonic Sum",
                            format!("{aggregation_temporality}, monotonic={is_monotonic}"),
                            "c6.async.counter must be CUMULATIVE monotonic Sum",
                        );
                        let proc_val =
                            find_number_dp(data_points, "src", "proc").map(|dp| &dp.value);
                        assert_norm(
                            diffs,
                            proc_val == Some(&NormalizedNumber::Int(exp_ctr)),
                            &format!("normative.C6.cycle[{ci}].counter.proc"),
                            format!("Int({exp_ctr})"),
                            format!("{proc_val:?}"),
                            "c6.async.counter proc series must match expected cumulative value",
                        );
                        let eph_val =
                            find_number_dp(data_points, "src", "ephemeral").map(|dp| &dp.value);
                        let exp_eph_ctr = exp_eph.map(|(c, _)| NormalizedNumber::Int(c));
                        assert_norm(
                            diffs,
                            eph_val == exp_eph_ctr.as_ref(),
                            &format!("normative.C6.cycle[{ci}].counter.ephemeral"),
                            format!("{exp_eph_ctr:?}"),
                            format!("{eph_val:?}"),
                            "c6.async.counter ephemeral series must be 10 -> absent -> 25 across cycles",
                        );
                    }
                    other => assert_norm(
                        diffs,
                        false,
                        &format!("normative.C6.cycle[{ci}].counter"),
                        "Sum",
                        format!("{other:?}"),
                        "c6.async.counter must be present as Sum in every cycle",
                    ),
                }
                match find_metric_in_cycle(cycle, "c6.async.updown").map(|m| &m.data) {
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality,
                        is_monotonic,
                        data_points,
                    }) => {
                        assert_norm(
                            diffs,
                            aggregation_temporality == "CUMULATIVE" && !*is_monotonic,
                            &format!("normative.C6.cycle[{ci}].updown.meta"),
                            "CUMULATIVE non-monotonic Sum",
                            format!("{aggregation_temporality}, monotonic={is_monotonic}"),
                            "c6.async.updown must be CUMULATIVE non-monotonic Sum",
                        );
                        let proc_val =
                            find_number_dp(data_points, "src", "proc").map(|dp| &dp.value);
                        assert_norm(
                            diffs,
                            proc_val == Some(&NormalizedNumber::Int(exp_ud)),
                            &format!("normative.C6.cycle[{ci}].updown.proc"),
                            format!("Int({exp_ud})"),
                            format!("{proc_val:?}"),
                            "c6.async.updown proc series must match expected cumulative value",
                        );
                        let eph_val =
                            find_number_dp(data_points, "src", "ephemeral").map(|dp| &dp.value);
                        let exp_eph_ud = exp_eph.map(|(_, u)| NormalizedNumber::Int(u));
                        assert_norm(
                            diffs,
                            eph_val == exp_eph_ud.as_ref(),
                            &format!("normative.C6.cycle[{ci}].updown.ephemeral"),
                            format!("{exp_eph_ud:?}"),
                            format!("{eph_val:?}"),
                            "c6.async.updown ephemeral series must be 5 -> absent -> 2 across cycles",
                        );
                    }
                    other => assert_norm(
                        diffs,
                        false,
                        &format!("normative.C6.cycle[{ci}].updown"),
                        "Sum",
                        format!("{other:?}"),
                        "c6.async.updown must be present as Sum in every cycle",
                    ),
                }
            }
        }
        "C7" => {
            let aligned = collapse_carryover_cycles(&cand.metric_cycles);
            assert_norm(
                diffs,
                aligned.len() == 2,
                "normative.C7.aligned_cycles",
                "2",
                aligned.len().to_string(),
                "C7 must produce 2 aligned async gauge cycles",
            );
            if let Some(c0) = aligned.first() {
                if let Some(NormalizedMetricData::Gauge { data_points }) =
                    find_metric_in_cycle(c0, "c7.async.gauge").map(|m| &m.data)
                {
                    let a_val = find_number_dp(data_points, "host", "a").map(|dp| &dp.value);
                    let b_val = find_number_dp(data_points, "host", "b").map(|dp| &dp.value);
                    assert_norm(
                        diffs,
                        a_val == Some(&NormalizedNumber::Int(10))
                            && b_val == Some(&NormalizedNumber::Int(20)),
                        "normative.C7.cycle[0]",
                        "host=a: Int(10), host=b: Int(20)",
                        format!("a={a_val:?}, b={b_val:?}"),
                        "C7 cycle 0 must emit host=a (10) and host=b (20)",
                    );
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.C7.cycle[0].gauge",
                        "Gauge",
                        "missing or wrong kind",
                        "c7.async.gauge must be present in cycle 0",
                    );
                }
            }
            if let Some(c1) = aligned.get(1) {
                if let Some(NormalizedMetricData::Gauge { data_points }) =
                    find_metric_in_cycle(c1, "c7.async.gauge").map(|m| &m.data)
                {
                    let a_val = find_number_dp(data_points, "host", "a").map(|dp| &dp.value);
                    let b_val = find_number_dp(data_points, "host", "b").map(|dp| &dp.value);
                    let c_val = find_number_dp(data_points, "host", "c").map(|dp| &dp.value);
                    assert_norm(
                        diffs,
                        a_val == Some(&NormalizedNumber::Int(15))
                            && b_val.is_none()
                            && c_val == Some(&NormalizedNumber::Int(30)),
                        "normative.C7.cycle[1]",
                        "host=a: Int(15), host=b: absent, host=c: Int(30)",
                        format!("a={a_val:?}, b={b_val:?}, c={c_val:?}"),
                        "C7 cycle 1 must emit host=a (15), host=c (30), and omit unobserved host=b",
                    );
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.C7.cycle[1].gauge",
                        "Gauge",
                        "missing or wrong kind",
                        "c7.async.gauge must be present in cycle 1",
                    );
                }
            }
        }
        "D1" => {
            assert_norm(
                diffs,
                cand.metric_cycles.len() >= 2,
                "normative.D1.cycles",
                ">= 2",
                cand.metric_cycles.len().to_string(),
                "expected multiple cumulative export cycles",
            );
            let mut first_start: Option<u64> = None;
            let mut prev_time: Option<u64> = None;
            for cycle in &cand.metric_cycles {
                for rm in cycle {
                    for sm in &rm.scope_metrics {
                        for m in &sm.metrics {
                            if let NormalizedMetricData::Sum {
                                aggregation_temporality,
                                data_points,
                                ..
                            } = &m.data
                            {
                                assert_norm(
                                    diffs,
                                    aggregation_temporality == "CUMULATIVE",
                                    "normative.D1.temporality",
                                    "CUMULATIVE",
                                    aggregation_temporality.clone(),
                                    "D1 must export CUMULATIVE temporality",
                                );
                                if let Some(dp) = data_points.first() {
                                    if let Some(prev) = first_start {
                                        assert_norm(
                                            diffs,
                                            dp.raw_start_time_unix_nano == prev,
                                            "normative.D1.sticky_start_time",
                                            prev.to_string(),
                                            dp.raw_start_time_unix_nano.to_string(),
                                            "cumulative start_time_unix_nano must stay sticky across cycles",
                                        );
                                    } else {
                                        first_start = Some(dp.raw_start_time_unix_nano);
                                    }
                                    if let Some(pt) = prev_time {
                                        assert_norm(
                                            diffs,
                                            dp.raw_time_unix_nano >= pt,
                                            "normative.D1.monotonic_time",
                                            format!(">= {pt}"),
                                            dp.raw_time_unix_nano.to_string(),
                                            "cumulative time_unix_nano must be monotonic across cycles",
                                        );
                                    }
                                    prev_time = Some(dp.raw_time_unix_nano);
                                }
                            }
                        }
                    }
                }
            }
            let aligned = collapse_carryover_cycles(&cand.metric_cycles);
            assert_norm(
                diffs,
                aligned.len() == 2,
                "normative.D1.aligned_cycles",
                "2 ([5, 12])",
                aligned.len().to_string(),
                "D1 must collapse idle carryover cycles into [5, 12]",
            );
            for (ci, expected) in [(0usize, 5_i64), (1, 12)] {
                if let Some(cycle) = aligned.get(ci) {
                    let val =
                        find_metric_in_cycle(cycle, "d1.cumulative.counter").and_then(|m| match &m
                            .data
                        {
                            NormalizedMetricData::Sum { data_points, .. } => {
                                find_number_dp(data_points, "env", "test").map(|dp| &dp.value)
                            }
                            _ => None,
                        });
                    assert_norm(
                        diffs,
                        val == Some(&NormalizedNumber::Int(expected)),
                        &format!("normative.D1.cycle[{ci}].value"),
                        format!("Int({expected})"),
                        format!("{val:?}"),
                        "D1 cumulative counter value must progress 5 -> 12",
                    );
                }
            }
        }
        "D2" => {
            let aligned = collapse_carryover_cycles(&cand.metric_cycles);
            assert_norm(
                diffs,
                aligned.len() == 2,
                "normative.D2.aligned_cycles",
                "2 (C1, C3)",
                aligned.len().to_string(),
                "D2 must collapse idle Cycle 2 carryover leaving active cycles [C1, C3]",
            );
            if aligned.len() == 2 {
                let c0 = aligned[0];
                let c1 = aligned[1];

                // d2.delta.counter: DELTA, 5 -> 3, strictly advancing start_time
                let ctr0 = find_metric_in_cycle(c0, "d2.delta.counter");
                let ctr1 = find_metric_in_cycle(c1, "d2.delta.counter");
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (ctr0.map(|m| &m.data), ctr1.map(|m| &m.data))
                {
                    let dp0 = find_number_dp(dps0, "op", "work");
                    let dp1 = find_number_dp(dps1, "op", "work");
                    assert_norm(
                        diffs,
                        t0 == "DELTA" && t1 == "DELTA" && *m0 && *m1,
                        "normative.D2.d2.delta.counter.temporality",
                        "DELTA monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "d2.delta.counter must be DELTA monotonic Sum in both active cycles",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(5))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(3)),
                        "normative.D2.d2.delta.counter.values",
                        "5 -> 3",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d2.delta.counter must reset between cycles (5 -> 3)",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano > d0.raw_start_time_unix_nano,
                            "normative.D2.d2.delta.counter.advancing_start_time",
                            format!("> {}", d0.raw_start_time_unix_nano),
                            d1.raw_start_time_unix_nano.to_string(),
                            "DELTA start_time_unix_nano must strictly advance across cycles",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D2.d2.delta.counter",
                        "present in C1 and C3",
                        format!("c0={}, c1={}", ctr0.is_some(), ctr1.is_some()),
                        "d2.delta.counter must be present in both active cycles",
                    );
                }

                // d2.delta.updown: CUMULATIVE, 10 -> 6, sticky start_time
                let ud0 = find_metric_in_cycle(c0, "d2.delta.updown");
                let ud1 = find_metric_in_cycle(c1, "d2.delta.updown");
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (ud0.map(|m| &m.data), ud1.map(|m| &m.data))
                {
                    let dp0 = find_number_dp(dps0, "op", "work");
                    let dp1 = find_number_dp(dps1, "op", "work");
                    assert_norm(
                        diffs,
                        t0 == "CUMULATIVE" && t1 == "CUMULATIVE" && !*m0 && !*m1,
                        "normative.D2.d2.delta.updown.temporality",
                        "CUMULATIVE non-monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "UpDownCounter under Delta preference must remain CUMULATIVE",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(10))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(6)),
                        "normative.D2.d2.delta.updown.values",
                        "10 -> 6",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d2.delta.updown must accumulate 10 -> 6",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano == d0.raw_start_time_unix_nano,
                            "normative.D2.d2.delta.updown.sticky_start_time",
                            d0.raw_start_time_unix_nano.to_string(),
                            d1.raw_start_time_unix_nano.to_string(),
                            "CUMULATIVE UpDownCounter start_time_unix_nano must remain sticky",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D2.d2.delta.updown",
                        "present in C1 and C3",
                        format!("c0={}, c1={}", ud0.is_some(), ud1.is_some()),
                        "d2.delta.updown must be present in both active cycles",
                    );
                }

                // d2.exp_hist: DELTA, C1 count=2 & scale < 20, C3 count=1 & scale == 20 restored
                let eh0 = find_metric_in_cycle(c0, "d2.exp_hist");
                let eh1 = find_metric_in_cycle(c1, "d2.exp_hist");
                if let (
                    Some(NormalizedMetricData::ExponentialHistogram {
                        aggregation_temporality: t0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::ExponentialHistogram {
                        aggregation_temporality: t1,
                        data_points: dps1,
                    }),
                ) = (eh0.map(|m| &m.data), eh1.map(|m| &m.data))
                {
                    let dp0 = find_exp_hist_dp(dps0, "op", "work");
                    let dp1 = find_exp_hist_dp(dps1, "op", "work");
                    assert_norm(
                        diffs,
                        t0 == "DELTA" && t1 == "DELTA",
                        "normative.D2.d2.exp_hist.temporality",
                        "DELTA",
                        format!("c0={t0}, c1={t1}"),
                        "d2.exp_hist must export DELTA temporality",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d0.count == 2 && d0.scale < 20,
                            "normative.D2.d2.exp_hist.cycle[0]",
                            "count=2, scale < 20",
                            format!("count={}, scale={}", d0.count, d0.scale),
                            "d2.exp_hist cycle 0 must downscale below 20 for [1.0, 1000.0]",
                        );
                        assert_norm(
                            diffs,
                            d1.count == 1 && d1.scale == 20,
                            "normative.D2.d2.exp_hist.cycle[1]",
                            "count=1, scale == 20",
                            format!("count={}, scale={}", d1.count, d1.scale),
                            "d2.exp_hist cycle 1 must restore max_scale=20 on DELTA reset",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D2.d2.exp_hist",
                        "ExponentialHistogram in C1 and C3",
                        format!("c0={}, c1={}", eh0.is_some(), eh1.is_some()),
                        "d2.exp_hist must be present in both active cycles",
                    );
                }
            }

            // Raw idle-cycle verification between C1 and C3
            let c1_raw_idx = cand.metric_cycles.iter().position(|c| {
                find_metric_in_cycle(c, "d2.delta.counter").is_some_and(|m| match &m.data {
                    NormalizedMetricData::Sum { data_points, .. } => {
                        find_number_dp(data_points, "op", "work")
                            .is_some_and(|dp| dp.value == NormalizedNumber::Int(5))
                    }
                    _ => false,
                })
            });
            let c3_raw_idx = c1_raw_idx.and_then(|start| {
                cand.metric_cycles
                    .iter()
                    .enumerate()
                    .skip(start + 1)
                    .find_map(|(i, c)| {
                        let is_c3 = find_metric_in_cycle(c, "d2.delta.counter").is_some_and(|m| {
                            match &m.data {
                                NormalizedMetricData::Sum { data_points, .. } => {
                                    find_number_dp(data_points, "op", "work")
                                        .is_some_and(|dp| dp.value == NormalizedNumber::Int(3))
                                }
                                _ => false,
                            }
                        });
                        is_c3.then_some(i)
                    })
            });
            if let (Some(i1), Some(i3)) = (c1_raw_idx, c3_raw_idx) {
                let mid = &cand.metric_cycles[i1 + 1..i3];
                let valid_idle_count =
                    mid.iter()
                        .filter(|c| {
                            let no_ctr = find_metric_in_cycle(c, "d2.delta.counter").is_none();
                            let no_exp = find_metric_in_cycle(c, "d2.exp_hist").is_none();
                            let ud_persists = find_metric_in_cycle(c, "d2.delta.updown")
                                .is_some_and(|m| match &m.data {
                                    NormalizedMetricData::Sum { data_points, .. } => {
                                        find_number_dp(data_points, "op", "work")
                                            .is_some_and(|dp| dp.value == NormalizedNumber::Int(10))
                                    }
                                    _ => false,
                                });
                            no_ctr && no_exp && ud_persists
                        })
                        .count();
                assert_norm(
                    diffs,
                    valid_idle_count >= 1,
                    "normative.D2.idle_cycle_omission",
                    ">= 1 idle cycle between C1 and C3 with DELTA metrics absent and updown=10",
                    format!(
                        "mid_cycles={}, valid_idle_cycles={valid_idle_count}",
                        mid.len()
                    ),
                    "idle Cycle 2 must omit DELTA metrics (d2.delta.counter, d2.exp_hist) while retaining CUMULATIVE d2.delta.updown=10",
                );
            } else {
                assert_norm(
                    diffs,
                    false,
                    "normative.D2.raw_cycle_bounds",
                    "raw C1 (counter=5) followed by C3 (counter=3)",
                    format!("c1_idx={c1_raw_idx:?}, c3_idx={c3_raw_idx:?}"),
                    "expected raw C1 and C3 cycles in D2",
                );
            }
        }
        "D3" => {
            let aligned = collapse_carryover_cycles(&cand.metric_cycles);
            assert_norm(
                diffs,
                aligned.len() == 2,
                "normative.D3.aligned_cycles",
                "2 (C1, C2)",
                aligned.len().to_string(),
                "D3 must produce 2 aligned active cycles",
            );
            if aligned.len() == 2 {
                let c0 = aligned[0];
                let c1 = aligned[1];

                // d3.lowmem.counter: DELTA, 4 -> 6, advancing start_time
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.counter").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.counter").map(|m| &m.data),
                ) {
                    let dp0 = find_number_dp(dps0, "tier", "lowmem");
                    let dp1 = find_number_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        t0 == "DELTA" && t1 == "DELTA" && *m0 && *m1,
                        "normative.D3.d3.lowmem.counter.temporality",
                        "DELTA monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "LowMemory preference: sync Counter -> DELTA",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(4))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(6)),
                        "normative.D3.d3.lowmem.counter.values",
                        "4 -> 6",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d3.lowmem.counter must emit DELTA values 4 -> 6",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano > d0.raw_start_time_unix_nano,
                            "normative.D3.d3.lowmem.counter.advancing_start_time",
                            format!("> {}", d0.raw_start_time_unix_nano),
                            d1.raw_start_time_unix_nano.to_string(),
                            "DELTA sync Counter start_time_unix_nano must strictly advance",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.counter",
                        "Sum in C1 and C2",
                        "missing",
                        "d3.lowmem.counter must be present in both cycles",
                    );
                }

                // d3.lowmem.hist: DELTA, (count=1, sum=25) -> (count=1, sum=75), advancing start_time
                if let (
                    Some(NormalizedMetricData::Histogram {
                        aggregation_temporality: t0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Histogram {
                        aggregation_temporality: t1,
                        data_points: dps1,
                    }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.hist").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.hist").map(|m| &m.data),
                ) {
                    let dp0 = find_hist_dp(dps0, "tier", "lowmem");
                    let dp1 = find_hist_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        t0 == "DELTA" && t1 == "DELTA",
                        "normative.D3.d3.lowmem.hist.temporality",
                        "DELTA",
                        format!("c0={t0}, c1={t1}"),
                        "LowMemory preference: sync Histogram -> DELTA",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d0.count == 1
                                && opt_f64_eq(d0.sum, Some(25.0))
                                && d1.count == 1
                                && opt_f64_eq(d1.sum, Some(75.0)),
                            "normative.D3.d3.lowmem.hist.values",
                            "(count=1, sum=25.0) -> (count=1, sum=75.0)",
                            format!(
                                "(count={}, sum={:?}) -> (count={}, sum={:?})",
                                d0.count, d0.sum, d1.count, d1.sum
                            ),
                            "d3.lowmem.hist must reset between cycles",
                        );
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano > d0.raw_start_time_unix_nano,
                            "normative.D3.d3.lowmem.hist.advancing_start_time",
                            format!("> {}", d0.raw_start_time_unix_nano),
                            d1.raw_start_time_unix_nano.to_string(),
                            "DELTA sync Histogram start_time_unix_nano must strictly advance",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.hist",
                        "Histogram in C1 and C2",
                        "missing",
                        "d3.lowmem.hist must be present in both cycles",
                    );
                }

                // d3.lowmem.updown: CUMULATIVE, 10 -> 7, sticky start_time
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.updown").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.updown").map(|m| &m.data),
                ) {
                    let dp0 = find_number_dp(dps0, "tier", "lowmem");
                    let dp1 = find_number_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        t0 == "CUMULATIVE" && t1 == "CUMULATIVE" && !*m0 && !*m1,
                        "normative.D3.d3.lowmem.updown.temporality",
                        "CUMULATIVE non-monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "LowMemory preference: sync UpDownCounter -> CUMULATIVE",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(10))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(7)),
                        "normative.D3.d3.lowmem.updown.values",
                        "10 -> 7",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d3.lowmem.updown must accumulate 10 -> 7",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano == d0.raw_start_time_unix_nano,
                            "normative.D3.d3.lowmem.updown.sticky_start_time",
                            d0.raw_start_time_unix_nano.to_string(),
                            d1.raw_start_time_unix_nano.to_string(),
                            "CUMULATIVE sync UpDownCounter start_time_unix_nano must remain sticky",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.updown",
                        "Sum in C1 and C2",
                        "missing",
                        "d3.lowmem.updown must be present in both cycles",
                    );
                }

                // d3.lowmem.obs_counter: CUMULATIVE monotonic, 100 -> 130, sticky start_time
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.obs_counter").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.obs_counter").map(|m| &m.data),
                ) {
                    let dp0 = find_number_dp(dps0, "tier", "lowmem");
                    let dp1 = find_number_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        t0 == "CUMULATIVE" && t1 == "CUMULATIVE" && *m0 && *m1,
                        "normative.D3.d3.lowmem.obs_counter.temporality",
                        "CUMULATIVE monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "LowMemory preference: async ObservableCounter -> CUMULATIVE",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(100))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(130)),
                        "normative.D3.d3.lowmem.obs_counter.values",
                        "100 -> 130",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d3.lowmem.obs_counter must emit CUMULATIVE values 100 -> 130",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano == d0.raw_start_time_unix_nano,
                            "normative.D3.d3.lowmem.obs_counter.sticky_start_time",
                            d0.raw_start_time_unix_nano.to_string(),
                            d1.raw_start_time_unix_nano.to_string(),
                            "CUMULATIVE async ObservableCounter start_time_unix_nano must remain sticky",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.obs_counter",
                        "Sum in C1 and C2",
                        "missing",
                        "d3.lowmem.obs_counter must be present in both cycles",
                    );
                }

                // d3.lowmem.obs_updown: CUMULATIVE non-monotonic, 50 -> 35, sticky start_time
                if let (
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t0,
                        is_monotonic: m0,
                        data_points: dps0,
                    }),
                    Some(NormalizedMetricData::Sum {
                        aggregation_temporality: t1,
                        is_monotonic: m1,
                        data_points: dps1,
                    }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.obs_updown").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.obs_updown").map(|m| &m.data),
                ) {
                    let dp0 = find_number_dp(dps0, "tier", "lowmem");
                    let dp1 = find_number_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        t0 == "CUMULATIVE" && t1 == "CUMULATIVE" && !*m0 && !*m1,
                        "normative.D3.d3.lowmem.obs_updown.temporality",
                        "CUMULATIVE non-monotonic",
                        format!("c0=({t0},{m0}), c1=({t1},{m1})"),
                        "LowMemory preference: async ObservableUpDownCounter -> CUMULATIVE",
                    );
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(50))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(35)),
                        "normative.D3.d3.lowmem.obs_updown.values",
                        "50 -> 35",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d3.lowmem.obs_updown must emit CUMULATIVE values 50 -> 35",
                    );
                    if let (Some(d0), Some(d1)) = (dp0, dp1) {
                        assert_norm(
                            diffs,
                            d1.raw_start_time_unix_nano == d0.raw_start_time_unix_nano,
                            "normative.D3.d3.lowmem.obs_updown.sticky_start_time",
                            d0.raw_start_time_unix_nano.to_string(),
                            d1.raw_start_time_unix_nano.to_string(),
                            "CUMULATIVE async ObservableUpDownCounter start_time_unix_nano must remain sticky",
                        );
                    }
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.obs_updown",
                        "Sum in C1 and C2",
                        "missing",
                        "d3.lowmem.obs_updown must be present in both cycles",
                    );
                }

                // d3.lowmem.obs_gauge: Gauge, 10 -> 20
                if let (
                    Some(NormalizedMetricData::Gauge { data_points: dps0 }),
                    Some(NormalizedMetricData::Gauge { data_points: dps1 }),
                ) = (
                    find_metric_in_cycle(c0, "d3.lowmem.obs_gauge").map(|m| &m.data),
                    find_metric_in_cycle(c1, "d3.lowmem.obs_gauge").map(|m| &m.data),
                ) {
                    let dp0 = find_number_dp(dps0, "tier", "lowmem");
                    let dp1 = find_number_dp(dps1, "tier", "lowmem");
                    assert_norm(
                        diffs,
                        dp0.map(|d| &d.value) == Some(&NormalizedNumber::Int(10))
                            && dp1.map(|d| &d.value) == Some(&NormalizedNumber::Int(20)),
                        "normative.D3.d3.lowmem.obs_gauge.values",
                        "10 -> 20",
                        format!("{:?} -> {:?}", dp0.map(|d| &d.value), dp1.map(|d| &d.value)),
                        "d3.lowmem.obs_gauge must emit Gauge values 10 -> 20",
                    );
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.D3.d3.lowmem.obs_gauge",
                        "Gauge in C1 and C2",
                        "missing",
                        "d3.lowmem.obs_gauge must be present in both cycles",
                    );
                }
            }

            // On any raw idle cycles strictly between C1 and C2, neither DELTA nor async metrics must re-emit.
            let c1_raw_idx = cand.metric_cycles.iter().position(|c| {
                find_metric_in_cycle(c, "d3.lowmem.counter").is_some_and(|m| match &m.data {
                    NormalizedMetricData::Sum { data_points, .. } => {
                        find_number_dp(data_points, "tier", "lowmem")
                            .is_some_and(|dp| dp.value == NormalizedNumber::Int(4))
                    }
                    _ => false,
                })
            });
            let c2_raw_idx = c1_raw_idx.and_then(|start| {
                cand.metric_cycles
                    .iter()
                    .enumerate()
                    .skip(start + 1)
                    .find_map(|(i, c)| {
                        let is_c2 =
                            find_metric_in_cycle(c, "d3.lowmem.counter").is_some_and(|m| match &m
                                .data
                            {
                                NormalizedMetricData::Sum { data_points, .. } => {
                                    find_number_dp(data_points, "tier", "lowmem")
                                        .is_some_and(|dp| dp.value == NormalizedNumber::Int(6))
                                }
                                _ => false,
                            });
                        is_c2.then_some(i)
                    })
            });
            if let (Some(i1), Some(i2)) = (c1_raw_idx, c2_raw_idx) {
                for (offset, idle) in cand.metric_cycles[i1 + 1..i2].iter().enumerate() {
                    let has_delta = idle
                        .iter()
                        .flat_map(|rm| &rm.scope_metrics)
                        .flat_map(|sm| &sm.metrics)
                        .any(metric_is_delta);
                    let has_async = [
                        "d3.lowmem.obs_counter",
                        "d3.lowmem.obs_updown",
                        "d3.lowmem.obs_gauge",
                    ]
                    .iter()
                    .any(|name| find_metric_in_cycle(idle, name).is_some());
                    assert_norm(
                        diffs,
                        !has_delta && !has_async,
                        &format!("normative.D3.idle[{offset}].no_delta_or_async"),
                        "0 DELTA and 0 async metrics",
                        format!("has_delta={has_delta}, has_async={has_async}"),
                        "idle ticks between C1 and C2 must not re-emit DELTA or unobserved async metrics",
                    );
                }
            }
        }
        "E1" => {
            for (expected_name, expected_desc) in [
                ("http.server.renamed", "Renamed via wildcard view"),
                ("db.query.time_ms", "Matched single-char glob and unit"),
                ("e1.meter.matched", "Matched by full meter identity"),
            ] {
                let m = find_metric(cand, expected_name);
                assert_norm(
                    diffs,
                    m.is_some_and(|x| x.description == expected_desc),
                    &format!("normative.E1.{expected_name}"),
                    expected_desc,
                    m.map(|x| x.description.clone())
                        .unwrap_or_else(|| "<missing>".to_owned()),
                    "view rename and description override must apply",
                );
            }
        }
        "E2" => {
            let has_debug = all_metrics(cand)
                .iter()
                .any(|m| m.name.starts_with("internal.debug."));
            assert_norm(
                diffs,
                !has_debug,
                "normative.E2.drop",
                "zero internal.debug.* metrics",
                "found internal.debug.* metric",
                "drop view must suppress matching instruments",
            );
            let exp_m = find_metric(cand, "rpc.duration.exp");
            let expl_m = find_metric(cand, "rpc.duration.explicit");
            assert_norm(
                diffs,
                exp_m.is_some() && expl_m.is_some(),
                "normative.E2.fanout",
                "both rpc.duration.explicit and rpc.duration.exp",
                format!("explicit={}, exp={}", expl_m.is_some(), exp_m.is_some()),
                "multi-view fan-out must produce both streams",
            );
        }
        "E3" => {
            if let Some(m) = find_metric(cand, "http.requests")
                && let NormalizedMetricData::Sum { data_points, .. } = &m.data
            {
                assert_norm(
                    diffs,
                    data_points.len() == 1,
                    "normative.E3.series_count",
                    "1 merged series",
                    data_points.len().to_string(),
                    "attribute_keys filtering must merge series differing only in excluded keys",
                );
                if let Some(dp) = data_points.first() {
                    let keys: HashSet<&str> =
                        dp.attributes.iter().map(|a| a.key.as_str()).collect();
                    assert_norm(
                        diffs,
                        !keys.contains("tenant") && !keys.contains("request.id"),
                        "normative.E3.excluded_keys",
                        "tenant and request.id absent",
                        format!("{keys:?}"),
                        "excluded must override included and drop unlisted keys",
                    );
                }
            }
        }
        "E4" => {
            if let Some(m) = find_metric(cand, "e4.hist.custom")
                && let NormalizedMetricData::Histogram { data_points, .. } = &m.data
                && let Some(dp) = data_points.first()
            {
                assert_norm(
                    diffs,
                    dp.explicit_bounds == vec![1.0, 10.0, 100.0]
                        && dp.min.is_none()
                        && dp.max.is_none(),
                    "normative.E4.custom_hist",
                    "bounds=[1,10,100], min=None, max=None",
                    format!(
                        "bounds={:?}, min={:?}, max={:?}",
                        dp.explicit_bounds, dp.min, dp.max
                    ),
                    "record_min_max: false must omit min/max and apply custom boundaries",
                );
            }
            if let Some(m) = find_metric(cand, "e4.hist.as_sum") {
                assert_norm(
                    diffs,
                    matches!(m.data, NormalizedMetricData::Sum { .. }),
                    "normative.E4.hist_as_sum",
                    "Sum",
                    format!("{:?}", std::mem::discriminant(&m.data)),
                    "sum view override on Histogram must export Sum",
                );
            }
            if let Some(m) = find_metric(cand, "e4.hist.empty_bounds")
                && let NormalizedMetricData::Histogram { data_points, .. } = &m.data
                && let Some(dp) = data_points.first()
            {
                assert_norm(
                    diffs,
                    dp.explicit_bounds.is_empty(),
                    "normative.E4.empty_bounds",
                    "[]",
                    format!("{:?}", dp.explicit_bounds),
                    "boundaries: [] must produce empty explicit_bounds",
                );
            }
        }
        "E5" => {
            // Per OTel Metrics SDK spec (`metrics/sdk.md:904-928`), an SDK MUST guarantee that
            // overflow does not happen when distinct non-overflow attribute sets <= limit, and
            // cumulative synchronous instruments MUST continue exporting all `limit` attribute
            // sets observed prior to overflow alongside the single `{otel.metric.overflow: true}`
            // data point (conserving the total sum without dropping or double-counting).
            for (name, limit) in [("e5.default_limited", 5usize), ("e5.view_limited", 3usize)] {
                if let Some(m) = find_metric(cand, name)
                    && let NormalizedMetricData::Sum { data_points, .. } = &m.data
                {
                    let total_sum: f64 =
                        data_points.iter().filter_map(|dp| dp.value.as_f64()).sum();
                    let overflow_dps: Vec<_> = data_points
                        .iter()
                        .filter(|dp| {
                            dp.attributes.iter().any(|a| {
                                a.key == "otel.metric.overflow"
                                    && a.value == NormalizedAnyValue::Bool(true)
                            })
                        })
                        .collect();
                    let regular_count = data_points.len().saturating_sub(overflow_dps.len());
                    let overflow_only_attr =
                        overflow_dps.len() == 1 && overflow_dps[0].attributes.len() == 1;
                    assert_norm(
                        diffs,
                        regular_count == limit && overflow_only_attr && approx_eq(total_sum, 8.0),
                        &format!("normative.E5.{name}"),
                        format!("regular={limit}, overflow=1 (single attr), sum=8"),
                        format!(
                            "regular={}, overflow={} (only_attr={}), sum={}",
                            regular_count,
                            overflow_dps.len(),
                            overflow_only_attr,
                            total_sum
                        ),
                        "cardinality limit must retain `limit` regular series, emit 1 `{otel.metric.overflow: true}` bucket, and conserve total sum (metrics/sdk.md:904-928)",
                    );
                }
            }
        }
        "F1_always_off" => {
            let ex_count = count_all_exemplars(cand);
            assert_norm(
                diffs,
                ex_count == 0,
                "normative.F1_always_off.exemplars",
                "0",
                ex_count.to_string(),
                "always_off exemplar_filter must emit 0 exemplars",
            );
        }
        "F1_always_on" => {
            let ex_count = count_all_exemplars(cand);
            assert_norm(
                diffs,
                ex_count >= 3,
                "normative.F1_always_on.exemplars",
                ">= 3 (sampled, unsampled, traceless)",
                ex_count.to_string(),
                "always_on exemplar_filter must retain sampled, unsampled, and traceless exemplars",
            );
            if let Some(m) = find_metric(cand, "f1.exemplar.counter")
                && let NormalizedMetricData::Sum { data_points, .. } = &m.data
            {
                let dp_for_ctx = |ctx_val: &str| {
                    data_points.iter().find(|dp| {
                        dp.attributes.iter().any(|a| {
                            a.key == "ctx"
                                && a.value == NormalizedAnyValue::String(ctx_val.to_owned())
                        })
                    })
                };
                if let Some(dp_none) = dp_for_ctx("none") {
                    let has_traceless = dp_none
                        .exemplars
                        .iter()
                        .any(|ex| ex.trace_id.is_empty() && ex.span_id.is_empty());
                    assert_norm(
                        diffs,
                        dp_none.exemplars.len() == 1 && has_traceless,
                        "normative.F1_always_on.traceless_exemplar",
                        "1 exemplar with empty trace_id and span_id",
                        format!("{:?}", dp_none.exemplars),
                        "always_on must record traceless measurements with empty trace_id and span_id",
                    );
                }
                if let Some(dp_sampled) = dp_for_ctx("sampled") {
                    let has_sampled = dp_sampled
                        .exemplars
                        .iter()
                        .any(|ex| !ex.trace_id.is_empty() && !ex.span_id.is_empty());
                    assert_norm(
                        diffs,
                        dp_sampled.exemplars.len() == 1 && has_sampled,
                        "normative.F1_always_on.sampled_exemplar",
                        "1 exemplar with non-empty trace_id/span_id",
                        format!("{:?}", dp_sampled.exemplars),
                        "always_on must retain sampled SpanContext exemplars",
                    );
                }
                if let Some(dp_unsampled) = dp_for_ctx("unsampled") {
                    let sampled_tid = dp_for_ctx("sampled")
                        .and_then(|dp| dp.exemplars.first())
                        .map(|ex| ex.trace_id.as_str())
                        .unwrap_or("");
                    let has_unsampled = dp_unsampled.exemplars.iter().any(|ex| {
                        !ex.trace_id.is_empty()
                            && !ex.span_id.is_empty()
                            && ex.trace_id != sampled_tid
                    });
                    assert_norm(
                        diffs,
                        dp_unsampled.exemplars.len() == 1 && has_unsampled,
                        "normative.F1_always_on.unsampled_exemplar",
                        "1 exemplar with non-empty unsampled trace_id/span_id",
                        format!("{:?}", dp_unsampled.exemplars),
                        "always_on must retain unsampled SpanContext exemplars",
                    );
                }
            }
        }
        "F2" => {
            if let Some(m) = find_metric(cand, "f2.http.requests")
                && let NormalizedMetricData::Sum { data_points, .. } = &m.data
                && let Some(dp) = data_points.first()
            {
                let dp_keys: HashSet<&str> = dp.attributes.iter().map(|a| a.key.as_str()).collect();
                assert_norm(
                    diffs,
                    dp_keys.contains("http.method") && dp_keys.len() == 1,
                    "normative.F2.dp_attrs",
                    "{http.method}",
                    format!("{dp_keys:?}"),
                    "view must retain only http.method on data point",
                );
                let has_filtered = dp.exemplars.iter().any(|ex| {
                    let fkeys: HashSet<&str> = ex
                        .filtered_attributes
                        .iter()
                        .map(|a| a.key.as_str())
                        .collect();
                    fkeys.contains("request.id")
                        && fkeys.contains("user.tier")
                        && !fkeys.contains("http.method")
                });
                assert_norm(
                    diffs,
                    has_filtered,
                    "normative.F2.filtered_attributes",
                    "{request.id, user.tier} (excluding http.method)",
                    format!("{:?}", dp.exemplars),
                    "exemplar filtered_attributes must contain dropped keys and never duplicate retained keys",
                );
            }
        }
        "F3" => {
            // Genuine OTel Metrics SDK reservoir invariants (metrics/sdk.md#exemplar-defaults,
            // #simplefixedsizeexemplarreservoir, #alignedhistogrambucketexemplarreservoir).
            // Exact otlp-mmap reservoir capacities (2 for Sum/Gauge, 8 for ExpHist) are guarded
            // separately in tests/equivalence/conformance.yaml rather than asserted as normative
            // OTel MUSTs.
            const F3_MEASUREMENTS: usize = 30;
            const F3_EXP_HIST_MAX_BUCKETS: usize = 20;

            if let Some(m) = find_metric(cand, "f3.counter") {
                let actual = count_metric_exemplars(m);
                assert_norm(
                    diffs,
                    (1..=F3_MEASUREMENTS).contains(&actual),
                    "normative.F3.f3.counter.exemplars",
                    format!("1..={F3_MEASUREMENTS}"),
                    actual.to_string(),
                    "SimpleFixedSizeExemplarReservoir must retain >= 1 bounded exemplar for Sum",
                );
            }
            if let Some(m) = find_metric(cand, "f3.gauge") {
                let actual = count_metric_exemplars(m);
                assert_norm(
                    diffs,
                    (1..=F3_MEASUREMENTS).contains(&actual),
                    "normative.F3.f3.gauge.exemplars",
                    format!("1..={F3_MEASUREMENTS}"),
                    actual.to_string(),
                    "SimpleFixedSizeExemplarReservoir must retain >= 1 bounded exemplar for Gauge",
                );
            }
            if let Some(m) = find_metric(cand, "f3.explicit_hist") {
                let actual = count_metric_exemplars(m);
                assert_norm(
                    diffs,
                    actual == 4,
                    "normative.F3.f3.explicit_hist.exemplars",
                    "4",
                    actual.to_string(),
                    "AlignedHistogramBucketExemplarReservoir must retain 1 exemplar per hit ExplicitBucketHistogram bucket (4 hit buckets)",
                );
            }
            if let Some(m) = find_metric(cand, "f3.exp_hist") {
                let actual = count_metric_exemplars(m);
                let upper = F3_EXP_HIST_MAX_BUCKETS.min(20);
                assert_norm(
                    diffs,
                    (1..=upper).contains(&actual),
                    "normative.F3.f3.exp_hist.exemplars",
                    format!("1..={upper}"),
                    actual.to_string(),
                    "ExponentialHistogram reservoir must retain 1..=min(20, max_buckets) exemplars",
                );
            }
        }
        "F4" => {
            assert_norm(
                diffs,
                cand.metric_cycles.len() >= 2,
                "normative.F4.cycles",
                ">= 2 cycles",
                cand.metric_cycles.len().to_string(),
                "F4 requires at least 2 cumulative export cycles",
            );
            let mut first_start: Option<u64> = None;
            for cycle in &cand.metric_cycles {
                if let Some(NormalizedMetricData::Sum { data_points, .. }) =
                    find_metric_in_cycle(cycle, "f4.counter").map(|m| &m.data)
                    && let Some(dp) = find_number_dp(data_points, "op", "read")
                {
                    if let Some(prev) = first_start {
                        assert_norm(
                            diffs,
                            dp.raw_start_time_unix_nano == prev,
                            "normative.F4.sticky_start_time",
                            prev.to_string(),
                            dp.raw_start_time_unix_nano.to_string(),
                            "F4 cumulative start_time_unix_nano must stay sticky across cycles",
                        );
                    } else {
                        first_start = Some(dp.raw_start_time_unix_nano);
                    }
                }
            }
            if cand.metric_cycles.len() >= 2 {
                let first_dp = find_metric_in_cycle(&cand.metric_cycles[0], "f4.counter").and_then(
                    |m| match &m.data {
                        NormalizedMetricData::Sum { data_points, .. } => {
                            find_number_dp(data_points, "op", "read")
                        }
                        _ => None,
                    },
                );
                let last_dp = cand
                    .metric_cycles
                    .last()
                    .and_then(|c| find_metric_in_cycle(c, "f4.counter"))
                    .and_then(|m| match &m.data {
                        NormalizedMetricData::Sum { data_points, .. } => {
                            find_number_dp(data_points, "op", "read")
                        }
                        _ => None,
                    });
                if let Some(dp0) = first_dp {
                    let all_traced = !dp0.exemplars.is_empty()
                        && dp0
                            .exemplars
                            .iter()
                            .all(|ex| !ex.trace_id.is_empty() && !ex.span_id.is_empty());
                    assert_norm(
                        diffs,
                        dp0.value == NormalizedNumber::Int(5) && all_traced,
                        "normative.F4.cycle[0]",
                        "value=Int(5), exemplars >= 1 with trace_id/span_id",
                        format!("value={:?}, exemplars={:?}", dp0.value, dp0.exemplars),
                        "F4 cycle 0 must have value 5 and >= 1 trace-correlated exemplar",
                    );
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.F4.cycle[0]",
                        "f4.counter op=read",
                        "missing",
                        "f4.counter op=read must be present in cycle 0",
                    );
                }
                if let Some(dp_last) = last_dp {
                    assert_norm(
                        diffs,
                        dp_last.value == NormalizedNumber::Int(5) && dp_last.exemplars.is_empty(),
                        "normative.F4.reset",
                        "value=Int(5), final_cycle exemplars == 0",
                        format!(
                            "value={:?}, final_cycle_exemplars={}",
                            dp_last.value,
                            dp_last.exemplars.len()
                        ),
                        "exemplars must reset unconditionally to 0 after export in Cumulative mode",
                    );
                } else {
                    assert_norm(
                        diffs,
                        false,
                        "normative.F4.reset",
                        "f4.counter op=read",
                        "missing",
                        "f4.counter op=read must be present in final cycle",
                    );
                }
            }
        }
        "G3" => {
            let logs = all_logs_with_scope(cand);
            let has_noisy = logs.iter().any(|(s, _)| s.starts_with("noisy."));
            assert_norm(
                diffs,
                !has_noisy,
                "normative.G3.noisy",
                "0 logs from noisy.*",
                "found noisy.* log",
                "enabled: false must suppress noisy.* logger",
            );
            let has_default_unspec = logs
                .iter()
                .any(|(s, lr)| *s == "app.default" && lr.severity_number == 0);
            assert_norm(
                diffs,
                has_default_unspec,
                "normative.G3.unspec_bypass",
                "severity 0 log preserved",
                has_default_unspec.to_string(),
                "UNSPECIFIED (0) severity must bypass minimum_severity filter",
            );
            let has_default_debug = logs
                .iter()
                .any(|(s, lr)| *s == "app.default" && lr.severity_number == 5);
            assert_norm(
                diffs,
                !has_default_debug,
                "normative.G3.default_min_sev",
                "DEBUG dropped on app.default",
                has_default_debug.to_string(),
                "default minimum_severity: info must drop DEBUG logs",
            );
        }
        "G4" => {
            let logs = all_logs_with_scope(cand);
            assert_norm(
                diffs,
                !logs.is_empty(),
                "normative.G4.logs",
                ">= 1 log",
                "0",
                "expected log record for G4 limits check",
            );
            if let Some((_, lr)) = logs.first() {
                if let NormalizedAnyValue::String(ref body_str) = lr.body {
                    assert_norm(
                        diffs,
                        body_str.len() >= 200,
                        "normative.G4.body_exempt",
                        "len >= 200 (exempt from truncation)",
                        body_str.len().to_string(),
                        "log body MUST be exempt from attribute_value_length_limit",
                    );
                }
                assert_norm(
                    diffs,
                    lr.attributes.len() <= 2 && lr.dropped_attributes_count == 3,
                    "normative.G4.attr_limits",
                    "len <= 2 && dropped == 3",
                    format!(
                        "len={}, dropped={}",
                        lr.attributes.len(),
                        lr.dropped_attributes_count
                    ),
                    "log attribute_count_limit=2 must cap attrs and report dropped_attributes_count=3",
                );
                for attr in &lr.attributes {
                    if let NormalizedAnyValue::String(ref s) = attr.value {
                        assert_norm(
                            diffs,
                            s.len() <= 8,
                            &format!("normative.G4.attr[{}].len", attr.key),
                            "<= 8",
                            s.len().to_string(),
                            "log attribute_value_length_limit=8 must truncate string attributes",
                        );
                    }
                }
            }
        }
        "H1_disabled" => {
            let empty = cand.traces.is_empty() && cand.metrics.is_empty() && cand.logs.is_empty();
            assert_norm(
                diffs,
                empty,
                "normative.H1_disabled.empty",
                "0 spans, 0 metrics, 0 logs",
                format!(
                    "traces={}, metrics={}, logs={}",
                    cand.traces.len(),
                    cand.metrics.len(),
                    cand.logs.len()
                ),
                "disabled: true must export zero telemetry",
            );
        }
        "H1_otap" => {
            assert_norm(
                diffs,
                !cand.traces.is_empty() && !cand.metrics.is_empty() && !cand.logs.is_empty(),
                "normative.H1_otap.all_signals",
                "traces, metrics, and logs decoded from OTAP",
                format!(
                    "traces={}, metrics={}, logs={}",
                    cand.traces.len(),
                    cand.metrics.len(),
                    cand.logs.len()
                ),
                "OTAP/gRPC export must deliver all three signals cleanly",
            );
        }
        "H2" => {
            let mut distinct_services: HashSet<String> = HashSet::new();
            for r in cand
                .traces
                .iter()
                .map(|x| &x.resource)
                .chain(cand.metrics.iter().map(|x| &x.resource))
                .chain(cand.logs.iter().map(|x| &x.resource))
            {
                if let Some(NormalizedAnyValue::String(svc)) = r.get_attr("service.name") {
                    distinct_services.insert(svc.clone());
                }
            }
            assert_norm(
                diffs,
                distinct_services.len() >= 2,
                "normative.H2.multifile_resources",
                ">= 2 distinct services (audit-app.otlp + app.otlp)",
                format!("{distinct_services:?}"),
                "multi-file directory mode must discover and drain both policy-matched files",
            );
        }
        _ => {}
    }
}

fn count_metric_exemplars(m: &NormalizedMetric) -> usize {
    match &m.data {
        NormalizedMetricData::Sum { data_points, .. }
        | NormalizedMetricData::Gauge { data_points } => {
            data_points.iter().map(|dp| dp.exemplars.len()).sum()
        }
        NormalizedMetricData::Histogram { data_points, .. } => {
            data_points.iter().map(|dp| dp.exemplars.len()).sum()
        }
        NormalizedMetricData::ExponentialHistogram { data_points, .. } => {
            data_points.iter().map(|dp| dp.exemplars.len()).sum()
        }
        NormalizedMetricData::Summary { .. } | NormalizedMetricData::Empty => 0,
    }
}

fn count_all_exemplars(t: &NormalizedTelemetry) -> usize {
    all_metrics(t).into_iter().map(count_metric_exemplars).sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenarios::find_scenario;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{
        AnyValue, InstrumentationScope, KeyValue, any_value::Value as ProtoAnyVal,
    };
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
        metric::Data as MetricData, number_data_point::Value as NumberVal,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;

    fn kv_str(key: &str, val: &str) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(ProtoAnyVal::StringValue(val.to_owned())),
            }),
        }
    }

    fn sdk_resource(sdk_name: &str, sdk_lang: &str) -> Resource {
        Resource {
            attributes: vec![
                kv_str("service.name", "conformance-svc"),
                kv_str("telemetry.sdk.name", sdk_name),
                kv_str("telemetry.sdk.language", sdk_lang),
                kv_str("telemetry.sdk.version", "0.2.0"),
            ],
            ..Default::default()
        }
    }

    fn make_sum_capture(val: f64, sdk_name: &str) -> CapturedTelemetry {
        CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(sdk_resource(sdk_name, "rust")),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(InstrumentationScope {
                            name: "test.meter".to_owned(),
                            ..Default::default()
                        }),
                        metrics: vec![Metric {
                            name: "req.count".to_owned(),
                            description: "total requests".to_owned(),
                            unit: "1".to_owned(),
                            data: Some(MetricData::Sum(Sum {
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                                is_monotonic: true,
                                data_points: vec![NumberDataPoint {
                                    value: Some(NumberVal::AsDouble(val)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
        }
    }

    #[test]
    fn diff_passes_within_float_tolerance_and_strips_sdk_name() {
        let sc = find_scenario("C1").unwrap();
        let base = make_sum_capture(10.0, "opentelemetry");
        let cand = make_sum_capture(10.0 + 1e-12, "otlp-mmap");
        let out = compare_scenario(sc, Some(&base), &cand);
        assert!(out.diffs.is_empty(), "unexpected diffs: {:?}", out.diffs);
    }

    #[test]
    fn diff_detects_value_mismatch() {
        let sc = find_scenario("C1").unwrap();
        let base = make_sum_capture(10.0, "opentelemetry");
        let cand = make_sum_capture(12.5, "otlp-mmap");
        let out = compare_scenario(sc, Some(&base), &cand);
        assert_eq!(out.diffs.len(), 1);
        assert_eq!(out.diffs[0].category, DiffCategory::ValueMismatch);
        assert!(out.diffs[0].path.contains("req.count"));
    }

    #[test]
    fn normative_h1_disabled_fails_on_non_empty_telemetry() {
        let sc = find_scenario("H1_disabled").unwrap();
        let non_empty = make_sum_capture(1.0, "otlp-mmap");
        let out = compare_scenario(sc, None, &non_empty);
        assert_eq!(out.diffs.len(), 1);
        assert_eq!(out.diffs[0].category, DiffCategory::NormativeViolation);
    }

    #[test]
    fn normative_f3_checks_otel_spec_reservoir_invariants_not_hardcoded_collector_sizes() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
            HistogramDataPoint,
        };

        let make_exemplars = |n: usize| -> Vec<Exemplar> {
            (0..n)
                .map(|i| Exemplar {
                    time_unix_nano: 1_000 + i as u64,
                    ..Default::default()
                })
                .collect()
        };

        let make_f3 =
            |sum_n: usize, gauge_n: usize, hist_n: usize, exp_n: usize| CapturedTelemetry {
                traces: vec![],
                logs: vec![],
                metrics: vec![ExportMetricsServiceRequest {
                    resource_metrics: vec![ResourceMetrics {
                        resource: Some(sdk_resource("otlp-mmap", "rust")),
                        scope_metrics: vec![ScopeMetrics {
                            scope: Some(InstrumentationScope {
                                name: "conformance.f3".to_owned(),
                                ..Default::default()
                            }),
                            metrics: vec![
                                Metric {
                                    name: "f3.counter".to_owned(),
                                    data: Some(MetricData::Sum(Sum {
                                        aggregation_temporality: AggregationTemporality::Cumulative
                                            as i32,
                                        is_monotonic: true,
                                        data_points: vec![NumberDataPoint {
                                            value: Some(NumberVal::AsInt(465)),
                                            exemplars: make_exemplars(sum_n),
                                            ..Default::default()
                                        }],
                                    })),
                                    ..Default::default()
                                },
                                Metric {
                                    name: "f3.gauge".to_owned(),
                                    data: Some(MetricData::Gauge(Gauge {
                                        data_points: vec![NumberDataPoint {
                                            value: Some(NumberVal::AsDouble(30.0)),
                                            exemplars: make_exemplars(gauge_n),
                                            ..Default::default()
                                        }],
                                    })),
                                    ..Default::default()
                                },
                                Metric {
                                    name: "f3.explicit_hist".to_owned(),
                                    data: Some(MetricData::Histogram(Histogram {
                                        aggregation_temporality: AggregationTemporality::Cumulative
                                            as i32,
                                        data_points: vec![HistogramDataPoint {
                                            count: 30,
                                            explicit_bounds: vec![10.0, 50.0, 100.0],
                                            bucket_counts: vec![8, 8, 7, 7],
                                            exemplars: make_exemplars(hist_n),
                                            ..Default::default()
                                        }],
                                    })),
                                    ..Default::default()
                                },
                                Metric {
                                    name: "f3.exp_hist".to_owned(),
                                    data: Some(MetricData::ExponentialHistogram(
                                        ExponentialHistogram {
                                            aggregation_temporality:
                                                AggregationTemporality::Cumulative as i32,
                                            data_points: vec![ExponentialHistogramDataPoint {
                                                count: 30,
                                                exemplars: make_exemplars(exp_n),
                                                ..Default::default()
                                            }],
                                        },
                                    )),
                                    ..Default::default()
                                },
                            ],
                            schema_url: String::new(),
                        }],
                        schema_url: String::new(),
                    }],
                }],
            };

        let sc = find_scenario("F3").unwrap();

        // Both otlp-mmap capacities (2, 2, 4, 8) and spec-default capacities (1, 1, 4, 20) satisfy normative invariants.
        let out_mmap = compare_scenario(sc, None, &make_f3(2, 2, 4, 8));
        assert!(
            out_mmap.diffs.is_empty(),
            "unexpected diffs for mmap capacities: {:?}",
            out_mmap.diffs
        );
        let out_spec = compare_scenario(sc, None, &make_f3(1, 16, 4, 20));
        assert!(
            out_spec.diffs.is_empty(),
            "unexpected diffs for spec capacities: {:?}",
            out_spec.diffs
        );

        // Zero exemplars, wrong explicit bucket count, or exceeding min(20, max_buckets) MUST fail normatively.
        let out_bad = compare_scenario(sc, None, &make_f3(0, 31, 3, 21));
        assert_eq!(out_bad.diffs.len(), 4);
        assert!(
            out_bad
                .diffs
                .iter()
                .all(|d| d.category == DiffCategory::NormativeViolation)
        );
    }

    #[test]
    fn normative_e5_enforces_exact_regular_limit_plus_overflow() {
        let make_e5 = |def_regular: usize, view_regular: usize| -> CapturedTelemetry {
            let make_sum = |name: &str, regular: usize| -> Metric {
                let mut dps: Vec<NumberDataPoint> = (0..regular)
                    .map(|i| NumberDataPoint {
                        attributes: vec![KeyValue {
                            key: "user_id".to_owned(),
                            key_strindex: 0,
                            value: Some(AnyValue {
                                value: Some(ProtoAnyVal::StringValue(format!("u{i}"))),
                            }),
                        }],
                        value: Some(NumberVal::AsInt(1)),
                        ..Default::default()
                    })
                    .collect();
                dps.push(NumberDataPoint {
                    attributes: vec![KeyValue {
                        key: "otel.metric.overflow".to_owned(),
                        key_strindex: 0,
                        value: Some(AnyValue {
                            value: Some(ProtoAnyVal::BoolValue(true)),
                        }),
                    }],
                    value: Some(NumberVal::AsInt(8 - regular as i64)),
                    ..Default::default()
                });
                Metric {
                    name: name.to_owned(),
                    data: Some(MetricData::Sum(Sum {
                        aggregation_temporality: AggregationTemporality::Cumulative as i32,
                        is_monotonic: true,
                        data_points: dps,
                    })),
                    ..Default::default()
                }
            };
            CapturedTelemetry {
                traces: vec![],
                logs: vec![],
                metrics: vec![ExportMetricsServiceRequest {
                    resource_metrics: vec![ResourceMetrics {
                        resource: Some(sdk_resource("otlp-mmap", "rust")),
                        scope_metrics: vec![ScopeMetrics {
                            scope: Some(InstrumentationScope {
                                name: "conformance.e5".to_owned(),
                                ..Default::default()
                            }),
                            metrics: vec![
                                make_sum("e5.default_limited", def_regular),
                                make_sum("e5.view_limited", view_regular),
                            ],
                            schema_url: String::new(),
                        }],
                        ..Default::default()
                    }],
                }],
            }
        };

        let sc = find_scenario("E5").unwrap();
        let out_ok = compare_scenario(sc, None, &make_e5(5, 3));
        assert!(
            out_ok.diffs.is_empty(),
            "limit regular + 1 overflow must pass: {:?}",
            out_ok.diffs
        );

        // Off-by-one (limit - 1 regular + 1 overflow) MUST fail normatively.
        let out_off_by_one = compare_scenario(sc, None, &make_e5(4, 2));
        assert_eq!(out_off_by_one.diffs.len(), 2);
        assert!(
            out_off_by_one
                .diffs
                .iter()
                .all(|d| d.category == DiffCategory::NormativeViolation)
        );
    }

    #[test]
    fn sdk_resource_attrs_enforcement_catches_missing_or_mismatched_values() {
        let sc = find_scenario("C1").unwrap();
        let valid = make_sum_capture(10.0, "otlp-mmap");
        let ok = compare_scenario_with_language(sc, Some("rust"), None, &valid);
        assert!(ok.diffs.is_empty(), "unexpected diffs: {:?}", ok.diffs);

        // Wrong language -> NormativeViolation
        let wrong_lang = compare_scenario_with_language(sc, Some("go"), None, &valid);
        assert!(
            wrong_lang
                .diffs
                .iter()
                .any(|d| d.category == DiffCategory::NormativeViolation
                    && d.path.contains("telemetry_sdk[0].language")),
            "expected language violation, got {:?}",
            wrong_lang.diffs
        );

        // Wrong telemetry.sdk.name -> NormativeViolation
        let wrong_name = make_sum_capture(10.0, "opentelemetry");
        let bad_name = compare_scenario_with_language(sc, Some("rust"), None, &wrong_name);
        assert!(
            bad_name
                .diffs
                .iter()
                .any(|d| d.category == DiffCategory::NormativeViolation
                    && d.path.contains("telemetry_sdk[0].name")),
            "expected name violation, got {:?}",
            bad_name.diffs
        );

        // Missing telemetry.sdk.* -> NormativeViolation
        let missing = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(Resource {
                        attributes: vec![kv_str("service.name", "conformance-svc")],
                        ..Default::default()
                    }),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(InstrumentationScope {
                            name: "conformance.c1".to_owned(),
                            ..Default::default()
                        }),
                        metrics: vec![Metric {
                            name: "c1.int.counter".to_owned(),
                            data: Some(MetricData::Sum(Sum {
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                                is_monotonic: true,
                                data_points: vec![NumberDataPoint {
                                    value: Some(NumberVal::AsInt(5)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        }],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            }],
        };
        let bad_missing = compare_scenario_with_language(sc, Some("rust"), None, &missing);
        assert!(
            bad_missing
                .diffs
                .iter()
                .any(|d| d.category == DiffCategory::NormativeViolation
                    && d.path == "normative.resource.telemetry_sdk"),
            "expected missing telemetry.sdk.* violation, got {:?}",
            bad_missing.diffs
        );
    }

    #[test]
    fn carryover_collapsing_filters_cumulative_carryover_and_preserves_delta_and_changes() {
        let make_batch = |metrics: Vec<Metric>| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(sdk_resource("otlp-mmap", "go")),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "conformance.d3".to_owned(),
                        ..Default::default()
                    }),
                    metrics,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let make_sum = |name: &str, temp: AggregationTemporality, mono: bool, v: i64| Metric {
            name: name.to_owned(),
            data: Some(MetricData::Sum(Sum {
                aggregation_temporality: temp as i32,
                is_monotonic: mono,
                data_points: vec![NumberDataPoint {
                    attributes: vec![kv_str("tier", "lowmem")],
                    start_time_unix_nano: 1_760_000_000_000_000_000,
                    time_unix_nano: 1_760_000_001_000_000_000,
                    value: Some(NumberVal::AsInt(v)),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        };

        let c1 = make_batch(vec![
            make_sum("d3.lowmem.counter", AggregationTemporality::Delta, true, 4),
            make_sum(
                "d3.lowmem.updown",
                AggregationTemporality::Cumulative,
                false,
                10,
            ),
        ]);
        // Pure cumulative carryover (subset of c1, zero DELTA) -> MUST collapse
        let idle = make_batch(vec![make_sum(
            "d3.lowmem.updown",
            AggregationTemporality::Cumulative,
            false,
            10,
        )]);
        // Buggy idle DELTA re-emission (even with same value) -> MUST NOT collapse
        let buggy_delta = make_batch(vec![
            make_sum("d3.lowmem.counter", AggregationTemporality::Delta, true, 4),
            make_sum(
                "d3.lowmem.updown",
                AggregationTemporality::Cumulative,
                false,
                10,
            ),
        ]);
        // Cycle 2 changed values -> MUST NOT collapse
        let c2 = make_batch(vec![
            make_sum("d3.lowmem.counter", AggregationTemporality::Delta, true, 6),
            make_sum(
                "d3.lowmem.updown",
                AggregationTemporality::Cumulative,
                false,
                7,
            ),
        ]);
        // Shutdown cumulative carryover -> MUST collapse
        let shutdown_dup = make_batch(vec![make_sum(
            "d3.lowmem.updown",
            AggregationTemporality::Cumulative,
            false,
            7,
        )]);

        let cap = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![c1.clone(), idle, c2, shutdown_dup],
        };
        let norm = normalize(&cap, true);
        assert_eq!(norm.metric_cycles.len(), 4);
        assert!(is_carryover_of(
            &norm.metric_cycles[0],
            &norm.metric_cycles[1]
        ));
        assert!(!is_carryover_of(
            &norm.metric_cycles[0],
            &norm.metric_cycles[2]
        ));
        assert!(is_carryover_of(
            &norm.metric_cycles[2],
            &norm.metric_cycles[3]
        ));
        let collapsed = collapse_carryover_cycles(&norm.metric_cycles);
        assert_eq!(collapsed.len(), 2);

        let buggy_cap = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![c1, buggy_delta],
        };
        let norm_buggy = normalize(&buggy_cap, true);
        assert!(!is_carryover_of(
            &norm_buggy.metric_cycles[0],
            &norm_buggy.metric_cycles[1]
        ));
        assert_eq!(
            collapse_carryover_cycles(&norm_buggy.metric_cycles).len(),
            2
        );
    }

    #[test]
    fn multi_cycle_diff_catches_intermediate_cycle_mismatch_and_aligns_f4_endpoints() {
        use opentelemetry_proto::tonic::metrics::v1::Exemplar;

        let make_c7_batch = |pts: &[(&str, i64)], sdk: &str| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(sdk_resource(sdk, "go")),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "conformance.c7".to_owned(),
                        ..Default::default()
                    }),
                    metrics: vec![Metric {
                        name: "c7.async.gauge".to_owned(),
                        data: Some(MetricData::Gauge(
                            opentelemetry_proto::tonic::metrics::v1::Gauge {
                                data_points: pts
                                    .iter()
                                    .map(|(h, v)| NumberDataPoint {
                                        attributes: vec![kv_str("host", h)],
                                        value: Some(NumberVal::AsInt(*v)),
                                        ..Default::default()
                                    })
                                    .collect(),
                            },
                        )),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        // Intermediate Cycle 0 differs (host=b is 99 instead of 20) even though Cycle 1 matches!
        let base_c7 = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![
                make_c7_batch(&[("a", 10), ("b", 20)], "opentelemetry"),
                make_c7_batch(&[("a", 15), ("c", 30)], "opentelemetry"),
            ],
        };
        let cand_c7 = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![
                make_c7_batch(&[("a", 10), ("b", 99)], "otlp-mmap"),
                make_c7_batch(&[("a", 15), ("c", 30)], "otlp-mmap"),
            ],
        };
        let sc_c7 = find_scenario("C7").unwrap();
        let out_c7 = compare_scenario_with_language(sc_c7, Some("go"), Some(&base_c7), &cand_c7);
        assert!(
            out_c7
                .diffs
                .iter()
                .any(|d| d.path.starts_with("metric_cycles[0]")
                    && d.category == DiffCategory::ValueMismatch),
            "expected Cycle 0 value mismatch, got {:?}",
            out_c7.diffs
        );

        // F4 [first, last] alignment: baseline with 0 exemplars in both cycles (like Node/Rust)
        // vs candidate with 2 exemplars in Cycle 0 and 0 in Cycles 1..2 -> aligns to 2 cycles (no CountMismatch).
        let make_f4_batch = |ex_count: usize, sdk: &str| ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(sdk_resource(sdk, "rust")),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(InstrumentationScope {
                        name: "conformance.f4".to_owned(),
                        ..Default::default()
                    }),
                    metrics: vec![Metric {
                        name: "f4.counter".to_owned(),
                        data: Some(MetricData::Sum(Sum {
                            aggregation_temporality: AggregationTemporality::Cumulative as i32,
                            is_monotonic: true,
                            data_points: vec![NumberDataPoint {
                                attributes: vec![kv_str("op", "read")],
                                start_time_unix_nano: 1_760_000_000_000_000_000,
                                time_unix_nano: 1_760_000_001_000_000_000,
                                value: Some(NumberVal::AsInt(5)),
                                exemplars: (0..ex_count)
                                    .map(|_| Exemplar {
                                        trace_id: vec![1; 16],
                                        span_id: vec![2; 8],
                                        ..Default::default()
                                    })
                                    .collect(),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let base_f4 = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![
                make_f4_batch(0, "opentelemetry"),
                make_f4_batch(0, "opentelemetry"),
            ],
        };
        let cand_f4 = CapturedTelemetry {
            traces: vec![],
            logs: vec![],
            metrics: vec![
                make_f4_batch(2, "otlp-mmap"),
                make_f4_batch(0, "otlp-mmap"),
                make_f4_batch(0, "otlp-mmap"),
            ],
        };
        let sc_f4 = find_scenario("F4").unwrap();
        let out_f4 = compare_scenario_with_language(sc_f4, Some("rust"), Some(&base_f4), &cand_f4);
        assert!(
            !out_f4
                .diffs
                .iter()
                .any(|d| d.category == DiffCategory::CountMismatch),
            "F4 endpoint alignment must not produce CountMismatch, got {:?}",
            out_f4.diffs
        );
        assert_eq!(out_f4.diffs.len(), 1);
        assert!(out_f4.diffs[0].path.starts_with("metric_cycles[0]"));
        assert_eq!(out_f4.diffs[0].category, DiffCategory::ExemplarMismatch);
        assert_eq!(out_f4.diffs[0].baseline, "0");
        assert_eq!(out_f4.diffs[0].candidate, "2");
    }
}
