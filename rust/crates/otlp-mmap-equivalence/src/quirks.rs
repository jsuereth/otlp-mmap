#![deny(unsafe_code)]

//! Per-SDK Baseline Quirk registry for differential equivalence testing.
//!
//! Tracks verified cases where an upstream reference OpenTelemetry SDK either violates
//! a normative OTel `MUST` requirement or diverges on an implementation-defined / `SHOULD`
//! behavior that `otlp-mmap` satisfies.
//!
//! **Safety invariant**: Quirks may ONLY reclassify baseline-vs-candidate differential diffs.
//! A `DiffCategory::NormativeViolation` or `DiffCategory::RuntimeError` is NEVER masked by
//! any quirk; any unmatched diff or normative failure keeps the scenario `FAIL`.

use crate::diff::{DiffCategory, DiffItem};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Classification of a verified upstream reference SDK divergence from the OTel specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuirkKind {
    /// Reference upstream SDK violates a normative OTel MUST requirement that otlp-mmap satisfies.
    UpstreamSdkSpecViolation,
    /// OTel spec leaves choice implementation-defined or specifies SHOULD that otlp-mmap follows and reference SDK does not.
    SpecOptionalOrShould,
}

impl QuirkKind {
    /// Concise human-readable label for Markdown and HTML reports.
    pub const fn label(self) -> &'static str {
        match self {
            Self::UpstreamSdkSpecViolation => "Upstream SDK Spec Violation",
            Self::SpecOptionalOrShould => "Spec SHOULD / Optional",
        }
    }
}

impl fmt::Display for QuirkKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// Static registration of one verified per-language reference SDK baseline quirk.
#[derive(Debug, Clone, Copy)]
pub struct BaselineQuirk {
    pub language: &'static str,
    pub scenario_id: &'static str,
    pub path_contains: &'static str,
    /// Optional path suffixes; when non-empty, `diff.path` must end with at least one suffix.
    pub path_suffixes: &'static [&'static str],
    /// Allowed differential categories (MUST NEVER include `NormativeViolation` or `RuntimeError`).
    pub categories: &'static [DiffCategory],
    /// Optional substring that must appear in `diff.baseline`.
    pub baseline_contains: Option<&'static str>,
    /// Optional substring that must NOT appear in `diff.candidate`.
    pub candidate_must_not_contain: Option<&'static str>,
    /// Optional exact string required for `diff.candidate`.
    pub candidate_equals: Option<&'static str>,
    pub kind: QuirkKind,
    pub spec_ref: &'static str,
    pub explanation: &'static str,
}

impl BaselineQuirk {
    /// Returns `true` if `diff` matches this quirk rule.
    ///
    /// Enforces the hard safety invariant: `NormativeViolation` and `RuntimeError` NEVER match.
    pub fn matches(&self, language: &str, scenario_id: &str, diff: &DiffItem) -> bool {
        if matches!(
            diff.category,
            DiffCategory::NormativeViolation | DiffCategory::RuntimeError
        ) {
            return false;
        }
        if !self.language.eq_ignore_ascii_case(language.trim()) {
            return false;
        }
        if !self.scenario_id.eq_ignore_ascii_case(scenario_id.trim()) {
            return false;
        }
        if !self.categories.contains(&diff.category) {
            return false;
        }
        if !diff.path.contains(self.path_contains) {
            return false;
        }
        if !self.path_suffixes.is_empty()
            && !self.path_suffixes.iter().any(|s| diff.path.ends_with(s))
        {
            return false;
        }
        if let Some(needle) = self.baseline_contains
            && !diff.baseline.contains(needle)
        {
            return false;
        }
        if let Some(forbidden) = self.candidate_must_not_contain
            && diff.candidate.contains(forbidden)
        {
            return false;
        }
        if let Some(expected_cand) = self.candidate_equals
            && diff.candidate != expected_cand
        {
            return false;
        }
        true
    }
}

/// Concrete baseline-vs-candidate discrepancy matched by a registered [`BaselineQuirk`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuirkMatch {
    pub path: String,
    pub category: DiffCategory,
    pub baseline: String,
    pub candidate: String,
    pub kind: QuirkKind,
    pub spec_ref: String,
    pub explanation: String,
}

const VALUE_MISMATCH_ONLY: &[DiffCategory] = &[DiffCategory::ValueMismatch];
const VALUE_OR_TIMESTAMP: &[DiffCategory] = &[
    DiffCategory::ValueMismatch,
    DiffCategory::TimestampInvariant,
];

/// Verified upstream reference SDK quirks.
const BASELINE_QUIRKS: &[BaselineQuirk] = &[
    // --- Go OTel SDK v1.48.0: C1 Float64Counter NaN poisoning ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C1",
        path_contains: "metric[c1.float.counter]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; Go OTel SDK v1.48.0 allows NaN to poison Float64Counter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    // --- Go OTel SDK v1.48.0: C2 Float64UpDownCounter NaN poisoning ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C2",
        path_contains: "metric[c2.float.updown]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; Go OTel SDK v1.48.0 allows NaN to poison Float64UpDownCounter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    // --- Go OTel SDK v1.48.0: C4 ExplicitBucketHistogram non-finite (NaN / ±Inf) inclusion ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.advisory].hist[",
        path_suffixes: &[".count", ".sum", ".min", ".max", ".bucket_counts"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Explicit Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; Go OTel SDK v1.48.0 includes NaN/±Inf in ExplicitBucketHistogram count/sum/min/max/buckets, whereas otlp-mmap-collector ignores non-finite values.",
    },
    // --- Go OTel SDK v1.48.0: C4 ExplicitBucketHistogram sum emitted for negative values ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.negative].hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — HistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies Histogram sum MUST NOT be populated when negative values are recorded; Go OTel SDK v1.48.0 emits sum on negative histograms, whereas otlp-mmap-collector omits sum (None).",
    },
    // --- Go OTel SDK v1.48.0: C5 ExponentialHistogram non-finite (NaN / ±Inf) inclusion ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C5",
        path_contains: "metric[exp.latency].exp_hist[",
        path_suffixes: &[
            ".count",
            ".sum",
            ".min",
            ".max",
            ".zero_count",
            ".positive",
            ".positive.total",
            ".negative",
            ".negative.total",
        ],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Base2 Exponential Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; Go OTel SDK v1.48.0 includes NaN/±Inf in ExponentialHistogram fields, whereas otlp-mmap-collector ignores non-finite values.",
    },
    // --- Go OTel SDK v1.48.0: C5 ExponentialHistogram sum emitted for negative values ---
    BaselineQuirk {
        language: "go",
        scenario_id: "C5",
        path_contains: "metric[exp.latency.negative].exp_hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — ExponentialHistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies ExponentialHistogram sum MUST NOT be populated when negative values are recorded; Go OTel SDK v1.48.0 emits sum on negative histograms, whereas otlp-mmap-collector omits sum (None).",
    },
    // --- Go OTel SDK v1.48.0: B5 Event attribute_value_length_limit truncation ---
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".attributes[ea1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("1234567890123456"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"12345678"}"#),
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Events)",
        explanation: "OTel Attribute Limits specify attribute_value_length_limit applies to event attributes; otlp-mmap-collector enforces truncation to 8 chars whereas Go OTel SDK v1.48.0 leaves event attribute values untruncated.",
    },
    // --- Go OTel SDK v1.48.0: B5 Link attribute_value_length_limit truncation ---
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".attributes[la1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: Some("0123456789ABCDEF"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"01234567"}"#),
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Links)",
        explanation: "OTel Attribute Limits specify attribute_value_length_limit applies to link attributes; otlp-mmap-collector enforces truncation to 8 chars whereas Go OTel SDK v1.48.0 leaves link attribute values untruncated.",
    },
    // --- Go OTel SDK v1.48.0: B5 Event eviction order (newest vs earliest) ---
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".name", ".time", ".attributes[ea2]"],
        categories: VALUE_OR_TIMESTAMP,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Event eviction order)",
        explanation: "OTel Trace SDK leaves event eviction order implementation-defined when event_count_limit is exceeded; Go OTel SDK v1.48.0 retains the newest events (FIFO drop), whereas otlp-mmap-collector retains the earliest events (drop excess).",
    },
    // --- Go OTel SDK v1.48.0: B5 Link eviction order (newest vs earliest) ---
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".trace_id", ".span_id", ".attributes[la2]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Link eviction order)",
        explanation: "OTel Trace SDK leaves link eviction order implementation-defined when link_count_limit is exceeded; Go OTel SDK v1.48.0 retains the newest links (FIFO drop), whereas otlp-mmap-collector retains the earliest links (drop excess).",
    },
];

/// Returns all registered per-SDK baseline quirks.
pub fn all_baseline_quirks() -> &'static [BaselineQuirk] {
    BASELINE_QUIRKS
}

/// Finds the first registered [`BaselineQuirk`] matching `(language, scenario_id, diff)`.
pub fn find_matching_quirk(
    language: &str,
    scenario_id: &str,
    diff: &DiffItem,
) -> Option<&'static BaselineQuirk> {
    BASELINE_QUIRKS
        .iter()
        .find(|q| q.matches(language, scenario_id, diff))
}

/// Partitions `diffs` into `(remaining_diffs, matched_quirks)`.
///
/// Any `NormativeViolation`, `RuntimeError`, or unmatched diff ALWAYS stays in `remaining_diffs`.
pub fn apply_baseline_quirks(
    language: &str,
    scenario_id: &str,
    diffs: Vec<DiffItem>,
) -> (Vec<DiffItem>, Vec<QuirkMatch>) {
    let mut remaining = Vec::new();
    let mut matched = Vec::new();

    for diff in diffs {
        if let Some(q) = find_matching_quirk(language, scenario_id, &diff) {
            matched.push(QuirkMatch {
                path: diff.path,
                category: diff.category,
                baseline: diff.baseline,
                candidate: diff.candidate,
                kind: q.kind,
                spec_ref: q.spec_ref.to_owned(),
                explanation: q.explanation.to_owned(),
            });
        } else {
            remaining.push(diff);
        }
    }

    (remaining, matched)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_registered_quirk_permits_normative_or_runtime_categories() {
        for q in all_baseline_quirks() {
            assert!(
                !q.categories.contains(&DiffCategory::NormativeViolation),
                "quirk for {} {} must never allow NormativeViolation",
                q.language,
                q.scenario_id
            );
            assert!(
                !q.categories.contains(&DiffCategory::RuntimeError),
                "quirk for {} {} must never allow RuntimeError",
                q.language,
                q.scenario_id
            );
        }
    }

    #[test]
    fn quirk_reclassifies_go_c1_nan_but_never_masks_normative_or_unrelated_diff() {
        let nan_diff = DiffItem {
            path: "metrics[0].scope[conformance.c1@].metric[c1.float.counter].dp[method=GET].value"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Double(NaN)".to_owned(),
            candidate: "Double(3.75)".to_owned(),
            note: "metric numeric value mismatch".to_owned(),
        };
        let norm_violation = DiffItem {
            path: "metrics[0].scope[conformance.c1@].metric[c1.float.counter].dp[method=GET].value"
                .to_owned(),
            category: DiffCategory::NormativeViolation,
            baseline: "finite".to_owned(),
            candidate: "NaN".to_owned(),
            note: "candidate emitted NaN".to_owned(),
        };
        let finite_mismatch = DiffItem {
            path:
                "metrics[0].scope[conformance.c1@].metric[c1.float.counter].dp[method=POST].value"
                    .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Double(0.5)".to_owned(),
            candidate: "Double(9.9)".to_owned(),
            note: "wrong finite sum".to_owned(),
        };

        let (rem, matched) = apply_baseline_quirks(
            "go",
            "C1",
            vec![nan_diff, norm_violation.clone(), finite_mismatch.clone()],
        );
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].kind, QuirkKind::UpstreamSdkSpecViolation);
        assert_eq!(rem, vec![norm_violation, finite_mismatch]);
    }

    #[test]
    fn quirk_on_b5_never_masks_span_kind_mismatch() {
        let kind_diff = DiffItem {
            path: "traces[0].scope[conformance.b5@].spans[0:b5.limits.span].kind".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "SPAN_KIND_INTERNAL".to_owned(),
            candidate: "SPAN_KIND_UNSPECIFIED".to_owned(),
            note: "span field 'kind' mismatch".to_owned(),
        };
        let ev_trunc_diff = DiffItem {
            path:
                "traces[0].scope[conformance.b5@].spans[0:b5.limits.span].events[0].attributes[ea1]"
                    .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: r#"{"type":"String","value":"1234567890123456"}"#.to_owned(),
            candidate: r#"{"type":"String","value":"12345678"}"#.to_owned(),
            note: "attribute 'ea1' differs".to_owned(),
        };

        let (rem, matched) =
            apply_baseline_quirks("go", "B5", vec![kind_diff.clone(), ev_trunc_diff]);
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].kind, QuirkKind::SpecOptionalOrShould);
        assert_eq!(rem, vec![kind_diff]);
    }

    #[test]
    fn quirks_are_scoped_strictly_by_language() {
        let nan_diff = DiffItem {
            path: "metrics[0].scope[conformance.c1@].metric[c1.float.counter].dp[method=GET].value"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Double(NaN)".to_owned(),
            candidate: "Double(3.75)".to_owned(),
            note: "metric numeric value mismatch".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks("java", "C1", vec![nan_diff.clone()]);
        assert!(matched.is_empty());
        assert_eq!(rem, vec![nan_diff]);
    }

    #[test]
    fn c4_and_c5_negative_sum_quirks_require_candidate_none() {
        let valid_neg_diff = DiffItem {
            path: "metrics[0].scope[conformance.c4@].metric[c4.float.hist.negative].hist[kind=negative].sum"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Some(5.0)".to_owned(),
            candidate: "None".to_owned(),
            note: "histogram sum mismatch".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks("go", "C4", vec![valid_neg_diff]);
        assert!(rem.is_empty());
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].kind, QuirkKind::UpstreamSdkSpecViolation);

        // If candidate emitted a wrong non-None sum, it MUST NOT be reclassified as a quirk.
        let wrong_cand_diff = DiffItem {
            path: "metrics[0].scope[conformance.c4@].metric[c4.float.hist.negative].hist[kind=negative].sum"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Some(5.0)".to_owned(),
            candidate: "Some(99.0)".to_owned(),
            note: "histogram sum mismatch".to_owned(),
        };
        let (rem2, matched2) = apply_baseline_quirks("go", "C4", vec![wrong_cand_diff.clone()]);
        assert!(matched2.is_empty());
        assert_eq!(rem2, vec![wrong_cand_diff]);

        let c5_neg_diff = DiffItem {
            path: "metrics[0].scope[conformance.c5@].metric[exp.latency.negative].exp_hist[series=neg].sum"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Some(-6.0)".to_owned(),
            candidate: "None".to_owned(),
            note: "exponential histogram sum mismatch".to_owned(),
        };
        let (rem3, matched3) = apply_baseline_quirks("go", "C5", vec![c5_neg_diff]);
        assert!(rem3.is_empty());
        assert_eq!(matched3.len(), 1);
    }

    #[test]
    fn runtime_error_is_never_masked_even_if_path_matches() {
        let rt_err = DiffItem {
            path: "metrics[0].metric[c1.float.counter].value".to_owned(),
            category: DiffCategory::RuntimeError,
            baseline: "Double(NaN)".to_owned(),
            candidate: "Double(1.0)".to_owned(),
            note: "process crashed".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks("go", "C1", vec![rt_err.clone()]);
        assert!(matched.is_empty());
        assert_eq!(rem, vec![rt_err]);
    }
}
