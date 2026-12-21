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
    /// Specific scenario ID (case-insensitive) or `"*"` to apply across all scenarios for `language`.
    pub scenario_id: &'static str,
    pub path_contains: &'static str,
    /// Optional path suffixes; when non-empty, `diff.path` must end with at least one suffix.
    pub path_suffixes: &'static [&'static str],
    /// Allowed differential categories (MUST NEVER include `NormativeViolation` or `RuntimeError`).
    pub categories: &'static [DiffCategory],
    /// Optional exact string required for `diff.baseline`.
    pub baseline_equals: Option<&'static str>,
    /// Optional substring that must appear in `diff.baseline`.
    pub baseline_contains: Option<&'static str>,
    /// Optional substring that must NOT appear in `diff.candidate`.
    pub candidate_must_not_contain: Option<&'static str>,
    /// Optional exact string required for `diff.candidate`.
    pub candidate_equals: Option<&'static str>,
    /// When `true`, `diff.candidate` must NOT contain `NaN` or `inf` (case-insensitive).
    pub candidate_must_be_finite: bool,
    /// When `true`, `diff.candidate` must parse as a positive unsigned integer (`> 0`).
    pub candidate_must_be_positive_uint: bool,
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
        if self.scenario_id != "*" && !self.scenario_id.eq_ignore_ascii_case(scenario_id.trim()) {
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
        if let Some(expected_base) = self.baseline_equals
            && diff.baseline != expected_base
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
        if self.candidate_must_be_finite {
            let lower = diff.candidate.to_ascii_lowercase();
            if lower.contains("nan") || lower.contains("inf") {
                return false;
            }
        }
        if self.candidate_must_be_positive_uint {
            let ok = diff.candidate.trim().parse::<usize>().is_ok_and(|n| n > 0);
            if !ok {
                return false;
            }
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
const EXEMPLAR_MISMATCH_ONLY: &[DiffCategory] = &[DiffCategory::ExemplarMismatch];
const MISSING_IN_CANDIDATE_ONLY: &[DiffCategory] = &[DiffCategory::MissingInCandidate];
const EXTRA_IN_CANDIDATE_ONLY: &[DiffCategory] = &[DiffCategory::ExtraInCandidate];
const COUNT_MISMATCH_ONLY: &[DiffCategory] = &[DiffCategory::CountMismatch];

/// Verified upstream reference SDK quirks across Go, Node.js, Python, Java, and Rust.
const BASELINE_QUIRKS: &[BaselineQuirk] = &[
    // =========================================================================
    // Go OTel SDK v1.48.0
    // =========================================================================
    BaselineQuirk {
        language: "go",
        scenario_id: "C1",
        path_contains: "metric[c1.float.counter]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; Go OTel SDK v1.48.0 allows NaN to poison Float64Counter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "C2",
        path_contains: "metric[c2.float.updown]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; Go OTel SDK v1.48.0 allows NaN to poison Float64UpDownCounter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.advisory].hist[",
        path_suffixes: &[".count", ".sum", ".min", ".max", ".bucket_counts"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Explicit Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; Go OTel SDK v1.48.0 includes NaN/±Inf in ExplicitBucketHistogram count/sum/min/max/buckets, whereas otlp-mmap-collector ignores non-finite values.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.negative].hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — HistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies Histogram sum MUST NOT be populated when negative values are recorded; Go OTel SDK v1.48.0 emits sum on negative histograms, whereas otlp-mmap-collector omits sum (None).",
    },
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
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Base2 Exponential Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; Go OTel SDK v1.48.0 includes NaN/±Inf in ExponentialHistogram fields, whereas otlp-mmap-collector ignores non-finite values.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "C5",
        path_contains: "metric[exp.latency.negative].exp_hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — ExponentialHistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies ExponentialHistogram sum MUST NOT be populated when negative values are recorded; Go OTel SDK v1.48.0 emits sum on negative histograms, whereas otlp-mmap-collector omits sum (None).",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".attributes[ea1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("1234567890123456"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"12345678"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Events)",
        explanation: "OTel Attribute Limits specify attribute_value_length_limit applies to event attributes; otlp-mmap-collector enforces truncation to 8 chars whereas Go OTel SDK v1.48.0 leaves event attribute values untruncated.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".attributes[la1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("0123456789ABCDEF"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"01234567"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Links)",
        explanation: "OTel Attribute Limits specify attribute_value_length_limit applies to link attributes; otlp-mmap-collector enforces truncation to 8 chars whereas Go OTel SDK v1.48.0 leaves link attribute values untruncated.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".name", ".time", ".attributes[ea2]"],
        categories: VALUE_OR_TIMESTAMP,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Event eviction order)",
        explanation: "OTel Trace SDK leaves event eviction order implementation-defined when event_count_limit is exceeded; Go OTel SDK v1.48.0 retains the newest events (FIFO drop), whereas otlp-mmap-collector retains the earliest events (drop excess).",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".trace_id", ".span_id", ".attributes[la2]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Link eviction order)",
        explanation: "OTel Trace SDK leaves link eviction order implementation-defined when link_count_limit is exceeded; Go OTel SDK v1.48.0 retains the newest links (FIFO drop), whereas otlp-mmap-collector retains the earliest links (drop excess).",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "F3",
        path_contains: "metric[f3.counter].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("2"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (Default reservoir size)",
        explanation: "OTel Metrics SDK leaves SimpleFixedSizeExemplarReservoir default capacity implementation-defined; Go OTel SDK v1.48.0 sizes Sum reservoirs to runtime.NumCPU(), whereas otlp-mmap-collector uses bounded capacity 2.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "F3",
        path_contains: "metric[f3.gauge].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("2"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (Default reservoir size)",
        explanation: "OTel Metrics SDK leaves SimpleFixedSizeExemplarReservoir default capacity implementation-defined; Go OTel SDK v1.48.0 sizes Gauge reservoirs to runtime.NumCPU(), whereas otlp-mmap-collector uses bounded capacity 2.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "F3",
        path_contains: "metric[f3.exp_hist].exp_hist[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("8"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (ExponentialHistogram reservoir size)",
        explanation: "OTel Metrics SDK leaves Base2ExponentialBucketHistogram reservoir default capacity implementation-defined; Go OTel SDK v1.48.0 sizes ExponentialHistogram reservoirs to min(max_size, 20), whereas otlp-mmap-collector uses bounded capacity 8.",
    },
    BaselineQuirk {
        language: "go",
        scenario_id: "F4",
        path_contains: "metric[f4.counter].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("0"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — ExemplarReservoir.Collect (Unconditional reset on export)",
        explanation: "OTel Metrics SDK specifies ExemplarReservoir.Collect resets stored exemplars on every export (including Cumulative); Go OTel SDK v1.48.0 FixedSizeReservoir.Collect preserves previously stored exemplars across Cumulative cycles when no new observations arrive, whereas otlp-mmap-collector resets exemplars to 0.",
    },
    // =========================================================================
    // Node.js @opentelemetry/sdk-*
    // =========================================================================
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "C1",
        path_contains: "metric[c1.float.counter]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; @opentelemetry/sdk-metrics allows NaN to poison Float64Counter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "C2",
        path_contains: "metric[c2.float.updown]",
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("NaN"),
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation (NaN handling)",
        explanation: "OTel Metrics SDK specifies NaN measurements MUST be ignored; @opentelemetry/sdk-metrics allows NaN to poison Float64UpDownCounter sums (Double(NaN)), whereas otlp-mmap-collector ignores NaN.",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.advisory].hist[",
        path_suffixes: &[".count", ".sum", ".min", ".max", ".bucket_counts"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Explicit Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; @opentelemetry/sdk-metrics includes +Inf in ExplicitBucketHistogram count/sum/max/buckets, whereas otlp-mmap-collector ignores non-finite values.",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".name", ".time", ".attributes[ea2]"],
        categories: VALUE_OR_TIMESTAMP,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Event eviction order)",
        explanation: "OTel Trace SDK leaves event eviction order implementation-defined when event_count_limit is exceeded; @opentelemetry/sdk-trace-base retains newest events (b5.ev.3/4), whereas otlp-mmap-collector retains earliest events (b5.ev.1/2).",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".trace_id", ".span_id", ".attributes[la2]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Link eviction order)",
        explanation: "OTel Trace SDK leaves link eviction order implementation-defined when link_count_limit is exceeded; @opentelemetry/sdk-trace-base retains newest links, whereas otlp-mmap-collector retains earliest links.",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "F1_trace_based",
        path_contains: "metrics[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — Exemplars (Default trace_based exemplar collection)",
        explanation: "@opentelemetry/sdk-metrics omits exemplars by default unless explicitly enabled, whereas otlp-mmap-collector enables trace_based exemplars per OTel 1.0 default config.",
    },
    BaselineQuirk {
        language: "nodejs",
        scenario_id: "H1_otap",
        path_contains: "metrics[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — Exemplars (Default trace_based exemplar collection)",
        explanation: "@opentelemetry/sdk-metrics omits exemplars by default, whereas otlp-mmap-collector exports trace_based exemplars over OTAP/gRPC.",
    },
    // =========================================================================
    // Python opentelemetry-sdk 1.46.1
    // =========================================================================
    BaselineQuirk {
        language: "python",
        scenario_id: "*",
        path_contains: "traces[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("256"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("257"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTLP Trace Proto — Span.flags (W3C SAMPLED bit 0x01)",
        explanation: "opentelemetry-sdk 1.46.1 emits Span.flags = 256 (HAS_IS_REMOTE without W3C SAMPLED bit 0x01), whereas OTLP specifies 257 (HAS_IS_REMOTE | SAMPLED) for sampled local/root spans.",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "*",
        path_contains: "traces[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("768"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("769"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTLP Trace Proto — Span.flags (W3C SAMPLED bit 0x01 with remote parent)",
        explanation: "opentelemetry-sdk 1.46.1 emits Span.flags = 768 (HAS_IS_REMOTE | IS_REMOTE without W3C SAMPLED bit 0x01), whereas OTLP specifies 769 (HAS_IS_REMOTE | IS_REMOTE | SAMPLED).",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "*",
        path_contains: "logs[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("3"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("1"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "W3C Trace Context Level 2 — trace-flags RANDOM bit (0x02)",
        explanation: "Python OTel SDK 1.46.1 sets the optional W3C TraceContext Level 2 RANDOM trace-flag bit (0x02 -> flags=3) on LogRecord.flags, whereas otlp-mmap preserves W3C SAMPLED (flags=1).",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "B2",
        path_contains: ".links[",
        path_suffixes: &[".trace_state"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some(""),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("linkvendor=lv1"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Trace SDK — Span.Link TraceState preservation",
        explanation: "opentelemetry-sdk 1.46.1 drops link.trace_state when exporting OTLP Span links (emitting \"\"), whereas otlp-mmap preserves \"linkvendor=lv1\".",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "B3",
        path_contains: "spans[",
        path_suffixes: &[".status.message"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("db timeout"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("retry failed"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace API — Span.SetStatus Error description overwrite",
        explanation: "Python OTel SDK 1.46.1 retains the first Error status description (\"db timeout\") on repeated Error calls, whereas otlp-mmap applies last-write-wins (\"retry failed\").",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".name", ".time", ".attributes[ea2]"],
        categories: VALUE_OR_TIMESTAMP,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Event eviction order)",
        explanation: "OTel Trace SDK leaves event eviction order implementation-defined when event_count_limit is exceeded; Python OTel SDK 1.46.1 retains newest events (b5.ev.3/4), whereas otlp-mmap-collector retains earliest events (b5.ev.1/2).",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".trace_id", ".span_id", ".attributes[la2]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Trace SDK — Span Limits (Link eviction order)",
        explanation: "OTel Trace SDK leaves link eviction order implementation-defined when link_count_limit is exceeded; Python OTel SDK 1.46.1 retains newest links, whereas otlp-mmap-collector retains earliest links.",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "C5",
        path_contains: "metric[exp.latency].exp_hist[",
        path_suffixes: &[".positive"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some(
            "offset: -4, bucket_counts: [1, 0, 0, 1, 2, 0, 0, 1, 0, 0, 0, 0, 1, 0",
        ),
        candidate_must_not_contain: None,
        candidate_equals: Some(
            "NormalizedExpBuckets { offset: -4, bucket_counts: [1, 0, 0, 1, 2, 0, 0, 1, 0, 0, 0, 0, 1] }",
        ),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTLP Metrics Proto — ExponentialHistogramDataPoint.Buckets trailing zeros",
        explanation: "Python OTel SDK 1.46.1 pads positive ExponentialHistogram bucket_counts with trailing zeros to max_size, whereas otlp-mmap-collector trims trailing zero buckets (semantically equivalent bucket distribution).",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "*",
        path_contains: ".exp_hist[",
        path_suffixes: &[".negative"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("NormalizedExpBuckets { offset: 0, bucket_counts: [0] }"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("NormalizedExpBuckets { offset: 0, bucket_counts: [] }"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTLP Metrics Proto — ExponentialHistogramDataPoint empty Buckets encoding",
        explanation: "Python OTel SDK 1.46.1 serializes empty negative ExponentialHistogram buckets as { offset: 0, bucket_counts: [0] } instead of { offset: 0, bucket_counts: [] } (semantically identical zero-count buckets).",
    },
    BaselineQuirk {
        language: "python",
        scenario_id: "E4",
        path_contains: "metric[e4.hist.as_sum]",
        path_suffixes: &[".is_monotonic"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("false"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("true"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Sum Aggregation monotonicity on Histogram View override",
        explanation: "Python OTel SDK 1.46.1 sets is_monotonic=false when overriding a Histogram with Sum aggregation, whereas OTel Metrics SDK specifies monotonic Sum (is_monotonic=true) for Histogram instruments.",
    },
    // =========================================================================
    // Java opentelemetry-sdk 1.67.0
    // =========================================================================
    BaselineQuirk {
        language: "java",
        scenario_id: "*",
        path_contains: "traces[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("259"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("257"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "W3C Trace Context Level 2 — trace-flags RANDOM bit (0x02)",
        explanation: "Java OTel SDK 1.67.0 sets the optional W3C TraceContext Level 2 RANDOM trace-flag bit (0x02 -> flags=259) on locally sampled spans, whereas otlp-mmap emits 257 (HAS_IS_REMOTE | SAMPLED).",
    },
    BaselineQuirk {
        language: "java",
        scenario_id: "*",
        path_contains: "traces[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("771"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("769"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "W3C Trace Context Level 2 — trace-flags RANDOM bit (0x02 with remote parent)",
        explanation: "Java OTel SDK 1.67.0 sets the optional W3C TraceContext Level 2 RANDOM trace-flag bit (0x02 -> flags=771) on remote-parent spans, whereas otlp-mmap emits 769 (HAS_IS_REMOTE | IS_REMOTE | SAMPLED).",
    },
    BaselineQuirk {
        language: "java",
        scenario_id: "*",
        path_contains: "logs[",
        path_suffixes: &[".flags"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("3"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("1"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "W3C Trace Context Level 2 — trace-flags RANDOM bit (0x02)",
        explanation: "Java OTel SDK 1.67.0 sets the optional W3C TraceContext Level 2 RANDOM trace-flag bit (0x02 -> flags=3) on LogRecord.flags, whereas otlp-mmap emits W3C SAMPLED (flags=1).",
    },
    BaselineQuirk {
        language: "java",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.advisory].hist[",
        path_suffixes: &[".count", ".sum", ".min", ".max", ".bucket_counts"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: Some("NaN"),
        candidate_equals: None,
        candidate_must_be_finite: true,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Explicit Bucket Histogram (Non-finite values)",
        explanation: "OTel Metrics SDK specifies non-finite (NaN/±Inf) histogram measurements MUST be ignored; Java OTel SDK 1.67.0 includes +Inf in ExplicitBucketHistogram (count=8, sum=inf, max=inf), whereas otlp-mmap-collector ignores non-finite values.",
    },
    BaselineQuirk {
        language: "java",
        scenario_id: "E1",
        path_contains: "metric[HTTP.Server.Duration]",
        path_suffixes: &[],
        categories: MISSING_IN_CANDIDATE_ONLY,
        baseline_equals: Some("HTTP.Server.Duration"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("<missing metric>"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel 1.0 Declarative Config — View Selector case-insensitive instrument_name glob",
        explanation: "Java OTel SDK 1.67.0 InstrumentSelector globbing is case-sensitive and fails to rename HTTP.Server.Duration under \"http.server.*\", whereas otlp-mmap-collector applies case-insensitive glob matching per OTel 1.0 spec.",
    },
    BaselineQuirk {
        language: "java",
        scenario_id: "E1",
        path_contains: "metric[http.server.renamed]",
        path_suffixes: &[],
        categories: EXTRA_IN_CANDIDATE_ONLY,
        baseline_equals: Some("<missing metric>"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("http.server.renamed"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel 1.0 Declarative Config — View Selector case-insensitive instrument_name glob",
        explanation: "otlp-mmap-collector properly renames HTTP.Server.Duration to http.server.renamed via case-insensitive glob matching, whereas Java OTel SDK 1.67.0 leaves it unrenamed.",
    },
    // =========================================================================
    // Rust opentelemetry_sdk 0.33.1
    // =========================================================================
    BaselineQuirk {
        language: "rust",
        scenario_id: "B2",
        path_contains: ".events[",
        path_suffixes: &[".attributes[exception.type]"],
        categories: EXTRA_IN_CANDIDATE_ONLY,
        baseline_equals: Some("<missing>"),
        baseline_contains: None,
        candidate_must_not_contain: Some(r#""value":"""#),
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Trace Semantic Conventions — Exception Event (exception.type)",
        explanation: "opentelemetry 0.33.1 default Span::record_error (used by opentelemetry_sdk 0.33.1) emits only exception.message and omits required exception.type, whereas otlp-mmap-sdk emits both exception.type and exception.message.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "B5",
        path_contains: "spans[",
        path_suffixes: &[".attributes[a1.long]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("0123456789ABCDEF"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"01234567"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Spans)",
        explanation: "opentelemetry_sdk 0.33.1 SpanLimits does not implement attribute_value_length_limit, leaving span string attributes untruncated, whereas otlp-mmap-collector truncates to 8 chars.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "B5",
        path_contains: "spans[",
        path_suffixes: &[".attributes[a2.arr]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("abcdefghijkl"),
        candidate_must_not_contain: None,
        candidate_equals: Some(
            r#"{"type":"Array","value":[{"type":"String","value":"abcdefgh"},{"type":"String","value":"short"}]}"#,
        ),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on String Arrays)",
        explanation: "opentelemetry_sdk 0.33.1 SpanLimits does not implement attribute_value_length_limit on string array elements, whereas otlp-mmap-collector truncates each element to 8 chars.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "B5",
        path_contains: ".events[",
        path_suffixes: &[".attributes[ea1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("1234567890123456"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"12345678"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Events)",
        explanation: "opentelemetry_sdk 0.33.1 SpanLimits does not implement attribute_value_length_limit on event attributes, whereas otlp-mmap-collector truncates to 8 chars.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "B5",
        path_contains: ".links[",
        path_suffixes: &[".attributes[la1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("0123456789ABCDEF"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"01234567"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Common — Attribute Limits (attribute_value_length_limit on Links)",
        explanation: "opentelemetry_sdk 0.33.1 SpanLimits does not implement attribute_value_length_limit on link attributes, whereas otlp-mmap-collector truncates to 8 chars.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "C4",
        path_contains: "metric[c4.float.hist.negative].hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — HistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies Histogram sum MUST NOT be populated when negative values are recorded; opentelemetry_sdk 0.33.1 emits sum on negative histograms, whereas otlp-mmap-collector omits sum (None).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "C5",
        path_contains: "metric[exp.latency.negative].exp_hist[",
        path_suffixes: &[".sum"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("Some("),
        candidate_must_not_contain: None,
        candidate_equals: Some("None"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — ExponentialHistogramDataPoint.sum (Negative values)",
        explanation: "OTel Metrics SDK specifies ExponentialHistogram sum MUST NOT be populated when negative values are recorded; opentelemetry_sdk 0.33.1 emits sum on negative exponential histograms, whereas otlp-mmap-collector omits sum (None).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "C8",
        path_contains: r#"metric[c8.attrs.counter].dp[[{"key":"k","value":{"type":"String","value":"first"}}"#,
        path_suffixes: &[],
        categories: MISSING_IN_CANDIDATE_ONLY,
        baseline_equals: Some("Int(2)"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("<missing series>"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Attribute Set Duplicate Key Deduplication (last-write-wins)",
        explanation: "opentelemetry_sdk 0.33.1 sort_and_dedup uses Vec::dedup_by (keeping k=first instead of last-write-wins k=second) and inserts both raw [k=first, k=second] and deduped [k=first] keys into a HashMap, exporting one of them as a separate Int(2) series, whereas otlp-mmap-sdk applies last-write-wins deduplication into k=second.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "C8",
        path_contains: r#"metric[c8.attrs.counter].dp[[{"key":"k","value":{"type":"String","value":"second"}}]]"#,
        path_suffixes: &[".value"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("Int(3)"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("Int(5)"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Metrics SDK — Attribute Set Duplicate Key Deduplication",
        explanation: "Because otlp-mmap-sdk deduplicates [k=first, k=second] into k=second, the merged series equals 2 + 3 = Int(5), whereas opentelemetry_sdk 0.33.1 leaves it split at Int(3).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "E4",
        path_contains: "metric[e4.hist.empty_bounds].hist[",
        path_suffixes: &[".bucket_counts"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: Some("[]"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("[2]"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTLP Metrics Proto — HistogramDataPoint.bucket_counts with empty explicit_bounds",
        explanation: "OTLP allows either empty bucket_counts ([]) or len(explicit_bounds)+1 ([2]) when explicit_bounds is []; opentelemetry_sdk 0.33.1 omits bucket_counts ([]), whereas otlp-mmap-collector and Go OTel SDK emit the single catch-all bucket [2].",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F1_trace_based",
        path_contains: "metrics[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — Exemplars (trace_based exemplar collection)",
        explanation: "opentelemetry_sdk 0.33.1 has not yet implemented metric exemplar recording (hardcoding exemplars: vec![]), whereas otlp-mmap-sdk + otlp-mmap-collector record trace_based exemplars.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F2",
        path_contains: "metric[f2.http.requests].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("1"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — Exemplars (filtered_attributes population)",
        explanation: "opentelemetry_sdk 0.33.1 has not yet implemented metric exemplar recording (hardcoding exemplars: vec![]), whereas otlp-mmap-sdk + otlp-mmap-collector emit 1 exemplar with View-dropped filtered_attributes.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F3",
        path_contains: "metric[f3.counter].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("2"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (Sum reservoir)",
        explanation: "opentelemetry_sdk 0.33.1 hardcodes exemplars: vec![] (0 exemplars), whereas otlp-mmap-collector populates its bounded SimpleFixedSizeExemplarReservoir (2 exemplars for Sum).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F3",
        path_contains: "metric[f3.gauge].dp[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("2"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (Gauge reservoir)",
        explanation: "opentelemetry_sdk 0.33.1 hardcodes exemplars: vec![] (0 exemplars), whereas otlp-mmap-collector populates its bounded SimpleFixedSizeExemplarReservoir (2 exemplars for Gauge).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F3",
        path_contains: "metric[f3.explicit_hist].hist[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("4"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — AlignedHistogramBucketExemplarReservoir",
        explanation: "opentelemetry_sdk 0.33.1 hardcodes exemplars: vec![] (0 exemplars), whereas otlp-mmap-collector emits 1 exemplar per hit ExplicitBucketHistogram bucket (4 exemplars).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "F3",
        path_contains: "metric[f3.exp_hist].exp_hist[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("8"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — SimpleFixedSizeExemplarReservoir (ExponentialHistogram reservoir)",
        explanation: "opentelemetry_sdk 0.33.1 hardcodes exemplars: vec![] (0 exemplars), whereas otlp-mmap-collector populates its bounded SimpleFixedSizeExemplarReservoir (8 exemplars for ExponentialHistogram).",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "G4",
        path_contains: "logs[0].scope[conformance.g4@]",
        path_suffixes: &[".attributes[k1]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("11111111vvvv"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"11111111"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Logs SDK — LogRecordLimits (attribute_value_length_limit)",
        explanation: "opentelemetry_sdk 0.33.1 SdkLoggerProvider does not implement LogRecord attribute_value_length_limit, whereas otlp-mmap-collector truncates string attributes to 8 chars while keeping body exempt.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "G4",
        path_contains: "logs[0].scope[conformance.g4@]",
        path_suffixes: &[".attributes[k2]"],
        categories: VALUE_MISMATCH_ONLY,
        baseline_equals: None,
        baseline_contains: Some("22222222vvvv"),
        candidate_must_not_contain: None,
        candidate_equals: Some(r#"{"type":"String","value":"22222222"}"#),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Logs SDK — LogRecordLimits (attribute_value_length_limit)",
        explanation: "opentelemetry_sdk 0.33.1 SdkLoggerProvider does not implement LogRecord attribute_value_length_limit, whereas otlp-mmap-collector truncates string attributes to 8 chars while keeping body exempt.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "G4",
        path_contains: "logs[0].scope[conformance.g4@]",
        path_suffixes: &[
            ".attributes[k3.drop]",
            ".attributes[k4.drop]",
            ".attributes[k5.drop]",
        ],
        categories: MISSING_IN_CANDIDATE_ONLY,
        baseline_equals: None,
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("<missing>"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Logs SDK — LogRecordLimits (attribute_count_limit)",
        explanation: "opentelemetry_sdk 0.33.1 SdkLoggerProvider does not implement LogRecord attribute_count_limit, exporting all 5 attributes, whereas otlp-mmap-collector caps attributes at 2.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "G4",
        path_contains: "logs[0].scope[conformance.g4@]",
        path_suffixes: &[".dropped_attributes_count"],
        categories: COUNT_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: Some("3"),
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: false,
        kind: QuirkKind::UpstreamSdkSpecViolation,
        spec_ref: "OTel Logs SDK — LogRecordLimits (dropped_attributes_count)",
        explanation: "opentelemetry_sdk 0.33.1 SdkLoggerProvider does not implement LogRecord attribute_count_limit (dropped_attributes_count=0), whereas otlp-mmap-collector enforces limit=2 and reports dropped_attributes_count=3.",
    },
    BaselineQuirk {
        language: "rust",
        scenario_id: "H1_otap",
        path_contains: "metrics[",
        path_suffixes: &[".exemplars.len"],
        categories: EXEMPLAR_MISMATCH_ONLY,
        baseline_equals: Some("0"),
        baseline_contains: None,
        candidate_must_not_contain: None,
        candidate_equals: None,
        candidate_must_be_finite: false,
        candidate_must_be_positive_uint: true,
        kind: QuirkKind::SpecOptionalOrShould,
        spec_ref: "OTel Metrics SDK — Exemplars (trace_based exemplar collection over OTAP)",
        explanation: "opentelemetry_sdk 0.33.1 has not yet implemented metric exemplar recording (0 exemplars), whereas otlp-mmap-sdk + otlp-mmap-collector preserve trace_based exemplars across OTAP/gRPC.",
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
    fn python_flag_quirk_matches_256_vs_257_and_768_vs_769_never_missing_has_is_remote() {
        let local_ok = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[0:b1.client].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "256".to_owned(),
            candidate: "257".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let remote_ok = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "768".to_owned(),
            candidate: "769".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        // Candidate missing HAS_IS_REMOTE (flags=1) MUST remain an unmasked FAIL!
        let sdk_bug = DiffItem {
            path: "traces[0].scope[conformance.a1@1.0.0].spans[0:a1.all_types.span].flags"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "256".to_owned(),
            candidate: "1".to_owned(),
            note: "span flags mismatch".to_owned(),
        };

        let (rem, matched) =
            apply_baseline_quirks("python", "B1", vec![local_ok, remote_ok, sdk_bug.clone()]);
        assert_eq!(matched.len(), 2);
        assert_eq!(rem, vec![sdk_bug]);
    }

    #[test]
    fn java_flag_quirk_never_masks_missing_is_remote_bug() {
        let random_bit_ok = DiffItem {
            path: "traces[0].scope[conformance.a1@1.0.0].spans[0:a1.all_types.span].flags"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "259".to_owned(),
            candidate: "257".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let remote_random_ok = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "771".to_owned(),
            candidate: "769".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        // Java sdk/java missing IS_REMOTE (769 vs 257) MUST remain an unmasked FAIL!
        let missing_is_remote_bug = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "769".to_owned(),
            candidate: "257".to_owned(),
            note: "span flags mismatch".to_owned(),
        };

        let (rem, matched) = apply_baseline_quirks(
            "java",
            "B1",
            vec![
                random_bit_ok,
                remote_random_ok,
                missing_is_remote_bug.clone(),
            ],
        );
        assert_eq!(matched.len(), 2);
        assert_eq!(rem, vec![missing_is_remote_bug]);
    }

    #[test]
    fn nodejs_exemplar_and_c4_quirks_enforce_candidate_invariants() {
        let ex_ok = DiffItem {
            path: "metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[ctx=sampled].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "exemplar count mismatch".to_owned(),
        };
        let ex_cand_zero = DiffItem {
            path: "metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[ctx=sampled].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "0".to_owned(),
            note: "degenerate zero".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks(
            "nodejs",
            "F1_trace_based",
            vec![ex_ok, ex_cand_zero.clone()],
        );
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![ex_cand_zero]);

        // Candidate emitting inf on C4 MUST NOT be masked!
        let cand_inf = DiffItem {
            path: "metrics[0].scope[conformance.c4@].metric[c4.float.hist.advisory].hist[kind=positive].sum"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Some(inf)".to_owned(),
            candidate: "Some(inf)".to_owned(),
            note: "histogram sum mismatch".to_owned(),
        };
        let (rem2, matched2) = apply_baseline_quirks("nodejs", "C4", vec![cand_inf.clone()]);
        assert!(matched2.is_empty());
        assert_eq!(rem2, vec![cand_inf]);
    }

    #[test]
    fn java_e1_case_sensitive_glob_quirk_never_masks_temporality_bug() {
        let missing_unrenamed = DiffItem {
            path: "metrics[0].scope[conformance.e1@].metric[HTTP.Server.Duration]".to_owned(),
            category: DiffCategory::MissingInCandidate,
            baseline: "HTTP.Server.Duration".to_owned(),
            candidate: "<missing metric>".to_owned(),
            note: "missing".to_owned(),
        };
        let extra_renamed = DiffItem {
            path: "metrics[0].scope[conformance.e1@].metric[http.server.renamed]".to_owned(),
            category: DiffCategory::ExtraInCandidate,
            baseline: "<missing metric>".to_owned(),
            candidate: "http.server.renamed".to_owned(),
            note: "extra".to_owned(),
        };
        let temp_bug = DiffItem {
            path: "metrics[0].scope[conformance.e1@].metric[e1.unmatched.counter].temporality"
                .to_owned(),
            category: DiffCategory::TemporalityMismatch,
            baseline: "CUMULATIVE".to_owned(),
            candidate: "DELTA".to_owned(),
            note: "temporality mismatch".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks(
            "java",
            "E1",
            vec![missing_unrenamed, extra_renamed, temp_bug.clone()],
        );
        assert_eq!(matched.len(), 2);
        assert_eq!(rem, vec![temp_bug]);
    }

    #[test]
    fn rust_sdk_quirks_match_verified_divergences_and_reject_sdk_bugs() {
        // B2: exception.type present in candidate is matched; empty string is rejected.
        let b2_ok = DiffItem {
            path: "traces[0].scope[conformance.b2@].spans[0:b2.final.name].events[1].attributes[exception.type]"
                .to_owned(),
            category: DiffCategory::ExtraInCandidate,
            baseline: "<missing>".to_owned(),
            candidate: r#"{"type":"String","value":"dyn core::error::Error"}"#.to_owned(),
            note: "unexpected attribute".to_owned(),
        };
        let b2_empty_bug = DiffItem {
            path: "traces[0].scope[conformance.b2@].spans[0:b2.final.name].events[1].attributes[exception.type]"
                .to_owned(),
            category: DiffCategory::ExtraInCandidate,
            baseline: "<missing>".to_owned(),
            candidate: r#"{"type":"String","value":""}"#.to_owned(),
            note: "empty exception.type must not be masked".to_owned(),
        };
        let (rem, matched) = apply_baseline_quirks("rust", "B2", vec![b2_ok, b2_empty_bug.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![b2_empty_bug]);

        // C8: merged sum must be exact Int(5); wrong sum Int(9) must remain FAIL.
        let c8_merged_ok = DiffItem {
            path: r#"metrics[0].scope[conformance.c8@].metric[c8.attrs.counter].dp[[{"key":"k","value":{"type":"String","value":"second"}}]].value"#
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Int(3)".to_owned(),
            candidate: "Int(5)".to_owned(),
            note: "value mismatch".to_owned(),
        };
        let c8_wrong_sum = DiffItem {
            path: r#"metrics[0].scope[conformance.c8@].metric[c8.attrs.counter].dp[[{"key":"k","value":{"type":"String","value":"second"}}]].value"#
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "Int(3)".to_owned(),
            candidate: "Int(9)".to_owned(),
            note: "wrong sum".to_owned(),
        };
        let (rem, matched) =
            apply_baseline_quirks("rust", "C8", vec![c8_merged_ok, c8_wrong_sum.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![c8_wrong_sum]);

        // G4: dropped_attributes_count must be exact 3; wrong count 1 must remain FAIL.
        let g4_drop_ok = DiffItem {
            path: "logs[0].scope[conformance.g4@].logs[0].dropped_attributes_count".to_owned(),
            category: DiffCategory::CountMismatch,
            baseline: "0".to_owned(),
            candidate: "3".to_owned(),
            note: "dropped count".to_owned(),
        };
        let g4_drop_bug = DiffItem {
            path: "logs[0].scope[conformance.g4@].logs[0].dropped_attributes_count".to_owned(),
            category: DiffCategory::CountMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "wrong dropped count".to_owned(),
        };
        let (rem, matched) =
            apply_baseline_quirks("rust", "G4", vec![g4_drop_ok, g4_drop_bug.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![g4_drop_bug]);

        // F1_trace_based: candidate exemplar count must be > 0; 0 must remain FAIL.
        let f1_ok = DiffItem {
            path: "metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[ctx=sampled].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "exemplar count".to_owned(),
        };
        let f1_zero_bug = DiffItem {
            path: "metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[ctx=sampled].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "0".to_owned(),
            note: "zero candidate exemplars".to_owned(),
        };
        let (rem, matched) =
            apply_baseline_quirks("rust", "F1_trace_based", vec![f1_ok, f1_zero_bug.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![f1_zero_bug]);

        // F2: exact candidate=1 matched; wrong candidate=2 rejected.
        let f2_ok = DiffItem {
            path: r#"metrics[0].scope[conformance.f2@].metric[f2.http.requests].dp[[{"key":"http.method","value":{"type":"String","value":"POST"}}]].exemplars.len"#
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "exemplar count".to_owned(),
        };
        let f2_bad = DiffItem {
            candidate: "2".to_owned(),
            ..f2_ok.clone()
        };
        let (rem, matched) = apply_baseline_quirks("rust", "F2", vec![f2_ok, f2_bad.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![f2_bad]);

        // F3: exact reservoir sizes (2, 2, 4, 8) matched; wrong size (1) rejected.
        let mut f3_all = vec![
            DiffItem {
                path: "metrics[0].scope[conformance.f3@].metric[f3.counter].dp[[]].exemplars.len"
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "0".to_owned(),
                candidate: "2".to_owned(),
                note: "reservoir".to_owned(),
            },
            DiffItem {
                path: "metrics[0].scope[conformance.f3@].metric[f3.gauge].dp[[]].exemplars.len"
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "0".to_owned(),
                candidate: "2".to_owned(),
                note: "reservoir".to_owned(),
            },
            DiffItem {
                path: "metrics[0].scope[conformance.f3@].metric[f3.explicit_hist].hist[[]].exemplars.len"
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "0".to_owned(),
                candidate: "4".to_owned(),
                note: "reservoir".to_owned(),
            },
            DiffItem {
                path: "metrics[0].scope[conformance.f3@].metric[f3.exp_hist].exp_hist[[]].exemplars.len"
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "0".to_owned(),
                candidate: "8".to_owned(),
                note: "reservoir".to_owned(),
            },
        ];
        let f3_bad = DiffItem {
            path:
                "metrics[0].scope[conformance.f3@].metric[f3.exp_hist].exp_hist[[]].exemplars.len"
                    .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "wrong exp_hist reservoir size".to_owned(),
        };
        f3_all.push(f3_bad.clone());
        let (rem, matched) = apply_baseline_quirks("rust", "F3", f3_all);
        assert_eq!(matched.len(), 4);
        assert_eq!(rem, vec![f3_bad]);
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

    #[test]
    fn go_f3_and_f4_exemplar_quirks_enforce_exact_candidate_counts() {
        let f3_ok = DiffItem {
            path: "metrics[0].scope[conformance.f3@].metric[f3.counter].dp[[]].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "16".to_owned(),
            candidate: "2".to_owned(),
            note: "reservoir size".to_owned(),
        };
        let f3_bad = DiffItem {
            candidate: "1".to_owned(),
            ..f3_ok.clone()
        };
        let (rem, matched) = apply_baseline_quirks("go", "F3", vec![f3_ok, f3_bad.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![f3_bad]);

        let f4_ok = DiffItem {
            path: "metrics[0].scope[conformance.f4@].metric[f4.counter].dp[[]].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "5".to_owned(),
            candidate: "0".to_owned(),
            note: "exemplar reset".to_owned(),
        };
        let f4_stale = DiffItem {
            candidate: "2".to_owned(),
            ..f4_ok.clone()
        };
        let (rem, matched) = apply_baseline_quirks("go", "F4", vec![f4_ok, f4_stale.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![f4_stale]);
    }
}
