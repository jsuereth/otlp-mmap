#![deny(unsafe_code)]

//! Declarative conformance manifest loader (`tests/equivalence/conformance.yaml`) and
//! per-SDK Baseline Quirk evaluator for differential equivalence testing.
//!
//! `tests/equivalence/conformance.yaml` is the single source of truth for:
//! - Tracked pending OpenTelemetry features (`pending:`), each linked to a GitHub issue.
//! - Verified upstream reference SDK baseline quirks (`quirks:`).
//!
//! **Safety invariant**: Quirks may ONLY reclassify baseline-vs-candidate differential diffs.
//! A `DiffCategory::NormativeViolation` or `DiffCategory::RuntimeError` is NEVER masked by
//! any quirk; any unmatched diff or normative failure keeps the scenario `FAIL`.

use crate::diff::{DiffCategory, DiffItem};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

/// Embedded declarative conformance manifest compiled from `tests/equivalence/conformance.yaml`.
pub const EMBEDDED_CONFORMANCE_YAML: &str =
    include_str!("../../../../tests/equivalence/conformance.yaml");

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

/// Complete declarative conformance manifest loaded from `tests/equivalence/conformance.yaml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConformanceManifest {
    pub schema_version: u32,
    #[serde(default)]
    pub pending: Vec<PendingSpec>,
    #[serde(default)]
    pub quirks: Vec<BaselineQuirk>,
}

/// One pending OpenTelemetry specification gap tracked in `tests/equivalence/conformance.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingSpec {
    pub scenario: String,
    pub title: String,
    pub reason: String,
    #[serde(default)]
    pub issue_url: Option<String>,
}

/// Declarative predicate matching a verified baseline-vs-candidate discrepancy.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuirkMatcher {
    /// Allowed differential categories (MUST NEVER include `NormativeViolation` or `RuntimeError`).
    pub categories: Vec<DiffCategory>,
    /// Optional exact match for `diff.path`.
    #[serde(default)]
    pub path_equals: Option<String>,
    /// Optional substring required in `diff.path`.
    #[serde(default)]
    pub path_contains: Option<String>,
    /// Optional path suffixes; when non-empty, `diff.path` must end with at least one suffix.
    #[serde(default)]
    pub path_suffixes: Vec<String>,
    /// Optional exact string required for `diff.baseline`.
    #[serde(default)]
    pub baseline_equals: Option<String>,
    /// Optional substring that must appear in `diff.baseline`.
    #[serde(default)]
    pub baseline_contains: Option<String>,
    /// Optional exact string required for `diff.candidate`.
    #[serde(default)]
    pub candidate_equals: Option<String>,
    /// Optional substring that must appear in `diff.candidate`.
    #[serde(default)]
    pub candidate_contains: Option<String>,
    /// Optional substring that must NOT appear in `diff.candidate`.
    #[serde(default)]
    pub candidate_must_not_contain: Option<String>,
    /// When `true`, `diff.candidate` must NOT contain `NaN` or `inf` (case-insensitive).
    #[serde(default)]
    pub candidate_must_be_finite: bool,
    /// When `true`, `diff.candidate` must parse as a positive unsigned integer (`> 0`).
    #[serde(default)]
    pub candidate_must_be_positive_uint: bool,
}

/// Declarative registration of one verified per-language reference SDK baseline quirk.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineQuirk {
    pub id: String,
    pub language: String,
    #[serde(alias = "kind")]
    pub classification: QuirkKind,
    /// Scenario IDs (case-insensitive) or `["*"]` to apply across all scenarios for `language`.
    pub scenarios: Vec<String>,
    #[serde(alias = "spec_ref")]
    pub spec_reference: String,
    /// Direct `https://` link to the upstream specification file/section defining the MUST/SHOULD/MAY behavior.
    pub spec_url: String,
    pub explanation: String,
    #[serde(rename = "match")]
    pub matcher: QuirkMatcher,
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
        let sc_trimmed = scenario_id.trim();
        let scenario_matches = self
            .scenarios
            .iter()
            .any(|s| s == "*" || s.eq_ignore_ascii_case(sc_trimmed));
        if !scenario_matches {
            return false;
        }
        if !self.matcher.categories.contains(&diff.category) {
            return false;
        }
        if let Some(ref exact_path) = self.matcher.path_equals
            && diff.path != *exact_path
        {
            return false;
        }
        if let Some(ref contains_path) = self.matcher.path_contains
            && !diff.path.contains(contains_path.as_str())
        {
            return false;
        }
        if !self.matcher.path_suffixes.is_empty()
            && !self
                .matcher
                .path_suffixes
                .iter()
                .any(|s| diff.path.ends_with(s.as_str()))
        {
            return false;
        }
        if let Some(ref expected_base) = self.matcher.baseline_equals
            && diff.baseline != *expected_base
        {
            return false;
        }
        if let Some(ref needle) = self.matcher.baseline_contains
            && !diff.baseline.contains(needle.as_str())
        {
            return false;
        }
        if let Some(ref expected_cand) = self.matcher.candidate_equals
            && diff.candidate != *expected_cand
        {
            return false;
        }
        if let Some(ref needle) = self.matcher.candidate_contains
            && !diff.candidate.contains(needle.as_str())
        {
            return false;
        }
        if let Some(ref forbidden) = self.matcher.candidate_must_not_contain
            && diff.candidate.contains(forbidden.as_str())
        {
            return false;
        }
        if self.matcher.candidate_must_be_finite {
            let lower = diff.candidate.to_ascii_lowercase();
            if lower.contains("nan") || lower.contains("inf") {
                return false;
            }
        }
        if self.matcher.candidate_must_be_positive_uint {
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
    pub spec_url: String,
    pub explanation: String,
}

/// Parses and validates a declarative conformance manifest YAML string.
pub fn parse_conformance_manifest(yaml: &str) -> Result<ConformanceManifest> {
    let options = serde_saphyr::options! {
        duplicate_keys: serde_saphyr::DuplicateKeyPolicy::Error,
    };
    let manifest: ConformanceManifest = serde_saphyr::from_str_with_options(yaml, options)
        .context("failed to parse conformance.yaml manifest")?;
    validate_conformance_manifest(&manifest)?;
    Ok(manifest)
}

/// Loads and validates a declarative conformance manifest from disk.
pub fn load_conformance_manifest(path: &Path) -> Result<ConformanceManifest> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read conformance manifest '{}'", path.display()))?;
    parse_conformance_manifest(&raw)
}

fn validate_conformance_manifest(manifest: &ConformanceManifest) -> Result<()> {
    if manifest.schema_version != 1 {
        bail!(
            "unsupported conformance.yaml schema_version {} (expected 1)",
            manifest.schema_version
        );
    }
    let mut pending_seen = HashSet::new();
    for p in &manifest.pending {
        if p.scenario.trim().is_empty() {
            bail!("pending entry has empty scenario ID");
        }
        if !pending_seen.insert(p.scenario.to_ascii_lowercase()) {
            bail!("duplicate pending entry for scenario '{}'", p.scenario);
        }
        if !p
            .issue_url
            .as_deref()
            .is_some_and(is_valid_pending_issue_url)
        {
            bail!(
                "pending entry '{}' must reference a specific GitHub issue URL \
                 (https://github.com/jsuereth/otlp-mmap/issues/<N>), got {:?}",
                p.scenario,
                p.issue_url
            );
        }
    }
    let mut quirk_ids = HashSet::new();
    for q in &manifest.quirks {
        if q.id.trim().is_empty() {
            bail!("quirk entry has empty id");
        }
        if !quirk_ids.insert(q.id.as_str()) {
            bail!("duplicate quirk id '{}'", q.id);
        }
        if q.scenarios.is_empty() {
            bail!("quirk '{}' must specify at least one scenario", q.id);
        }
        if q.spec_reference.trim().is_empty() {
            bail!("quirk '{}' must have a non-empty spec_reference", q.id);
        }
        if !is_valid_spec_url(&q.spec_url) {
            bail!(
                "quirk '{}' must have a valid https:// spec_url linking to the upstream specification, got {:?}",
                q.id,
                q.spec_url
            );
        }
        if q.explanation.trim().is_empty() {
            bail!("quirk '{}' must have a non-empty explanation", q.id);
        }
        if q.matcher.categories.is_empty() {
            bail!(
                "quirk '{}' must specify at least one diff category in match.categories",
                q.id
            );
        }
        if q.matcher
            .categories
            .contains(&DiffCategory::NormativeViolation)
        {
            bail!(
                "quirk '{}' MUST NOT allow DiffCategory::NormativeViolation",
                q.id
            );
        }
        if q.matcher.categories.contains(&DiffCategory::RuntimeError) {
            bail!("quirk '{}' MUST NOT allow DiffCategory::RuntimeError", q.id);
        }
    }
    Ok(())
}

/// Validates that a quirk's `spec_url` is a non-empty `https://` URL without whitespace.
pub(crate) fn is_valid_spec_url(url: &str) -> bool {
    let trimmed = url.trim();
    let Some(rest) = trimmed.strip_prefix("https://") else {
        return false;
    };
    !rest.is_empty()
        && rest.contains('/')
        && !rest.starts_with('/')
        && !trimmed.chars().any(char::is_whitespace)
}

/// Validates that a pending entry points to a concrete GitHub issue number in this repository.
fn is_valid_pending_issue_url(url: &str) -> bool {
    const PREFIX: &str = "https://github.com/jsuereth/otlp-mmap/issues/";
    let Some(suffix) = url.trim().strip_prefix(PREFIX) else {
        return false;
    };
    !suffix.is_empty()
        && suffix.bytes().all(|b| b.is_ascii_digit())
        && suffix.parse::<u64>().is_ok_and(|n| n > 0)
}

static CONFORMANCE_MANIFEST: OnceLock<ConformanceManifest> = OnceLock::new();

/// Returns the validated embedded [`ConformanceManifest`] loaded from `tests/equivalence/conformance.yaml`.
pub fn conformance_manifest() -> &'static ConformanceManifest {
    CONFORMANCE_MANIFEST.get_or_init(|| {
        // SAFETY INVARIANT: Embedded manifest is validated by unit tests on every commit.
        parse_conformance_manifest(EMBEDDED_CONFORMANCE_YAML)
            .expect("embedded tests/equivalence/conformance.yaml must be valid")
    })
}

/// Returns all registered per-SDK baseline quirks from `tests/equivalence/conformance.yaml`.
pub fn all_baseline_quirks() -> &'static [BaselineQuirk] {
    &conformance_manifest().quirks
}

/// Returns all registered pending OpenTelemetry features from `tests/equivalence/conformance.yaml`.
pub fn all_pending_specs() -> &'static [PendingSpec] {
    &conformance_manifest().pending
}

/// Looks up the pending specification entry for `scenario_id` (case-insensitive), if any.
pub fn find_pending_spec(scenario_id: &str) -> Option<&'static PendingSpec> {
    let needle = scenario_id.trim();
    all_pending_specs()
        .iter()
        .find(|p| p.scenario.eq_ignore_ascii_case(needle))
}

/// Finds the first registered [`BaselineQuirk`] matching `(language, scenario_id, diff)`.
pub fn find_matching_quirk(
    language: &str,
    scenario_id: &str,
    diff: &DiffItem,
) -> Option<&'static BaselineQuirk> {
    all_baseline_quirks()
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
                kind: q.classification,
                spec_ref: q.spec_reference.clone(),
                spec_url: q.spec_url.clone(),
                explanation: q.explanation.clone(),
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
    use crate::scenarios::find_scenario;

    #[test]
    fn embedded_conformance_yaml_parses_and_references_only_valid_scenarios() {
        let manifest = conformance_manifest();
        assert_eq!(manifest.schema_version, 1);
        assert!(
            !manifest.quirks.is_empty(),
            "expected quirks in conformance.yaml"
        );

        for p in &manifest.pending {
            assert!(
                find_scenario(&p.scenario).is_some(),
                "pending entry references unknown scenario '{}'",
                p.scenario
            );
            assert!(
                !p.reason.trim().is_empty(),
                "pending entry '{}' must have non-empty reason",
                p.scenario
            );
            assert!(
                p.issue_url
                    .as_deref()
                    .is_some_and(is_valid_pending_issue_url),
                "pending entry '{}' must have a valid https://github.com/jsuereth/otlp-mmap/issues/<N> URL, got {:?}",
                p.scenario,
                p.issue_url
            );
        }

        for q in &manifest.quirks {
            assert!(
                is_valid_spec_url(&q.spec_url),
                "quirk '{}' must have a valid https:// spec_url, got {:?}",
                q.id,
                q.spec_url
            );
            for sc in &q.scenarios {
                if sc != "*" {
                    assert!(
                        find_scenario(sc).is_some(),
                        "quirk '{}' references unknown scenario '{}'",
                        q.id,
                        sc
                    );
                }
            }
        }
    }

    #[test]
    fn manifest_rejects_normative_or_runtime_categories() {
        let bad_norm = r#"
schema_version: 1
quirks:
  - id: bad-norm
    language: go
    classification: upstream_sdk_spec_violation
    scenarios: ["C1"]
    spec_reference: "bad"
    spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"
    explanation: "bad"
    match:
      categories: [normative_violation]
      path_contains: "metric["
"#;
        assert!(parse_conformance_manifest(bad_norm).is_err());

        let bad_rt = r#"
schema_version: 1
quirks:
  - id: bad-rt
    language: go
    classification: upstream_sdk_spec_violation
    scenarios: ["C1"]
    spec_reference: "bad"
    spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"
    explanation: "bad"
    match:
      categories: [runtime_error]
      path_contains: "metric["
"#;
        assert!(parse_conformance_manifest(bad_rt).is_err());

        let missing_spec_url = r#"
schema_version: 1
quirks:
  - id: missing-url
    language: go
    classification: spec_optional_or_should
    scenarios: ["C1"]
    spec_reference: "missing"
    explanation: "missing spec_url"
    match:
      categories: [value_mismatch]
      path_contains: "metric["
"#;
        assert!(parse_conformance_manifest(missing_spec_url).is_err());

        let empty_spec_url = r#"
schema_version: 1
quirks:
  - id: empty-url
    language: go
    classification: spec_optional_or_should
    scenarios: ["C1"]
    spec_reference: "empty"
    spec_url: ""
    explanation: "empty spec_url"
    match:
      categories: [value_mismatch]
      path_contains: "metric["
"#;
        assert!(parse_conformance_manifest(empty_spec_url).is_err());

        let insecure_spec_url = r#"
schema_version: 1
quirks:
  - id: http-url
    language: go
    classification: spec_optional_or_should
    scenarios: ["C1"]
    spec_reference: "insecure"
    spec_url: "http://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md"
    explanation: "non-https spec_url"
    match:
      categories: [value_mismatch]
      path_contains: "metric["
"#;
        assert!(parse_conformance_manifest(insecure_spec_url).is_err());

        let bad_issue = r#"
schema_version: 1
pending:
  - scenario: A3_fill_missing
    title: Missing issue number
    reason: Some reason
    issue_url: https://github.com/jsuereth/otlp-mmap/issues
"#;
        assert!(parse_conformance_manifest(bad_issue).is_err());

        let bad_issue_missing = r#"
schema_version: 1
pending:
  - scenario: A3_fill_missing
    title: Missing issue_url field
    reason: Some reason
"#;
        assert!(parse_conformance_manifest(bad_issue_missing).is_err());

        let bad_issue_zero = r#"
schema_version: 1
pending:
  - scenario: A3_fill_missing
    title: Zero issue number
    reason: Some reason
    issue_url: https://github.com/jsuereth/otlp-mmap/issues/0
"#;
        assert!(parse_conformance_manifest(bad_issue_zero).is_err());
    }

    #[test]
    fn no_registered_quirk_permits_normative_or_runtime_categories() {
        for q in all_baseline_quirks() {
            assert!(
                !q.matcher
                    .categories
                    .contains(&DiffCategory::NormativeViolation),
                "quirk '{}' ({} {:?}) must never allow NormativeViolation",
                q.id,
                q.language,
                q.scenarios
            );
            assert!(
                !q.matcher.categories.contains(&DiffCategory::RuntimeError),
                "quirk '{}' ({} {:?}) must never allow RuntimeError",
                q.id,
                q.language,
                q.scenarios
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
        assert_eq!(matched[0].kind, QuirkKind::SpecOptionalOrShould);
        assert!(matched[0].spec_url.starts_with("https://"));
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
        assert_eq!(matched[0].kind, QuirkKind::UpstreamSdkSpecViolation);
        assert!(matched[0].spec_url.starts_with("https://"));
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
        assert_eq!(matched[0].kind, QuirkKind::SpecOptionalOrShould);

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
    fn python_flag_quirk_matches_256_vs_257_259_and_768_vs_769_never_missing_has_is_remote() {
        let local_ok = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[0:b1.client].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "256".to_owned(),
            candidate: "257".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let root_random_ok = DiffItem {
            path: "traces[0].scope[conformance.a1@1.0.0].spans[0:a1.all_types.span].flags"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "256".to_owned(),
            candidate: "259".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let remote_ok = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "768".to_owned(),
            candidate: "769".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let sdk_bug = DiffItem {
            path: "traces[0].scope[conformance.a1@1.0.0].spans[0:a1.all_types.span].flags"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "256".to_owned(),
            candidate: "1".to_owned(),
            note: "span flags mismatch".to_owned(),
        };

        let (rem, matched) = apply_baseline_quirks(
            "python",
            "B1",
            vec![local_ok, root_random_ok, remote_ok, sdk_bug.clone()],
        );
        assert_eq!(matched.len(), 3);
        assert_eq!(rem, vec![sdk_bug]);
    }

    #[test]
    fn random_trace_flag_quirks_never_mask_missing_is_remote_or_java_regressions() {
        let span_random_ok = DiffItem {
            path: "traces[0].scope[conformance.a1@1.0.0].spans[0:a1.all_types.span].flags"
                .to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "257".to_owned(),
            candidate: "259".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let log_random_ok = DiffItem {
            path: "logs[0].scope[conformance.g2@].logs[0].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "1".to_owned(),
            candidate: "3".to_owned(),
            note: "log trace flags mismatch".to_owned(),
        };
        let missing_is_remote_bug = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "769".to_owned(),
            candidate: "257".to_owned(),
            note: "span flags mismatch".to_owned(),
        };
        let fabricated_random_on_remote_bug = DiffItem {
            path: "traces[0].scope[conformance.b1@].spans[4:b1.server].flags".to_owned(),
            category: DiffCategory::ValueMismatch,
            baseline: "769".to_owned(),
            candidate: "771".to_owned(),
            note: "must never fabricate RANDOM bit on remote non-random parent".to_owned(),
        };

        for lang in ["go", "nodejs", "rust"] {
            let (rem, matched) = apply_baseline_quirks(
                lang,
                "B1",
                vec![
                    span_random_ok.clone(),
                    log_random_ok.clone(),
                    missing_is_remote_bug.clone(),
                    fabricated_random_on_remote_bug.clone(),
                ],
            );
            assert_eq!(matched.len(), 2, "expected 2 random-bit quirks for {lang}");
            assert_eq!(
                rem,
                vec![
                    missing_is_remote_bug.clone(),
                    fabricated_random_on_remote_bug.clone()
                ]
            );
        }

        // Java upstream SDK already emits RANDOM (0x02), so any Java flag diff MUST fail.
        let (java_rem, java_matched) = apply_baseline_quirks(
            "java",
            "A1",
            vec![span_random_ok, log_random_ok, missing_is_remote_bug],
        );
        assert!(java_matched.is_empty());
        assert_eq!(java_rem.len(), 3);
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
            path: "metrics[0].scope[conformance.f3@].metric[f3.counter].dp[[]].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "wrong reservoir size".to_owned(),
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

    #[test]
    fn java_python_and_nodejs_f2_f3_exemplar_quirks_enforce_exact_candidate_capacities() {
        let java_ok = DiffItem {
            path:
                "metrics[0].scope[conformance.f3@].metric[f3.exp_hist].exp_hist[[]].exemplars.len"
                    .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "13".to_owned(),
            candidate: "8".to_owned(),
            note: "reservoir size".to_owned(),
        };
        let java_zero_bug = DiffItem {
            candidate: "0".to_owned(),
            ..java_ok.clone()
        };
        let (rem, matched) =
            apply_baseline_quirks("java", "F3", vec![java_ok, java_zero_bug.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![java_zero_bug]);

        let py_ok = DiffItem {
            path: "metrics[0].scope[conformance.f3@].metric[f3.counter].dp[[]].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "1".to_owned(),
            candidate: "2".to_owned(),
            note: "reservoir size".to_owned(),
        };
        let py_bad = DiffItem {
            candidate: "0".to_owned(),
            ..py_ok.clone()
        };
        let (rem, matched) = apply_baseline_quirks("python", "F3", vec![py_ok, py_bad.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![py_bad]);

        let node_f2_ok = DiffItem {
            path: "metrics[0].scope[conformance.f2@].metric[f2.http.requests].dp[http.method=POST].exemplars.len"
                .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "1".to_owned(),
            note: "exemplar count".to_owned(),
        };
        let node_f2_zero = DiffItem {
            candidate: "0".to_owned(),
            ..node_f2_ok.clone()
        };
        let (rem, matched) =
            apply_baseline_quirks("nodejs", "F2", vec![node_f2_ok, node_f2_zero.clone()]);
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![node_f2_zero]);

        let node_f3_hist_ok = DiffItem {
            path:
                "metrics[0].scope[conformance.f3@].metric[f3.explicit_hist].hist[[]].exemplars.len"
                    .to_owned(),
            category: DiffCategory::ExemplarMismatch,
            baseline: "0".to_owned(),
            candidate: "4".to_owned(),
            note: "reservoir size".to_owned(),
        };
        let node_f3_hist_bad = DiffItem {
            candidate: "2".to_owned(),
            ..node_f3_hist_ok.clone()
        };
        let (rem, matched) = apply_baseline_quirks(
            "nodejs",
            "F3",
            vec![node_f3_hist_ok, node_f3_hist_bad.clone()],
        );
        assert_eq!(matched.len(), 1);
        assert_eq!(rem, vec![node_f3_hist_bad]);
    }

    #[test]
    fn quirk_classifications_match_normative_must_vs_should_audit() {
        let by_id = |id: &str| {
            all_baseline_quirks()
                .iter()
                .find(|q| q.id == id)
                .unwrap_or_else(|| panic!("missing quirk '{id}'"))
        };

        // Reclassified SHOULD / MAY / unspecified quirks + W3C Level 2 RANDOM bit SHOULD quirks
        for id in [
            "go-span-flags-random-bit",
            "go-log-flags-random-bit",
            "nodejs-span-flags-random-bit",
            "nodejs-log-flags-random-bit",
            "rust-span-flags-random-bit",
            "rust-log-flags-random-bit",
            "go-c1-nan-sum",
            "go-c2-nan-updown",
            "nodejs-c1-nan-sum",
            "nodejs-c2-nan-updown",
            "go-c4-non-finite-hist",
            "nodejs-c4-non-finite-hist",
            "java-c4-non-finite-hist",
            "go-c5-non-finite-exp-hist",
            "go-c4-negative-hist-sum",
            "rust-c4-negative-hist-sum",
            "go-c5-negative-exp-hist-sum",
            "rust-c5-negative-exp-hist-sum",
            "go-f4-sum-reservoir-size",
            "go-f4-cumulative-exemplar-reset",
            "nodejs-f4-sum-exemplars",
            "python-d2-exp-hist-trailing-zeros",
            "python-f4-sum-reservoir-size",
            "java-f4-sum-reservoir-size",
            "rust-f4-sum-reservoir",
            "rust-b2-exception-type",
            "rust-b5-span-attr-len-limit",
            "rust-b5-array-attr-len-limit",
            "rust-b5-event-attr-len-limit",
            "rust-b5-link-attr-len-limit",
            "rust-g4-log-attr-len-k1",
            "rust-g4-log-attr-len-k2",
            "rust-g4-log-attr-count-limit",
            "rust-g4-log-dropped-attrs-count",
        ] {
            assert_eq!(
                by_id(id).classification,
                QuirkKind::SpecOptionalOrShould,
                "quirk '{id}' should be spec_optional_or_should"
            );
        }

        // Genuine normative MUST violations (including nodejs-c6/c7 stale async series)
        for id in [
            "go-b5-event-attr-len-limit",
            "go-b5-link-attr-len-limit",
            "nodejs-c6-stale-async-counter",
            "nodejs-c6-stale-async-updown",
            "nodejs-c7-stale-async-gauge",
            "python-span-flags-local",
            "python-span-flags-random-local",
            "python-span-flags-remote",
            "python-b2-link-tracestate",
            "python-e4-hist-as-sum-monotonic",
            "java-e1-case-sensitive-glob-missing",
            "java-e1-case-sensitive-glob-renamed",
            "rust-c8-duplicate-key-split",
            "rust-c8-duplicate-key-merged-sum",
        ] {
            assert_eq!(
                by_id(id).classification,
                QuirkKind::UpstreamSdkSpecViolation,
                "quirk '{id}' should be upstream_sdk_spec_violation"
            );
        }
    }

    #[test]
    fn f1_always_on_quirks_for_nodejs_and_rust_require_exact_candidate_one_and_never_mask_normative()
     {
        for lang in ["nodejs", "rust"] {
            let ok = DiffItem {
                path: r#"metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[[{"key":"ctx","value":{"type":"String","value":"none"}}]].exemplars.len"#
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "0".to_owned(),
                candidate: "1".to_owned(),
                note: "exemplar count mismatch".to_owned(),
            };
            let cand_zero_bug = DiffItem {
                candidate: "0".to_owned(),
                ..ok.clone()
            };
            let cand_two_bug = DiffItem {
                candidate: "2".to_owned(),
                ..ok.clone()
            };
            let norm_bug = DiffItem {
                path: "normative.F1_always_on.traceless_exemplar".to_owned(),
                category: DiffCategory::NormativeViolation,
                baseline: "1 exemplar with empty trace_id and span_id".to_owned(),
                candidate: "[]".to_owned(),
                note: "traceless missing".to_owned(),
            };

            let (rem, matched) = apply_baseline_quirks(
                lang,
                "F1_always_on",
                vec![
                    ok,
                    cand_zero_bug.clone(),
                    cand_two_bug.clone(),
                    norm_bug.clone(),
                ],
            );
            assert_eq!(matched.len(), 1, "expected 1 matched quirk for {lang}");
            assert_eq!(rem, vec![cand_zero_bug, cand_two_bug, norm_bug]);
        }

        // Go, Java, and Python support always_on exemplars natively — must NEVER be masked.
        for lang in ["go", "java", "python"] {
            let diff = DiffItem {
                path: r#"metrics[0].scope[conformance.f1@].metric[f1.exemplar.counter].dp[[{"key":"ctx","value":{"type":"String","value":"none"}}]].exemplars.len"#
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: "1".to_owned(),
                candidate: "0".to_owned(),
                note: "exemplar count mismatch".to_owned(),
            };
            let (rem, matched) = apply_baseline_quirks(lang, "F1_always_on", vec![diff.clone()]);
            assert!(matched.is_empty(), "{lang} must have no F1_always_on quirk");
            assert_eq!(rem, vec![diff]);
        }
    }

    #[test]
    fn f4_cycle0_reservoir_quirks_never_mask_cycle1_stale_exemplars() {
        for (lang, base_len) in [
            ("go", "5"),
            ("java", "4"),
            ("python", "1"),
            ("nodejs", "0"),
            ("rust", "0"),
        ] {
            let c0_ok = DiffItem {
                path: r#"metric_cycles[0][0].scope[conformance.f4@].metric[f4.counter].dp[[{"key":"op","value":{"type":"String","value":"read"}}]].exemplars.len"#
                    .to_owned(),
                category: DiffCategory::ExemplarMismatch,
                baseline: base_len.to_owned(),
                candidate: "2".to_owned(),
                note: "exemplar reservoir cardinality mismatch".to_owned(),
            };
            let c1_stale_bug = DiffItem {
                path: r#"metric_cycles[1][0].scope[conformance.f4@].metric[f4.counter].dp[[{"key":"op","value":{"type":"String","value":"read"}}]].exemplars.len"#
                    .to_owned(),
                ..c0_ok.clone()
            };
            let (rem, matched) =
                apply_baseline_quirks(lang, "F4", vec![c0_ok, c1_stale_bug.clone()]);
            assert_eq!(matched.len(), 1, "expected 1 F4 Cycle 0 quirk for {lang}");
            assert_eq!(
                rem,
                vec![c1_stale_bug],
                "Cycle 1 stale exemplars must never be masked for {lang}"
            );
        }
    }

    #[test]
    fn nodejs_c6_stale_async_quirks_match_only_cycle1_and_never_mask_cycle0_or_cycle2() {
        let c1_ctr = DiffItem {
            path: r#"metric_cycles[1][0].scope[conformance.c6@].metric[c6.async.counter].dp[[{"key":"src","value":{"type":"String","value":"ephemeral"}}]]"#
                .to_owned(),
            category: DiffCategory::MissingInCandidate,
            baseline: "Int(10)".to_owned(),
            candidate: "<missing series>".to_owned(),
            note: "metric data point missing in candidate".to_owned(),
        };
        let c1_ud = DiffItem {
            path: r#"metric_cycles[1][0].scope[conformance.c6@].metric[c6.async.updown].dp[[{"key":"src","value":{"type":"String","value":"ephemeral"}}]]"#
                .to_owned(),
            category: DiffCategory::MissingInCandidate,
            baseline: "Int(5)".to_owned(),
            candidate: "<missing series>".to_owned(),
            note: "metric data point missing in candidate".to_owned(),
        };
        let c2_missing_bug = DiffItem {
            path: r#"metric_cycles[2][0].scope[conformance.c6@].metric[c6.async.counter].dp[[{"key":"src","value":{"type":"String","value":"ephemeral"}}]]"#
                .to_owned(),
            baseline: "Int(25)".to_owned(),
            ..c1_ctr.clone()
        };
        let (rem, matched) =
            apply_baseline_quirks("nodejs", "C6", vec![c1_ctr, c1_ud, c2_missing_bug.clone()]);
        assert_eq!(matched.len(), 2);
        assert!(
            matched
                .iter()
                .all(|m| m.kind == QuirkKind::UpstreamSdkSpecViolation)
        );
        assert_eq!(rem, vec![c2_missing_bug]);
    }
}
