#![deny(unsafe_code)]

//! Machine-readable JSON summary serialization and multi-language conformance aggregation.
//!
//! Produces deterministic, user-facing outputs from per-language `JsonSummaryReport` files:
//! - User-facing Markdown guide (`docs/sdk-conformance.md`)
//! - Visual SVG conformance scorecard (`docs/images/sdk-conformance-matrix.svg`)
//! - Combined interactive HTML dashboard (`site/conformance/index.html`)
//! - Concise CI step summary Markdown (`$GITHUB_STEP_SUMMARY`)

use crate::quirks::{QuirkKind, conformance_manifest};
use crate::runner::{EquivalenceReport, ScenarioStatus};
use crate::scenarios::{Suite, find_scenario};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// Schema version for [`JsonSummaryReport`].
pub const JSON_SUMMARY_SCHEMA_VERSION: u32 = 1;

/// Default GitHub Pages base URL for published interactive conformance reports.
pub const DEFAULT_PAGES_BASE_URL: &str = "https://jsuereth.github.io/otlp-mmap/conformance";

/// Default relative SVG path used inside `docs/sdk-conformance.md`.
pub const DEFAULT_SVG_REL_PATH: &str = "images/sdk-conformance-matrix.svg";

/// Canonical display ordering for supported OTLP-MMAP SDK languages.
const CANONICAL_LANGUAGE_ORDER: &[&str] = &["go", "java", "python", "nodejs", "rust"];

/// All 8 equivalence suites in canonical order.
const ALL_SUITES: &[Suite] = &[
    Suite::A,
    Suite::B,
    Suite::C,
    Suite::D,
    Suite::E,
    Suite::F,
    Suite::G,
    Suite::H,
];

/// Machine-readable per-language equivalence summary emitted by `--report-json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonSummaryReport {
    pub schema_version: u32,
    pub language: String,
    pub total: usize,
    pub pass: usize,
    pub pass_with_quirk: usize,
    pub fail: usize,
    pub pending_fail: usize,
    pub pending_pass: usize,
    pub skipped: usize,
    pub active_pass_rate: f64,
    pub total_duration_ms: u64,
    pub suites: Vec<SuiteSummary>,
    pub scenarios: Vec<ScenarioSummary>,
    pub quirks: Vec<QuirkSummary>,
}

/// Per-suite breakdown counters inside [`JsonSummaryReport`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SuiteSummary {
    pub suite: Suite,
    pub name: String,
    pub total: usize,
    pub pass: usize,
    pub pass_with_quirk: usize,
    pub fail: usize,
    pub pending_fail: usize,
    pub pending_pass: usize,
    pub skipped: usize,
}

/// Per-scenario compact summary entry inside [`JsonSummaryReport`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioSummary {
    pub id: String,
    pub suite: Suite,
    pub title: String,
    pub config_file: String,
    pub status: ScenarioStatus,
    pub duration_ms: u64,
    pub diff_count: usize,
    pub quirk_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quirk_kinds: Vec<QuirkKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Per-matched-quirk entry inside [`JsonSummaryReport`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuirkSummary {
    pub scenario_id: String,
    pub suite: Suite,
    pub kind: QuirkKind,
    pub spec_ref: String,
    #[serde(default)]
    pub spec_url: String,
    pub path: String,
    pub baseline: String,
    pub candidate: String,
    pub explanation: String,
}

/// Loaded language summary together with any discovered sibling HTML report.
#[derive(Debug, Clone)]
pub struct LoadedLanguageReport {
    pub summary: JsonSummaryReport,
    pub json_path: PathBuf,
    pub html_path: Option<PathBuf>,
}

/// Options for running multi-language conformance report aggregation.
#[derive(Debug, Clone)]
pub struct AggregateOptions {
    pub inputs_dir: PathBuf,
    pub out_md: Option<PathBuf>,
    pub out_svg: Option<PathBuf>,
    pub out_html: Option<PathBuf>,
    pub out_summary_md: Option<PathBuf>,
    pub pages_base_url: String,
    pub svg_rel_path: String,
}

/// Builds a compact machine-readable [`JsonSummaryReport`] from a full [`EquivalenceReport`].
pub fn build_json_summary(report: &EquivalenceReport) -> JsonSummaryReport {
    let total = report.total();
    let pass = report.passed();
    let pass_with_quirk = report.passed_with_quirk();
    let fail = report.failed();
    let pending_fail = report.pending_failed();
    let pending_pass = report.pending_passed();
    let skipped = report.skipped();
    let active_passed = pass + pass_with_quirk;
    let active_total = active_passed + fail;
    let active_pass_rate = if active_total > 0 {
        ((active_passed as f64 / active_total as f64) * 1000.0).round() / 10.0
    } else {
        100.0
    };

    let mut suite_map: BTreeMap<Suite, SuiteSummary> = BTreeMap::new();
    for r in &report.results {
        let entry = suite_map.entry(r.suite).or_insert_with(|| SuiteSummary {
            suite: r.suite,
            name: r.suite.name().to_owned(),
            total: 0,
            pass: 0,
            pass_with_quirk: 0,
            fail: 0,
            pending_fail: 0,
            pending_pass: 0,
            skipped: 0,
        });
        entry.total += 1;
        match r.status {
            ScenarioStatus::Pass => entry.pass += 1,
            ScenarioStatus::PassWithBaselineQuirk => entry.pass_with_quirk += 1,
            ScenarioStatus::Fail => entry.fail += 1,
            ScenarioStatus::PendingFail => entry.pending_fail += 1,
            ScenarioStatus::PendingPass => entry.pending_pass += 1,
            ScenarioStatus::Skipped => entry.skipped += 1,
        }
    }

    let mut scenarios = Vec::with_capacity(report.results.len());
    let mut quirks = Vec::new();
    for r in &report.results {
        let mut kinds = Vec::new();
        for q in &r.matched_quirks {
            if !kinds.contains(&q.kind) {
                kinds.push(q.kind);
            }
            quirks.push(QuirkSummary {
                scenario_id: r.id.clone(),
                suite: r.suite,
                kind: q.kind,
                spec_ref: q.spec_ref.clone(),
                spec_url: q.spec_url.clone(),
                path: q.path.clone(),
                baseline: q.baseline.clone(),
                candidate: q.candidate.clone(),
                explanation: q.explanation.clone(),
            });
        }
        scenarios.push(ScenarioSummary {
            id: r.id.clone(),
            suite: r.suite,
            title: r.title.clone(),
            config_file: r.config_file.clone(),
            status: r.status,
            duration_ms: r.duration_ms,
            diff_count: r.diffs.len(),
            quirk_count: r.matched_quirks.len(),
            quirk_kinds: kinds,
            pending_reason: r.pending_reason.clone(),
            error: r.error.clone(),
        });
    }

    JsonSummaryReport {
        schema_version: JSON_SUMMARY_SCHEMA_VERSION,
        language: report.language.trim().to_ascii_lowercase(),
        total,
        pass,
        pass_with_quirk,
        fail,
        pending_fail,
        pending_pass,
        skipped,
        active_pass_rate,
        total_duration_ms: report.total_duration_ms,
        suites: suite_map.into_values().collect(),
        scenarios,
        quirks,
    }
}

/// Serializes [`EquivalenceReport`] to pretty-printed JSON via [`JsonSummaryReport`].
pub fn render_json_summary(report: &EquivalenceReport) -> Result<String> {
    let summary = build_json_summary(report);
    let mut json =
        serde_json::to_string_pretty(&summary).context("failed to serialize JSON summary")?;
    json.push('\n');
    Ok(json)
}

/// Discovers and loads per-language [`JsonSummaryReport`] files (plus companion `.html` reports)
/// from `inputs_dir` (scanning recursively up to depth 3 to support CI artifact directories).
pub fn load_summaries_from_dir(inputs_dir: &Path) -> Result<Vec<LoadedLanguageReport>> {
    if !inputs_dir.is_dir() {
        bail!(
            "inputs directory '{}' does not exist or is not a directory",
            inputs_dir.display()
        );
    }

    let mut json_files = Vec::new();
    let mut html_files = Vec::new();
    collect_files(inputs_dir, 0, 3, &mut json_files, &mut html_files)?;
    json_files.sort();
    html_files.sort();

    let mut by_lang: BTreeMap<String, LoadedLanguageReport> = BTreeMap::new();
    for jp in json_files {
        let raw = std::fs::read_to_string(&jp)
            .with_context(|| format!("failed to read '{}'", jp.display()))?;
        let Ok(mut summary) = serde_json::from_str::<JsonSummaryReport>(&raw) else {
            continue;
        };
        let lang = summary.language.trim().to_ascii_lowercase();
        if lang.is_empty() {
            continue;
        }
        summary.language = lang.clone();
        let html_path = find_companion_html(&jp, &lang, &html_files);
        by_lang.insert(
            lang,
            LoadedLanguageReport {
                summary,
                json_path: jp,
                html_path,
            },
        );
    }

    if by_lang.is_empty() {
        bail!(
            "no valid JsonSummaryReport (*.json) files found in '{}'",
            inputs_dir.display()
        );
    }

    let mut loaded: Vec<LoadedLanguageReport> = by_lang.into_values().collect();
    loaded.sort_by(|a, b| {
        language_sort_key(&a.summary.language).cmp(&language_sort_key(&b.summary.language))
    });
    Ok(loaded)
}

fn collect_files(
    dir: &Path,
    depth: usize,
    max_depth: usize,
    json_out: &mut Vec<PathBuf>,
    html_out: &mut Vec<PathBuf>,
) -> Result<()> {
    let entries = std::fs::read_dir(dir)
        .with_context(|| format!("failed to read directory '{}'", dir.display()))?;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            if depth < max_depth {
                collect_files(&path, depth + 1, max_depth, json_out, html_out)?;
            }
        } else if path.is_file() {
            match path.extension().and_then(|e| e.to_str()) {
                Some(ext) if ext.eq_ignore_ascii_case("json") => json_out.push(path),
                Some(ext) if ext.eq_ignore_ascii_case("html") => html_out.push(path),
                _ => {}
            }
        }
    }
    Ok(())
}

fn find_companion_html(json_path: &Path, lang: &str, all_html: &[PathBuf]) -> Option<PathBuf> {
    let same_stem = json_path.with_extension("html");
    if same_stem.is_file() {
        return Some(same_stem);
    }
    let exact_name = format!("{lang}.html");
    let prefixed_name = format!("equivalence-report-{lang}.html");
    for candidate in all_html {
        if let Some(name) = candidate.file_name().and_then(|n| n.to_str())
            && (name.eq_ignore_ascii_case(&exact_name) || name.eq_ignore_ascii_case(&prefixed_name))
        {
            return Some(candidate.clone());
        }
    }
    None
}

/// Runs end-to-end aggregation: loads per-language JSON summaries and writes any requested
/// Markdown, SVG, combined HTML (+ copied per-language HTML reports), and CI step summary outputs.
pub fn run_aggregate(opts: &AggregateOptions) -> Result<Vec<LoadedLanguageReport>> {
    let loaded = load_summaries_from_dir(&opts.inputs_dir)?;
    let summaries: Vec<JsonSummaryReport> = loaded.iter().map(|l| l.summary.clone()).collect();

    if let Some(ref md_path) = opts.out_md {
        ensure_parent_dir(md_path)?;
        let md = render_user_markdown(&summaries, &opts.pages_base_url, &opts.svg_rel_path);
        std::fs::write(md_path, md)
            .with_context(|| format!("failed to write Markdown '{}'", md_path.display()))?;
    }

    if let Some(ref svg_path) = opts.out_svg {
        ensure_parent_dir(svg_path)?;
        let svg = render_matrix_svg(&summaries);
        std::fs::write(svg_path, svg)
            .with_context(|| format!("failed to write SVG '{}'", svg_path.display()))?;
    }

    if let Some(ref summary_md_path) = opts.out_summary_md {
        ensure_parent_dir(summary_md_path)?;
        let md = render_step_summary_markdown(&summaries, &opts.pages_base_url);
        std::fs::write(summary_md_path, md).with_context(|| {
            format!(
                "failed to write CI step summary '{}'",
                summary_md_path.display()
            )
        })?;
    }

    if let Some(ref html_path) = opts.out_html {
        ensure_parent_dir(html_path)?;
        let html_dir = html_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));

        let mut available_html = BTreeSet::new();
        for item in &loaded {
            if let Some(ref src_html) = item.html_path {
                let dest = html_dir.join(format!("{}.html", item.summary.language));
                if src_html != &dest {
                    std::fs::copy(src_html, &dest).with_context(|| {
                        format!(
                            "failed to copy HTML report '{}' to '{}'",
                            src_html.display(),
                            dest.display()
                        )
                    })?;
                }
                available_html.insert(item.summary.language.clone());
            }
        }

        // Write the visual SVG matrix directly alongside index.html for GitHub Pages publishing.
        let site_svg_path = html_dir.join("sdk-conformance-matrix.svg");
        let svg = render_matrix_svg(&summaries);
        std::fs::write(&site_svg_path, svg).with_context(|| {
            format!(
                "failed to write site SVG matrix '{}'",
                site_svg_path.display()
            )
        })?;

        // Also write a compact summary.json into the HTML site directory for tooling.
        let site_json_path = html_dir.join("summary.json");
        let mut combined_json = serde_json::to_string_pretty(&summaries)
            .context("failed to serialize combined summary JSON")?;
        combined_json.push('\n');
        std::fs::write(&site_json_path, combined_json).with_context(|| {
            format!(
                "failed to write site summary JSON '{}'",
                site_json_path.display()
            )
        })?;

        let html = render_combined_html(&summaries, &available_html);
        std::fs::write(html_path, html)
            .with_context(|| format!("failed to write combined HTML '{}'", html_path.display()))?;
    }

    Ok(loaded)
}

fn ensure_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory '{}'", parent.display()))?;
    }
    Ok(())
}

/// Renders the user-facing Markdown conformance guide (`docs/sdk-conformance.md`).
///
/// Output is strictly deterministic (no volatile timestamps or execution durations) and
/// uses timeless user-facing language with zero internal issue IDs or PR references.
pub fn render_user_markdown(
    reports: &[JsonSummaryReport],
    pages_base_url: &str,
    svg_rel_path: &str,
) -> String {
    let base_url = pages_base_url.trim_end_matches('/');
    let total_scenarios = reports.first().map_or(45, |r| r.total);
    let mut out = String::with_capacity(16_384);

    let _ = writeln!(out, "# OpenTelemetry SDK Conformance\n");
    let _ = writeln!(
        out,
        "OTLP-MMAP verifies end-to-end OpenTelemetry specification compliance by running an identical suite of **{total_scenarios} scenarios across 8 test suites (Suites A–H)** against both each language's official OpenTelemetry SDK and the corresponding OTLP-MMAP SDK paired with `otlp-mmap-collector`.\n"
    );
    let _ = writeln!(
        out,
        "Each scenario exercises the standard OpenTelemetry APIs (`TracerProvider`, `MeterProvider`, and `LoggerProvider`) along with OpenTelemetry Declarative Configuration (`file_format: \"1.0\"`), then compares normalized OTLP output alongside normative OpenTelemetry specification assertions.\n"
    );
    let _ = writeln!(
        out,
        "![OTLP-MMAP OpenTelemetry SDK Conformance Matrix]({svg_rel_path})\n"
    );

    // --- Cross-SDK Compatibility Matrix ---
    let _ = writeln!(out, "## Cross-SDK Compatibility Summary\n");
    let _ = writeln!(
        out,
        "| Language | Active Pass Rate | Pass | Pass (SDK Quirk) | Fail | Pending | Interactive Diff Report |"
    );
    let _ = writeln!(out, "| :--- | ---: | ---: | ---: | ---: | ---: | :--- |");
    for r in reports {
        let pending = r.pending_fail + r.pending_pass;
        let display = language_display_name(&r.language);
        let report_url = format!("{base_url}/{}.html", r.language);
        let _ = writeln!(
            out,
            "| **{display}** | **{:.1}%** | {} | {} | {} | {} | [View {display} Report]({report_url}) |",
            r.active_pass_rate, r.pass, r.pass_with_quirk, r.fail, pending
        );
    }
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "> Browse the combined cross-language dashboard and side-by-side OTLP JSON diffs on GitHub Pages: [{base_url}/]({base_url}/)\n"
    );

    // --- Suite A-H Coverage Summary ---
    let _ = writeln!(out, "## Suite Coverage (Suites A–H)\n");
    let mut header = String::from("| Suite | Area | Scenarios |");
    let mut sep = String::from("| :---: | :--- | ---: |");
    for r in reports {
        let _ = write!(header, " {} |", language_display_name(&r.language));
        sep.push_str(" :---: |");
    }
    let _ = writeln!(out, "{header}");
    let _ = writeln!(out, "{sep}");

    for &suite in ALL_SUITES {
        let suite_total = reports
            .iter()
            .find_map(|r| suite_summary(r, suite).map(|s| s.total))
            .unwrap_or(0);
        let mut row = format!(
            "| **{}** | {} | {} |",
            suite,
            escape_md_cell(suite.name()),
            suite_total
        );
        for r in reports {
            let cell = suite_summary(r, suite)
                .map(format_suite_md_cell)
                .unwrap_or_else(|| "—".to_owned());
            let _ = write!(row, " {cell} |");
        }
        let _ = writeln!(out, "{row}");
    }
    let _ = writeln!(out);

    // --- Status Categories Explained ---
    let _ = writeln!(out, "## Understanding Result Categories\n");
    let _ = writeln!(
        out,
        "- **Pass**: OTLP-MMAP output matches the language's official OpenTelemetry SDK after canonical normalization and satisfies all normative OpenTelemetry specification assertions."
    );
    let _ = writeln!(
        out,
        "- **Pass (SDK Quirk)**: OTLP-MMAP satisfies 100% of normative OpenTelemetry specification assertions, and every difference against the official reference SDK is verified as either an **Upstream SDK Spec Violation** (the reference SDK violates a normative OpenTelemetry `MUST` requirement that OTLP-MMAP obeys) or a **Spec SHOULD / Optional** choice (an implementation-defined detail such as event eviction order or optional trace-flag bits). Quirks never mask normative violations or runtime errors."
    );
    let _ = writeln!(
        out,
        "- **Pending**: Tracked OpenTelemetry features that are not yet implemented in `otlp-mmap-collector` and are kept visible in reports until completed."
    );
    let _ = writeln!(
        out,
        "- **Fail**: An unexpected semantic divergence, normative specification violation, or runtime error. Active scenarios must have zero failures.\n"
    );

    // --- Grouped Upstream SDK Quirks ---
    let grouped_quirks = group_quirks(reports);
    if !grouped_quirks.is_empty() {
        let _ = writeln!(out, "## Upstream Reference SDK Quirks\n");
        let _ = writeln!(
            out,
            "When a scenario is marked **Pass (SDK Quirk)**, OTLP-MMAP passes all normative OpenTelemetry assertions while the upstream reference SDK diverges in one of the documented ways below:\n"
        );
        let _ = writeln!(
            out,
            "| Language | Classification | Scenarios | OpenTelemetry Specification Reference | Behavior Comparison |"
        );
        let _ = writeln!(out, "| :--- | :--- | :--- | :--- | :--- |");
        for g in &grouped_quirks {
            let sc_list = format_scenario_list(&g.scenarios);
            let spec_cell = format_spec_link_md(&g.spec_ref, &g.spec_url);
            let _ = writeln!(
                out,
                "| **{}** | {} | {} | {} | {} |",
                language_display_name(&g.language),
                g.kind.label(),
                sc_list,
                spec_cell,
                escape_md_cell(&g.explanation)
            );
        }
        let _ = writeln!(out);
    }

    // --- Pending Features (from tests/equivalence/conformance.yaml) ---
    let pending_items = collect_pending_scenarios();
    if !pending_items.is_empty() {
        let _ = writeln!(out, "## Pending OpenTelemetry Features\n");
        let _ = writeln!(
            out,
            "The following scenarios track OpenTelemetry features that are not yet implemented in `otlp-mmap-collector`:\n"
        );
        let _ = writeln!(out, "| Scenario | Suite | Title | Current Gap | Issue |");
        let _ = writeln!(out, "| :---: | :---: | :--- | :--- | :---: |");
        for item in &pending_items {
            let issue_cell = item
                .issue_url
                .as_deref()
                .map(format_issue_link_md)
                .unwrap_or_else(|| "—".to_owned());
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} | {} |",
                item.id,
                item.suite,
                escape_md_cell(&item.title),
                escape_md_cell(&item.user_description),
                issue_cell
            );
        }
        let _ = writeln!(out);
    }

    // --- Running Locally ---
    let _ = writeln!(out, "## Running Conformance Tests Locally\n");
    let _ = writeln!(
        out,
        "Run the full multi-language equivalence suite locally and generate interactive HTML diff reports with a single command:\n"
    );
    let _ = writeln!(out, "```bash");
    let _ = writeln!(
        out,
        "# Run all 5 languages (Go, Java, Python, Node.js, Rust)"
    );
    let _ = writeln!(out, "./tests/equivalence/run_all.sh");
    let _ = writeln!(out);
    let _ = writeln!(out, "# Run a subset of languages");
    let _ = writeln!(out, "./tests/equivalence/run_all.sh --languages go,nodejs");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "# Regenerate this page and the SVG matrix after running the suite"
    );
    let _ = writeln!(out, "./tests/equivalence/run_all.sh --update-docs");
    let _ = writeln!(out, "```\n");
    let _ = writeln!(
        out,
        "Generated interactive HTML reports are written to `target/equivalence-reports/site/index.html` by default (override with `--out-dir <path>`). Open `index.html` in any browser to inspect side-by-side normalized OTLP JSON diffs and filter scenarios by status."
    );

    out
}

/// Renders a concise GitHub Actions `$GITHUB_STEP_SUMMARY` Markdown report across all languages.
pub fn render_step_summary_markdown(reports: &[JsonSummaryReport], pages_base_url: &str) -> String {
    let base_url = pages_base_url.trim_end_matches('/');
    let mut out = String::with_capacity(4096);

    let total_fails: usize = reports.iter().map(|r| r.fail).sum();
    let badge = if total_fails == 0 {
        "All Active Conformance Checks Passing"
    } else {
        "Conformance Failures Detected"
    };

    let _ = writeln!(out, "## OTLP-MMAP SDK Conformance Summary — {badge}\n");
    let _ = writeln!(
        out,
        "| Language | Active Pass Rate | Pass | Pass (SDK Quirk) | Fail | Pending | Duration |"
    );
    let _ = writeln!(out, "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |");
    for r in reports {
        let pending = r.pending_fail + r.pending_pass;
        let _ = writeln!(
            out,
            "| **{}** | **{:.1}%** | {} | {} | {} | {} | {:.1}s |",
            language_display_name(&r.language),
            r.active_pass_rate,
            r.pass,
            r.pass_with_quirk,
            r.fail,
            pending,
            r.total_duration_ms as f64 / 1000.0
        );
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "### Suite Breakdown (Suites A–H)\n");
    let mut header = String::from("| Suite | Area |");
    let mut sep = String::from("| :---: | :--- |");
    for r in reports {
        let _ = write!(header, " {} |", language_display_name(&r.language));
        sep.push_str(" :---: |");
    }
    let _ = writeln!(out, "{header}");
    let _ = writeln!(out, "{sep}");
    for &suite in ALL_SUITES {
        let mut row = format!("| **{}** | {} |", suite, escape_md_cell(suite.name()));
        for r in reports {
            let cell = suite_summary(r, suite)
                .map(format_suite_md_cell)
                .unwrap_or_else(|| "—".to_owned());
            let _ = write!(row, " {cell} |");
        }
        let _ = writeln!(out, "{row}");
    }
    let _ = writeln!(out);

    // Highlight any hard failures immediately in the step summary.
    let mut failing_rows = Vec::new();
    for r in reports {
        for sc in &r.scenarios {
            if sc.status == ScenarioStatus::Fail {
                failing_rows.push((&r.language, sc));
            }
        }
    }
    if !failing_rows.is_empty() {
        let _ = writeln!(out, "### Hard Failures\n");
        let _ = writeln!(out, "| Language | Scenario | Suite | Diffs | Error |");
        let _ = writeln!(out, "| :--- | :---: | :---: | ---: | :--- |");
        for (lang, sc) in failing_rows {
            let _ = writeln!(
                out,
                "| **{}** | `{}` | {} | {} | {} |",
                language_display_name(lang),
                sc.id,
                sc.suite,
                sc.diff_count,
                escape_md_cell(sc.error.as_deref().unwrap_or("See HTML diff report"))
            );
        }
        let _ = writeln!(out);
    }

    // Highlight any pending scenarios that are now passing!
    let mut pending_passes = Vec::new();
    for r in reports {
        for sc in &r.scenarios {
            if sc.status == ScenarioStatus::PendingPass {
                pending_passes.push((&r.language, sc));
            }
        }
    }
    if !pending_passes.is_empty() {
        let _ = writeln!(out, "### Pending Scenarios Now Passing\n");
        for (lang, sc) in pending_passes {
            let _ = writeln!(
                out,
                "- **{}** `{}` ({}) — ready to promote to active gate.",
                language_display_name(lang),
                sc.id,
                sc.title
            );
        }
        let _ = writeln!(out);
    }

    let _ = writeln!(
        out,
        "Interactive HTML diff reports are uploaded as workflow artifacts and published on `main` to [{base_url}/]({base_url}/)."
    );

    out
}

/// Renders a crisp, high-contrast visual SVG conformance matrix (`docs/images/sdk-conformance-matrix.svg`).
///
/// Designed for zero text collisions and clean legibility on both light and dark GitHub themes.
pub fn render_matrix_svg(reports: &[JsonSummaryReport]) -> String {
    let col_count = reports.len().max(1);

    let width: usize = 1040;
    let margin_x: usize = 24;
    let inner_w: usize = width - margin_x * 2; // 992
    let suite_col_w: usize = 332;
    let lang_area_w: usize = inner_w - suite_col_w; // 660
    let lang_col_w: usize = lang_area_w / col_count;

    let card_gap: usize = 13;
    let card_w: usize = (inner_w - card_gap * col_count.saturating_sub(1)) / col_count;
    let card_y: usize = 108;
    let card_h: usize = 96;

    let table_y: usize = 222;
    let header_h: usize = 38;
    let row_h: usize = 42;
    let footer_h: usize = 44;
    let table_h: usize = header_h + ALL_SUITES.len() * row_h + footer_h;
    let height: usize = table_y + table_h + 44;

    let total_scenarios = reports.first().map_or(45, |r| r.total);
    let font =
        "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif";
    let mono = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";

    let mut out = String::with_capacity(24_576);
    let _ = writeln!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-label="OTLP-MMAP OpenTelemetry SDK Conformance Matrix">"##
    );
    let _ = writeln!(out, "  <defs>");
    let _ = writeln!(
        out,
        r##"    <style>
      .title {{ font: 700 20px {font}; fill: #0f172a; }}
      .subtitle {{ font: 400 12.5px {font}; fill: #475569; }}
      .legend {{ font: 600 11.5px {font}; fill: #334155; }}
      .card-lang {{ font: 700 14px {font}; fill: #0f172a; }}
      .card-rate {{ font: 700 13px {font}; }}
      .card-sub {{ font: 500 11px {font}; fill: #334155; }}
      .card-sub2 {{ font: 400 10.5px {font}; fill: #64748b; }}
      .th {{ font: 700 11.5px {font}; fill: #475569; letter-spacing: 0.04em; }}
      .th-lang {{ font: 700 12.5px {font}; fill: #0f172a; }}
      .suite-badge {{ font: 700 11.5px {mono}; fill: #1e293b; }}
      .suite-name {{ font: 600 12.5px {font}; fill: #0f172a; }}
      .suite-count {{ font: 400 11.5px {font}; fill: #64748b; }}
      .cell-txt {{ font: 600 11px {font}; }}
      .foot-lbl {{ font: 700 12px {font}; fill: #1e293b; }}
      .note {{ font: 400 11px {font}; fill: #64748b; }}
    </style>"##
    );
    let _ = writeln!(out, "  </defs>");

    // Outer light background card (clean contrast on both GitHub light & dark themes)
    let _ = writeln!(
        out,
        r##"  <rect x="0.5" y="0.5" width="{}" height="{}" rx="12" fill="#ffffff" stroke="#e2e8f0"/>"##,
        width - 1,
        height - 1
    );

    // Header title & subtitle
    let _ = writeln!(
        out,
        r##"  <text x="28" y="36" class="title">OTLP-MMAP OpenTelemetry SDK Conformance Matrix</text>"##
    );
    let _ = writeln!(
        out,
        r##"  <text x="28" y="56" class="subtitle">Differential equivalence against official OpenTelemetry SDKs across {total_scenarios} scenarios (Suites A–H)</text>"##
    );

    // Legend row
    let legend_items: &[(&str, &str, &str, usize)] = &[
        ("#10b981", "#dcfce7", "Pass", 28),
        ("#0284c7", "#e0f2fe", "Pass (SDK Quirk)", 106),
        ("#d97706", "#fef3c7", "Pending", 254),
        ("#dc2626", "#fee2e2", "Fail", 350),
    ];
    for &(dot_color, pill_bg, label, lx) in legend_items {
        let pill_w = label.len() * 7 + 26;
        let _ = writeln!(
            out,
            r##"  <rect x="{lx}" y="70" width="{pill_w}" height="22" rx="11" fill="{pill_bg}"/>"##
        );
        let _ = writeln!(
            out,
            r##"  <circle cx="{}" cy="81" r="4.5" fill="{dot_color}"/>"##,
            lx + 11
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="85" class="legend">{}</text>"##,
            lx + 20,
            xml_escape(label)
        );
    }

    // Language KPI summary cards
    for (idx, r) in reports.iter().enumerate() {
        let cx = margin_x + idx * (card_w + card_gap);
        let accent = if r.fail > 0 { "#dc2626" } else { "#10b981" };
        let rate_color = if r.fail > 0 { "#dc2626" } else { "#059669" };
        let pending = r.pending_fail + r.pending_pass;
        let _ = writeln!(
            out,
            r##"  <rect x="{cx}" y="{card_y}" width="{card_w}" height="{card_h}" rx="10" fill="#f8fafc" stroke="#cbd5e1"/>"##
        );
        let _ = writeln!(
            out,
            r##"  <rect x="{}" y="{card_y}" width="{}" height="4" rx="2" fill="{accent}"/>"##,
            cx + 1,
            card_w.saturating_sub(2)
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" class="card-lang">{}</text>"##,
            cx + 12,
            card_y + 26,
            xml_escape(language_display_name(&r.language))
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" text-anchor="end" class="card-rate" fill="{rate_color}">{:.0}%</text>"##,
            cx + card_w - 12,
            card_y + 26,
            r.active_pass_rate
        );

        // Segmented progress bar
        let bar_x = cx + 12;
        let bar_y = card_y + 38;
        let bar_w = card_w.saturating_sub(24);
        let bar_h = 10;
        let _ = writeln!(
            out,
            r##"  <rect x="{bar_x}" y="{bar_y}" width="{bar_w}" height="{bar_h}" rx="5" fill="#e2e8f0"/>"##
        );
        if r.total > 0 {
            let total_f = r.total as f64;
            let segments: &[(usize, &str)] = &[
                (r.pass, "#10b981"),
                (r.pass_with_quirk, "#0284c7"),
                (pending, "#f59e0b"),
                (r.fail, "#dc2626"),
            ];
            let mut cursor_x = bar_x as f64;
            for &(cnt, color) in segments {
                if cnt == 0 {
                    continue;
                }
                let seg_w = (cnt as f64 / total_f) * (bar_w as f64);
                let _ = writeln!(
                    out,
                    r##"  <rect x="{cursor_x:.1}" y="{bar_y}" width="{seg_w:.1}" height="{bar_h}" rx="2" fill="{color}"/>"##
                );
                cursor_x += seg_w;
            }
        }

        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" class="card-sub">{} pass · {} quirk</text>"##,
            cx + 12,
            card_y + 68,
            r.pass,
            r.pass_with_quirk
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" class="card-sub2">{} pending · {} fail</text>"##,
            cx + 12,
            card_y + 84,
            pending,
            r.fail
        );
    }

    // Main Suite A-H Matrix Container
    let _ = writeln!(
        out,
        r##"  <rect x="{margin_x}" y="{table_y}" width="{inner_w}" height="{table_h}" rx="10" fill="#ffffff" stroke="#cbd5e1"/>"##
    );
    // Table Header Bar
    let _ = writeln!(
        out,
        r##"  <rect x="{}" y="{}" width="{}" height="{header_h}" rx="9" fill="#f8fafc"/>"##,
        margin_x + 1,
        table_y + 1,
        inner_w - 2
    );
    let _ = writeln!(
        out,
        r##"  <line x1="{margin_x}" y1="{}" x2="{}" y2="{}" stroke="#cbd5e1"/>"##,
        table_y + header_h,
        margin_x + inner_w,
        table_y + header_h
    );
    let _ = writeln!(
        out,
        r##"  <text x="{}" y="{}" class="th">SUITE ({total_scenarios} SCENARIOS)</text>"##,
        margin_x + 14,
        table_y + 24
    );

    for (idx, r) in reports.iter().enumerate() {
        let col_cx = margin_x + suite_col_w + idx * lang_col_w + lang_col_w / 2;
        let _ = writeln!(
            out,
            r##"  <text x="{col_cx}" y="{}" text-anchor="middle" class="th-lang">{}</text>"##,
            table_y + 24,
            xml_escape(language_display_name(&r.language))
        );
    }

    // Suite Rows
    let pill_w = lang_col_w.saturating_sub(18).min(116);
    let pill_h: usize = 26;
    for (row_idx, &suite) in ALL_SUITES.iter().enumerate() {
        let ry = table_y + header_h + row_idx * row_h;
        if row_idx % 2 == 1 {
            let _ = writeln!(
                out,
                r##"  <rect x="{}" y="{ry}" width="{}" height="{row_h}" fill="#f8fafc"/>"##,
                margin_x + 1,
                inner_w - 2
            );
        }
        let _ = writeln!(
            out,
            r##"  <line x1="{margin_x}" y1="{}" x2="{}" y2="{}" stroke="#e2e8f0"/>"##,
            ry + row_h,
            margin_x + inner_w,
            ry + row_h
        );

        let suite_total = reports
            .iter()
            .find_map(|r| suite_summary(r, suite).map(|s| s.total))
            .unwrap_or(0);

        // Suite badge + title
        let badge_x = margin_x + 14;
        let badge_y = ry + 10;
        let _ = writeln!(
            out,
            r##"  <rect x="{badge_x}" y="{badge_y}" width="24" height="22" rx="5" fill="#e2e8f0"/>"##
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" text-anchor="middle" class="suite-badge">{suite}</text>"##,
            badge_x + 12,
            ry + 25
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" class="suite-name">{}</text>"##,
            badge_x + 34,
            ry + 25,
            xml_escape(suite_short_name(suite))
        );
        let _ = writeln!(
            out,
            r##"  <text x="{}" y="{}" text-anchor="end" class="suite-count">({suite_total})</text>"##,
            margin_x + suite_col_w - 12,
            ry + 25
        );

        // Per-language suite status pills
        for (col_idx, r) in reports.iter().enumerate() {
            let col_cx = margin_x + suite_col_w + col_idx * lang_col_w + lang_col_w / 2;
            let px = col_cx - pill_w / 2;
            let py = ry + (row_h - pill_h) / 2;
            let (bg, stroke, fg, text) = match suite_summary(r, suite) {
                Some(s) => suite_pill_style(s),
                None => ("#f1f5f9", "#cbd5e1", "#64748b", "—".to_owned()),
            };
            let _ = writeln!(
                out,
                r##"  <rect x="{px}" y="{py}" width="{pill_w}" height="{pill_h}" rx="6" fill="{bg}" stroke="{stroke}"/>"##
            );
            let _ = writeln!(
                out,
                r##"  <text x="{col_cx}" y="{}" text-anchor="middle" class="cell-txt" fill="{fg}">{}</text>"##,
                py + 17,
                xml_escape(&text)
            );
        }
    }

    // Footer Total Row
    let foot_y = table_y + header_h + ALL_SUITES.len() * row_h;
    let _ = writeln!(
        out,
        r##"  <rect x="{}" y="{foot_y}" width="{}" height="{}" rx="9" fill="#f1f5f9"/>"##,
        margin_x + 1,
        inner_w - 2,
        footer_h - 1
    );
    let _ = writeln!(
        out,
        r##"  <text x="{}" y="{}" class="foot-lbl">Active Conformance (excl. pending)</text>"##,
        margin_x + 14,
        foot_y + 27
    );

    for (col_idx, r) in reports.iter().enumerate() {
        let col_cx = margin_x + suite_col_w + col_idx * lang_col_w + lang_col_w / 2;
        let active_pass = r.pass + r.pass_with_quirk;
        let active_total = active_pass + r.fail;
        let (bg, stroke, fg) = if r.fail == 0 {
            ("#dcfce7", "#86efac", "#166534")
        } else {
            ("#fee2e2", "#fca5a5", "#991b1b")
        };
        let label = format!("{active_pass}/{active_total} ({:.0}%)", r.active_pass_rate);
        let px = col_cx - pill_w / 2;
        let py = foot_y + (footer_h - pill_h) / 2;
        let _ = writeln!(
            out,
            r##"  <rect x="{px}" y="{py}" width="{pill_w}" height="{pill_h}" rx="6" fill="{bg}" stroke="{stroke}"/>"##
        );
        let _ = writeln!(
            out,
            r##"  <text x="{col_cx}" y="{}" text-anchor="middle" class="cell-txt" fill="{fg}">{}</text>"##,
            py + 17,
            xml_escape(&label)
        );
    }

    // Bottom footnote
    let _ = writeln!(
        out,
        r##"  <text x="28" y="{}" class="note">Pass (SDK Quirk): OTLP-MMAP passes all normative OTel spec assertions; difference is an upstream reference SDK bug or optional/SHOULD choice.</text>"##,
        table_y + table_h + 26
    );
    let _ = writeln!(out, "</svg>");

    out
}

/// Renders the combined interactive HTML landing page (`site/conformance/index.html`) for
/// GitHub Pages, linking to each language's standalone interactive diff report (`{lang}.html`).
pub fn render_combined_html(
    reports: &[JsonSummaryReport],
    available_html_langs: &BTreeSet<String>,
) -> String {
    let total_scenarios = reports.first().map_or(45, |r| r.total);
    let mut out = String::with_capacity(24_576);

    let _ = writeln!(
        out,
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>OTLP-MMAP OpenTelemetry SDK Conformance Dashboard</title>
<style>
:root {{
  --bg: #0f172a; --surface: #1e293b; --surface2: #0b1220; --border: #334155;
  --text: #e2e8f0; --muted: #94a3b8;
  --pass: #22c55e; --quirk: #38bdf8; --fail: #ef4444; --pending: #f59e0b; --pending-pass: #a78bfa; --skip: #64748b;
  --accent: #6366f1;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0; padding: 24px; background: var(--bg); color: var(--text);
  font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
  line-height: 1.5;
}}
a {{ color: #93c5fd; text-decoration: none; }}
a:hover {{ text-decoration: underline; }}
.container {{ max-width: 1320px; margin: 0 auto; }}
header {{
  display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; gap: 12px;
  border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px;
}}
h1 {{ margin: 0; font-size: 1.7rem; }}
h2 {{ margin: 28px 0 12px; font-size: 1.2rem; }}
.nav {{ color: var(--muted); font-size: 0.9rem; display: flex; gap: 14px; flex-wrap: wrap; }}
.lang-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(230px, 1fr)); gap: 14px; margin-bottom: 24px; }}
.lang-card {{
  background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 16px;
  display: flex; flex-direction: column; gap: 10px;
}}
.lang-card.planned {{ border-style: dashed; opacity: 0.85; }}
.lang-top {{ display: flex; justify-content: space-between; align-items: baseline; }}
.lang-name {{ font-size: 1.15rem; font-weight: 700; }}
.rate {{ font-size: 1.25rem; font-weight: 700; color: var(--pass); }}
.rate.bad {{ color: var(--fail); }}
.bar {{ display: flex; height: 10px; border-radius: 999px; overflow: hidden; background: var(--surface2); }}
.bar-pass {{ background: var(--pass); }}
.bar-quirk {{ background: var(--quirk); }}
.bar-pending {{ background: var(--pending); }}
.bar-fail {{ background: var(--fail); }}
.stats {{ display: flex; flex-wrap: wrap; gap: 8px 12px; font-size: 0.84rem; color: var(--muted); }}
.c-pass {{ color: var(--pass); font-weight: 600; }}
.c-quirk {{ color: var(--quirk); font-weight: 600; }}
.c-fail {{ color: var(--fail); font-weight: 600; }}
.c-pending {{ color: var(--pending); font-weight: 600; }}
.btn {{
  display: inline-block; text-align: center; background: var(--accent); color: #fff;
  padding: 8px 12px; border-radius: 8px; font-weight: 600; font-size: 0.86rem; margin-top: auto;
}}
.btn:hover {{ background: #4f46e5; text-decoration: none; }}
.btn-muted {{ background: var(--surface2); color: var(--muted); border: 1px solid var(--border); cursor: default; }}
table {{ width: 100%; border-collapse: collapse; background: var(--surface); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; font-size: 0.88rem; }}
th, td {{ padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: left; }}
th {{ background: var(--surface2); color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em; }}
td.center, th.center {{ text-align: center; }}
tr:last-child td {{ border-bottom: none; }}
.pill {{ display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 0.74rem; font-weight: 700; white-space: nowrap; }}
.p-pass {{ background: rgba(34,197,94,0.18); color: var(--pass); }}
.p-quirk {{ background: rgba(56,189,248,0.2); color: var(--quirk); }}
.p-fail {{ background: rgba(239,68,68,0.22); color: var(--fail); }}
.p-pending {{ background: rgba(245,158,11,0.2); color: var(--pending); }}
.p-ppass {{ background: rgba(167,139,250,0.2); color: var(--pending-pass); }}
.p-skip {{ background: rgba(100,116,139,0.2); color: var(--skip); }}
.filters {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }}
.filter-btn {{
  background: var(--surface); color: var(--text); border: 1px solid var(--border);
  border-radius: 999px; padding: 6px 14px; cursor: pointer; font-size: 0.84rem; font-weight: 600;
}}
.filter-btn.active {{ background: var(--accent); border-color: var(--accent); color: #fff; }}
.hidden {{ display: none !important; }}
.muted {{ color: var(--muted); font-size: 0.88rem; }}
.table-wrap {{ overflow-x: auto; }}
.svg-preview {{
  background: #ffffff; border: 1px solid var(--border); border-radius: 12px;
  padding: 12px; margin-bottom: 24px; overflow-x: auto;
}}
.svg-preview img {{ display: block; width: 100%; max-width: 1040px; height: auto; margin: 0 auto; }}
.issue-link {{
  display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 0.74rem; font-weight: 700;
  background: rgba(99,102,241,0.2); color: #c7d2fe; white-space: nowrap;
}}
.issue-link:hover {{ background: rgba(99,102,241,0.35); text-decoration: none; }}
.filter-group {{ display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin-bottom: 10px; }}
.filter-label {{ color: var(--muted); font-size: 0.8rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; margin-right: 4px; }}
</style>
</head>
<body>
<div class="container">
<header>
  <div>
    <h1>OTLP-MMAP SDK Conformance Reports</h1>
    <p class="muted" style="margin:4px 0 0;">Differential OpenTelemetry equivalence across {total_scenarios} scenarios (Suites A–H) comparing official OpenTelemetry SDKs against OTLP-MMAP + <code>otlp-mmap-collector</code>.</p>
  </div>
  <nav class="nav">
    <a href="../">Package Index</a>
    <a href="sdk-conformance-matrix.svg">SVG Matrix</a>
    <a href="https://github.com/jsuereth/otlp-mmap/blob/main/tests/equivalence/conformance.yaml">conformance.yaml</a>
    <a href="https://github.com/jsuereth/otlp-mmap/blob/main/docs/sdk-conformance.md">Conformance Guide</a>
    <a href="https://github.com/jsuereth/otlp-mmap">GitHub Repository</a>
  </nav>
</header>

<section class="lang-grid">"#
    );

    for r in reports {
        let display = language_display_name(&r.language);
        let pending = r.pending_fail + r.pending_pass;
        let total_f = r.total.max(1) as f64;
        let p_pass = (r.pass as f64 / total_f) * 100.0;
        let p_quirk = (r.pass_with_quirk as f64 / total_f) * 100.0;
        let p_pend = (pending as f64 / total_f) * 100.0;
        let p_fail = (r.fail as f64 / total_f) * 100.0;
        let rate_cls = if r.fail > 0 { "rate bad" } else { "rate" };
        let href = format!("{}.html", r.language);
        let link_html = if available_html_langs.contains(&r.language) {
            format!(
                r#"<a class="btn" href="{}">Inspect {} Diff Report &rarr;</a>"#,
                html_escape(&href),
                html_escape(display)
            )
        } else {
            format!(
                r#"<span class="btn btn-muted">{} HTML Report Pending</span>"#,
                html_escape(display)
            )
        };
        let _ = writeln!(
            out,
            r#"  <article class="lang-card">
    <div class="lang-top"><span class="lang-name">{display}</span><span class="{rate_cls}">{:.1}%</span></div>
    <div class="bar">
      <div class="bar-pass" style="width:{p_pass:.2}%"></div>
      <div class="bar-quirk" style="width:{p_quirk:.2}%"></div>
      <div class="bar-pending" style="width:{p_pend:.2}%"></div>
      <div class="bar-fail" style="width:{p_fail:.2}%"></div>
    </div>
    <div class="stats">
      <span class="c-pass">{} pass</span>
      <span class="c-quirk">{} quirk</span>
      <span class="c-pending">{pending} pending</span>
      <span class="c-fail">{} fail</span>
      <span>{:.1}s</span>
    </div>
    {link_html}
  </article>"#,
            r.active_pass_rate,
            r.pass,
            r.pass_with_quirk,
            r.fail,
            r.total_duration_ms as f64 / 1000.0
        );
    }

    let _ = writeln!(out, "</section>");

    // Visual SVG Matrix Preview
    let _ = writeln!(
        out,
        r#"<section class="svg-preview">
  <a href="sdk-conformance-matrix.svg" title="Open standalone SVG conformance matrix">
    <img src="sdk-conformance-matrix.svg" alt="OTLP-MMAP OpenTelemetry SDK Conformance Matrix">
  </a>
</section>"#
    );

    // Suite A-H Matrix Table
    let _ = writeln!(
        out,
        r#"<h2>Suite Coverage (Suites A–H)</h2>
<div class="table-wrap">
<table>
<thead><tr><th>Suite</th><th>Coverage Area</th><th class="center">Scenarios</th>"#
    );
    for r in reports {
        let display = language_display_name(&r.language);
        let _ = write!(out, r#"<th class="center">{display}</th>"#);
    }
    let _ = writeln!(out, "</tr></thead>\n<tbody>");
    for &suite in ALL_SUITES {
        let suite_total = reports
            .iter()
            .find_map(|r| suite_summary(r, suite).map(|s| s.total))
            .unwrap_or(0);
        let _ = write!(
            out,
            r#"<tr><td><strong>Suite {suite}</strong></td><td>{}</td><td class="center">{suite_total}</td>"#,
            html_escape(suite.name())
        );
        for r in reports {
            let cell = match suite_summary(r, suite) {
                Some(s) => {
                    let (cls, txt) = suite_html_pill(s);
                    format!(r#"<span class="pill {cls}">{}</span>"#, html_escape(&txt))
                }
                None => "—".to_owned(),
            };
            let _ = write!(out, r#"<td class="center">{cell}</td>"#);
        }
        let _ = writeln!(out, "</tr>");
    }
    let _ = writeln!(out, "</tbody></table>\n</div>");

    // Full Scenario Matrix with interactive filter pills
    let scenario_catalog = collect_scenario_catalog(reports);
    let _ = writeln!(
        out,
        r#"<h2>All Scenarios Cross-Language Matrix</h2>
<div class="filters">
  <button class="filter-btn active" onclick="filterRows('ALL', this)">All ({})</button>
  <button class="filter-btn" onclick="filterRows('FAIL', this)">Any Fail</button>
  <button class="filter-btn" onclick="filterRows('QUIRK', this)">Has SDK Quirk</button>
  <button class="filter-btn" onclick="filterRows('PENDING', this)">Pending</button>
  <button class="filter-btn" onclick="filterRows('PASS', this)">All Clean Pass</button>
</div>
<div class="table-wrap">
<table id="scenario-table">
<thead><tr><th>ID</th><th class="center">Suite</th><th>Scenario</th>"#,
        scenario_catalog.len()
    );
    for r in reports {
        let _ = write!(
            out,
            r#"<th class="center">{}</th>"#,
            language_display_name(&r.language)
        );
    }
    let _ = writeln!(out, "</tr></thead>\n<tbody>");

    for (id, suite, title) in &scenario_catalog {
        let mut any_fail = false;
        let mut any_quirk = false;
        let mut any_pending = false;
        let mut all_clean_pass = true;
        let mut cells = String::new();
        for r in reports {
            match r.scenarios.iter().find(|s| s.id == *id) {
                Some(sc) => {
                    match sc.status {
                        ScenarioStatus::Pass => {}
                        ScenarioStatus::PassWithBaselineQuirk => {
                            any_quirk = true;
                            all_clean_pass = false;
                        }
                        ScenarioStatus::Fail => {
                            any_fail = true;
                            all_clean_pass = false;
                        }
                        ScenarioStatus::PendingFail | ScenarioStatus::PendingPass => {
                            any_pending = true;
                            all_clean_pass = false;
                        }
                        ScenarioStatus::Skipped => {
                            all_clean_pass = false;
                        }
                    }
                    let (cls, txt) = status_html_pill(sc.status);
                    let _ = write!(
                        cells,
                        r#"<td class="center"><span class="pill {cls}">{txt}</span></td>"#
                    );
                }
                None => {
                    all_clean_pass = false;
                    cells.push_str(r#"<td class="center">—</td>"#);
                }
            }
        }
        let tags = format!(
            "{}{}{}{}",
            if any_fail { "FAIL " } else { "" },
            if any_quirk { "QUIRK " } else { "" },
            if any_pending { "PENDING " } else { "" },
            if all_clean_pass { "PASS " } else { "" }
        );
        let _ = writeln!(
            out,
            r#"<tr data-tags="{}"><td><code>{}</code></td><td class="center">{suite}</td><td>{}</td>{cells}</tr>"#,
            tags.trim(),
            html_escape(id),
            html_escape(title)
        );
    }
    let _ = writeln!(out, "</tbody></table>\n</div>");

    // Complete Upstream Reference SDK Quirks table generated directly from tests/equivalence/conformance.yaml
    let manifest = conformance_manifest();
    if !manifest.quirks.is_empty() {
        let mut sorted_quirks: Vec<_> = manifest.quirks.iter().collect();
        sorted_quirks.sort_by(|a, b| {
            language_sort_key(&a.language)
                .cmp(&language_sort_key(&b.language))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut quirk_langs: Vec<String> = sorted_quirks
            .iter()
            .map(|q| q.language.to_ascii_lowercase())
            .collect();
        quirk_langs.sort_by(|a, b| language_sort_key(a).cmp(&language_sort_key(b)));
        quirk_langs.dedup();

        let _ = writeln!(
            out,
            r#"<h2>Upstream Reference SDK Quirks</h2>
<p class="muted">Generated directly from <a href="https://github.com/jsuereth/otlp-mmap/blob/main/tests/equivalence/conformance.yaml"><code>tests/equivalence/conformance.yaml</code></a> ({} declarative rules). Verified differences where OTLP-MMAP satisfies all normative OpenTelemetry specification assertions while the upstream reference SDK violates a specification <code>MUST</code> or selects an alternative <code>SHOULD</code>/optional behavior.</p>
<div class="filter-group" id="quirk-lang-filters">
  <span class="filter-label">Language:</span>
  <button class="filter-btn active" onclick="setQuirkLang('ALL', this)">All ({})</button>"#,
            sorted_quirks.len(),
            sorted_quirks.len()
        );
        for lang in &quirk_langs {
            let count = sorted_quirks
                .iter()
                .filter(|q| q.language.eq_ignore_ascii_case(lang))
                .count();
            let _ = writeln!(
                out,
                r#"  <button class="filter-btn" onclick="setQuirkLang('{}', this)">{} ({count})</button>"#,
                html_escape(lang),
                html_escape(language_display_name(lang))
            );
        }
        let _ = writeln!(
            out,
            r#"</div>
<div class="filter-group" id="quirk-kind-filters">
  <span class="filter-label">Classification:</span>
  <button class="filter-btn active" onclick="setQuirkKind('ALL', this)">All</button>
  <button class="filter-btn" onclick="setQuirkKind('upstream_sdk_spec_violation', this)">Upstream SDK Spec Violation</button>
  <button class="filter-btn" onclick="setQuirkKind('spec_optional_or_should', this)">Spec SHOULD / Optional</button>
</div>
<div class="table-wrap">
<table id="quirks-table">
<thead><tr><th>Language</th><th>Classification</th><th>Scenarios</th><th>Spec Reference</th><th>Explanation</th><th>Rule ID</th></tr></thead>
<tbody>"#
        );
        for q in &sorted_quirks {
            let (kind_key, kind_cls) = match q.classification {
                QuirkKind::UpstreamSdkSpecViolation => ("upstream_sdk_spec_violation", "p-pending"),
                QuirkKind::SpecOptionalOrShould => ("spec_optional_or_should", "p-quirk"),
            };
            let sc_label = if q.scenarios.iter().any(|s| s == "*") {
                "All matching".to_owned()
            } else {
                q.scenarios.join(", ")
            };
            let spec_link = format_spec_link_html(&q.spec_reference, &q.spec_url);
            let _ = writeln!(
                out,
                r#"<tr data-lang="{}" data-kind="{kind_key}"><td><strong>{}</strong></td><td><span class="pill {kind_cls}">{}</span></td><td><code>{}</code></td><td>{spec_link}</td><td>{}</td><td><code>{}</code></td></tr>"#,
                html_escape(&q.language.to_ascii_lowercase()),
                html_escape(language_display_name(&q.language)),
                html_escape(q.classification.label()),
                html_escape(&sc_label),
                html_escape(&q.explanation),
                html_escape(&q.id)
            );
        }
        let _ = writeln!(out, "</tbody></table>\n</div>");
    }

    // Pending OpenTelemetry Features generated directly from tests/equivalence/conformance.yaml
    let pending_items = collect_pending_scenarios();
    if !pending_items.is_empty() {
        let _ = writeln!(
            out,
            r#"<h2>Pending OpenTelemetry Features</h2>
<p class="muted">Generated directly from <a href="https://github.com/jsuereth/otlp-mmap/blob/main/tests/equivalence/conformance.yaml"><code>tests/equivalence/conformance.yaml</code></a>. Tracked OpenTelemetry features not yet implemented in <code>otlp-mmap-collector</code>.</p>
<div class="table-wrap">
<table id="pending-table">
<thead><tr><th>Scenario</th><th class="center">Suite</th><th>Title</th><th>Current Gap</th><th class="center">Tracking Issue</th></tr></thead>
<tbody>"#
        );
        for item in &pending_items {
            let issue_html = item
                .issue_url
                .as_deref()
                .map(format_issue_link_html)
                .unwrap_or_else(|| "—".to_owned());
            let _ = writeln!(
                out,
                r#"<tr><td><code>{}</code></td><td class="center">{}</td><td>{}</td><td>{}</td><td class="center">{issue_html}</td></tr>"#,
                html_escape(&item.id),
                item.suite,
                html_escape(&item.title),
                html_escape(&item.user_description)
            );
        }
        let _ = writeln!(out, "</tbody></table>\n</div>");
    }

    let _ = writeln!(
        out,
        r#"</div>
<script>
function filterRows(tag, btn) {{
  btn.parentElement.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  document.querySelectorAll('#scenario-table tbody tr').forEach(tr => {{
    const tags = (tr.dataset.tags || '').split(' ').filter(Boolean);
    if (tag === 'ALL' || tags.includes(tag)) {{
      tr.classList.remove('hidden');
    }} else {{
      tr.classList.add('hidden');
    }}
  }});
}}

let activeQuirkLang = 'ALL';
let activeQuirkKind = 'ALL';
function applyQuirkFilters() {{
  document.querySelectorAll('#quirks-table tbody tr').forEach(tr => {{
    const langOk = activeQuirkLang === 'ALL' || tr.dataset.lang === activeQuirkLang;
    const kindOk = activeQuirkKind === 'ALL' || tr.dataset.kind === activeQuirkKind;
    if (langOk && kindOk) {{
      tr.classList.remove('hidden');
    }} else {{
      tr.classList.add('hidden');
    }}
  }});
}}
function setQuirkLang(lang, btn) {{
  document.querySelectorAll('#quirk-lang-filters .filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  activeQuirkLang = lang;
  applyQuirkFilters();
}}
function setQuirkKind(kind, btn) {{
  document.querySelectorAll('#quirk-kind-filters .filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  activeQuirkKind = kind;
  applyQuirkFilters();
}}
</script>
</body>
</html>"#
    );

    out
}

#[derive(Debug)]
struct GroupedQuirk {
    language: String,
    kind: QuirkKind,
    spec_ref: String,
    spec_url: String,
    explanation: String,
    scenarios: Vec<String>,
}

fn group_quirks(reports: &[JsonSummaryReport]) -> Vec<GroupedQuirk> {
    let mut map: BTreeMap<(usize, String, String, String), GroupedQuirk> = BTreeMap::new();
    for r in reports {
        let lang_rank = language_sort_key(&r.language).0;
        for q in &r.quirks {
            let key = (
                lang_rank,
                r.language.clone(),
                q.spec_ref.clone(),
                q.kind.label().to_owned(),
            );
            let entry = map.entry(key).or_insert_with(|| GroupedQuirk {
                language: r.language.clone(),
                kind: q.kind,
                spec_ref: q.spec_ref.clone(),
                spec_url: q.spec_url.clone(),
                explanation: q.explanation.clone(),
                scenarios: Vec::new(),
            });
            if !entry.scenarios.contains(&q.scenario_id) {
                entry.scenarios.push(q.scenario_id.clone());
            }
        }
    }
    map.into_values().collect()
}

struct PendingItem {
    id: String,
    suite: Suite,
    title: String,
    user_description: String,
    issue_url: Option<String>,
}

fn collect_pending_scenarios() -> Vec<PendingItem> {
    conformance_manifest()
        .pending
        .iter()
        .map(|p| {
            let suite = find_scenario(&p.scenario)
                .map(|s| s.suite)
                .unwrap_or(Suite::A);
            PendingItem {
                id: p.scenario.clone(),
                suite,
                title: p.title.clone(),
                user_description: sanitize_pending_reason(&p.scenario, &p.reason),
                issue_url: p.issue_url.clone(),
            }
        })
        .collect()
}

/// Extracts a concise label from a GitHub issue URL (`#<N>` when ending in `/issues/<N>`,
/// otherwise `"Open Issue"`).
pub fn issue_label_from_url(url: &str) -> String {
    let trimmed = url.trim().trim_end_matches('/');
    if let Some((_, tail)) = trimmed.rsplit_once("/issues/")
        && !tail.is_empty()
        && tail.chars().all(|c| c.is_ascii_digit())
    {
        return format!("#{tail}");
    }
    "Open Issue".to_owned()
}

fn format_issue_link_html(url: &str) -> String {
    let label = issue_label_from_url(url);
    format!(
        r#"<a class="issue-link" href="{}" target="_blank" rel="noopener">{}</a>"#,
        html_escape(url.trim()),
        html_escape(&label)
    )
}

fn format_issue_link_md(url: &str) -> String {
    let label = issue_label_from_url(url);
    format!("[{label}]({})", url.trim())
}

fn format_spec_link_md(spec_ref: &str, spec_url: &str) -> String {
    let label = escape_md_cell(spec_ref);
    let url = spec_url.trim();
    if url.is_empty() {
        label
    } else {
        format!("[{label}]({url})")
    }
}

fn format_spec_link_html(spec_ref: &str, spec_url: &str) -> String {
    let label = html_escape(spec_ref);
    let url = spec_url.trim();
    if url.is_empty() {
        label
    } else {
        format!(
            r#"<a href="{}" target="_blank" rel="noopener">{label}</a>"#,
            html_escape(url)
        )
    }
}

fn collect_scenario_catalog(reports: &[JsonSummaryReport]) -> Vec<(String, Suite, String)> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for r in reports {
        for sc in &r.scenarios {
            if seen.insert(sc.id.clone()) {
                out.push((sc.id.clone(), sc.suite, sc.title.clone()));
            }
        }
    }
    out
}

/// Strips any legacy `PENDING(...):` internal tracking prefix defensively so user-facing
/// output remains timeless and free of internal IDs.
pub fn sanitize_pending_reason(_scenario_id: &str, raw: &str) -> String {
    let stripped = if let Some(rest) = raw.strip_prefix("PENDING(")
        && let Some((_, tail)) = rest.split_once("):")
    {
        tail.trim()
    } else {
        raw.trim()
    };
    if stripped.is_empty() {
        "Not yet implemented in otlp-mmap-collector.".to_owned()
    } else {
        stripped.to_owned()
    }
}

fn suite_summary(report: &JsonSummaryReport, suite: Suite) -> Option<&SuiteSummary> {
    report.suites.iter().find(|s| s.suite == suite)
}

fn format_suite_md_cell(s: &SuiteSummary) -> String {
    let pending = s.pending_fail + s.pending_pass;
    let active_pass = s.pass + s.pass_with_quirk;
    if s.fail > 0 {
        format!("**{} fail** ({active_pass}/{})", s.fail, s.total)
    } else if pending > 0 && s.pass_with_quirk > 0 {
        format!(
            "{active_pass}/{} ({} quirk, {pending} pending)",
            s.total, s.pass_with_quirk
        )
    } else if pending > 0 {
        format!("{active_pass}/{} ({pending} pending)", s.total)
    } else if s.pass_with_quirk > 0 {
        format!("{active_pass}/{} ({} quirk)", s.total, s.pass_with_quirk)
    } else {
        format!("{active_pass}/{} pass", s.total)
    }
}

fn suite_pill_style(s: &SuiteSummary) -> (&'static str, &'static str, &'static str, String) {
    let pending = s.pending_fail + s.pending_pass;
    let active_pass = s.pass + s.pass_with_quirk;
    if s.fail > 0 {
        (
            "#fee2e2",
            "#fca5a5",
            "#991b1b",
            format!("{} fail · {active_pass}/{}", s.fail, s.total),
        )
    } else if pending > 0 {
        (
            "#fef3c7",
            "#fcd34d",
            "#92400e",
            format!("{active_pass}/{} · {pending} pend", s.total),
        )
    } else if s.pass_with_quirk > 0 {
        (
            "#e0f2fe",
            "#7dd3fc",
            "#075985",
            format!("{active_pass}/{} · {} quirk", s.total, s.pass_with_quirk),
        )
    } else {
        (
            "#dcfce7",
            "#86efac",
            "#166534",
            format!("{active_pass}/{} pass", s.total),
        )
    }
}

fn suite_html_pill(s: &SuiteSummary) -> (&'static str, String) {
    let pending = s.pending_fail + s.pending_pass;
    let active_pass = s.pass + s.pass_with_quirk;
    if s.fail > 0 {
        (
            "p-fail",
            format!("{} fail ({active_pass}/{})", s.fail, s.total),
        )
    } else if pending > 0 {
        (
            "p-pending",
            format!("{active_pass}/{} ({pending} pend)", s.total),
        )
    } else if s.pass_with_quirk > 0 {
        (
            "p-quirk",
            format!("{active_pass}/{} ({} quirk)", s.total, s.pass_with_quirk),
        )
    } else {
        ("p-pass", format!("{active_pass}/{} pass", s.total))
    }
}

fn status_html_pill(status: ScenarioStatus) -> (&'static str, &'static str) {
    match status {
        ScenarioStatus::Pass => ("p-pass", "PASS"),
        ScenarioStatus::PassWithBaselineQuirk => ("p-quirk", "PASS (Quirk)"),
        ScenarioStatus::Fail => ("p-fail", "FAIL"),
        ScenarioStatus::PendingFail => ("p-pending", "PENDING"),
        ScenarioStatus::PendingPass => ("p-ppass", "PENDING PASS"),
        ScenarioStatus::Skipped => ("p-skip", "SKIPPED"),
    }
}

fn format_scenario_list(scenarios: &[String]) -> String {
    if scenarios.len() <= 6 {
        scenarios
            .iter()
            .map(|s| format!("`{s}`"))
            .collect::<Vec<_>>()
            .join(", ")
    } else {
        let preview = scenarios
            .iter()
            .take(4)
            .map(|s| format!("`{s}`"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{preview}, … ({} scenarios)", scenarios.len())
    }
}

fn suite_short_name(suite: Suite) -> &'static str {
    match suite {
        Suite::A => "Resource, Entities & Scope",
        Suite::B => "Traces API & SDK Semantics",
        Suite::C => "Metrics Instruments & Aggs",
        Suite::D => "Temporalities & Multi-Cycle",
        Suite::E => "Metric Views & Cardinality",
        Suite::F => "Exemplars",
        Suite::G => "Logs & LoggerConfigurator",
        Suite::H => "Collector & Transport Parity",
    }
}

fn language_display_name(lang: &str) -> &str {
    match lang {
        "go" => "Go",
        "java" => "Java",
        "python" => "Python",
        "nodejs" => "Node.js",
        "rust" => "Rust",
        other => other,
    }
}

fn language_sort_key(lang: &str) -> (usize, &str) {
    let idx = CANONICAL_LANGUAGE_ORDER
        .iter()
        .position(|&known| known == lang)
        .unwrap_or(CANONICAL_LANGUAGE_ORDER.len());
    (idx, lang)
}

fn escape_md_cell(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

fn xml_escape(s: &str) -> String {
    html_escape(s)
}

fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::DiffCategory;
    use crate::quirks::QuirkMatch;
    use crate::runner::ScenarioReport;
    use tempfile::tempdir;

    fn sample_report(lang: &str) -> EquivalenceReport {
        EquivalenceReport {
            language: lang.to_owned(),
            runner_bin: "bin/runner".to_owned(),
            collector_bin: "bin/collector".to_owned(),
            configs_dir: "tests/equivalence/configs".to_owned(),
            total_duration_ms: 4200,
            results: vec![
                ScenarioReport {
                    id: "A1".to_owned(),
                    suite: Suite::A,
                    title: "All Attribute Value Types".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::Pass,
                    pending_reason: None,
                    duration_ms: 100,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: Some("{}".to_owned()),
                    candidate_json: Some("{}".to_owned()),
                    error: None,
                },
                ScenarioReport {
                    id: "A3_fill_missing".to_owned(),
                    suite: Suite::A,
                    title: "Declarative Config Resource Enrichment (fill_missing)".to_owned(),
                    config_file: "A3_fill_missing.yaml".to_owned(),
                    status: ScenarioStatus::PendingFail,
                    pending_reason: Some(
                        "PENDING(P1-R-01): resource.attributes_list percent-decoding not yet implemented in collector"
                            .to_owned(),
                    ),
                    duration_ms: 120,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
                ScenarioReport {
                    id: "C1".to_owned(),
                    suite: Suite::C,
                    title: "Sync Counter (Int64 & Float64)".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::PassWithBaselineQuirk,
                    pending_reason: None,
                    duration_ms: 150,
                    diffs: vec![],
                    matched_quirks: vec![
                        QuirkMatch {
                            path: "metrics[0].dp[0].value".to_owned(),
                            category: DiffCategory::ValueMismatch,
                            baseline: "Double(NaN)".to_owned(),
                            candidate: "Double(3.75)".to_owned(),
                            kind: QuirkKind::SpecOptionalOrShould,
                            spec_ref: "OTel Metrics SDK — Numerical limits handling (NaN in Sum)"
                                .to_owned(),
                            spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"
                                .to_owned(),
                            explanation: "Upstream SDK allows NaN poisoning.".to_owned(),
                        },
                        QuirkMatch {
                            path: "metrics[0].dp[1].value".to_owned(),
                            category: DiffCategory::ValueMismatch,
                            baseline: "Double(NaN)".to_owned(),
                            candidate: "Double(4.25)".to_owned(),
                            kind: QuirkKind::SpecOptionalOrShould,
                            spec_ref: "OTel Metrics SDK — Numerical limits handling (NaN in Sum)"
                                .to_owned(),
                            spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"
                                .to_owned(),
                            explanation: "Upstream SDK allows NaN poisoning.".to_owned(),
                        },
                    ],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
                ScenarioReport {
                    id: "F2".to_owned(),
                    suite: Suite::F,
                    title: "filtered_attributes Population".to_owned(),
                    config_file: "F2_exemplar_filtered_attrs.yaml".to_owned(),
                    status: ScenarioStatus::PendingFail,
                    pending_reason: Some(
                        "PENDING(PR-156): exemplar filtered_attributes lands in PR #156".to_owned(),
                    ),
                    duration_ms: 130,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
            ],
        }
    }

    #[test]
    fn json_summary_round_trip_and_aggregation_outputs() {
        let dir = tempdir().unwrap();
        let in_dir = dir.path().join("in");
        let go_dir = in_dir.join("conformance-report-go");
        let py_dir = in_dir.join("conformance-report-python");
        let rs_dir = in_dir.join("conformance-report-rust");
        std::fs::create_dir_all(&go_dir).unwrap();
        std::fs::create_dir_all(&py_dir).unwrap();
        std::fs::create_dir_all(&rs_dir).unwrap();

        std::fs::write(
            go_dir.join("go.json"),
            render_json_summary(&sample_report("go")).unwrap(),
        )
        .unwrap();
        std::fs::write(go_dir.join("go.html"), "<html>go</html>").unwrap();

        std::fs::write(
            py_dir.join("python.json"),
            render_json_summary(&sample_report("python")).unwrap(),
        )
        .unwrap();
        std::fs::write(py_dir.join("python.html"), "<html>python</html>").unwrap();

        std::fs::write(
            rs_dir.join("rust.json"),
            render_json_summary(&sample_report("rust")).unwrap(),
        )
        .unwrap();
        std::fs::write(rs_dir.join("rust.html"), "<html>rust</html>").unwrap();

        let out_md = dir.path().join("docs/sdk-conformance.md");
        let out_svg = dir.path().join("docs/images/sdk-conformance-matrix.svg");
        let out_html = dir.path().join("site/conformance/index.html");
        let out_summary = dir.path().join("summary.md");

        let loaded = run_aggregate(&AggregateOptions {
            inputs_dir: in_dir,
            out_md: Some(out_md.clone()),
            out_svg: Some(out_svg.clone()),
            out_html: Some(out_html.clone()),
            out_summary_md: Some(out_summary.clone()),
            pages_base_url: DEFAULT_PAGES_BASE_URL.to_owned(),
            svg_rel_path: DEFAULT_SVG_REL_PATH.to_owned(),
        })
        .unwrap();

        assert_eq!(loaded.len(), 3);
        assert_eq!(loaded[0].summary.language, "go");
        assert_eq!(loaded[1].summary.language, "python");
        assert_eq!(loaded[2].summary.language, "rust");

        let md = std::fs::read_to_string(&out_md).unwrap();
        assert!(md.contains(
            "![OTLP-MMAP OpenTelemetry SDK Conformance Matrix](images/sdk-conformance-matrix.svg)"
        ));
        assert!(md.contains("| **Go** | **100.0%** | 1 | 1 | 0 | 2 |"));
        assert!(md.contains("| **Rust** | **100.0%** | 1 | 1 | 0 | 2 |"));
        assert!(!md.contains("*Planned*"));
        // Strict user-doc hygiene: zero internal IDs or PR numbers leaked!
        assert!(!md.contains("P1-R-01"));
        assert!(!md.contains("PR #156"));
        assert!(!md.contains("PR-156"));
        assert!(!md.contains("ADR-"));
        // Grouped quirks should deduplicate the 2 identical C1 NaN matches per language into 1 row per language
        assert_eq!(
            md.matches("[OTel Metrics SDK — Numerical limits handling (NaN in Sum)](https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling)")
                .count(),
            3
        );

        let svg = std::fs::read_to_string(&out_svg).unwrap();
        assert!(svg.starts_with("<svg "));
        assert!(svg.trim_end().ends_with("</svg>"));
        assert!(svg.contains("OTLP-MMAP OpenTelemetry SDK Conformance Matrix"));
        assert!(svg.contains("Go"));
        assert!(svg.contains("Python"));
        assert!(svg.contains("Rust"));
        assert!(!svg.contains("Planned"));

        let html = std::fs::read_to_string(&out_html).unwrap();
        assert!(html.contains("go.html"));
        assert!(html.contains("python.html"));
        assert!(html.contains("rust.html"));
        assert!(html.contains("sdk-conformance-matrix.svg"));
        assert!(html.contains("filterRows('FAIL'"));
        assert!(html.contains("setQuirkLang("));
        assert!(html.contains("setQuirkKind("));
        assert!(html.contains("tests/equivalence/conformance.yaml"));
        assert!(html.contains("go-c1-nan-sum"));
        assert!(html.contains(r#"<a href="https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling" target="_blank" rel="noopener">"#));
        assert!(html.contains("A3_fill_missing"));
        assert!(html.contains("https://github.com/jsuereth/otlp-mmap/issues/168"));
        assert!(html.contains(">#168</a>"));
        assert!(html.contains("https://github.com/jsuereth/otlp-mmap/issues/169"));
        assert!(html.contains(">#169</a>"));
        assert!(dir.path().join("site/conformance/go.html").is_file());
        assert!(dir.path().join("site/conformance/python.html").is_file());
        assert!(dir.path().join("site/conformance/rust.html").is_file());
        assert!(
            dir.path()
                .join("site/conformance/sdk-conformance-matrix.svg")
                .is_file()
        );
        assert!(dir.path().join("site/conformance/summary.json").is_file());

        let summary_md = std::fs::read_to_string(&out_summary).unwrap();
        assert!(summary_md.contains("All Active Conformance Checks Passing"));
        assert!(summary_md.contains("| **Go** |"));
        assert!(summary_md.contains("| **Rust** |"));
    }

    #[test]
    fn sanitize_pending_reason_and_issue_label_formatting() {
        assert_eq!(
            sanitize_pending_reason("Z9", "PENDING(P1-X-99): custom gap description"),
            "custom gap description"
        );
        assert_eq!(
            issue_label_from_url("https://github.com/jsuereth/otlp-mmap/issues/172"),
            "#172"
        );
        assert_eq!(
            issue_label_from_url("https://github.com/jsuereth/otlp-mmap/issues/172/"),
            "#172"
        );
        assert_eq!(
            issue_label_from_url("https://github.com/jsuereth/otlp-mmap/issues"),
            "Open Issue"
        );
        let badge = format_issue_link_html("https://github.com/jsuereth/otlp-mmap/issues/172");
        assert!(badge.contains(">#172</a>"));
    }
}
