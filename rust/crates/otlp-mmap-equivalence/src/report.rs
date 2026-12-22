#![deny(unsafe_code)]

//! Markdown and self-contained HTML equivalence report generators.

use crate::quirks::QuirkKind;
use crate::runner::{EquivalenceReport, ScenarioReport, ScenarioStatus};
use crate::scenarios::Suite;
use std::collections::BTreeMap;
use std::fmt::Write as _;

const MAX_JSON_SNIPPET_CHARS: usize = 6000;

/// Renders an executive Markdown equivalence report with scorecard, suite table, and
/// detailed per-discrepancy OTLP diff sections.
pub fn render_markdown(report: &EquivalenceReport) -> String {
    let mut out = String::with_capacity(8192);

    let total = report.total();
    let passed = report.passed();
    let passed_with_quirk = report.passed_with_quirk();
    let failed = report.failed();
    let pending_fail = report.pending_failed();
    let pending_pass = report.pending_passed();
    let skipped = report.skipped();
    let active_passed = passed + passed_with_quirk;
    let active_total = active_passed + failed;
    let pass_rate = if active_total > 0 {
        (active_passed as f64 / active_total as f64) * 100.0
    } else {
        100.0
    };

    let _ = writeln!(
        out,
        "# OpenTelemetry SDK Equivalence Report (`{}`)\n",
        report.language
    );
    let _ = writeln!(out, "## Executive Scorecard\n");
    let _ = writeln!(out, "| Metric | Value |");
    let _ = writeln!(out, "| :--- | ---: |");
    let _ = writeln!(out, "| **Language** | `{}` |", report.language);
    let _ = writeln!(out, "| **Total Scenarios** | {total} |");
    let _ = writeln!(out, "| **PASS** | {passed} |");
    let _ = writeln!(out, "| **PASS (SDK Quirk)** | {passed_with_quirk} |");
    let _ = writeln!(out, "| **FAIL** | {failed} |");
    let _ = writeln!(out, "| **PENDING_FAIL** | {pending_fail} |");
    let _ = writeln!(out, "| **PENDING_PASS** | {pending_pass} |");
    let _ = writeln!(out, "| **SKIPPED** | {skipped} |");
    let _ = writeln!(out, "| **Active Pass Rate** | {pass_rate:.1}% |");
    let _ = writeln!(
        out,
        "| **Total Duration** | {:.2}s |\n",
        report.total_duration_ms as f64 / 1000.0
    );

    let _ = writeln!(out, "## Suite Summary\n");
    let _ = writeln!(
        out,
        "| ID | Suite | Scenario | Status | Diffs | Duration | Pending / Quirk Note |"
    );
    let _ = writeln!(out, "| :---: | :---: | :--- | :---: | ---: | ---: | :--- |");
    for r in &report.results {
        let note_owned;
        let note = if let Some(ref p) = r.pending_reason {
            p.as_str()
        } else if !r.matched_quirks.is_empty() {
            note_owned = format!(
                "{} baseline quirk(s) ({})",
                r.matched_quirks.len(),
                r.matched_quirks[0].kind.label()
            );
            note_owned.as_str()
        } else {
            "—"
        };
        let _ = writeln!(
            out,
            "| `{}` | {} | {} | **{}** | {} | {}ms | {} |",
            r.id,
            r.suite,
            escape_md_cell(&r.title),
            r.status.display_label(),
            r.diffs.len(),
            r.duration_ms,
            escape_md_cell(note)
        );
    }
    let _ = writeln!(out);

    // Dedicated Baseline SDK Quirks & OTel Spec Divergences section
    let quirk_rows: Vec<(&ScenarioReport, &crate::quirks::QuirkMatch)> = report
        .results
        .iter()
        .flat_map(|r| r.matched_quirks.iter().map(move |q| (r, q)))
        .collect();
    if !quirk_rows.is_empty() {
        let _ = writeln!(out, "## Baseline SDK Quirks & OTel Spec Divergences\n");
        let _ = writeln!(
            out,
            "The following discrepancies were verified as upstream `{}` reference SDK spec violations or implementation-defined `SHOULD`/optional choices where `otlp-mmap` satisfies all normative OTel specification assertions:\n",
            report.language
        );
        let _ = writeln!(
            out,
            "| Scenario | Kind | OTel Spec Ref | Baseline A | Candidate B | Explanation |"
        );
        let _ = writeln!(out, "| :---: | :--- | :--- | :--- | :--- | :--- |");
        for (r, q) in quirk_rows {
            let spec_cell = format_spec_link_md(&q.spec_ref, &q.spec_url);
            let _ = writeln!(
                out,
                "| `{}` | **{}** | {} | `{}` | `{}` | {} (`{}`) |",
                r.id,
                q.kind.label(),
                spec_cell,
                escape_md_cell(&truncate_str(&q.baseline, 100)),
                escape_md_cell(&truncate_str(&q.candidate, 100)),
                escape_md_cell(&q.explanation),
                escape_md_cell(&q.path)
            );
        }
        let _ = writeln!(out);
    }

    let discrepancies: Vec<&ScenarioReport> = report
        .results
        .iter()
        .filter(|r| matches!(r.status, ScenarioStatus::Fail | ScenarioStatus::PendingFail))
        .collect();

    if !discrepancies.is_empty() {
        let _ = writeln!(out, "## Detailed Discrepancies\n");
        for r in discrepancies {
            let _ = writeln!(
                out,
                "### `{}` — {} (`{}`)\n",
                r.id,
                r.title,
                r.status.label()
            );
            if let Some(ref reason) = r.pending_reason {
                let _ = writeln!(out, "- **Pending Note**: {reason}");
            }
            let _ = writeln!(out, "- **Config**: `{}`", r.config_file);
            if let Some(ref err) = r.error {
                let _ = writeln!(out, "- **Runtime Error**: `{err}`");
            }
            let _ = writeln!(out);

            if !r.diffs.is_empty() {
                let _ = writeln!(out, "| Path | Category | Baseline A | Candidate B | Note |");
                let _ = writeln!(out, "| :--- | :--- | :--- | :--- | :--- |");
                for d in &r.diffs {
                    let _ = writeln!(
                        out,
                        "| `{}` | `{}` | `{}` | `{}` | {} |",
                        escape_md_cell(&d.path),
                        d.category,
                        escape_md_cell(&truncate_str(&d.baseline, 140)),
                        escape_md_cell(&truncate_str(&d.candidate, 140)),
                        escape_md_cell(&d.note)
                    );
                }
                let _ = writeln!(out);
            }

            if let Some(ref base_json) = r.baseline_json {
                let _ = writeln!(
                    out,
                    "<details><summary>Normalized Baseline A (OTLP JSON)</summary>\n"
                );
                let _ = writeln!(
                    out,
                    "```json\n{}\n```\n</details>\n",
                    truncate_str(base_json, MAX_JSON_SNIPPET_CHARS)
                );
            }
            if let Some(ref cand_json) = r.candidate_json {
                let _ = writeln!(
                    out,
                    "<details><summary>Normalized Candidate B (OTLP JSON)</summary>\n"
                );
                let _ = writeln!(
                    out,
                    "```json\n{}\n```\n</details>\n",
                    truncate_str(cand_json, MAX_JSON_SNIPPET_CHARS)
                );
            }
        }
    }

    let pending_passes: Vec<&ScenarioReport> = report
        .results
        .iter()
        .filter(|r| r.status == ScenarioStatus::PendingPass)
        .collect();
    if !pending_passes.is_empty() {
        let _ = writeln!(out, "## Pending Scenarios Now Passing\n");
        for r in pending_passes {
            let _ = writeln!(
                out,
                "- `{}` ({}): {} — ready to remove `pending_reason`.",
                r.id,
                r.title,
                r.pending_reason.as_deref().unwrap_or("pending")
            );
        }
        let _ = writeln!(out);
    }

    out
}

/// Renders a self-contained HTML equivalence report with inline CSS/JS filtering,
/// suite summary cards, expandable diff blocks, and side-by-side normalized OTLP JSON.
pub fn render_html(report: &EquivalenceReport) -> String {
    let mut out = String::with_capacity(16_384);

    let total = report.total();
    let passed = report.passed();
    let passed_with_quirk = report.passed_with_quirk();
    let failed = report.failed();
    let pending_fail = report.pending_failed();
    let pending_pass = report.pending_passed();
    let skipped = report.skipped();
    let active_passed = passed + passed_with_quirk;
    let active_total = active_passed + failed;
    let pass_rate = if active_total > 0 {
        (active_passed as f64 / active_total as f64) * 100.0
    } else {
        100.0
    };

    // Suite breakdown counts: (total, pass, quirk, fail, pending)
    let mut by_suite: BTreeMap<Suite, (usize, usize, usize, usize, usize)> = BTreeMap::new();
    for r in &report.results {
        let entry = by_suite.entry(r.suite).or_insert((0, 0, 0, 0, 0));
        entry.0 += 1;
        match r.status {
            ScenarioStatus::Pass => entry.1 += 1,
            ScenarioStatus::PassWithBaselineQuirk => entry.2 += 1,
            ScenarioStatus::Fail => entry.3 += 1,
            ScenarioStatus::PendingFail | ScenarioStatus::PendingPass => entry.4 += 1,
            ScenarioStatus::Skipped => {}
        }
    }

    let lang = html_escape(&report.language);
    let _ = writeln!(
        out,
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>OTLP-MMAP SDK Equivalence Report — {lang}</title>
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
.container {{ max-width: 1320px; margin: 0 auto; }}
header {{ display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }}
h1 {{ margin: 0; font-size: 1.6rem; }}
.meta {{ color: var(--muted); font-size: 0.9rem; }}
.cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; margin-bottom: 24px; }}
.card {{ background: var(--surface); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; }}
.card .label {{ color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.05em; }}
.card .val {{ font-size: 1.6rem; font-weight: 700; margin-top: 4px; }}
.c-pass {{ color: var(--pass); }} .c-quirk {{ color: var(--quirk); }} .c-fail {{ color: var(--fail); }}
.c-pending {{ color: var(--pending); }} .c-ppass {{ color: var(--pending-pass); }}
.suites {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 10px; margin-bottom: 24px; }}
.suite-card {{ background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px; font-size: 0.88rem; }}
.suite-card strong {{ display: block; margin-bottom: 4px; }}
.filters {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }}
.filter-btn {{
  background: var(--surface); color: var(--text); border: 1px solid var(--border);
  border-radius: 999px; padding: 6px 14px; cursor: pointer; font-size: 0.86rem; font-weight: 600;
}}
.filter-btn.active {{ background: var(--accent); border-color: var(--accent); color: #fff; }}
details.scenario {{
  background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
  margin-bottom: 10px; overflow: hidden;
}}
details.scenario > summary {{
  list-style: none; cursor: pointer; padding: 12px 16px;
  display: grid; grid-template-columns: 150px 56px 1fr 165px 80px 80px; gap: 12px; align-items: center;
}}
details.scenario > summary::-webkit-details-marker {{ display: none; }}
details.scenario > summary:hover {{ background: rgba(255,255,255,0.03); }}
.badge {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 0.75rem; font-weight: 700; text-align: center; }}
.b-PASS {{ background: rgba(34,197,94,0.18); color: var(--pass); }}
.b-PASS_WITH_BASELINE_QUIRK {{ background: rgba(56,189,248,0.2); color: var(--quirk); border: 1px solid rgba(56,189,248,0.4); }}
.b-FAIL {{ background: rgba(239,68,68,0.2); color: var(--fail); }}
.b-PENDING_FAIL {{ background: rgba(245,158,11,0.2); color: var(--pending); }}
.b-PENDING_PASS {{ background: rgba(167,139,250,0.2); color: var(--pending-pass); }}
.b-SKIPPED {{ background: rgba(100,116,139,0.2); color: var(--skip); }}
.q-kind {{ display: inline-block; padding: 2px 8px; border-radius: 6px; font-size: 0.72rem; font-weight: 700; margin-right: 8px; }}
.q-violation {{ background: rgba(245,158,11,0.22); color: #fbbf24; }}
.q-optional {{ background: rgba(56,189,248,0.2); color: #7dd3fc; }}
.body {{ padding: 0 16px 16px; border-top: 1px solid var(--border); }}
.diff-list, .quirk-list {{ margin: 12px 0; display: flex; flex-direction: column; gap: 8px; }}
.diff-item {{ background: var(--surface2); border: 1px solid var(--border); border-radius: 6px; padding: 10px 12px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.82rem; }}
.quirk-item {{ background: rgba(56,189,248,0.06); border: 1px solid rgba(56,189,248,0.35); border-radius: 6px; padding: 10px 12px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.82rem; }}
.quirk-header {{ display: flex; flex-wrap: wrap; align-items: center; gap: 6px; font-family: ui-sans-serif, system-ui, sans-serif; margin-bottom: 6px; }}
.quirk-spec {{ color: #93c5fd; font-weight: 600; font-size: 0.84rem; text-decoration: none; }}
a.quirk-spec:hover {{ text-decoration: underline; }}
.diff-path {{ color: #c4b5fd; font-weight: 600; margin-bottom: 4px; }}
.diff-base {{ color: #fca5a5; white-space: pre-wrap; word-break: break-word; }}
.diff-cand {{ color: #86efac; white-space: pre-wrap; word-break: break-word; }}
.diff-note {{ color: var(--muted); font-family: ui-sans-serif, system-ui, sans-serif; margin-top: 4px; }}
.json-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 12px; margin-top: 12px; }}
.json-pane {{ background: var(--surface2); border: 1px solid var(--border); border-radius: 6px; padding: 10px 12px; }}
.json-pane h4 {{ margin: 0 0 8px; font-size: 0.82rem; color: var(--muted); text-transform: uppercase; }}
pre {{ margin: 0; max-height: 360px; overflow: auto; font-size: 0.78rem; white-space: pre-wrap; word-break: break-word; }}
.hidden {{ display: none !important; }}
</style>
</head>
<body>
<div class="container">
<header>
  <h1>OpenTelemetry SDK Equivalence Report — <code>{lang}</code></h1>
  <div class="meta">Active Pass Rate: <strong>{pass_rate:.1}%</strong> · Duration: <strong>{:.2}s</strong> · Configs: <code>{}</code></div>
</header>
<section class="cards">
  <div class="card"><div class="label">Total</div><div class="val">{total}</div></div>
  <div class="card"><div class="label">Pass</div><div class="val c-pass">{passed}</div></div>
  <div class="card"><div class="label">Pass (SDK Quirk)</div><div class="val c-quirk">{passed_with_quirk}</div></div>
  <div class="card"><div class="label">Fail</div><div class="val c-fail">{failed}</div></div>
  <div class="card"><div class="label">Pending Fail</div><div class="val c-pending">{pending_fail}</div></div>
  <div class="card"><div class="label">Pending Pass</div><div class="val c-ppass">{pending_pass}</div></div>
  <div class="card"><div class="label">Skipped</div><div class="val">{skipped}</div></div>
</section>
<section class="suites">"#,
        report.total_duration_ms as f64 / 1000.0,
        html_escape(&report.configs_dir),
    );

    for (suite, (s_total, s_pass, s_quirk, s_fail, s_pend)) in &by_suite {
        let _ = writeln!(
            out,
            r#"  <div class="suite-card"><strong>Suite {suite}: {}</strong><span class="c-pass">{s_pass} pass</span> · <span class="c-quirk">{s_quirk} quirk</span> · <span class="c-fail">{s_fail} fail</span> · <span class="c-pending">{s_pend} pending</span> / {s_total}</div>"#,
            html_escape(suite.name())
        );
    }

    let _ = writeln!(
        out,
        r#"</section>
<div class="filters">
  <button class="filter-btn active" onclick="filterStatus('ALL', this)">All ({total})</button>
  <button class="filter-btn" onclick="filterStatus('FAIL', this)">Fail ({failed})</button>
  <button class="filter-btn" onclick="filterStatus('QUIRK', this)">SDK Quirk ({passed_with_quirk})</button>
  <button class="filter-btn" onclick="filterStatus('PENDING', this)">Pending ({})</button>
  <button class="filter-btn" onclick="filterStatus('PASS', this)">Pass ({passed})</button>
  <button class="filter-btn" onclick="filterStatus('SKIPPED', this)">Skipped ({skipped})</button>
</div>
<main id="scenarios">"#,
        pending_fail + pending_pass
    );

    for r in &report.results {
        let status_label = r.status.label();
        let display_label = r.status.display_label();
        let group = match r.status {
            ScenarioStatus::Pass => "PASS",
            ScenarioStatus::PassWithBaselineQuirk => "QUIRK",
            ScenarioStatus::Fail => "FAIL",
            ScenarioStatus::PendingFail | ScenarioStatus::PendingPass => "PENDING",
            ScenarioStatus::Skipped => "SKIPPED",
        };
        let open_attr = if r.status == ScenarioStatus::Fail {
            " open"
        } else {
            ""
        };
        let count_summary = if r.diffs.is_empty() && !r.matched_quirks.is_empty() {
            format!("{} quirks", r.matched_quirks.len())
        } else {
            format!("{} diffs", r.diffs.len())
        };
        let _ = writeln!(
            out,
            r#"<details class="scenario" data-group="{group}"{open_attr}>
  <summary>
    <code>{}</code>
    <span>Suite {}</span>
    <span>{}</span>
    <span class="badge b-{status_label}">{display_label}</span>
    <span>{count_summary}</span>
    <span>{}ms</span>
  </summary>
  <div class="body">
    <p class="meta">Config: <code>{}</code>{}</p>"#,
            html_escape(&r.id),
            r.suite,
            html_escape(&r.title),
            r.duration_ms,
            html_escape(&r.config_file),
            r.pending_reason
                .as_deref()
                .map(|p| format!(" · Pending: <strong>{}</strong>", html_escape(p)))
                .unwrap_or_default(),
        );

        if !r.matched_quirks.is_empty() {
            let _ = writeln!(out, r#"    <div class="quirk-list">"#);
            for q in &r.matched_quirks {
                let kind_cls = match q.kind {
                    QuirkKind::UpstreamSdkSpecViolation => "q-violation",
                    QuirkKind::SpecOptionalOrShould => "q-optional",
                };
                let spec_html = format_spec_link_html(&q.spec_ref, &q.spec_url);
                let _ = writeln!(
                    out,
                    r#"      <div class="quirk-item">
        <div class="quirk-header"><span class="q-kind {kind_cls}">{}</span>{spec_html}</div>
        <div class="diff-path">{} [{}]</div>
        <div class="diff-base">- Baseline A (Reference SDK): {}</div>
        <div class="diff-cand">+ Candidate B (otlp-mmap): {}</div>
        <div class="diff-note">{}</div>
      </div>"#,
                    html_escape(q.kind.label()),
                    html_escape(&q.path),
                    html_escape(&q.category.to_string()),
                    html_escape(&q.baseline),
                    html_escape(&q.candidate),
                    html_escape(&q.explanation),
                );
            }
            let _ = writeln!(out, r#"    </div>"#);
        }

        if !r.diffs.is_empty() {
            let _ = writeln!(out, r#"    <div class="diff-list">"#);
            for d in &r.diffs {
                let _ = writeln!(
                    out,
                    r#"      <div class="diff-item">
        <div class="diff-path">{} [{}]</div>
        <div class="diff-base">- Baseline A: {}</div>
        <div class="diff-cand">+ Candidate B: {}</div>
        <div class="diff-note">{}</div>
      </div>"#,
                    html_escape(&d.path),
                    html_escape(&d.category.to_string()),
                    html_escape(&d.baseline),
                    html_escape(&d.candidate),
                    html_escape(&d.note),
                );
            }
            let _ = writeln!(out, r#"    </div>"#);
        }

        if r.baseline_json.is_some() || r.candidate_json.is_some() {
            let _ = writeln!(out, r#"    <div class="json-grid">"#);
            if let Some(ref bj) = r.baseline_json {
                let _ = writeln!(
                    out,
                    r#"      <div class="json-pane"><h4>Baseline A (Normalized OTLP)</h4><pre>{}</pre></div>"#,
                    html_escape(&truncate_str(bj, MAX_JSON_SNIPPET_CHARS))
                );
            }
            if let Some(ref cj) = r.candidate_json {
                let _ = writeln!(
                    out,
                    r#"      <div class="json-pane"><h4>Candidate B (Normalized OTLP)</h4><pre>{}</pre></div>"#,
                    html_escape(&truncate_str(cj, MAX_JSON_SNIPPET_CHARS))
                );
            }
            let _ = writeln!(out, r#"    </div>"#);
        }

        let _ = writeln!(out, "  </div>\n</details>");
    }

    let _ = writeln!(
        out,
        r#"</main>
</div>
<script>
function filterStatus(group, btn) {{
  document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  document.querySelectorAll('details.scenario').forEach(el => {{
    if (group === 'ALL' || el.dataset.group === group) {{
      el.classList.remove('hidden');
    }} else {{
      el.classList.add('hidden');
    }}
  }});
}}
</script>
</body>
</html>"#
    );

    out
}

fn escape_md_cell(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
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
        format!(r#"<span class="quirk-spec">{label}</span>"#)
    } else {
        format!(
            r#"<a class="quirk-spec" href="{}" target="_blank" rel="noopener">{label}</a>"#,
            html_escape(url)
        )
    }
}

fn truncate_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_owned();
    }
    let prefix: String = s.chars().take(max_chars).collect();
    format!("{prefix}\n... (truncated)")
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
    use crate::diff::{DiffCategory, DiffItem};
    use crate::quirks::QuirkMatch;

    #[test]
    fn renders_markdown_and_html_with_escaping_and_baseline_quirks() {
        let report = EquivalenceReport {
            language: "go".to_owned(),
            runner_bin: "bin/runner".to_owned(),
            collector_bin: "bin/collector".to_owned(),
            configs_dir: "tests/equivalence/configs".to_owned(),
            total_duration_ms: 1234,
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
                    id: "C1".to_owned(),
                    suite: Suite::C,
                    title: "Sync Counter".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::PassWithBaselineQuirk,
                    pending_reason: None,
                    duration_ms: 120,
                    diffs: vec![],
                    matched_quirks: vec![QuirkMatch {
                        path: "metrics[0].metric[c1.float.counter].dp[0].value".to_owned(),
                        category: DiffCategory::ValueMismatch,
                        baseline: "Double(NaN)".to_owned(),
                        candidate: "Double(3.75)".to_owned(),
                        kind: QuirkKind::SpecOptionalOrShould,
                        spec_ref: "OTel Metrics SDK — Numerical limits handling (NaN in Sum)"
                            .to_owned(),
                        spec_url: "https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"
                            .to_owned(),
                        explanation: "Go SDK allows NaN poisoning".to_owned(),
                    }],
                    baseline_json: Some("{}".to_owned()),
                    candidate_json: Some("{}".to_owned()),
                    error: None,
                },
                ScenarioReport {
                    id: "B3".to_owned(),
                    suite: Suite::B,
                    title: "Status <script>alert(1)</script>".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::Fail,
                    pending_reason: None,
                    duration_ms: 200,
                    diffs: vec![DiffItem {
                        path: "traces[0].status.code".to_owned(),
                        category: DiffCategory::ValueMismatch,
                        baseline: "STATUS_CODE_OK".to_owned(),
                        candidate: "STATUS_CODE_ERROR".to_owned(),
                        note: "Ok > Error".to_owned(),
                    }],
                    matched_quirks: vec![],
                    baseline_json: Some("{\"status\":\"OK\"}".to_owned()),
                    candidate_json: Some("{\"status\":\"ERROR\"}".to_owned()),
                    error: None,
                },
                ScenarioReport {
                    id: "E5".to_owned(),
                    suite: Suite::E,
                    title: "Cardinality".to_owned(),
                    config_file: "E5_cardinality_limits.yaml".to_owned(),
                    status: ScenarioStatus::PendingPass,
                    pending_reason: Some("P1-overflow".to_owned()),
                    duration_ms: 50,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
            ],
        };

        let md = render_markdown(&report);
        assert!(md.contains("# OpenTelemetry SDK Equivalence Report (`go`)"));
        assert!(md.contains("| **PASS** | 1 |"));
        assert!(md.contains("| **PASS (SDK Quirk)** | 1 |"));
        assert!(md.contains("| **FAIL** | 1 |"));
        assert!(md.contains("| **PENDING_PASS** | 1 |"));
        assert!(md.contains("## Baseline SDK Quirks & OTel Spec Divergences"));
        assert!(md.contains("Spec SHOULD / Optional"));
        assert!(md.contains("https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling"));
        assert!(md.contains("traces[0].status.code"));
        assert!(md.contains("## Pending Scenarios Now Passing"));

        let html = render_html(&report);
        assert!(html.contains("<!DOCTYPE html>"));
        assert!(!html.contains("<script>alert(1)</script>"));
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(html.contains("filterStatus('FAIL'"));
        assert!(html.contains("filterStatus('QUIRK'"));
        assert!(html.contains("PASS (SDK Quirk)"));
        assert!(html.contains("Spec SHOULD / Optional"));
        assert!(html.contains(r#"<a class="quirk-spec" href="https://github.com/open-telemetry/opentelemetry-specification/blob/main/specification/metrics/sdk.md#numerical-limits-handling""#));
        assert!(html.contains("STATUS_CODE_OK"));
    }
}
