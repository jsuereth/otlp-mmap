#![deny(unsafe_code)]

//! CLI entry point for `otlp-mmap-equivalence`.

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use otlp_mmap_equivalence::aggregate::{
    AggregateOptions, DEFAULT_PAGES_BASE_URL, DEFAULT_SVG_REL_PATH, render_json_summary,
    run_aggregate,
};
use otlp_mmap_equivalence::report::{render_html, render_markdown};
use otlp_mmap_equivalence::runner::{RunOptions, run_suite};
use otlp_mmap_equivalence::scenarios::{Suite, all_scenarios};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "otlp-mmap-equivalence",
    about = "Differential OpenTelemetry SDK vs. OTLP-MMAP equivalence test harness & report generator"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run equivalence scenarios comparing a language's Reference OTel SDK against otlp-mmap + collector.
    Run {
        /// Path to the language-specific equivalence runner binary.
        #[arg(long = "runner")]
        runner: PathBuf,

        /// Path to the compiled `otlp-mmap-collector` binary.
        #[arg(long = "collector")]
        collector: PathBuf,

        /// Directory containing shared OTel 1.0 scenario YAML files.
        #[arg(long = "configs-dir", default_value = "tests/equivalence/configs")]
        configs_dir: PathBuf,

        /// Language label displayed in reports (e.g., go, java, rust, python, nodejs).
        #[arg(long = "language", default_value = "unknown")]
        language: String,

        /// Optional output path for the Markdown equivalence report.
        #[arg(long = "report-md")]
        report_md: Option<PathBuf>,

        /// Optional output path for the self-contained HTML equivalence report.
        #[arg(long = "report-html")]
        report_html: Option<PathBuf>,

        /// Optional output path for the machine-readable JSON summary report.
        #[arg(long = "report-json")]
        report_json: Option<PathBuf>,

        /// Filter to one or more suites (`A`..`H`). Repeatable.
        #[arg(long = "suite")]
        suites: Vec<String>,

        /// Filter to one or more scenario IDs (e.g., `B3`, `E5`). Repeatable.
        #[arg(long = "scenario")]
        scenarios: Vec<String>,

        /// Skip scenarios marked with a `pending_reason` (strict CI mode).
        #[arg(long = "exclude-pending", default_value_t = false)]
        exclude_pending: bool,

        /// Exit with non-zero status if any pending scenario fails (`PENDING_FAIL`).
        #[arg(long = "fail-on-pending", default_value_t = false)]
        fail_on_pending: bool,
    },

    /// List all registered equivalence scenarios (45 runnable IDs across Suites A–H).
    List {
        /// Optional suite filter (`A`..`H`). Repeatable.
        #[arg(long = "suite")]
        suites: Vec<String>,

        /// Emit scenario registry as JSON.
        #[arg(long = "json", default_value_t = false)]
        json: bool,
    },

    /// Aggregate per-language JSON + HTML reports into user docs, SVG scorecard, and HTML dashboard.
    Aggregate {
        /// Directory containing per-language JSON summary reports (and optional sibling HTML reports).
        #[arg(long = "inputs")]
        inputs: PathBuf,

        /// Optional output path for the user-facing Markdown conformance guide (e.g., `docs/sdk-conformance.md`).
        #[arg(long = "out-md")]
        out_md: Option<PathBuf>,

        /// Optional output path for the visual SVG conformance matrix (e.g., `docs/images/sdk-conformance-matrix.svg`).
        #[arg(long = "out-svg")]
        out_svg: Option<PathBuf>,

        /// Optional output path for the combined HTML landing page (e.g., `site/conformance/index.html`).
        /// Sibling per-language `.html` reports found in `--inputs` are copied alongside it.
        #[arg(long = "out-html")]
        out_html: Option<PathBuf>,

        /// Optional output path for a concise CI step summary Markdown report (`$GITHUB_STEP_SUMMARY`).
        #[arg(long = "out-summary-md")]
        out_summary_md: Option<PathBuf>,

        /// Base URL for published interactive HTML conformance reports on GitHub Pages.
        #[arg(long = "pages-base-url", default_value = DEFAULT_PAGES_BASE_URL)]
        pages_base_url: String,

        /// Relative path to the embedded SVG scorecard used inside `--out-md`.
        #[arg(long = "svg-rel-path", default_value = DEFAULT_SVG_REL_PATH)]
        svg_rel_path: String,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match run_cli(Cli::parse()).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run_cli(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Commands::List { suites, json } => {
            let parsed_suites = parse_suites(&suites)?;
            let items: Vec<_> = all_scenarios()
                .iter()
                .filter(|s| parsed_suites.is_empty() || parsed_suites.contains(&s.suite))
                .collect();

            if json {
                let rows: Vec<_> = items
                    .iter()
                    .map(|s| {
                        serde_json::json!({
                            "id": s.id,
                            "suite": s.suite.to_string(),
                            "title": s.title,
                            "config_file": s.config_file,
                            "multi_cycle": s.multi_cycle,
                            "use_dir_mode": s.use_dir_mode,
                            "use_otap": s.use_otap,
                            "skip_reference_baseline": s.skip_reference_baseline,
                            "pending_reason": s.pending_reason(),
                            "pending_issue_url": s.pending_issue_url(),
                        })
                    })
                    .collect();
                println!("{}", serde_json::to_string_pretty(&rows)?);
            } else {
                println!(
                    "{:<20} {:<6} {:<30} {:<10} TITLE",
                    "ID", "SUITE", "CONFIG", "MODE"
                );
                for s in items {
                    let mode = if s.use_otap {
                        "otap"
                    } else if s.use_dir_mode {
                        "dir"
                    } else if s.skip_reference_baseline {
                        "normative"
                    } else {
                        "diff"
                    };
                    println!(
                        "{:<20} {:<6} {:<30} {:<10} {}",
                        s.id,
                        s.suite.to_string(),
                        s.config_file,
                        mode,
                        s.title
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Commands::Aggregate {
            inputs,
            out_md,
            out_svg,
            out_html,
            out_summary_md,
            pages_base_url,
            svg_rel_path,
        } => {
            if out_md.is_none()
                && out_svg.is_none()
                && out_html.is_none()
                && out_summary_md.is_none()
            {
                bail!(
                    "at least one output flag (--out-md, --out-svg, --out-html, or --out-summary-md) must be specified"
                );
            }
            let opts = AggregateOptions {
                inputs_dir: inputs,
                out_md: out_md.clone(),
                out_svg: out_svg.clone(),
                out_html: out_html.clone(),
                out_summary_md: out_summary_md.clone(),
                pages_base_url,
                svg_rel_path,
            };
            let loaded = run_aggregate(&opts)?;
            let langs: Vec<&str> = loaded.iter().map(|l| l.summary.language.as_str()).collect();
            println!(
                "Aggregated {} language conformance report(s): {}",
                loaded.len(),
                langs.join(", ")
            );
            if let Some(p) = out_md {
                println!("Wrote user Markdown guide: {}", p.display());
            }
            if let Some(p) = out_svg {
                println!("Wrote SVG matrix: {}", p.display());
            }
            if let Some(p) = out_html {
                println!("Wrote HTML dashboard: {}", p.display());
            }
            if let Some(p) = out_summary_md {
                println!("Wrote CI step summary: {}", p.display());
            }
            Ok(ExitCode::SUCCESS)
        }
        Commands::Run {
            runner,
            collector,
            configs_dir,
            language,
            report_md,
            report_html,
            report_json,
            suites,
            scenarios,
            exclude_pending,
            fail_on_pending,
        } => {
            let parsed_suites = parse_suites(&suites)?;
            let opts = RunOptions {
                runner_bin: runner,
                collector_bin: collector,
                configs_dir,
                language,
                suites: parsed_suites,
                scenarios,
                include_pending: !exclude_pending,
            };

            let report = run_suite(&opts).await?;

            if let Some(ref md_path) = report_md {
                if let Some(parent) = md_path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("failed to create directory '{}'", parent.display())
                    })?;
                }
                let md = render_markdown(&report);
                std::fs::write(md_path, md).with_context(|| {
                    format!("failed to write Markdown report '{}'", md_path.display())
                })?;
                println!("Wrote Markdown report: {}", md_path.display());
            }

            if let Some(ref html_path) = report_html {
                if let Some(parent) = html_path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("failed to create directory '{}'", parent.display())
                    })?;
                }
                let html = render_html(&report);
                std::fs::write(html_path, html).with_context(|| {
                    format!("failed to write HTML report '{}'", html_path.display())
                })?;
                println!("Wrote HTML report: {}", html_path.display());
            }

            if let Some(ref json_path) = report_json {
                if let Some(parent) = json_path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).with_context(|| {
                        format!("failed to create directory '{}'", parent.display())
                    })?;
                }
                let json = render_json_summary(&report)?;
                std::fs::write(json_path, json).with_context(|| {
                    format!("failed to write JSON report '{}'", json_path.display())
                })?;
                println!("Wrote JSON report: {}", json_path.display());
            }

            println!(
                "Equivalence summary ({}): total={}, pass={}, pass_with_quirk={}, fail={}, pending_fail={}, pending_pass={}, skipped={}",
                report.language,
                report.total(),
                report.passed(),
                report.passed_with_quirk(),
                report.failed(),
                report.pending_failed(),
                report.pending_passed(),
                report.skipped()
            );

            if report.is_success(fail_on_pending) {
                Ok(ExitCode::SUCCESS)
            } else {
                Ok(ExitCode::FAILURE)
            }
        }
    }
}

fn parse_suites(raw: &[String]) -> Result<Vec<Suite>> {
    let mut out = Vec::with_capacity(raw.len());
    for s in raw {
        let Some(suite) = Suite::parse(s) else {
            bail!("invalid suite '{s}' (expected A..H)");
        };
        out.push(suite);
    }
    Ok(out)
}
