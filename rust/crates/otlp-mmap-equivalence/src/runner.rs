#![deny(unsafe_code)]

//! End-to-end differential equivalence test orchestrator.
//!
//! Spawns local OTLP/OTAP capture servers, the language runner (`--mode reference` and
//! `--mode mmap`), and `otlp-mmap-collector`, draining all signals cleanly on `SIGTERM`.

use crate::capture::{CaptureProtocol, CaptureServer, CapturedTelemetry};
use crate::diff::{DiffCategory, DiffItem, compare_scenario_with_language};
use crate::quirks::{QuirkMatch, apply_baseline_quirks};
use crate::scenarios::{ScenarioDef, Suite, all_scenarios, find_scenario};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tempfile::tempdir;
use tokio::process::Command;

/// Execution outcome for one scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ScenarioStatus {
    Pass,
    /// Candidate B satisfied all normative OTel spec assertions, and every differential
    /// discrepancy against Baseline A is a verified upstream reference SDK quirk.
    PassWithBaselineQuirk,
    Fail,
    PendingFail,
    PendingPass,
    Skipped,
}

impl ScenarioStatus {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::PassWithBaselineQuirk => "PASS_WITH_BASELINE_QUIRK",
            Self::Fail => "FAIL",
            Self::PendingFail => "PENDING_FAIL",
            Self::PendingPass => "PENDING_PASS",
            Self::Skipped => "SKIPPED",
        }
    }

    /// Human-readable status text for Markdown / HTML tables.
    pub const fn display_label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::PassWithBaselineQuirk => "PASS (SDK Quirk)",
            Self::Fail => "FAIL",
            Self::PendingFail => "PENDING_FAIL",
            Self::PendingPass => "PENDING_PASS",
            Self::Skipped => "SKIPPED",
        }
    }
}

/// Complete report entry for a single scenario execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioReport {
    pub id: String,
    pub suite: Suite,
    pub title: String,
    pub config_file: String,
    pub status: ScenarioStatus,
    pub pending_reason: Option<String>,
    pub duration_ms: u64,
    pub diffs: Vec<DiffItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matched_quirks: Vec<QuirkMatch>,
    pub baseline_json: Option<String>,
    pub candidate_json: Option<String>,
    pub error: Option<String>,
}

/// Aggregate equivalence report across all selected scenarios.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EquivalenceReport {
    pub language: String,
    pub runner_bin: String,
    pub collector_bin: String,
    pub configs_dir: String,
    pub total_duration_ms: u64,
    pub results: Vec<ScenarioReport>,
}

impl EquivalenceReport {
    pub fn total(&self) -> usize {
        self.results.len()
    }

    pub fn count(&self, status: ScenarioStatus) -> usize {
        self.results.iter().filter(|r| r.status == status).count()
    }

    pub fn passed(&self) -> usize {
        self.count(ScenarioStatus::Pass)
    }

    pub fn passed_with_quirk(&self) -> usize {
        self.count(ScenarioStatus::PassWithBaselineQuirk)
    }

    pub fn failed(&self) -> usize {
        self.count(ScenarioStatus::Fail)
    }

    pub fn pending_failed(&self) -> usize {
        self.count(ScenarioStatus::PendingFail)
    }

    pub fn pending_passed(&self) -> usize {
        self.count(ScenarioStatus::PendingPass)
    }

    pub fn skipped(&self) -> usize {
        self.count(ScenarioStatus::Skipped)
    }

    /// Returns `true` if the run meets gating criteria (zero hard failures, and zero
    /// `PENDING_FAIL` when `fail_on_pending` is set).
    pub fn is_success(&self, fail_on_pending: bool) -> bool {
        if self.failed() > 0 {
            return false;
        }
        if fail_on_pending && self.pending_failed() > 0 {
            return false;
        }
        true
    }
}

/// Configuration for running an equivalence test suite.
#[derive(Debug, Clone)]
pub struct RunOptions {
    pub runner_bin: PathBuf,
    pub collector_bin: PathBuf,
    pub configs_dir: PathBuf,
    pub language: String,
    pub suites: Vec<Suite>,
    pub scenarios: Vec<String>,
    pub include_pending: bool,
}

/// Selects scenarios matching the requested `--suite` and `--scenario` filters.
pub fn select_scenarios(opts: &RunOptions) -> Result<Vec<&'static ScenarioDef>> {
    if !opts.scenarios.is_empty() {
        let mut out = Vec::with_capacity(opts.scenarios.len());
        for id in &opts.scenarios {
            let sc =
                find_scenario(id).ok_or_else(|| anyhow::anyhow!("unknown scenario ID '{id}'"))?;
            out.push(sc);
        }
        return Ok(out);
    }
    let all = all_scenarios();
    if opts.suites.is_empty() {
        return Ok(all.iter().collect());
    }
    Ok(all
        .iter()
        .filter(|s| opts.suites.contains(&s.suite))
        .collect())
}

/// Runs all selected scenarios and produces an [`EquivalenceReport`].
pub async fn run_suite(opts: &RunOptions) -> Result<EquivalenceReport> {
    let selected = select_scenarios(opts)?;
    let suite_start = Instant::now();
    let mut results = Vec::with_capacity(selected.len());

    for sc in selected {
        let pending_reason = sc.pending_reason();
        if pending_reason.is_some() && !opts.include_pending {
            results.push(ScenarioReport {
                id: sc.id.to_owned(),
                suite: sc.suite,
                title: sc.title.to_owned(),
                config_file: sc.config_file.to_owned(),
                status: ScenarioStatus::Skipped,
                pending_reason: pending_reason.map(str::to_owned),
                duration_ms: 0,
                diffs: Vec::new(),
                matched_quirks: Vec::new(),
                baseline_json: None,
                candidate_json: None,
                error: None,
            });
            continue;
        }

        let report = run_one_scenario(opts, sc).await;
        tracing::info!(
            scenario = sc.id,
            status = report.status.label(),
            diffs = report.diffs.len(),
            duration_ms = report.duration_ms,
            "scenario finished"
        );
        results.push(report);
    }

    Ok(EquivalenceReport {
        language: opts.language.clone(),
        runner_bin: opts.runner_bin.display().to_string(),
        collector_bin: opts.collector_bin.display().to_string(),
        configs_dir: opts.configs_dir.display().to_string(),
        total_duration_ms: suite_start.elapsed().as_millis() as u64,
        results,
    })
}

async fn run_one_scenario(opts: &RunOptions, sc: &ScenarioDef) -> ScenarioReport {
    let start = Instant::now();
    let config_path = opts.configs_dir.join(sc.config_file);
    if !config_path.is_file() {
        return runtime_error_report(
            sc,
            start,
            format!("missing scenario config file '{}'", config_path.display()),
        );
    }

    // 1. Baseline A (Reference OTel SDK) unless skipped for collector-only extensions.
    let baseline: Option<CapturedTelemetry> = if sc.skip_reference_baseline {
        None
    } else {
        match run_reference_mode(&opts.runner_bin, sc, &config_path).await {
            Ok(cap) => Some(cap),
            Err(err) => {
                return runtime_error_report(
                    sc,
                    start,
                    format!("Baseline A (reference mode) failed: {err:#}"),
                );
            }
        }
    };

    // 2. Candidate B (otlp-mmap SDK -> .otlp -> otlp-mmap-collector -> OTLP/OTAP Capture B).
    let candidate =
        match run_mmap_mode(&opts.runner_bin, &opts.collector_bin, sc, &config_path).await {
            Ok(cap) => cap,
            Err(err) => {
                return runtime_error_report(
                    sc,
                    start,
                    format!("Candidate B (mmap mode) failed: {err:#}"),
                );
            }
        };

    // 3. Semantic diff + normative assertions + per-SDK baseline quirk classification.
    let cmp =
        compare_scenario_with_language(sc, Some(&opts.language), baseline.as_ref(), &candidate);
    let (remaining_diffs, matched_quirks) = apply_baseline_quirks(&opts.language, sc.id, cmp.diffs);
    let baseline_json = cmp
        .normalized_baseline
        .as_ref()
        .and_then(|b| serde_json::to_string_pretty(b).ok());
    let candidate_json = serde_json::to_string_pretty(&cmp.normalized_candidate).ok();

    let pending_reason = sc.pending_reason();
    let status = classify_status(
        pending_reason.is_some(),
        remaining_diffs.is_empty(),
        !matched_quirks.is_empty(),
    );

    ScenarioReport {
        id: sc.id.to_owned(),
        suite: sc.suite,
        title: sc.title.to_owned(),
        config_file: sc.config_file.to_owned(),
        status,
        pending_reason: pending_reason.map(str::to_owned),
        duration_ms: start.elapsed().as_millis() as u64,
        diffs: remaining_diffs,
        matched_quirks,
        baseline_json,
        candidate_json,
        error: None,
    }
}

pub(crate) fn classify_status(
    is_pending: bool,
    remaining_diffs_empty: bool,
    has_matched_quirks: bool,
) -> ScenarioStatus {
    match (is_pending, remaining_diffs_empty, has_matched_quirks) {
        (false, true, false) => ScenarioStatus::Pass,
        (false, true, true) => ScenarioStatus::PassWithBaselineQuirk,
        (false, false, _) => ScenarioStatus::Fail,
        (true, true, _) => ScenarioStatus::PendingPass,
        (true, false, _) => ScenarioStatus::PendingFail,
    }
}

fn runtime_error_report(sc: &ScenarioDef, start: Instant, msg: String) -> ScenarioReport {
    let pending_reason = sc.pending_reason();
    let status = if pending_reason.is_some() {
        ScenarioStatus::PendingFail
    } else {
        ScenarioStatus::Fail
    };
    ScenarioReport {
        id: sc.id.to_owned(),
        suite: sc.suite,
        title: sc.title.to_owned(),
        config_file: sc.config_file.to_owned(),
        status,
        pending_reason: pending_reason.map(str::to_owned),
        duration_ms: start.elapsed().as_millis() as u64,
        diffs: vec![DiffItem {
            path: format!("runtime.{}", sc.id),
            category: DiffCategory::RuntimeError,
            baseline: "exit status 0".to_owned(),
            candidate: "execution error".to_owned(),
            note: msg.clone(),
        }],
        matched_quirks: Vec::new(),
        baseline_json: None,
        candidate_json: None,
        error: Some(msg),
    }
}

async fn run_reference_mode(
    runner_bin: &Path,
    sc: &ScenarioDef,
    config_path: &Path,
) -> Result<CapturedTelemetry> {
    let server = CaptureServer::start(CaptureProtocol::Otlp).await?;
    let endpoint = server.endpoint();

    let mut cmd = Command::new(runner_bin);
    cmd.arg("--mode")
        .arg("reference")
        .arg("--scenario")
        .arg(sc.id)
        .arg("--endpoint")
        .arg(&endpoint)
        .arg("--config")
        .arg(config_path)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for (k, v) in sc.extra_env {
        cmd.env(k, v);
    }

    let output = tokio::time::timeout(Duration::from_secs(30), cmd.output())
        .await
        .context("reference runner timed out after 30s")?
        .context("failed to spawn reference runner")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        bail!(
            "runner exited with {} (stdout: {}, stderr: {})",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }

    // Brief settle window for in-flight RPC responses.
    tokio::time::sleep(Duration::from_millis(50)).await;
    Ok(server.stop_and_drain().await)
}

async fn run_mmap_mode(
    runner_bin: &Path,
    collector_bin: &Path,
    sc: &ScenarioDef,
    config_path: &Path,
) -> Result<CapturedTelemetry> {
    let protocol = if sc.use_otap {
        CaptureProtocol::Otap
    } else {
        CaptureProtocol::Otlp
    };
    let server = CaptureServer::start(protocol).await?;
    let endpoint = server.endpoint();

    let tmp = tempdir().context("failed to create temporary mmap directory")?;
    let mmap_dir = tmp.path().to_path_buf();
    let mmap_file = mmap_dir.join(format!("{}.otlp", sc.id));

    // Start otlp-mmap-collector
    let mut coll_cmd = Command::new(collector_bin);
    coll_cmd
        .arg("--config")
        .arg(config_path)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
        .env("OTLP_MMAP_DIR", &mmap_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if sc.use_dir_mode {
        coll_cmd.env("OTLP_MMAP_FILE", "");
    } else {
        coll_cmd.env("OTLP_MMAP_FILE", &mmap_file);
    }
    for (k, v) in sc.extra_env {
        coll_cmd.env(k, v);
    }

    let mut collector = coll_cmd
        .spawn()
        .context("failed to spawn otlp-mmap-collector")?;

    // Give collector brief startup time and check it did not fail validation/startup immediately.
    tokio::time::sleep(Duration::from_millis(150)).await;
    if let Some(status) = collector
        .try_wait()
        .context("failed to check collector startup status")?
    {
        let out = collector.wait_with_output().await?;
        bail!(
            "otlp-mmap-collector exited prematurely ({}): {}",
            status,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }

    // Spawn language runner in mmap mode.
    let mut run_cmd = Command::new(runner_bin);
    run_cmd
        .arg("--mode")
        .arg("mmap")
        .arg("--scenario")
        .arg(sc.id)
        .arg("--mmap-file")
        .arg(&mmap_file)
        .arg("--mmap-dir")
        .arg(&mmap_dir)
        .arg("--config")
        .arg(config_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    for (k, v) in sc.extra_env {
        run_cmd.env(k, v);
    }

    let run_res = tokio::time::timeout(Duration::from_secs(30), run_cmd.output()).await;

    // Allow collector periodic metric reader (150ms) and trace/log batcher (100ms) to harvest
    // final writes before signaling graceful shutdown.
    tokio::time::sleep(Duration::from_millis(450)).await;

    // Gracefully terminate collector via SIGTERM so shutdown_drain_grace_ms runs cleanly.
    graceful_stop_collector(&mut collector).await;

    let output = run_res
        .context("mmap runner timed out after 30s")?
        .context("failed to execute mmap runner")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        bail!(
            "runner exited with {} (stdout: {}, stderr: {})",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }

    Ok(server.stop_and_drain().await)
}

async fn graceful_stop_collector(collector: &mut tokio::process::Child) {
    if let Some(pid) = collector.id() {
        #[cfg(unix)]
        {
            let _ = Command::new("kill")
                .arg("-TERM")
                .arg(pid.to_string())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        #[cfg(not(unix))]
        {
            let _ = collector.start_kill();
        }
    }

    if tokio::time::timeout(Duration::from_secs(5), collector.wait())
        .await
        .is_err()
    {
        let _ = collector.kill().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_classification_and_exit_gating() {
        assert_eq!(classify_status(false, true, false), ScenarioStatus::Pass);
        assert_eq!(
            classify_status(false, true, true),
            ScenarioStatus::PassWithBaselineQuirk
        );
        assert_eq!(classify_status(false, false, false), ScenarioStatus::Fail);
        // Any remaining diff (or normative violation) MUST keep status Fail even when quirks matched.
        assert_eq!(classify_status(false, false, true), ScenarioStatus::Fail);
        assert_eq!(
            classify_status(true, true, false),
            ScenarioStatus::PendingPass
        );
        assert_eq!(
            classify_status(true, false, false),
            ScenarioStatus::PendingFail
        );

        let report = EquivalenceReport {
            language: "go".to_owned(),
            runner_bin: "runner".to_owned(),
            collector_bin: "collector".to_owned(),
            configs_dir: "configs".to_owned(),
            total_duration_ms: 100,
            results: vec![
                ScenarioReport {
                    id: "A1".to_owned(),
                    suite: Suite::A,
                    title: "A1".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::Pass,
                    pending_reason: None,
                    duration_ms: 10,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
                ScenarioReport {
                    id: "C1".to_owned(),
                    suite: Suite::C,
                    title: "C1".to_owned(),
                    config_file: "default_otlp.yaml".to_owned(),
                    status: ScenarioStatus::PassWithBaselineQuirk,
                    pending_reason: None,
                    duration_ms: 15,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
                ScenarioReport {
                    id: "B5".to_owned(),
                    suite: Suite::B,
                    title: "B5".to_owned(),
                    config_file: "B5_span_limits.yaml".to_owned(),
                    status: ScenarioStatus::PendingFail,
                    pending_reason: Some("P1-utf8".to_owned()),
                    duration_ms: 20,
                    diffs: vec![],
                    matched_quirks: vec![],
                    baseline_json: None,
                    candidate_json: None,
                    error: None,
                },
            ],
        };
        assert_eq!(report.passed(), 1);
        assert_eq!(report.passed_with_quirk(), 1);
        assert!(report.is_success(false));
        assert!(!report.is_success(true));
    }
}
