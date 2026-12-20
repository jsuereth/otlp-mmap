#![deny(unsafe_code)]

//! OpenTelemetry SDK Differential Equivalence Runner (Rust).
//!
//! Executes all 45 canonical scenarios (`A1`–`H2`) in either:
//! - `--mode reference`: Official `opentelemetry_sdk` + `opentelemetry-otlp` (gRPC)
//! - `--mode mmap`: `otlp-mmap-sdk` implementing official `opentelemetry::*` traits

mod config;
mod harness;
mod scenarios;

use anyhow::{Result, bail};
use clap::Parser;
use harness::Options;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "rust-equivalence-runner",
    about = "OpenTelemetry Rust SDK vs. OTLP-MMAP differential equivalence runner (A1-H2)"
)]
struct Cli {
    /// Execution mode: reference or mmap.
    #[arg(long, default_value = "")]
    mode: String,

    /// Canonical scenario ID (e.g. A1, B3, C5, D2, E3, F1_trace_based, G3, H2).
    #[arg(long, default_value = "")]
    scenario: String,

    /// OTLP/gRPC endpoint URL for --mode reference.
    #[arg(long)]
    endpoint: Option<String>,

    /// Target .otlp shared-memory file path for --mode mmap.
    #[arg(long = "mmap-file")]
    mmap_file: Option<PathBuf>,

    /// Target directory for multi-file scenarios (H2) in --mode mmap.
    #[arg(long = "mmap-dir")]
    mmap_dir: Option<PathBuf>,

    /// Path to shared OTel 1.0 declarative YAML config.
    #[arg(long)]
    config: Option<PathBuf>,

    /// List all supported scenario IDs and exit.
    #[arg(long)]
    list: bool,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if cli.list {
        for d in scenarios::all() {
            println!("{}\t[{}]\t{}", d.id, d.suite, d.title);
        }
        return Ok(());
    }

    if cli.scenario.trim().is_empty() {
        bail!("--scenario is required (use --list to inspect available scenarios)");
    }
    let desc = scenarios::resolve(&cli.scenario)?;

    let opts = Options {
        endpoint: cli.endpoint,
        mmap_file: cli.mmap_file,
        mmap_dir: cli.mmap_dir,
        config_path: cli.config,
    };

    let mode = cli.mode.trim().to_ascii_lowercase();
    match mode.as_str() {
        "reference" => {
            tokio::task::spawn_blocking(move || harness::reference::run_reference(desc, &opts))
                .await??
        }
        "mmap" => {
            tokio::task::spawn_blocking(move || harness::mmap::run_mmap(desc, &opts)).await??
        }
        other => bail!("invalid --mode '{other}' (expected 'reference' or 'mmap')"),
    }

    Ok(())
}
