#![forbid(unsafe_code)]

use anyhow::{Context, Result, bail};
use clap::Parser;
use otlp_config_gen::{UpstreamVersion, generate_rust_schema_with_extensions};
use std::fs;
use std::path::{Path, PathBuf};

/// Generates deterministic Rust Serde types for OpenTelemetry Declarative Configuration
/// from the vendored upstream JSON Schema plus `otlp-mmap` JSON Schema extensions.
#[derive(Debug, Parser)]
#[command(name = "otlp-config-gen", version, about)]
struct Cli {
    /// Path to the vendored upstream JSON Schema file.
    #[arg(long)]
    schema: Option<PathBuf>,

    /// Path to the `otlp-mmap` extension JSON Schema file.
    #[arg(long)]
    extensions: Option<PathBuf>,

    /// Path to the vendored `UPSTREAM_VERSION` metadata file.
    #[arg(long)]
    version_file: Option<PathBuf>,

    /// Path to the target Rust file to generate or verify.
    #[arg(long)]
    output: Option<PathBuf>,

    /// Verify that the existing output file is byte-for-byte identical to the generated output
    /// without modifying any files. Exits non-zero on drift.
    #[arg(long)]
    check: bool,
}

fn default_repo_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is `<repo>/rust/crates/otlp-config-gen`
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let root = default_repo_root();

    let schema_path = cli.schema.unwrap_or_else(|| {
        root.join("spec/upstream/opentelemetry-configuration/opentelemetry_configuration.json")
    });
    let extensions_path = cli
        .extensions
        .unwrap_or_else(|| root.join("spec/otlp-mmap-configuration.json"));
    let version_path = cli
        .version_file
        .unwrap_or_else(|| root.join("spec/upstream/opentelemetry-configuration/UPSTREAM_VERSION"));
    let output_path = cli.output.unwrap_or_else(|| {
        root.join("rust/crates/otlp-mmap-collector/src/config/generated_schema.rs")
    });

    let schema_json = fs::read_to_string(&schema_path)
        .with_context(|| format!("failed to read schema '{}'", schema_path.display()))?;
    let extensions_json = fs::read_to_string(&extensions_path).with_context(|| {
        format!(
            "failed to read extension schema '{}'",
            extensions_path.display()
        )
    })?;
    let version_raw = fs::read_to_string(&version_path)
        .with_context(|| format!("failed to read version file '{}'", version_path.display()))?;
    let upstream = UpstreamVersion::parse(&version_raw)
        .with_context(|| format!("invalid version metadata in '{}'", version_path.display()))?;

    let generated =
        generate_rust_schema_with_extensions(&schema_json, Some(&extensions_json), &upstream)?;

    if cli.check {
        let existing = fs::read_to_string(&output_path).with_context(|| {
            format!(
                "failed to read generated schema '{}' for drift check",
                output_path.display()
            )
        })?;
        if existing != generated {
            bail!(
                "schema drift detected: '{}' does not match '{}' + '{}' ({}).\n\
                 Regenerate with: cargo run --manifest-path rust/Cargo.toml --locked -p otlp-config-gen",
                output_path.display(),
                schema_path.display(),
                extensions_path.display(),
                upstream.tag
            );
        }
        println!(
            "OK: {} is in sync with {} + {} ({})",
            output_path.display(),
            schema_path.display(),
            extensions_path.display(),
            upstream.tag
        );
        return Ok(());
    }

    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&output_path, &generated)
        .with_context(|| format!("failed to write '{}'", output_path.display()))?;
    println!(
        "Generated {} ({} bytes) from {} + {} ({})",
        output_path.display(),
        generated.len(),
        schema_path.display(),
        extensions_path.display(),
        upstream.tag
    );
    Ok(())
}
