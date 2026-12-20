use super::Options;
use super::resource::{DEFAULT_SCHEMA_URL, DEFAULT_SERVICE_NAME, sdk_resource};
use crate::scenarios::{Descriptor, run_scenario};
use anyhow::{Context, Result, bail};
use opentelemetry::KeyValue;
use otlp_mmap_sdk::SizingPreset;
use otlp_mmap_sdk::otel::{EntityRefConfig, OtlpMmapProvider};
use std::path::PathBuf;
use std::time::Duration;

/// Executes a scenario against `otlp-mmap-sdk`'s official OpenTelemetry trait
/// implementation (`OtlpMmapProvider`).
pub fn run_mmap(desc: Descriptor, opts: &Options) -> Result<()> {
    if desc.id == "H2" {
        return run_mmap_multifile_h2(desc, opts);
    }

    let mmap_file = opts
        .mmap_file
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--mmap-file is required in mmap mode"))?;
    if let Some(parent) = mmap_file.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create parent dir '{}'", parent.display()))?;
    }

    let (schema_url, res_attrs) = sdk_resource(desc.id);
    let mut builder = OtlpMmapProvider::builder()
        .with_preset(SizingPreset::Standard8MiB)
        .with_resource_attributes(res_attrs)
        // Deterministic async collection strictly on flush()/shutdown().
        .with_observable_interval(Duration::ZERO);

    if let Some(url) = schema_url {
        builder = builder.with_resource_schema_url(url);
    }
    if desc.id == "A4" {
        builder = builder.with_entity_ref(EntityRefConfig {
            schema_url: DEFAULT_SCHEMA_URL.to_owned(),
            entity_type: "service".to_owned(),
            id_keys: vec!["service.name".to_owned()],
            description_keys: vec!["service.version".to_owned()],
        });
    }

    let provider = builder.build(mmap_file).with_context(|| {
        format!(
            "failed to create OtlpMmapProvider '{}'",
            mmap_file.display()
        )
    })?;

    let flush_sleep = Duration::from_millis(350);
    let flush = || -> Result<()> {
        provider.flush();
        std::thread::sleep(flush_sleep);
        Ok(())
    };

    let tp = provider.tracer_provider();
    let mp = provider.meter_provider();
    let lp = provider.logger_provider();

    let run_res = run_scenario(desc, &tp, &mp, &lp, &flush);
    provider.shutdown();
    run_res
}

fn run_mmap_multifile_h2(desc: Descriptor, opts: &Options) -> Result<()> {
    let dir: PathBuf = if let Some(d) = &opts.mmap_dir {
        d.clone()
    } else if let Some(f) = &opts.mmap_file {
        f.parent()
            .ok_or_else(|| anyhow::anyhow!("invalid --mmap-file"))?
            .to_path_buf()
    } else {
        bail!("--mmap-dir (or --mmap-file) is required for scenario H2");
    };
    std::fs::create_dir_all(&dir)?;

    let files = [
        ("audit-app.otlp", "audit-svc"),
        ("app.otlp", DEFAULT_SERVICE_NAME),
    ];

    for (filename, svc_name) in files {
        let path = dir.join(filename);
        let provider = OtlpMmapProvider::builder()
            .with_preset(SizingPreset::Standard8MiB)
            .with_resource_attribute(KeyValue::new("service.name", svc_name))
            .with_observable_interval(Duration::ZERO)
            .build(&path)
            .with_context(|| format!("failed to create H2 provider '{}'", path.display()))?;

        let flush = || -> Result<()> {
            provider.flush();
            Ok(())
        };

        let tp = provider.tracer_provider();
        let mp = provider.meter_provider();
        let lp = provider.logger_provider();

        let res = run_scenario(desc, &tp, &mp, &lp, &flush);
        provider.shutdown();
        res.with_context(|| format!("H2 workload failed for {filename}"))?;
    }
    Ok(())
}
