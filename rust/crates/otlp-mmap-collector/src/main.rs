#![deny(unsafe_code)]

use anyhow::Result;
use clap::Parser;
use otlp_mmap_collector::{
    AuthProvider, DEFAULT_CONFIG_YAML, load_config_from_path, load_default_config, run_collector,
    transport::validate_exporter_transport,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Parser)]
#[command(
    name = "otlp-mmap-collector",
    about = "OTLP-MMAP v2 shared-memory telemetry collector configured via OpenTelemetry Declarative Configuration (file_format: \"1.0\")"
)]
struct Args {
    /// Path to an OpenTelemetry Declarative Configuration YAML file (`OTEL_CONFIG_FILE`).
    /// When omitted, loads the embedded default configuration (which substitutes OTLP_MMAP_* and
    /// OTEL_EXPORTER_OTLP_* environment variables).
    #[arg(short = 'c', long = "config", env = "OTEL_CONFIG_FILE")]
    config: Option<PathBuf>,

    /// Parse and validate the resolved configuration, print a redacted summary, and exit.
    #[arg(long = "validate-config", default_value_t = false)]
    validate_config: bool,

    /// Print the embedded default OpenTelemetry Declarative Configuration YAML and exit.
    #[arg(long = "print-default-config", default_value_t = false)]
    print_default_config: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    if args.print_default_config {
        print!("{DEFAULT_CONFIG_YAML}");
        return Ok(());
    }

    let cfg = match args.config.as_deref() {
        Some(path) => load_config_from_path(path)?,
        None => load_default_config()?,
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                tracing_subscriber::EnvFilter::new(cfg.log_level.as_deref().unwrap_or("info"))
            }),
        )
        .init();

    let m_exp = cfg.effective_metrics_exporter();
    let t_exp = cfg.effective_traces_exporter();
    let l_exp = cfg.effective_logs_exporter();

    if args.validate_config {
        validate_exporter_transport(
            &m_exp.endpoint,
            &m_exp.tls,
            &m_exp.headers,
            &m_exp.protocol.to_string(),
        )?;
        if let Some(ref auth) = m_exp.auth {
            AuthProvider::validate_offline(auth)?;
        }
        validate_exporter_transport(
            &t_exp.endpoint,
            &t_exp.tls,
            &t_exp.headers,
            &t_exp.protocol.to_string(),
        )?;
        if let Some(ref auth) = t_exp.auth {
            AuthProvider::validate_offline(auth)?;
        }
        validate_exporter_transport(
            &l_exp.endpoint,
            &l_exp.tls,
            &l_exp.headers,
            &l_exp.protocol.to_string(),
        )?;
        if let Some(ref auth) = l_exp.auth {
            AuthProvider::validate_offline(auth)?;
        }

        let fmt_auth = |a: &Option<otlp_mmap_collector::ExporterAuthConfig>| -> String {
            a.as_ref()
                .map_or_else(|| "none".to_owned(), ToString::to_string)
        };

        println!("Configuration valid.");
        println!(
            "  source: {}",
            args.config
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "<embedded default_config.yaml>".to_owned())
        );
        println!("  disabled: {}", cfg.disabled);
        println!(
            "  log_level: {}",
            cfg.log_level.as_deref().unwrap_or("info")
        );
        println!("  file: {:?}", cfg.mmap_file);
        println!("  dir: {:?}", cfg.mmap_dir);
        println!(
            "  watch_subdirs: {} (max_files_per_subdir: {}, max_active_files: {})",
            cfg.watch_subdirs, cfg.max_files_per_subdir, cfg.max_active_files
        );
        println!("  sigbus_guard: {}", cfg.enable_sigbus_guard);
        println!(
            "  shutdown_drain_grace_ms: {}",
            cfg.shutdown_drain_grace.as_millis()
        );
        println!(
            "  admin: health_addr={:?}, metrics_addr={:?}, liveness_timeout_ms={}",
            cfg.health_addr,
            cfg.metrics_addr,
            cfg.liveness_timeout.as_millis()
        );
        println!(
            "  metrics_exporter: {} -> {} (tls: {}, mtls: {}, headers: {}, auth: {}, interval_ms: {}, views: {})",
            m_exp.protocol,
            m_exp.endpoint,
            m_exp.tls.uses_tls(&m_exp.endpoint),
            m_exp.tls.is_mtls(),
            m_exp.headers,
            fmt_auth(&m_exp.auth),
            cfg.metric_interval.as_millis(),
            cfg.views.views.len()
        );
        println!(
            "  traces_exporter:  {} -> {} (tls: {}, mtls: {}, headers: {}, auth: {}, flush_ms: {})",
            t_exp.protocol,
            t_exp.endpoint,
            t_exp.tls.uses_tls(&t_exp.endpoint),
            t_exp.tls.is_mtls(),
            t_exp.headers,
            fmt_auth(&t_exp.auth),
            cfg.effective_trace_flush_interval().as_millis()
        );
        println!(
            "  logs_exporter:    {} -> {} (tls: {}, mtls: {}, headers: {}, auth: {}, flush_ms: {}, logger_rules: {})",
            l_exp.protocol,
            l_exp.endpoint,
            l_exp.tls.uses_tls(&l_exp.endpoint),
            l_exp.tls.is_mtls(),
            l_exp.headers,
            fmt_auth(&l_exp.auth),
            cfg.effective_log_flush_interval().as_millis(),
            cfg.logger_configurator.rules.len()
        );
        println!(
            "  policies: {} (default: {}, rules: {})",
            cfg.policy_engine.policies.len(),
            cfg.policy_engine.default_policy_name,
            cfg.policy_engine.rules.len()
        );
        return Ok(());
    }

    let fmt_auth = |a: &Option<otlp_mmap_collector::ExporterAuthConfig>| -> String {
        a.as_ref()
            .map_or_else(|| "none".to_owned(), ToString::to_string)
    };

    tracing::info!(
        config = ?args.config,
        disabled = cfg.disabled,
        file = ?cfg.mmap_file,
        dir = ?cfg.mmap_dir,
        watch_subdirs = cfg.watch_subdirs,
        max_files_per_subdir = cfg.max_files_per_subdir,
        export_concurrency = cfg.export_concurrency,
        export_connections = cfg.effective_export_connections(),
        file_priority_scope = %cfg.file_priority_scope,
        sigbus_guard = cfg.enable_sigbus_guard,
        health_addr = ?cfg.health_addr,
        metrics_addr = ?cfg.metrics_addr,
        metrics_endpoint = %m_exp.endpoint,
        metrics_protocol = %m_exp.protocol,
        metrics_tls = m_exp.tls.uses_tls(&m_exp.endpoint),
        metrics_mtls = m_exp.tls.is_mtls(),
        metrics_headers = %m_exp.headers,
        metrics_auth = %fmt_auth(&m_exp.auth),
        traces_endpoint = %t_exp.endpoint,
        traces_protocol = %t_exp.protocol,
        traces_tls = t_exp.tls.uses_tls(&t_exp.endpoint),
        traces_mtls = t_exp.tls.is_mtls(),
        traces_auth = %fmt_auth(&t_exp.auth),
        logs_endpoint = %l_exp.endpoint,
        logs_protocol = %l_exp.protocol,
        logs_tls = l_exp.tls.uses_tls(&l_exp.endpoint),
        logs_mtls = l_exp.tls.is_mtls(),
        logs_auth = %fmt_auth(&l_exp.auth),
        metric_ms = cfg.metric_interval.as_millis(),
        shutdown_drain_grace_ms = cfg.shutdown_drain_grace.as_millis(),
        trace_flush_ms = cfg.effective_trace_flush_interval().as_millis(),
        log_flush_ms = cfg.effective_log_flush_interval().as_millis(),
        views = cfg.views.views.len(),
        policies = cfg.policy_engine.policies.len(),
        policy_rules = cfg.policy_engine.rules.len(),
        "starting otlp-mmap-collector"
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let sig_shutdown = Arc::clone(&shutdown);
    let grace_ms = cfg.shutdown_drain_grace.as_millis();
    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        {
            if let Ok(mut sigterm) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! {
                    _ = ctrl_c => {},
                    _ = sigterm.recv() => {},
                }
            } else {
                let _ = ctrl_c.await;
            }
        }
        #[cfg(not(unix))]
        {
            let _ = ctrl_c.await;
        }
        if grace_ms > 0 {
            tracing::info!(
                grace_ms,
                "shutdown signal received, draining during grace window before final flush"
            );
        } else {
            tracing::info!("shutdown signal received, performing final drain and flush");
        }
        sig_shutdown.store(true, Ordering::Release);
    });

    run_collector(cfg, shutdown).await
}
