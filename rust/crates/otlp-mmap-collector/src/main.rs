#![deny(unsafe_code)]

use anyhow::Result;
use clap::Parser;
use otlp_mmap_collector::{
    CollectorConfig, ExportProtocol, IpcCompression, OtlpCompression, run_collector,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Debug, Parser)]
#[command(
    name = "otlp-mmap-collector",
    about = "OTLP-MMAP v2 shared-memory telemetry collector with OTLP/gRPC and OTAP/Arrow export"
)]
struct Args {
    /// Single mmap file to watch (mutually exclusive with --dir / OTLP_MMAP_DIR).
    #[arg(long, env = "OTLP_MMAP_FILE")]
    file: Option<PathBuf>,

    /// Directory to watch for *.otlp files (supports multi-language & file rotation).
    #[arg(long, env = "OTLP_MMAP_DIR")]
    dir: Option<PathBuf>,

    /// Downstream OTLP/gRPC or OTAP collector endpoint.
    #[arg(
        long,
        env = "OTEL_EXPORTER_OTLP_ENDPOINT",
        default_value = "http://127.0.0.1:4317"
    )]
    endpoint: String,

    /// Downstream wire export protocol (`otlp` or `otap`).
    #[arg(
        long,
        env = "OTLP_MMAP_EXPORT_PROTOCOL",
        value_enum,
        default_value_t = ExportProtocol::Otlp
    )]
    export_protocol: ExportProtocol,

    /// Wire-level gRPC compression used when `--export-protocol otlp` is selected.
    #[arg(
        long,
        env = "OTEL_EXPORTER_OTLP_COMPRESSION",
        value_enum,
        default_value_t = OtlpCompression::None
    )]
    otlp_compression: OtlpCompression,

    /// Arrow IPC payload compression used when `--export-protocol otap` is selected.
    #[arg(
        long,
        env = "OTLP_MMAP_OTAP_IPC_COMPRESSION",
        value_enum,
        default_value_t = IpcCompression::Zstd
    )]
    otap_ipc_compression: IpcCompression,

    /// Wire-level gRPC stream compression used when `--export-protocol otap` is selected.
    #[arg(
        long,
        env = "OTLP_MMAP_OTAP_GRPC_COMPRESSION",
        value_enum,
        default_value_t = OtlpCompression::Zstd
    )]
    otap_grpc_compression: OtlpCompression,

    /// Trace and log flush interval in milliseconds.
    #[arg(long, env = "OTLP_MMAP_FLUSH_INTERVAL_MS", default_value_t = 1000)]
    flush_interval_ms: u64,

    /// Metric export interval in milliseconds.
    #[arg(long, env = "OTLP_MMAP_METRIC_INTERVAL_MS", default_value_t = 1000)]
    metric_interval_ms: u64,

    /// Maximum gRPC export retry attempts.
    #[arg(long, env = "OTLP_MMAP_MAX_RETRIES", default_value_t = 3)]
    max_retries: usize,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let (mmap_file, mmap_dir) = match (args.file, args.dir) {
        (Some(f), None) => (Some(f), None),
        (None, Some(d)) => (None, Some(d)),
        (Some(f), Some(_)) => (Some(f), None),
        (None, None) => (None, Some(PathBuf::from("/otlp/export"))),
    };

    let cfg = CollectorConfig {
        mmap_file,
        mmap_dir,
        otlp_endpoint: args.endpoint,
        export_protocol: args.export_protocol,
        otlp_compression: args.otlp_compression,
        otap_ipc_compression: args.otap_ipc_compression,
        otap_grpc_compression: args.otap_grpc_compression,
        flush_interval: Duration::from_millis(args.flush_interval_ms.max(10)),
        metric_interval: Duration::from_millis(args.metric_interval_ms.max(10)),
        max_retries: args.max_retries,
        ..CollectorConfig::default()
    };

    tracing::info!(
        file = ?cfg.mmap_file,
        dir = ?cfg.mmap_dir,
        endpoint = %cfg.otlp_endpoint,
        protocol = %cfg.export_protocol,
        otlp_compression = %cfg.otlp_compression,
        otap_ipc_compression = %cfg.otap_ipc_compression,
        otap_grpc_compression = %cfg.otap_grpc_compression,
        flush_ms = cfg.flush_interval.as_millis(),
        metric_ms = cfg.metric_interval.as_millis(),
        "starting otlp-mmap-collector"
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    let sig_shutdown = Arc::clone(&shutdown);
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
        tracing::info!("shutdown signal received, performing final drain and flush");
        sig_shutdown.store(true, Ordering::Release);
    });

    run_collector(cfg, shutdown).await
}
