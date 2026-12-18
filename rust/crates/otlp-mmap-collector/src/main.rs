#![deny(unsafe_code)]

use anyhow::Result;
use clap::Parser;
use otlp_mmap_collector::{
    CollectorConfig, DEFAULT_PER_FILE_EXPORT_QUEUE_CAP, ExportBackpressure, ExportProtocol,
    FilePriorityScope, IpcCompression, OtlpCompression, PrioritySignals, run_collector,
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

    /// Also scan immediate depth-1 subdirectories of `--dir` (non-symlink) for per-pod isolation.
    #[arg(long, env = "OTLP_MMAP_WATCH_SUBDIRS", default_value_t = false)]
    watch_subdirs: bool,

    /// Maximum active `.otlp` files accepted per subdirectory when `--watch-subdirs` is enabled.
    #[arg(long, env = "OTLP_MMAP_MAX_FILES_PER_SUBDIR", default_value_t = 4)]
    max_files_per_subdir: usize,

    /// Number of concurrent async downstream export worker tasks (1..=16).
    #[arg(long, env = "OTLP_MMAP_EXPORT_CONCURRENCY", default_value_t = 1)]
    export_concurrency: usize,

    /// Number of independent downstream HTTP/2 / OTAP connections (`0` = match `--export-concurrency`).
    #[arg(long, env = "OTLP_MMAP_EXPORT_CONNECTIONS", default_value_t = 0)]
    export_connections: usize,

    /// Per-file export queue backpressure policy (`drop` or `block`, ADR-010).
    #[arg(
        long,
        env = "OTLP_MMAP_EXPORT_BACKPRESSURE",
        value_enum,
        default_value_t = ExportBackpressure::Drop
    )]
    export_backpressure: ExportBackpressure,

    /// Per-file bounded export queue depth (default `64`).
    #[arg(
        long,
        env = "OTLP_MMAP_PER_FILE_EXPORT_QUEUE_CAP",
        default_value_t = DEFAULT_PER_FILE_EXPORT_QUEUE_CAP
    )]
    per_file_export_queue_cap: usize,

    /// Optional comma-separated signals (`metrics,traces,logs`) prioritized within a single file's queue
    /// (default empty = no hard-coded signal hierarchy, ADR-010).
    #[arg(long, env = "OTLP_MMAP_PRIORITY_SIGNALS", default_value = "")]
    priority_signals: String,

    /// Scope for multi-file `HAS_FILE_PRIORITY` scheduling (`pod` default or `global`, ADR-010).
    #[arg(
        long,
        env = "OTLP_MMAP_FILE_PRIORITY_SCOPE",
        value_enum,
        default_value_t = FilePriorityScope::Pod
    )]
    file_priority_scope: FilePriorityScope,

    /// Enable the POSIX `SIGBUS` quarantine guard against concurrent `ftruncate()` attacks (`R-04`).
    #[arg(long, env = "OTLP_MMAP_SIGBUS_GUARD", default_value_t = true, action = clap::ArgAction::Set)]
    sigbus_guard: bool,

    /// Grace window (ms) after SIGTERM/SIGINT to keep actively draining `.otlp` files before
    /// final flush (`0` = immediate shutdown; exits early once all watched files close cleanly).
    #[arg(long, env = "OTLP_MMAP_SHUTDOWN_DRAIN_GRACE_MS", default_value_t = 0)]
    shutdown_drain_grace_ms: u64,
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
        watch_subdirs: args.watch_subdirs,
        max_files_per_subdir: args.max_files_per_subdir.max(1),
        export_concurrency: args.export_concurrency.clamp(1, 16),
        export_connections: args.export_connections,
        per_file_export_queue_cap: args.per_file_export_queue_cap.max(1),
        export_backpressure: args.export_backpressure,
        priority_signals: PrioritySignals::parse_csv(&args.priority_signals),
        file_priority_scope: args.file_priority_scope,
        enable_sigbus_guard: args.sigbus_guard,
        shutdown_drain_grace: Duration::from_millis(args.shutdown_drain_grace_ms),
        ..CollectorConfig::default()
    };

    tracing::info!(
        file = ?cfg.mmap_file,
        dir = ?cfg.mmap_dir,
        watch_subdirs = cfg.watch_subdirs,
        max_files_per_subdir = cfg.max_files_per_subdir,
        export_concurrency = cfg.export_concurrency,
        export_connections = cfg.effective_export_connections(),
        per_file_export_queue_cap = cfg.per_file_export_queue_cap,
        export_backpressure = %cfg.export_backpressure,
        priority_signals = %cfg.priority_signals,
        file_priority_scope = %cfg.file_priority_scope,
        sigbus_guard = cfg.enable_sigbus_guard,
        endpoint = %cfg.otlp_endpoint,
        protocol = %cfg.export_protocol,
        otlp_compression = %cfg.otlp_compression,
        otap_ipc_compression = %cfg.otap_ipc_compression,
        otap_grpc_compression = %cfg.otap_grpc_compression,
        flush_ms = cfg.flush_interval.as_millis(),
        metric_ms = cfg.metric_interval.as_millis(),
        shutdown_drain_grace_ms = cfg.shutdown_drain_grace.as_millis(),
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
