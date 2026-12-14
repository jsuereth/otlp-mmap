#![deny(unsafe_code)]

use anyhow::{Context, Result};
use clap::Parser;
use otlp_mmap_csi_driver::{
    CsiDriver, DEFAULT_DRIVER_NAME, DEFAULT_MAX_SIZE_BYTES, DEFAULT_SIZE_BYTES, DriverConfig,
    IdentityServer, LinuxMounter, NodeServer,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Parser)]
#[command(
    name = "otlp-mmap-csi-driver",
    about = "Standard Kubernetes CSI v1 Ephemeral Node Driver for isolated per-pod OTLP-MMAP tmpfs mounts"
)]
struct Args {
    /// CSI Unix domain socket endpoint (e.g. `unix:///csi/csi.sock`).
    #[arg(long, env = "CSI_ENDPOINT", default_value = "unix:///csi/csi.sock")]
    endpoint: String,

    /// CSI driver name registered with Kubernetes (`CSIDriver.metadata.name`).
    #[arg(long, env = "CSI_DRIVER_NAME", default_value = DEFAULT_DRIVER_NAME)]
    driver_name: String,

    /// Kubernetes node name (populated from Downward API `spec.nodeName`).
    #[arg(long, env = "KUBE_NODE_NAME", default_value = "local-node")]
    node_id: String,

    /// Node-local root directory where per-pod tmpfs subdirectories are mounted.
    #[arg(long, env = "OTLP_MMAP_PODS_ROOT", default_value = "/otlp/pods")]
    pods_root: PathBuf,

    /// Default per-pod tmpfs size in bytes when `sizeLimit` is omitted in `volumeAttributes`.
    #[arg(long, env = "OTLP_MMAP_DEFAULT_SIZE_BYTES", default_value_t = DEFAULT_SIZE_BYTES)]
    default_size_bytes: u64,

    /// Maximum allowed per-pod tmpfs size in bytes (prevents tmpfs OOM abuse).
    #[arg(long, env = "OTLP_MMAP_MAX_SIZE_BYTES", default_value_t = DEFAULT_MAX_SIZE_BYTES)]
    max_size_bytes: u64,

    /// Default non-root UID owning per-pod tmpfs mounts when `uid` is omitted.
    #[arg(long, env = "OTLP_MMAP_DEFAULT_UID", default_value_t = 10001)]
    default_uid: u32,

    /// Shared GID granted RW access (`0770`) so `otlp-mmap-collector` can read/drain pod files.
    #[arg(long, env = "OTLP_MMAP_COLLECTOR_GID", default_value_t = 10001)]
    collector_gid: u32,

    /// Maximum ephemeral volumes advertised per node.
    #[arg(long, env = "OTLP_MMAP_MAX_VOLUMES_PER_NODE", default_value_t = 128)]
    max_volumes_per_node: i64,

    /// Grace delay (ms) during `NodeUnpublishVolume` so collector finishes final drain.
    #[arg(long, env = "OTLP_MMAP_UNPUBLISH_DRAIN_MS", default_value_t = 250)]
    unpublish_drain_ms: u64,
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
    let cfg = DriverConfig {
        driver_name: args.driver_name,
        vendor_version: env!("CARGO_PKG_VERSION").to_owned(),
        node_id: args.node_id,
        pods_root: args.pods_root,
        default_size_bytes: args.default_size_bytes,
        max_size_bytes: args.max_size_bytes,
        default_uid: args.default_uid,
        collector_gid: args.collector_gid,
        max_volumes_per_node: args.max_volumes_per_node,
        unpublish_drain_delay: Duration::from_millis(args.unpublish_drain_ms),
    };

    tracing::info!(
        driver = %cfg.driver_name,
        node_id = %cfg.node_id,
        pods_root = %cfg.pods_root.display(),
        endpoint = %args.endpoint,
        "starting otlp-mmap-csi-driver"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::FileTypeExt;
        use tokio::net::UnixListener;
        use tokio_stream::wrappers::UnixListenerStream;

        let sock_path = args
            .endpoint
            .strip_prefix("unix://")
            .unwrap_or(&args.endpoint);
        let sock_path = PathBuf::from(sock_path);
        if let Some(parent) = sock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create socket dir {}", parent.display()))?;
        }
        if let Ok(meta) = std::fs::symlink_metadata(&sock_path)
            && meta.file_type().is_socket()
        {
            let _ = std::fs::remove_file(&sock_path);
        }

        let uds = UnixListener::bind(&sock_path)
            .with_context(|| format!("failed to bind CSI socket {}", sock_path.display()))?;
        let incoming = UnixListenerStream::new(uds);

        let driver = CsiDriver::new(cfg, Arc::new(LinuxMounter));
        tonic::transport::Server::builder()
            .add_service(IdentityServer(driver.clone()))
            .add_service(NodeServer(driver))
            .serve_with_incoming_shutdown(incoming, async {
                let ctrl_c = tokio::signal::ctrl_c();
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
                tracing::info!("otlp-mmap-csi-driver shutting down");
            })
            .await?;
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let _ = cfg;
        anyhow::bail!("otlp-mmap-csi-driver only runs on Unix/Linux Kubernetes nodes")
    }
}
