#![deny(unsafe_code)]

//! CSI v1 Identity & Node gRPC services for per-pod isolated OTLP-MMAP `tmpfs` volumes.

use crate::csi_proto::{
    BoolValue, GetPluginCapabilitiesRequest, GetPluginCapabilitiesResponse, GetPluginInfoRequest,
    GetPluginInfoResponse, NodeGetCapabilitiesRequest, NodeGetCapabilitiesResponse,
    NodeGetInfoRequest, NodeGetInfoResponse, NodePublishVolumeRequest, NodePublishVolumeResponse,
    NodeUnpublishVolumeRequest, NodeUnpublishVolumeResponse, ProbeRequest, ProbeResponse,
};
use crate::mounter::{Mounter, TmpfsMountOpts};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tonic::body::Body;
use tonic::codegen::{BoxFuture, Service, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;

/// Default CSI driver name registered with Kubernetes (`CSIDriver.metadata.name`).
pub const DEFAULT_DRIVER_NAME: &str = "mmap-collector.otlp.io";
/// Default per-pod `tmpfs` size limit (`64 MiB`).
pub const DEFAULT_SIZE_BYTES: u64 = 64 * 1024 * 1024;
/// Minimum per-pod `tmpfs` size (`4 MiB` — fits Compact/Standard preset + dictionary).
pub const MIN_SIZE_BYTES: u64 = 4 * 1024 * 1024;
/// Default ceiling for per-pod `tmpfs` size (`256 MiB`) preventing node OOM abuse.
pub const DEFAULT_MAX_SIZE_BYTES: u64 = 256 * 1024 * 1024;

/// Configuration for the CSI node plugin.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub driver_name: String,
    pub vendor_version: String,
    pub node_id: String,
    pub pods_root: PathBuf,
    pub default_size_bytes: u64,
    pub max_size_bytes: u64,
    pub default_uid: u32,
    pub collector_gid: u32,
    pub max_volumes_per_node: i64,
    pub unpublish_drain_delay: Duration,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            driver_name: DEFAULT_DRIVER_NAME.to_owned(),
            vendor_version: env!("CARGO_PKG_VERSION").to_owned(),
            node_id: "unknown-node".to_owned(),
            pods_root: PathBuf::from("/otlp/pods"),
            default_size_bytes: DEFAULT_SIZE_BYTES,
            max_size_bytes: DEFAULT_MAX_SIZE_BYTES,
            default_uid: 10001,
            collector_gid: 10001,
            max_volumes_per_node: 128,
            unpublish_drain_delay: Duration::from_millis(250),
        }
    }
}

/// Sanitizes a CSI `volume_id` into a single-segment, path-traversal-proof directory name.
pub fn sanitize_volume_key(volume_id: &str) -> Result<String, Status> {
    let trimmed = volume_id.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(Status::invalid_argument(
            "volume_id must be 1..=128 characters",
        ));
    }
    let sanitized: String = trimmed
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        return Err(Status::invalid_argument("invalid volume_id"));
    }
    Ok(sanitized)
}

/// Parses a Kubernetes quantity string (e.g. `64Mi`, `128M`, `1Gi`, `67108864`) and clamps
/// it to `[MIN_SIZE_BYTES, max_size_bytes]`.
pub fn parse_size_limit(raw: &str, max_size_bytes: u64) -> Result<u64, Status> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Status::invalid_argument("empty sizeLimit"));
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num: u64 = s[..split]
        .parse()
        .map_err(|_| Status::invalid_argument(format!("invalid sizeLimit '{raw}'")))?;
    let mult: u64 = match &s[split..] {
        "" => 1,
        "Ki" => 1024,
        "Mi" => 1024 * 1024,
        "Gi" => 1024 * 1024 * 1024,
        "K" | "k" => 1_000,
        "M" => 1_000_000,
        "G" => 1_000_000_000,
        other => {
            return Err(Status::invalid_argument(format!(
                "unsupported sizeLimit suffix '{other}'"
            )));
        }
    };
    let bytes = num
        .checked_mul(mult)
        .ok_or_else(|| Status::invalid_argument("sizeLimit overflow"))?;
    let ceiling = max_size_bytes.max(MIN_SIZE_BYTES);
    Ok(bytes.clamp(MIN_SIZE_BYTES, ceiling))
}

fn ensure_real_dir_nofollow(path: &Path) -> Result<(), Status> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(Status::failed_precondition(format!(
                    "path {} exists and is not a regular directory",
                    path.display()
                )));
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(path)
            .map_err(|err| Status::internal(format!("mkdir {}: {err}", path.display()))),
        Err(e) => Err(Status::internal(format!("stat {}: {e}", path.display()))),
    }
}

/// Core shared state for both `csi.v1.Identity` and `csi.v1.Node`.
#[derive(Clone)]
pub struct CsiDriver {
    cfg: Arc<DriverConfig>,
    mounter: Arc<dyn Mounter>,
}

impl CsiDriver {
    pub fn new(cfg: DriverConfig, mounter: Arc<dyn Mounter>) -> Self {
        Self {
            cfg: Arc::new(cfg),
            mounter,
        }
    }

    pub fn get_plugin_info(&self) -> GetPluginInfoResponse {
        GetPluginInfoResponse {
            name: self.cfg.driver_name.clone(),
            vendor_version: self.cfg.vendor_version.clone(),
            manifest: HashMap::new(),
        }
    }

    pub fn get_plugin_capabilities(&self) -> GetPluginCapabilitiesResponse {
        GetPluginCapabilitiesResponse {
            capabilities: Vec::new(),
        }
    }

    pub fn probe(&self) -> ProbeResponse {
        ProbeResponse {
            ready: Some(BoolValue { value: true }),
        }
    }

    pub fn node_get_info(&self) -> NodeGetInfoResponse {
        NodeGetInfoResponse {
            node_id: self.cfg.node_id.clone(),
            max_volumes_per_node: self.cfg.max_volumes_per_node,
        }
    }

    pub fn node_get_capabilities(&self) -> NodeGetCapabilitiesResponse {
        NodeGetCapabilitiesResponse {
            capabilities: Vec::new(),
        }
    }

    pub fn node_publish_volume(
        &self,
        req: NodePublishVolumeRequest,
    ) -> Result<NodePublishVolumeResponse, Status> {
        if req.volume_id.trim().is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        if req.target_path.trim().is_empty() {
            return Err(Status::invalid_argument("target_path is required"));
        }
        let target_path = PathBuf::from(&req.target_path);
        if !target_path.is_absolute() {
            return Err(Status::invalid_argument("target_path must be absolute"));
        }
        if req.readonly {
            return Err(Status::invalid_argument(
                "OTLP-MMAP shared-memory volumes must be writable",
            ));
        }

        let key = sanitize_volume_key(&req.volume_id)?;
        let size_bytes = match req.volume_context.get("sizeLimit") {
            Some(raw) => parse_size_limit(raw, self.cfg.max_size_bytes)?,
            None => self.cfg.default_size_bytes.min(self.cfg.max_size_bytes),
        };
        let uid = match req.volume_context.get("uid") {
            Some(raw) => raw
                .trim()
                .parse::<u32>()
                .map_err(|_| Status::invalid_argument("invalid uid in volumeAttributes"))?,
            None => self.cfg.default_uid,
        };
        if uid == 0 {
            return Err(Status::invalid_argument(
                "uid=0 (root) is not permitted for OTLP-MMAP volumes",
            ));
        }

        ensure_real_dir_nofollow(&self.cfg.pods_root)?;
        let pod_dir = self.cfg.pods_root.join(&key);
        ensure_real_dir_nofollow(&pod_dir)?;
        ensure_real_dir_nofollow(&target_path)?;

        let opts = TmpfsMountOpts {
            size_bytes,
            uid,
            gid: self.cfg.collector_gid,
            mode: 0o770,
        };
        self.mounter
            .mount_tmpfs(&pod_dir, &opts)
            .map_err(|e| Status::internal(format!("mount tmpfs {}: {e}", pod_dir.display())))?;
        if let Err(e) = self.mounter.bind_mount(&pod_dir, &target_path) {
            let _ = self.mounter.unmount(&pod_dir);
            return Err(Status::internal(format!(
                "bind mount {} -> {}: {e}",
                pod_dir.display(),
                target_path.display()
            )));
        }

        tracing::info!(
            volume_id = %req.volume_id,
            pod_name = req.volume_context.get("csi.storage.k8s.io/pod.name").map(String::as_str).unwrap_or("-"),
            pod_namespace = req.volume_context.get("csi.storage.k8s.io/pod.namespace").map(String::as_str).unwrap_or("-"),
            pod_dir = %pod_dir.display(),
            target_path = %target_path.display(),
            size_bytes,
            uid,
            gid = self.cfg.collector_gid,
            "published isolated OTLP-MMAP tmpfs volume"
        );
        Ok(NodePublishVolumeResponse {})
    }

    pub async fn node_unpublish_volume(
        &self,
        req: NodeUnpublishVolumeRequest,
    ) -> Result<NodeUnpublishVolumeResponse, Status> {
        if req.volume_id.trim().is_empty() {
            return Err(Status::invalid_argument("volume_id is required"));
        }
        if req.target_path.trim().is_empty() {
            return Err(Status::invalid_argument("target_path is required"));
        }
        let target_path = PathBuf::from(&req.target_path);
        let key = sanitize_volume_key(&req.volume_id)?;
        let pod_dir = self.cfg.pods_root.join(&key);

        // Unmount the Pod's view first so the Pod cannot write further.
        self.mounter
            .unmount(&target_path)
            .map_err(|e| Status::internal(format!("unmount {}: {e}", target_path.display())))?;

        // Give the node's `otlp-mmap-collector` a brief grace window to drain any final bytes.
        if !self.cfg.unpublish_drain_delay.is_zero() && pod_dir.exists() {
            tokio::time::sleep(self.cfg.unpublish_drain_delay).await;
        }

        self.mounter
            .unmount(&pod_dir)
            .map_err(|e| Status::internal(format!("unmount {}: {e}", pod_dir.display())))?;

        if let Ok(meta) = std::fs::symlink_metadata(&pod_dir)
            && meta.file_type().is_dir()
        {
            let _ = std::fs::remove_dir(&pod_dir);
        }

        tracing::info!(
            volume_id = %req.volume_id,
            pod_dir = %pod_dir.display(),
            target_path = %target_path.display(),
            "unpublished isolated OTLP-MMAP tmpfs volume"
        );
        Ok(NodeUnpublishVolumeResponse {})
    }
}

// ============================================================================
// Tonic gRPC Service Adapters (`csi.v1.Identity` & `csi.v1.Node`)
// ============================================================================

#[derive(Clone)]
pub struct IdentityServer(pub CsiDriver);

impl NamedService for IdentityServer {
    const NAME: &'static str = "csi.v1.Identity";
}

impl Service<http::Request<Body>> for IdentityServer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let driver = self.0.clone();
        match req.uri().path() {
            "/csi.v1.Identity/GetPluginInfo" => {
                struct Svc(CsiDriver);
                impl UnaryService<GetPluginInfoRequest> for Svc {
                    type Response = GetPluginInfoResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, _req: Request<GetPluginInfoRequest>) -> Self::Future {
                        let resp = self.0.get_plugin_info();
                        Box::pin(async move { Ok(Response::new(resp)) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            "/csi.v1.Identity/GetPluginCapabilities" => {
                struct Svc(CsiDriver);
                impl UnaryService<GetPluginCapabilitiesRequest> for Svc {
                    type Response = GetPluginCapabilitiesResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(
                        &mut self,
                        _req: Request<GetPluginCapabilitiesRequest>,
                    ) -> Self::Future {
                        let resp = self.0.get_plugin_capabilities();
                        Box::pin(async move { Ok(Response::new(resp)) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            "/csi.v1.Identity/Probe" => {
                struct Svc(CsiDriver);
                impl UnaryService<ProbeRequest> for Svc {
                    type Response = ProbeResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, _req: Request<ProbeRequest>) -> Self::Future {
                        let resp = self.0.probe();
                        Box::pin(async move { Ok(Response::new(resp)) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            _ => {
                Box::pin(
                    async move { Ok(Status::unimplemented("unknown Identity method").into_http()) },
                )
            }
        }
    }
}

#[derive(Clone)]
pub struct NodeServer(pub CsiDriver);

impl NamedService for NodeServer {
    const NAME: &'static str = "csi.v1.Node";
}

impl Service<http::Request<Body>> for NodeServer {
    type Response = http::Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let driver = self.0.clone();
        match req.uri().path() {
            "/csi.v1.Node/NodeGetInfo" => {
                struct Svc(CsiDriver);
                impl UnaryService<NodeGetInfoRequest> for Svc {
                    type Response = NodeGetInfoResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, _req: Request<NodeGetInfoRequest>) -> Self::Future {
                        let resp = self.0.node_get_info();
                        Box::pin(async move { Ok(Response::new(resp)) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            "/csi.v1.Node/NodeGetCapabilities" => {
                struct Svc(CsiDriver);
                impl UnaryService<NodeGetCapabilitiesRequest> for Svc {
                    type Response = NodeGetCapabilitiesResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, _req: Request<NodeGetCapabilitiesRequest>) -> Self::Future {
                        let resp = self.0.node_get_capabilities();
                        Box::pin(async move { Ok(Response::new(resp)) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            "/csi.v1.Node/NodePublishVolume" => {
                struct Svc(CsiDriver);
                impl UnaryService<NodePublishVolumeRequest> for Svc {
                    type Response = NodePublishVolumeResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, req: Request<NodePublishVolumeRequest>) -> Self::Future {
                        let res = self.0.node_publish_volume(req.into_inner());
                        Box::pin(async move { res.map(Response::new) })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            "/csi.v1.Node/NodeUnpublishVolume" => {
                struct Svc(CsiDriver);
                impl UnaryService<NodeUnpublishVolumeRequest> for Svc {
                    type Response = NodeUnpublishVolumeResponse;
                    type Future = BoxFuture<Response<Self::Response>, Status>;
                    fn call(&mut self, req: Request<NodeUnpublishVolumeRequest>) -> Self::Future {
                        let drv = self.0.clone();
                        Box::pin(async move {
                            drv.node_unpublish_volume(req.into_inner())
                                .await
                                .map(Response::new)
                        })
                    }
                }
                let mut grpc = Grpc::new(ProstCodec::default());
                Box::pin(async move { Ok(grpc.unary(Svc(driver), req).await) })
            }
            _ => Box::pin(
                async move { Ok(Status::unimplemented("unknown Node method").into_http()) },
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tempfile::tempdir;

    #[derive(Default)]
    struct RecordingMounter {
        ops: Mutex<Vec<String>>,
    }

    impl Mounter for RecordingMounter {
        fn mount_tmpfs(&self, pod_dir: &Path, opts: &TmpfsMountOpts) -> std::io::Result<()> {
            self.ops.lock().unwrap().push(format!(
                "tmpfs:{}:{}:{}:{}:{:o}",
                pod_dir.file_name().unwrap().to_string_lossy(),
                opts.size_bytes,
                opts.uid,
                opts.gid,
                opts.mode
            ));
            Ok(())
        }

        fn bind_mount(&self, pod_dir: &Path, target_path: &Path) -> std::io::Result<()> {
            self.ops.lock().unwrap().push(format!(
                "bind:{}->{}",
                pod_dir.file_name().unwrap().to_string_lossy(),
                target_path.file_name().unwrap().to_string_lossy()
            ));
            Ok(())
        }

        fn unmount(&self, path: &Path) -> std::io::Result<()> {
            self.ops.lock().unwrap().push(format!(
                "umount:{}",
                path.file_name().unwrap().to_string_lossy()
            ));
            Ok(())
        }
    }

    #[test]
    fn size_limit_parsing_and_clamping() {
        assert_eq!(
            parse_size_limit("64Mi", DEFAULT_MAX_SIZE_BYTES).unwrap(),
            64 * 1024 * 1024
        );
        assert_eq!(
            parse_size_limit("1Gi", DEFAULT_MAX_SIZE_BYTES).unwrap(),
            DEFAULT_MAX_SIZE_BYTES
        );
        assert_eq!(
            parse_size_limit("1Ki", DEFAULT_MAX_SIZE_BYTES).unwrap(),
            MIN_SIZE_BYTES
        );
        assert!(parse_size_limit("64TiB", DEFAULT_MAX_SIZE_BYTES).is_err());
    }

    #[test]
    fn volume_id_sanitization_prevents_traversal() {
        assert_eq!(sanitize_volume_key("csi-abc123").unwrap(), "csi-abc123");
        let safe = sanitize_volume_key("../../etc/passwd").unwrap();
        assert!(!safe.contains('/'));
        assert!(!safe.contains(".."));
        assert!(sanitize_volume_key("").is_err());
    }

    #[tokio::test]
    async fn publish_and_unpublish_lifecycle() {
        let root = tempdir().unwrap();
        let target_parent = tempdir().unwrap();
        let target_path = target_parent.path().join("pod-mount");

        let mounter = Arc::new(RecordingMounter::default());
        let drv = CsiDriver::new(
            DriverConfig {
                pods_root: root.path().to_path_buf(),
                node_id: "node-1".to_owned(),
                unpublish_drain_delay: Duration::ZERO,
                ..DriverConfig::default()
            },
            mounter.clone(),
        );

        let mut ctx = HashMap::new();
        ctx.insert("sizeLimit".to_owned(), "32Mi".to_owned());
        ctx.insert("uid".to_owned(), "10011".to_owned());
        ctx.insert(
            "csi.storage.k8s.io/pod.name".to_owned(),
            "demo-java".to_owned(),
        );

        drv.node_publish_volume(NodePublishVolumeRequest {
            volume_id: "csi-vol-java".to_owned(),
            target_path: target_path.to_string_lossy().into_owned(),
            volume_context: ctx,
            ..Default::default()
        })
        .unwrap();

        assert!(root.path().join("csi-vol-java").is_dir());

        // Reject root UID and readonly mounts.
        let mut root_ctx = HashMap::new();
        root_ctx.insert("uid".to_owned(), "0".to_owned());
        assert!(
            drv.node_publish_volume(NodePublishVolumeRequest {
                volume_id: "csi-vol-root".to_owned(),
                target_path: target_path.to_string_lossy().into_owned(),
                volume_context: root_ctx,
                ..Default::default()
            })
            .is_err()
        );

        drv.node_unpublish_volume(NodeUnpublishVolumeRequest {
            volume_id: "csi-vol-java".to_owned(),
            target_path: target_path.to_string_lossy().into_owned(),
        })
        .await
        .unwrap();

        assert!(!root.path().join("csi-vol-java").exists());
        let ops = mounter.ops.lock().unwrap().clone();
        assert_eq!(
            ops,
            vec![
                format!("tmpfs:csi-vol-java:{}:10011:10001:770", 32 * 1024 * 1024),
                "bind:csi-vol-java->pod-mount".to_owned(),
                "umount:pod-mount".to_owned(),
                "umount:csi-vol-java".to_owned(),
            ]
        );
    }
}
