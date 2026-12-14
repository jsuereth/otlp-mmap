//! Standard Kubernetes CSI v1 Ephemeral Node Driver for per-pod isolated OTLP-MMAP `tmpfs` volumes.
//!
//! All protobuf codecs, service logic, and CLI entrypoints compile under `#![deny(unsafe_code)]`;
//! `unsafe` is strictly isolated inside [`mounter`] for Linux `mount(2)` / `umount2(2)` syscalls.

pub mod csi_proto;
pub mod mounter;
pub mod service;

pub use mounter::{LinuxMounter, Mounter, TmpfsMountOpts};
pub use service::{
    CsiDriver, DEFAULT_DRIVER_NAME, DEFAULT_MAX_SIZE_BYTES, DEFAULT_SIZE_BYTES, DriverConfig,
    IdentityServer, MIN_SIZE_BYTES, NodeServer, parse_size_limit, sanitize_volume_key,
};
