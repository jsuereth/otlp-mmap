//! Platform mount abstraction for per-pod bounded `tmpfs` creation and bind-mounting.
//!
//! `unsafe` is strictly isolated to the two Linux `mount(2)` / `umount2(2)` syscall wrappers.

use std::io;
use std::path::Path;

/// Parameters for mounting a per-pod isolated `tmpfs` directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TmpfsMountOpts {
    pub size_bytes: u64,
    pub uid: u32,
    pub gid: u32,
    pub mode: u32,
}

/// Trait abstracting OS mount operations so CSI RPC logic can be unit-tested without root.
pub trait Mounter: Send + Sync {
    /// Mounts a fresh bounded `tmpfs` at `pod_dir` (idempotent if already mounted).
    fn mount_tmpfs(&self, pod_dir: &Path, opts: &TmpfsMountOpts) -> io::Result<()>;

    /// Bind-mounts `pod_dir` onto Kubelet's `target_path` (idempotent if already mounted).
    fn bind_mount(&self, pod_dir: &Path, target_path: &Path) -> io::Result<()>;

    /// Unmounts `path` lazily/cleanly (idempotent if not mounted or absent).
    fn unmount(&self, path: &Path) -> io::Result<()>;
}

/// Real Linux `mount(2)` / `umount2(2)` mounter for Kubernetes nodes.
#[derive(Debug, Default)]
pub struct LinuxMounter;

#[cfg(target_os = "linux")]
mod linux_impl {
    use super::{Mounter, TmpfsMountOpts};
    use std::ffi::CString;
    use std::io;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    fn path_to_cstring(p: &Path) -> io::Result<CString> {
        CString::new(p.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL byte"))
    }

    /// Checks `/proc/self/mountinfo` to avoid double-mounting on idempotent CSI retries.
    fn is_mountpoint(target: &Path) -> bool {
        let Ok(content) = std::fs::read_to_string("/proc/self/mountinfo") else {
            return false;
        };
        let target_str = target.to_string_lossy();
        for line in content.lines() {
            let mut parts = line.split_whitespace();
            // mountinfo field 5 (0-indexed 4) is the mount point path.
            if let Some(mp) = parts.nth(4)
                && mp == target_str.as_ref()
            {
                return true;
            }
        }
        false
    }

    impl Mounter for super::LinuxMounter {
        fn mount_tmpfs(&self, pod_dir: &Path, opts: &TmpfsMountOpts) -> io::Result<()> {
            if is_mountpoint(pod_dir) {
                return Ok(());
            }
            let src = CString::new("tmpfs").expect("static");
            let fstype = CString::new("tmpfs").expect("static");
            let dst = path_to_cstring(pod_dir)?;
            let data = CString::new(format!(
                "size={},uid={},gid={},mode={:04o}",
                opts.size_bytes,
                opts.uid,
                opts.gid,
                opts.mode & 0o777
            ))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid mount options"))?;
            let flags = libc::MS_NOEXEC | libc::MS_NOSUID | libc::MS_NODEV;

            // SAFETY: Valid NUL-terminated C strings passed to Linux `mount(2)`.
            let rc = unsafe {
                libc::mount(
                    src.as_ptr(),
                    dst.as_ptr(),
                    fstype.as_ptr(),
                    flags,
                    data.as_ptr().cast::<libc::c_void>(),
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        fn bind_mount(&self, pod_dir: &Path, target_path: &Path) -> io::Result<()> {
            if is_mountpoint(target_path) {
                return Ok(());
            }
            let src = path_to_cstring(pod_dir)?;
            let dst = path_to_cstring(target_path)?;
            // SAFETY: Valid NUL-terminated C strings passed to Linux `mount(2)` with `MS_BIND`.
            let rc = unsafe {
                libc::mount(
                    src.as_ptr(),
                    dst.as_ptr(),
                    std::ptr::null(),
                    libc::MS_BIND,
                    std::ptr::null(),
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }

        fn unmount(&self, path: &Path) -> io::Result<()> {
            if !path.exists() {
                return Ok(());
            }
            let dst = path_to_cstring(path)?;
            // SAFETY: Valid NUL-terminated C string passed to Linux `umount2(2)` with `MNT_DETACH`.
            let rc = unsafe { libc::umount2(dst.as_ptr(), libc::MNT_DETACH) };
            if rc != 0 {
                let err = io::Error::last_os_error();
                if matches!(err.raw_os_error(), Some(libc::EINVAL | libc::ENOENT)) {
                    return Ok(());
                }
                return Err(err);
            }
            Ok(())
        }
    }
}

#[cfg(not(target_os = "linux"))]
impl Mounter for LinuxMounter {
    fn mount_tmpfs(&self, _pod_dir: &Path, _opts: &TmpfsMountOpts) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "LinuxMounter is only supported on Linux",
        ))
    }

    fn bind_mount(&self, _pod_dir: &Path, _target_path: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "LinuxMounter is only supported on Linux",
        ))
    }

    fn unmount(&self, _path: &Path) -> io::Result<()> {
        Ok(())
    }
}
