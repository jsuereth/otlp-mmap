#![deny(unsafe_code)]

//! Dynamic downstream authentication providers for `otlp-mmap-collector` (`otlp_grpc` and
//! `otap_grpc`), supporting reloadable bearer token files (Kubernetes Secrets Store CSI,
//! projected ServiceAccount tokens, Vault Agent, SPIRE, or cron-refreshed token files).
//!
//! All token values and secret material are strictly redacted from `Debug`, `Display`,
//! logs, and error messages.

use crate::config::{BearerTokenFileAuthConfig, ExporterAuthConfig};
use anyhow::{Context, Result, bail};
use parking_lot::RwLock;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex as AsyncMutex;
use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue};

/// Hard cap on token/secret files read from disk (64 KiB).
pub const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

/// Minimum allowed periodic reload interval for `bearer_token_file` (1 second).
pub const MIN_BEARER_REFRESH_INTERVAL: Duration = Duration::from_millis(1000);

/// Default periodic reload interval for `bearer_token_file` (60 seconds).
pub const DEFAULT_BEARER_REFRESH_INTERVAL: Duration = Duration::from_millis(60_000);

/// Minimum cooldown between reactive force-refreshes triggered by `UNAUTHENTICATED`.
const DEFAULT_FORCE_REFRESH_COOLDOWN: Duration = Duration::from_secs(1);

/// Validated, pre-encoded HTTP/2 gRPC metadata header returned by [`AuthProvider`].
///
/// The header value is strictly redacted from [`fmt::Debug`] and [`fmt::Display`].
#[derive(Clone)]
pub struct CachedAuthHeader {
    pub key: AsciiMetadataKey,
    pub value: AsciiMetadataValue,
    pub generation: u64,
    pub expires_at: Option<Instant>,
}

impl fmt::Debug for CachedAuthHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedAuthHeader")
            .field("key", &self.key.as_str())
            .field("value", &"<REDACTED>")
            .field("generation", &self.generation)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl fmt::Display for CachedAuthHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}=<REDACTED> (gen={})",
            self.key.as_str(),
            self.generation
        )
    }
}

/// Validates and normalizes an ASCII gRPC metadata header name for dynamic authentication.
pub(crate) fn validate_auth_header_name(raw: &str, field_path: &str) -> Result<String> {
    let key_lc = raw.trim().to_ascii_lowercase();
    if key_lc.is_empty() {
        bail!("{field_path}: header name must not be empty");
    }
    if key_lc.starts_with(':') {
        bail!("{field_path}: HTTP/2 pseudo-header {key_lc:?} is not allowed");
    }
    if key_lc.ends_with("-bin") {
        bail!(
            "{field_path}: binary gRPC metadata header {key_lc:?} is not supported for dynamic authentication"
        );
    }
    if AsciiMetadataKey::from_bytes(key_lc.as_bytes()).is_err() {
        bail!("{field_path}: invalid gRPC metadata header name {key_lc:?}");
    }
    Ok(key_lc)
}

/// Validates an optional authentication scheme prefix (empty string `""` is permitted for raw tokens).
pub(crate) fn validate_auth_scheme(raw: Option<String>, field_path: &str) -> Result<String> {
    let scheme = match raw {
        None => "Bearer".to_owned(),
        Some(s) => s.trim().to_owned(),
    };
    if scheme
        .bytes()
        .any(|b| b < 0x20 || b == 0x7f || b == b'\r' || b == b'\n')
    {
        bail!("{field_path}: scheme contains invalid control characters");
    }
    Ok(scheme)
}

/// Reads and validates a secret/token file from disk while enforcing security bounds.
///
/// Follows symlinks intentionally (Kubernetes Secret/projected volumes swap `..data/` symlinks
/// atomically), rejects non-regular files (directories, FIFOs, sockets), caps size at
/// [`MAX_TOKEN_FILE_BYTES`], strips trailing `\r`/`\n`, and never echoes secret bytes in errors.
pub(crate) fn read_secret_file(path: &Path, label: &str) -> Result<(String, Option<SystemTime>)> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("failed to access {label} at {}", path.display()))?;
    if !meta.is_file() {
        bail!("{label} at {} is not a regular file", path.display());
    }
    if meta.len() > MAX_TOKEN_FILE_BYTES {
        bail!(
            "{label} at {} exceeds maximum allowed size ({} bytes > {} bytes)",
            path.display(),
            meta.len(),
            MAX_TOKEN_FILE_BYTES
        );
    }
    let bytes = std::fs::read(path)
        .with_context(|| format!("failed to read {label} at {}", path.display()))?;
    if (bytes.len() as u64) > MAX_TOKEN_FILE_BYTES {
        bail!(
            "{label} at {} exceeds maximum allowed size ({} bytes > {} bytes)",
            path.display(),
            bytes.len(),
            MAX_TOKEN_FILE_BYTES
        );
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| {
        anyhow::anyhow!(
            "{label} at {} is not valid UTF-8 (value redacted)",
            path.display()
        )
    })?;
    let trimmed = text.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() {
        bail!("{label} at {} is empty", path.display());
    }
    if trimmed.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        bail!(
            "{label} at {} contains invalid newline or NUL bytes (value redacted)",
            path.display()
        );
    }
    Ok((trimmed.to_owned(), meta.modified().ok()))
}

/// Formats and validates an ASCII HTTP/2 metadata header value without ever echoing token bytes.
pub(crate) fn format_auth_metadata_value(
    scheme: &str,
    token: &str,
    header_name: &str,
) -> Result<AsciiMetadataValue> {
    let combined = if scheme.is_empty() {
        token.to_owned()
    } else {
        format!("{scheme} {token}")
    };
    AsciiMetadataValue::try_from(combined.as_str()).map_err(|_| {
        anyhow::anyhow!(
            "authentication token for header {header_name:?} contains invalid HTTP/2 ASCII metadata characters (value redacted)"
        )
    })
}

struct AuthState {
    current: Option<CachedAuthHeader>,
    generation: u64,
    last_loaded_mtime: Option<SystemTime>,
    last_checked_at: Option<Instant>,
    last_force_refresh_at: Option<Instant>,
}

/// Shared, thread-safe dynamic authentication provider attached to OTLP and OTAP exporters.
pub struct AuthProvider {
    config: ExporterAuthConfig,
    header_key: AsciiMetadataKey,
    state: RwLock<AuthState>,
    refresh_mu: AsyncMutex<()>,
    force_refresh_cooldown: Duration,
}

impl fmt::Debug for AuthProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.read();
        f.debug_struct("AuthProvider")
            .field("config", &self.config)
            .field("header", &self.header_key.as_str())
            .field("generation", &state.generation)
            .field("has_token", &state.current.is_some())
            .finish()
    }
}

impl AuthProvider {
    /// Validates authentication configuration and file readability offline (no network calls).
    /// Used by `--validate-config` and eager startup checks.
    pub fn validate_offline(config: &ExporterAuthConfig) -> Result<()> {
        let _header_key = AsciiMetadataKey::from_bytes(config.header_name().as_bytes())
            .map_err(|_| anyhow::anyhow!("invalid auth header name {:?}", config.header_name()))?;
        match config {
            ExporterAuthConfig::BearerTokenFile(cfg) => {
                let (token, _) = read_secret_file(&cfg.path, "bearer token file")?;
                let _ = format_auth_metadata_value(&cfg.scheme, &token, &cfg.header)?;
                Ok(())
            }
        }
    }

    /// Creates a new [`AuthProvider`] from compiled configuration, eagerly validating and loading
    /// local file-backed credentials so misconfigurations fail fast at startup.
    pub fn from_config(config: ExporterAuthConfig) -> Result<Self> {
        let header_key = AsciiMetadataKey::from_bytes(config.header_name().as_bytes())
            .map_err(|_| anyhow::anyhow!("invalid auth header name {:?}", config.header_name()))?;

        let initial_state = match &config {
            ExporterAuthConfig::BearerTokenFile(cfg) => {
                let (token, mtime) = read_secret_file(&cfg.path, "bearer token file")?;
                let value = format_auth_metadata_value(&cfg.scheme, &token, &cfg.header)?;
                let now = Instant::now();
                AuthState {
                    current: Some(CachedAuthHeader {
                        key: header_key.clone(),
                        value,
                        generation: 1,
                        expires_at: None,
                    }),
                    generation: 1,
                    last_loaded_mtime: mtime,
                    last_checked_at: Some(now),
                    last_force_refresh_at: None,
                }
            }
        };

        Ok(Self {
            config,
            header_key,
            state: RwLock::new(initial_state),
            refresh_mu: AsyncMutex::new(()),
            force_refresh_cooldown: DEFAULT_FORCE_REFRESH_COOLDOWN,
        })
    }

    /// Overrides the reactive `UNAUTHENTICATED` refresh cooldown (primarily for tests).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_force_refresh_cooldown(mut self, cooldown: Duration) -> Self {
        self.force_refresh_cooldown = cooldown;
        self
    }

    /// Returns a safe, redacted description of this provider for logs and `--validate-config`.
    #[must_use]
    pub fn summary(&self) -> String {
        self.config.to_string()
    }

    /// Returns the current cached header, transparently reloading when the refresh interval
    /// elapses (coalescing concurrent callers).
    pub async fn current_header(&self) -> Result<CachedAuthHeader> {
        let now = Instant::now();
        {
            let state = self.state.read();
            if let Some(ref cached) = state.current
                && !self.needs_proactive_refresh(&state, now)
            {
                return Ok(cached.clone());
            }
        }

        let _guard = self.refresh_mu.lock().await;
        let now = Instant::now();
        {
            let state = self.state.read();
            if let Some(ref cached) = state.current
                && !self.needs_proactive_refresh(&state, now)
            {
                return Ok(cached.clone());
            }
        }

        self.reload_locked(now, false).await
    }

    /// Triggers a rate-limited reactive refresh after the downstream server returns
    /// `tonic::Code::Unauthenticated`.
    ///
    /// Returns:
    /// - `Ok(Some(fresh))` if a newer token generation is now available and the caller should retry once.
    /// - `Ok(None)` if refresh was rate-limited, failed transiently, or produced the exact same token.
    pub async fn refresh_on_unauthenticated(
        &self,
        failed_generation: u64,
    ) -> Result<Option<CachedAuthHeader>> {
        {
            let state = self.state.read();
            if state.generation > failed_generation
                && let Some(ref cached) = state.current
            {
                return Ok(Some(cached.clone()));
            }
        }

        let _guard = self.refresh_mu.lock().await;
        let now = Instant::now();
        {
            let state = self.state.read();
            if state.generation > failed_generation
                && let Some(ref cached) = state.current
            {
                return Ok(Some(cached.clone()));
            }
            if let Some(last_forced) = state.last_force_refresh_at
                && now.saturating_duration_since(last_forced) < self.force_refresh_cooldown
            {
                tracing::debug!(
                    auth = %self.config,
                    "skipping reactive auth refresh due to cooldown"
                );
                return Ok(None);
            }
        }

        {
            let mut state = self.state.write();
            state.last_force_refresh_at = Some(now);
        }

        match self.reload_locked(now, true).await {
            Ok(fresh) => {
                if fresh.generation > failed_generation {
                    Ok(Some(fresh))
                } else {
                    Ok(None)
                }
            }
            Err(err) => {
                tracing::warn!(
                    auth = %self.config,
                    error = %err,
                    "reactive auth refresh after UNAUTHENTICATED failed"
                );
                Ok(None)
            }
        }
    }

    fn needs_proactive_refresh(&self, state: &AuthState, now: Instant) -> bool {
        let Some(ref _cached) = state.current else {
            return true;
        };
        match &self.config {
            ExporterAuthConfig::BearerTokenFile(cfg) => state
                .last_checked_at
                .is_none_or(|t| now.saturating_duration_since(t) >= cfg.refresh_interval),
        }
    }

    async fn reload_locked(&self, now: Instant, force: bool) -> Result<CachedAuthHeader> {
        match &self.config {
            ExporterAuthConfig::BearerTokenFile(cfg) => self.reload_bearer_file(cfg, now, force),
        }
    }

    fn reload_bearer_file(
        &self,
        cfg: &BearerTokenFileAuthConfig,
        now: Instant,
        force: bool,
    ) -> Result<CachedAuthHeader> {
        // Re-read the file via `std::fs::metadata` + `read` so both mtime updates and
        // sub-millisecond Kubernetes `..data/` symlink swaps are detected reliably.
        let read_res = read_secret_file(&cfg.path, "bearer token file").and_then(|(tok, mtime)| {
            let val = format_auth_metadata_value(&cfg.scheme, &tok, &cfg.header)?;
            Ok((val, mtime))
        });

        match read_res {
            Ok((new_val, new_mtime)) => {
                let mut state = self.state.write();
                state.last_checked_at = Some(now);
                state.last_loaded_mtime = new_mtime;

                let unchanged = state
                    .current
                    .as_ref()
                    .is_some_and(|cur| cur.value.as_bytes() == new_val.as_bytes());
                if unchanged && let Some(ref cur) = state.current {
                    return Ok(cur.clone());
                }

                state.generation = state.generation.saturating_add(1);
                let header = CachedAuthHeader {
                    key: self.header_key.clone(),
                    value: new_val,
                    generation: state.generation,
                    expires_at: None,
                };
                tracing::info!(
                    auth = %self.config,
                    generation = header.generation,
                    reactive = force,
                    "reloaded authentication token from file"
                );
                state.current = Some(header.clone());
                Ok(header)
            }
            Err(err) => {
                let mut state = self.state.write();
                state.last_checked_at = Some(now);
                if let Some(ref last_good) = state.current {
                    tracing::warn!(
                        auth = %self.config,
                        error = %err,
                        "transient error reloading bearer token file; retaining last-known-good token"
                    );
                    Ok(last_good.clone())
                } else {
                    Err(err)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn bearer_cfg(path: PathBuf, refresh_ms: u64) -> ExporterAuthConfig {
        ExporterAuthConfig::BearerTokenFile(BearerTokenFileAuthConfig {
            path,
            scheme: "Bearer".to_owned(),
            header: "authorization".to_owned(),
            refresh_interval: Duration::from_millis(refresh_ms),
        })
    }

    #[tokio::test]
    async fn bearer_token_file_reloads_on_symlink_swap_and_redacts_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let data_v1 = dir.path().join("..2026_01_01");
        let data_v2 = dir.path().join("..2026_01_02");
        std::fs::create_dir(&data_v1).unwrap();
        std::fs::create_dir(&data_v2).unwrap();
        std::fs::write(data_v1.join("token"), "super-secret-tok-v1\n").unwrap();
        std::fs::write(data_v2.join("token"), "super-secret-tok-v2\r\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let data_link = dir.path().join("..data");
            symlink(&data_v1, &data_link).unwrap();
            let token_link = dir.path().join("token");
            symlink("..data/token", &token_link).unwrap();

            let provider = AuthProvider::from_config(bearer_cfg(token_link.clone(), 1000))
                .unwrap()
                .with_force_refresh_cooldown(Duration::from_millis(10));

            let h1 = provider.current_header().await.unwrap();
            assert_eq!(h1.key.as_str(), "authorization");
            assert_eq!(h1.value.to_str().unwrap(), "Bearer super-secret-tok-v1");
            assert_eq!(h1.generation, 1);

            // Redaction checks
            let dbg_hdr = format!("{h1:?}");
            let disp_hdr = format!("{h1}");
            let dbg_prov = format!("{provider:?}");
            assert!(!dbg_hdr.contains("super-secret-tok-v1"));
            assert!(!disp_hdr.contains("super-secret-tok-v1"));
            assert!(!dbg_prov.contains("super-secret-tok-v1"));
            assert!(dbg_hdr.contains("<REDACTED>"));

            // Atomic K8s-style ..data symlink swap
            let tmp_link = dir.path().join("..data_tmp");
            symlink(&data_v2, &tmp_link).unwrap();
            std::fs::rename(&tmp_link, &data_link).unwrap();

            // Reactive UNAUTHENTICATED refresh picks up v2 immediately
            let refreshed = provider
                .refresh_on_unauthenticated(h1.generation)
                .await
                .unwrap()
                .expect("expected fresh token after symlink swap");
            assert_eq!(
                refreshed.value.to_str().unwrap(),
                "Bearer super-secret-tok-v2"
            );
            assert_eq!(refreshed.generation, 2);

            // Re-running reactive refresh with same generation and unchanged file returns None
            tokio::time::sleep(Duration::from_millis(20)).await;
            let unchanged = provider
                .refresh_on_unauthenticated(refreshed.generation)
                .await
                .unwrap();
            assert!(unchanged.is_none());
        }
    }

    #[tokio::test]
    async fn bearer_token_file_periodic_refresh_and_transient_error_keeps_last_good() {
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("tok.txt");
        std::fs::write(&token_path, "raw-token-one\n").unwrap();

        let cfg = ExporterAuthConfig::BearerTokenFile(BearerTokenFileAuthConfig {
            path: token_path.clone(),
            scheme: String::new(),
            header: "x-api-key".to_owned(),
            refresh_interval: Duration::from_millis(50),
        });
        let provider = AuthProvider::from_config(cfg).unwrap();

        let h1 = provider.current_header().await.unwrap();
        assert_eq!(h1.key.as_str(), "x-api-key");
        assert_eq!(h1.value.to_str().unwrap(), "raw-token-one");
        assert_eq!(h1.generation, 1);

        // Overwrite with identical content -> generation MUST NOT advance
        tokio::time::sleep(Duration::from_millis(60)).await;
        std::fs::write(&token_path, "raw-token-one\n").unwrap();
        let h_same = provider.current_header().await.unwrap();
        assert_eq!(h_same.generation, 1);

        // Overwrite with new content -> generation advances
        tokio::time::sleep(Duration::from_millis(60)).await;
        std::fs::write(&token_path, "raw-token-two\n").unwrap();
        let h2 = provider.current_header().await.unwrap();
        assert_eq!(h2.value.to_str().unwrap(), "raw-token-two");
        assert_eq!(h2.generation, 2);

        // Transiently remove file -> retains last-known-good token
        std::fs::remove_file(&token_path).unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let h_fallback = provider.current_header().await.unwrap();
        assert_eq!(h_fallback.value.to_str().unwrap(), "raw-token-two");
        assert_eq!(h_fallback.generation, 2);
    }

    #[tokio::test]
    async fn bearer_token_file_rate_limits_reactive_refresh_cooldown() {
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("tok");
        std::fs::write(&token_path, "tok-1").unwrap();

        let provider = AuthProvider::from_config(bearer_cfg(token_path.clone(), 60_000))
            .unwrap()
            .with_force_refresh_cooldown(Duration::from_secs(60));

        // First reactive refresh is NOT rate-limited
        std::fs::write(&token_path, "tok-2").unwrap();
        let h2 = provider
            .refresh_on_unauthenticated(1)
            .await
            .unwrap()
            .expect("first reactive refresh should run immediately");
        assert_eq!(h2.generation, 2);

        // Second reactive refresh within cooldown is skipped
        std::fs::write(&token_path, "tok-3").unwrap();
        let skipped = provider.refresh_on_unauthenticated(2).await.unwrap();
        assert!(skipped.is_none());

        // Stale caller passing failed_generation=1 still receives generation 2 immediately
        let coalesced = provider
            .refresh_on_unauthenticated(1)
            .await
            .unwrap()
            .expect("coalesced stale caller should get cached generation 2");
        assert_eq!(coalesced.generation, 2);
    }

    #[test]
    fn secret_file_enforces_size_type_and_redacted_validation() {
        let dir = tempfile::tempdir().unwrap();

        // Directory rejected
        let err = read_secret_file(dir.path(), "bearer token file").unwrap_err();
        assert!(err.to_string().contains("not a regular file"));

        // Oversized (> 64 KiB) rejected
        let big = dir.path().join("big.tok");
        std::fs::write(&big, vec![b'a'; (MAX_TOKEN_FILE_BYTES as usize) + 1]).unwrap();
        let err = read_secret_file(&big, "bearer token file").unwrap_err();
        assert!(err.to_string().contains("exceeds maximum allowed size"));

        // Empty rejected
        let empty = dir.path().join("empty.tok");
        std::fs::write(&empty, "\r\n").unwrap();
        let err = read_secret_file(&empty, "bearer token file").unwrap_err();
        assert!(err.to_string().contains("is empty"));

        // Invalid UTF-8 rejected without leaking bytes
        let bad_utf8 = dir.path().join("bad.tok");
        std::fs::write(&bad_utf8, [0xff, 0xfe, b'S', b'E', b'C']).unwrap();
        let err = read_secret_file(&bad_utf8, "bearer token file").unwrap_err();
        assert!(err.to_string().contains("redacted"));
        assert!(!err.to_string().contains("SEC"));

        // Embedded newline rejected without leaking secret
        let multiline = dir.path().join("multi.tok");
        std::fs::write(&multiline, "secret-line-1\nsecret-line-2\n").unwrap();
        let err = read_secret_file(&multiline, "bearer token file").unwrap_err();
        assert!(!err.to_string().contains("secret-line-1"));
        assert!(!err.to_string().contains("secret-line-2"));

        // Non-ASCII metadata character rejected without leaking secret
        let non_ascii =
            format_auth_metadata_value("Bearer", "secret-é-val", "authorization").unwrap_err();
        assert!(!non_ascii.to_string().contains("secret-"));
    }
}
