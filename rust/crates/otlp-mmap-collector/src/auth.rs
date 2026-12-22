#![deny(unsafe_code)]

//! Dynamic downstream authentication providers for `otlp-mmap-collector` (`otlp_grpc` and
//! `otap_grpc`), supporting:
//! - Reloadable bearer token files (Kubernetes Secrets Store CSI, projected ServiceAccount
//!   tokens, Vault Agent, SPIRE, or cron-refreshed token files).
//! - General OAuth 2.0 / RFC 8693 Security Token Service (STS) token exchange, RFC 6749
//!   `client_credentials`, RFC 7523 JWT client assertions, and optional secondary token
//!   impersonation over pure-Rust HTTPS (`hyper` + `rustls`).
//!
//! All token values, client secrets, assertions, and response bodies are strictly redacted
//! from `Debug`, `Display`, logs, and error messages.

use crate::config::{
    BearerTokenFileAuthConfig, ExporterAuthConfig, GrpcTlsConfig, StsAuthConfig, StsGrantType,
};
use crate::transport::{PemKind, read_and_validate_pem_file};
use anyhow::{Context, Result, bail};
use http::{Request, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use parking_lot::RwLock;
use rustls::RootCertStore;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::Deserialize;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;
use tokio_rustls::TlsConnector;
use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue};

/// Hard cap on token/secret files read from disk (64 KiB).
pub const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

/// Maximum response body accepted from an STS / impersonation HTTP endpoint (256 KiB).
const MAX_STS_RESPONSE_BYTES: usize = 256 * 1024;

/// Minimum allowed periodic reload interval for `bearer_token_file` (1 second).
pub const MIN_BEARER_REFRESH_INTERVAL: Duration = Duration::from_millis(1000);

/// Default periodic reload interval for `bearer_token_file` (60 seconds).
pub const DEFAULT_BEARER_REFRESH_INTERVAL: Duration = Duration::from_millis(60_000);

/// Conservative default TTL used when an OAuth 2.0 token response omits `expires_in`.
const DEFAULT_STS_FALLBACK_TTL: Duration = Duration::from_secs(300);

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

/// Builds a `rustls::ClientConfig` (backed by `ring`) for HTTPS STS / impersonation requests.
fn build_sts_tls_config(tls: &GrpcTlsConfig) -> Result<Arc<rustls::ClientConfig>> {
    if tls.cert_file.is_some() != tls.key_file.is_some() {
        bail!(
            "incomplete STS mTLS configuration: both `tls.cert_file` and `tls.key_file` must be specified"
        );
    }
    if let Some(ref server_name) = tls.server_name
        && server_name.trim().is_empty()
    {
        bail!("`sts.tls.server_name` must not be empty");
    }

    let mut root_store = RootCertStore::empty();
    if let Some(ref ca_path) = tls.ca_file {
        let ca_pem = read_and_validate_pem_file(ca_path, PemKind::CaBundle)?;
        let mut loaded = 0usize;
        for cert in CertificateDer::pem_slice_iter(&ca_pem) {
            let der = cert.with_context(|| {
                format!(
                    "failed to parse X.509 certificate in STS CA bundle {}",
                    ca_path.display()
                )
            })?;
            root_store
                .add(der)
                .with_context(|| format!("invalid CA certificate in {}", ca_path.display()))?;
            loaded += 1;
        }
        if loaded == 0 {
            bail!(
                "no X.509 certificates loaded from STS CA bundle {}",
                ca_path.display()
            );
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        let (added, _) = root_store.add_parsable_certificates(native.certs);
        if added == 0 {
            bail!(
                "no native root CA certificates available for STS HTTPS verification (configure SSL_CERT_FILE or sts.tls.ca_file)"
            );
        }
    }

    // Match tonic's `tls-ring` crypto provider explicitly (aws-lc-rs is not enabled in this workspace).
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to initialize rustls protocol versions for STS")?
        .with_root_certificates(root_store);

    let client_cfg = if let (Some(cert_path), Some(key_path)) = (&tls.cert_file, &tls.key_file) {
        let cert_pem = read_and_validate_pem_file(cert_path, PemKind::ClientCert)?;
        let key_pem = read_and_validate_pem_file(key_path, PemKind::ClientKey)?;
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| {
                format!(
                    "failed to parse STS mTLS client certificate chain at {}",
                    cert_path.display()
                )
            })?;
        let key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|_| {
            anyhow::anyhow!(
                "failed to parse STS mTLS client private key at {} (key material redacted)",
                key_path.display()
            )
        })?;
        builder.with_client_auth_cert(certs, key).map_err(|_| {
            anyhow::anyhow!(
                "STS mTLS client certificate ({}) and private key ({}) do not match or are invalid",
                cert_path.display(),
                key_path.display()
            )
        })?
    } else {
        builder.with_no_client_auth()
    };

    Ok(Arc::new(client_cfg))
}

/// Encodes the `application/x-www-form-urlencoded` body for an RFC 8693 token exchange or
/// RFC 6749 / RFC 7523 client credentials request, re-reading secret/assertion files on each call.
pub(crate) fn encode_sts_form_body(cfg: &StsAuthConfig) -> Result<String> {
    let mut form = form_urlencoded::Serializer::new(String::new());
    form.append_pair("grant_type", cfg.grant_type.as_str());

    if cfg.grant_type == StsGrantType::TokenExchange {
        let subj_path = cfg.subject_token_file.as_deref().ok_or_else(|| {
            anyhow::anyhow!("subject_token_file is required for RFC 8693 token-exchange")
        })?;
        let (subject_token, _) = read_secret_file(subj_path, "STS subject token file")?;
        form.append_pair("subject_token", &subject_token);
        form.append_pair("subject_token_type", &cfg.subject_token_type);
    }

    if let Some(ref req_type) = cfg.requested_token_type {
        form.append_pair("requested_token_type", req_type);
    }
    if let Some(ref audience) = cfg.audience {
        form.append_pair("audience", audience);
    }
    if let Some(ref scope) = cfg.scope {
        form.append_pair("scope", scope);
    }
    if let Some(ref resource) = cfg.resource {
        form.append_pair("resource", resource);
    }
    if let Some(ref client_id) = cfg.client_id {
        form.append_pair("client_id", client_id);
    }
    if let Some(ref secret_path) = cfg.client_secret_file {
        let (client_secret, _) = read_secret_file(secret_path, "STS client secret file")?;
        form.append_pair("client_secret", &client_secret);
    }
    if let Some(ref assertion_path) = cfg.client_assertion_file {
        let (client_assertion, _) = read_secret_file(assertion_path, "STS client assertion file")?;
        let assertion_type = cfg
            .client_assertion_type
            .as_deref()
            .unwrap_or("urn:ietf:params:oauth:client-assertion-type:jwt-bearer");
        form.append_pair("client_assertion_type", assertion_type);
        form.append_pair("client_assertion", &client_assertion);
    }

    Ok(form.finish())
}

/// Computes the proactive refresh delay for a token with lifetime `expires_in` and margin
/// `refresh_margin`: `max(1s, expires_in - refresh_margin)` when `expires_in > refresh_margin`,
/// or 80% of `expires_in` (minimum 100 ms) for short TTLs.
pub(crate) fn compute_sts_refresh_delay(
    expires_in: Duration,
    refresh_margin: Duration,
) -> Duration {
    if expires_in > refresh_margin {
        expires_in
            .saturating_sub(refresh_margin)
            .max(Duration::from_secs(1))
    } else {
        let eighty_pct_ms = (expires_in.as_millis().saturating_mul(4) / 5).max(100);
        Duration::from_millis(u64::try_from(eighty_pct_ms).unwrap_or(u64::MAX))
    }
}

/// Parses an RFC 3339 timestamp (e.g., `2026-12-22T16:30:00Z` or `+00:00`) and returns the
/// remaining duration relative to `now`, or `None` if malformed or already expired.
pub(crate) fn parse_rfc3339_remaining_ttl(expire_time: &str, now: SystemTime) -> Option<Duration> {
    let s = expire_time.trim();
    if s.len() < 20 {
        return None;
    }
    let bytes = s.as_bytes();
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: u32 = s[11..13].parse().ok()?;
    let minute: u32 = s[14..16].parse().ok()?;
    let second: u32 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }

    let mut rest = &s[19..];
    // Skip optional fractional seconds (.123456789)
    if let Some(after_dot) = rest.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(|b| b.is_ascii_digit()).count();
        if frac_len == 0 {
            return None;
        }
        rest = &after_dot[frac_len..];
    }

    let tz_offset_secs: i64 = if rest == "Z" || rest == "z" {
        0
    } else if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) {
        let sign: i64 = if rest.starts_with('+') { 1 } else { -1 };
        if rest.as_bytes()[3] != b':' {
            return None;
        }
        let tz_h: i64 = rest[1..3].parse().ok()?;
        let tz_m: i64 = rest[4..6].parse().ok()?;
        if !(0..=23).contains(&tz_h) || !(0..=59).contains(&tz_m) {
            return None;
        }
        sign * (tz_h * 3600 + tz_m * 60)
    } else {
        return None;
    };

    // Days since 1970-01-01 (Howard Hinnant's civil-to-days algorithm).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days_since_epoch = era * 146_097 + (doe as i64) - 719_468;

    let unix_secs = days_since_epoch
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))?
        .checked_sub(tz_offset_secs)?;
    if unix_secs < 0 {
        return None;
    }

    let target = UNIX_EPOCH.checked_add(Duration::from_secs(unix_secs as u64))?;
    target.duration_since(now).ok()
}

/// Extracts only a sanitized OAuth `error` code string from an error response body (never raw body).
fn extract_sanitized_oauth_error(body: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    struct OAuthErrorBody {
        error: Option<String>,
    }
    let parsed: OAuthErrorBody = serde_json::from_slice(body).ok()?;
    let code = parsed.error?;
    let sanitized: String = code
        .chars()
        .take(64)
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .collect();
    if sanitized.is_empty() {
        None
    } else {
        Some(sanitized)
    }
}

#[derive(Deserialize)]
struct StsTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
    #[serde(default)]
    #[allow(dead_code)]
    token_type: Option<String>,
}

#[derive(Deserialize)]
struct ImpersonationTokenResponse {
    #[serde(alias = "accessToken")]
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
    #[serde(default, alias = "expireTime")]
    expire_time: Option<String>,
}

/// Sends a single bounded HTTP/1.1 POST request over TCP or `tokio-rustls` TLS.
/// Never echoes request bodies, Authorization headers, or raw response bodies in errors.
async fn send_sts_http_post(
    raw_url: &str,
    content_type: &str,
    body: Vec<u8>,
    bearer_auth: Option<&str>,
    tls_cfg: Option<&Arc<rustls::ClientConfig>>,
    server_name_override: Option<&str>,
    timeout: Duration,
) -> Result<(StatusCode, Vec<u8>)> {
    let parsed =
        url::Url::parse(raw_url).with_context(|| format!("invalid STS URL {raw_url:?}"))?;
    let is_https = parsed.scheme() == "https";
    let host = parsed
        .host_str()
        .ok_or_else(|| anyhow::anyhow!("STS URL {raw_url:?} is missing a host"))?
        .to_owned();
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| anyhow::anyhow!("STS URL {raw_url:?} has no known port"))?;
    let host_header = if parsed.port().is_some() {
        format!("{host}:{port}")
    } else {
        host.clone()
    };
    let path_and_query = match parsed.query() {
        Some(q) => format!("{}?{q}", parsed.path()),
        None => parsed.path().to_owned(),
    };

    let mut req_builder = Request::builder()
        .method("POST")
        .uri(&path_and_query)
        .header(header::HOST, &host_header)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT, "application/json")
        .header(header::USER_AGENT, "otlp-mmap-collector");
    if let Some(tok) = bearer_auth {
        req_builder = req_builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = req_builder
        .body(Full::new(Bytes::from(body)))
        .map_err(|_| anyhow::anyhow!("failed to construct STS HTTP request (body redacted)"))?;

    let io_fut = async {
        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .with_context(|| format!("failed to connect to STS endpoint {host}:{port}"))?;

        if is_https {
            let cfg = tls_cfg.ok_or_else(|| {
                anyhow::anyhow!("internal error: missing TLS configuration for https:// STS URL")
            })?;
            let sni_host = server_name_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(host.as_str())
                .trim_start_matches('[')
                .trim_end_matches(']');
            let server_name = ServerName::try_from(sni_host.to_owned()).map_err(|_| {
                anyhow::anyhow!("invalid TLS server name {sni_host:?} for STS endpoint")
            })?;
            let tls_stream = TlsConnector::from(Arc::clone(cfg))
                .connect(server_name, tcp)
                .await
                .with_context(|| format!("TLS handshake failed with STS endpoint {host}:{port}"))?;
            let (mut sender, conn) =
                hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
                    .await
                    .with_context(|| {
                        format!("HTTP handshake failed with STS endpoint {host}:{port}")
                    })?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .with_context(|| format!("STS HTTP request failed for {host}:{port}"))?;
            let status = resp.status();
            let collected = Limited::new(resp.into_body(), MAX_STS_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "failed reading STS response body from {host}:{port} (exceeded {MAX_STS_RESPONSE_BYTES} bytes or I/O error)"
                    )
                })?;
            Ok::<_, anyhow::Error>((status, collected.to_bytes().to_vec()))
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .with_context(|| {
                    format!("HTTP handshake failed with STS endpoint {host}:{port}")
                })?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .with_context(|| format!("STS HTTP request failed for {host}:{port}"))?;
            let status = resp.status();
            let collected = Limited::new(resp.into_body(), MAX_STS_RESPONSE_BYTES)
                .collect()
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "failed reading STS response body from {host}:{port} (exceeded {MAX_STS_RESPONSE_BYTES} bytes or I/O error)"
                    )
                })?;
            Ok::<_, anyhow::Error>((status, collected.to_bytes().to_vec()))
        }
    };

    tokio::time::timeout(timeout, io_fut)
        .await
        .map_err(|_| anyhow::anyhow!("STS request to {host}:{port} timed out after {timeout:?}"))?
}

struct AuthState {
    current: Option<CachedAuthHeader>,
    hard_expires_at: Option<Instant>,
    generation: u64,
    last_loaded_mtime: Option<SystemTime>,
    last_checked_at: Option<Instant>,
    last_force_refresh_at: Option<Instant>,
}

/// Shared, thread-safe dynamic authentication provider attached to OTLP and OTAP exporters.
pub struct AuthProvider {
    config: ExporterAuthConfig,
    header_key: AsciiMetadataKey,
    sts_tls: Option<Arc<rustls::ClientConfig>>,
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
    /// Validates authentication configuration and local credential/TLS files offline (making NO
    /// outbound network requests). Used by `--validate-config` and eager startup checks.
    pub fn validate_offline(config: &ExporterAuthConfig) -> Result<()> {
        let _header_key = AsciiMetadataKey::from_bytes(config.header_name().as_bytes())
            .map_err(|_| anyhow::anyhow!("invalid auth header name {:?}", config.header_name()))?;
        match config {
            ExporterAuthConfig::BearerTokenFile(cfg) => {
                let (token, _) = read_secret_file(&cfg.path, "bearer token file")?;
                let _ = format_auth_metadata_value(&cfg.scheme, &token, &cfg.header)?;
                Ok(())
            }
            ExporterAuthConfig::Sts(cfg) => {
                if let Some(ref p) = cfg.subject_token_file {
                    let _ = read_secret_file(p, "STS subject token file")?;
                }
                if let Some(ref p) = cfg.client_secret_file {
                    let _ = read_secret_file(p, "STS client secret file")?;
                }
                if let Some(ref p) = cfg.client_assertion_file {
                    let _ = read_secret_file(p, "STS client assertion file")?;
                }
                let needs_https = cfg.token_url.starts_with("https://")
                    || cfg
                        .impersonation_url
                        .as_deref()
                        .is_some_and(|u| u.starts_with("https://"));
                if needs_https {
                    let _ = build_sts_tls_config(&cfg.tls)?;
                }
                Ok(())
            }
        }
    }

    /// Creates a new [`AuthProvider`] from compiled configuration, eagerly validating local
    /// credential/TLS files so misconfigurations fail fast at startup.
    pub fn from_config(config: ExporterAuthConfig) -> Result<Self> {
        let header_key = AsciiMetadataKey::from_bytes(config.header_name().as_bytes())
            .map_err(|_| anyhow::anyhow!("invalid auth header name {:?}", config.header_name()))?;

        let (initial_state, sts_tls) = match &config {
            ExporterAuthConfig::BearerTokenFile(cfg) => {
                let (token, mtime) = read_secret_file(&cfg.path, "bearer token file")?;
                let value = format_auth_metadata_value(&cfg.scheme, &token, &cfg.header)?;
                let now = Instant::now();
                (
                    AuthState {
                        current: Some(CachedAuthHeader {
                            key: header_key.clone(),
                            value,
                            generation: 1,
                            expires_at: None,
                        }),
                        hard_expires_at: None,
                        generation: 1,
                        last_loaded_mtime: mtime,
                        last_checked_at: Some(now),
                        last_force_refresh_at: None,
                    },
                    None,
                )
            }
            ExporterAuthConfig::Sts(cfg) => {
                Self::validate_offline(&config)?;
                let needs_https = cfg.token_url.starts_with("https://")
                    || cfg
                        .impersonation_url
                        .as_deref()
                        .is_some_and(|u| u.starts_with("https://"));
                let tls_client = if needs_https {
                    Some(build_sts_tls_config(&cfg.tls)?)
                } else {
                    None
                };
                (
                    AuthState {
                        current: None,
                        hard_expires_at: None,
                        generation: 0,
                        last_loaded_mtime: None,
                        last_checked_at: None,
                        last_force_refresh_at: None,
                    },
                    tls_client,
                )
            }
        };

        Ok(Self {
            config,
            header_key,
            sts_tls,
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

    /// Returns the current cached header, transparently reloading or exchanging a fresh token
    /// when the refresh interval / expiry margin elapses (coalescing concurrent callers).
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
        let Some(ref cached) = state.current else {
            return true;
        };
        match &self.config {
            ExporterAuthConfig::BearerTokenFile(cfg) => state
                .last_checked_at
                .is_none_or(|t| now.saturating_duration_since(t) >= cfg.refresh_interval),
            ExporterAuthConfig::Sts(_) => {
                cached.expires_at.is_none_or(|refresh_at| now >= refresh_at)
            }
        }
    }

    async fn reload_locked(&self, now: Instant, force: bool) -> Result<CachedAuthHeader> {
        match &self.config {
            ExporterAuthConfig::BearerTokenFile(cfg) => self.reload_bearer_file(cfg, now, force),
            ExporterAuthConfig::Sts(cfg) => self.exchange_sts_token(cfg, now, force).await,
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

    async fn exchange_sts_token(
        &self,
        cfg: &StsAuthConfig,
        now: Instant,
        force: bool,
    ) -> Result<CachedAuthHeader> {
        let exchange_res = self.perform_sts_exchange(cfg).await;
        match exchange_res {
            Ok((new_val, ttl)) => {
                let refresh_delay = compute_sts_refresh_delay(ttl, cfg.refresh_margin);
                let refresh_at = now + refresh_delay;
                let hard_expiry = now + ttl;

                let mut state = self.state.write();
                state.last_checked_at = Some(now);
                state.hard_expires_at = Some(hard_expiry);

                let unchanged = state
                    .current
                    .as_ref()
                    .is_some_and(|cur| cur.value.as_bytes() == new_val.as_bytes());
                if !unchanged || state.current.is_none() {
                    state.generation = state.generation.saturating_add(1);
                }

                let header = CachedAuthHeader {
                    key: self.header_key.clone(),
                    value: new_val,
                    generation: state.generation,
                    expires_at: Some(refresh_at),
                };
                tracing::info!(
                    auth = %self.config,
                    generation = header.generation,
                    ttl_secs = ttl.as_secs(),
                    refresh_in_secs = refresh_delay.as_secs(),
                    reactive = force,
                    "acquired STS access token"
                );
                state.current = Some(header.clone());
                Ok(header)
            }
            Err(err) => {
                let state = self.state.read();
                if !force
                    && let Some(ref last_good) = state.current
                    && state.hard_expires_at.is_some_and(|exp| now < exp)
                {
                    tracing::warn!(
                        auth = %self.config,
                        error = %err,
                        "proactive STS refresh failed; retaining unexpired cached token"
                    );
                    return Ok(last_good.clone());
                }
                Err(err)
            }
        }
    }

    async fn perform_sts_exchange(
        &self,
        cfg: &StsAuthConfig,
    ) -> Result<(AsciiMetadataValue, Duration)> {
        let form_body = encode_sts_form_body(cfg)?;
        let (status, resp_bytes) = send_sts_http_post(
            &cfg.token_url,
            "application/x-www-form-urlencoded",
            form_body.into_bytes(),
            None,
            self.sts_tls.as_ref(),
            cfg.tls.server_name.as_deref(),
            cfg.timeout,
        )
        .await?;

        if !status.is_success() {
            let oauth_err = extract_sanitized_oauth_error(&resp_bytes);
            match oauth_err {
                Some(code) => bail!(
                    "STS token endpoint returned HTTP {} (oauth error: {code})",
                    status.as_u16()
                ),
                None => bail!(
                    "STS token endpoint returned HTTP {} (response body redacted)",
                    status.as_u16()
                ),
            }
        }

        let token_resp: StsTokenResponse = serde_json::from_slice(&resp_bytes).map_err(|_| {
            anyhow::anyhow!(
                "STS token endpoint returned malformed JSON response (response body redacted)"
            )
        })?;
        let step1_token = token_resp.access_token.trim().to_owned();
        if step1_token.is_empty() {
            bail!("STS token endpoint returned an empty access_token");
        }
        let step1_ttl = token_resp
            .expires_in
            .filter(|&s| s > 0)
            .map(Duration::from_secs)
            .unwrap_or(DEFAULT_STS_FALLBACK_TTL);

        let (final_token, final_ttl) = if let Some(ref imp_url) = cfg.impersonation_url {
            let imp_payload = match &cfg.scope {
                Some(scope_str) => {
                    let scopes: Vec<&str> = scope_str.split_whitespace().collect();
                    serde_json::to_vec(&serde_json::json!({ "scope": scopes }))
                        .context("failed to serialize impersonation request payload")?
                }
                None => b"{}".to_vec(),
            };
            let (imp_status, imp_bytes) = send_sts_http_post(
                imp_url,
                "application/json",
                imp_payload,
                Some(&step1_token),
                self.sts_tls.as_ref(),
                cfg.tls.server_name.as_deref(),
                cfg.timeout,
            )
            .await?;

            if !imp_status.is_success() {
                let oauth_err = extract_sanitized_oauth_error(&imp_bytes);
                match oauth_err {
                    Some(code) => bail!(
                        "STS impersonation endpoint returned HTTP {} (error: {code})",
                        imp_status.as_u16()
                    ),
                    None => bail!(
                        "STS impersonation endpoint returned HTTP {} (response body redacted)",
                        imp_status.as_u16()
                    ),
                }
            }

            let imp_resp: ImpersonationTokenResponse =
                serde_json::from_slice(&imp_bytes).map_err(|_| {
                    anyhow::anyhow!(
                        "STS impersonation endpoint returned malformed JSON response (response body redacted)"
                    )
                })?;
            let imp_token = imp_resp.access_token.trim().to_owned();
            if imp_token.is_empty() {
                bail!("STS impersonation endpoint returned an empty access token");
            }
            let imp_ttl = imp_resp
                .expires_in
                .filter(|&s| s > 0)
                .map(Duration::from_secs)
                .or_else(|| {
                    imp_resp
                        .expire_time
                        .as_deref()
                        .and_then(|ts| parse_rfc3339_remaining_ttl(ts, SystemTime::now()))
                })
                .unwrap_or(step1_ttl);
            (imp_token, imp_ttl)
        } else {
            (step1_token, step1_ttl)
        };

        let meta_val = format_auth_metadata_value(&cfg.scheme, &final_token, &cfg.header)?;
        Ok((meta_val, final_ttl))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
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

    #[test]
    fn sts_form_encoding_covers_rfc8693_client_credentials_and_rfc7523() {
        let dir = tempfile::tempdir().unwrap();
        let subj = dir.path().join("sa.jwt");
        let secret = dir.path().join("client.secret");
        let assertion = dir.path().join("assertion.jwt");
        std::fs::write(&subj, "eyJ.subj.sig+1/2=\n").unwrap();
        std::fs::write(&secret, "s3cr3t&val=9\r\n").unwrap();
        std::fs::write(&assertion, "eyJ.assert.sig\n").unwrap();

        // 1. RFC 8693 token-exchange
        let cfg_te = StsAuthConfig {
            token_url: "https://sts.example.com/v1/token".to_owned(),
            grant_type: StsGrantType::TokenExchange,
            subject_token_file: Some(subj.clone()),
            subject_token_type: "urn:ietf:params:oauth:token-type:jwt".to_owned(),
            requested_token_type: Some("urn:ietf:params:oauth:token-type:access_token".to_owned()),
            audience: Some("//iam.example.com/pools/p1/providers/k8s".to_owned()),
            scope: Some("https://example.com/auth/telemetry.write".to_owned()),
            resource: Some("https://otlp.example.com".to_owned()),
            client_id: None,
            client_secret_file: None,
            client_assertion_file: None,
            client_assertion_type: None,
            impersonation_url: None,
            tls: GrpcTlsConfig::default(),
            scheme: "Bearer".to_owned(),
            header: "authorization".to_owned(),
            timeout: Duration::from_secs(10),
            refresh_margin: Duration::from_secs(60),
        };
        let encoded_te = encode_sts_form_body(&cfg_te).unwrap();
        let parsed_te: HashMap<String, String> = form_urlencoded::parse(encoded_te.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(
            parsed_te.get("grant_type").map(String::as_str),
            Some("urn:ietf:params:oauth:grant-type:token-exchange")
        );
        assert_eq!(
            parsed_te.get("subject_token").map(String::as_str),
            Some("eyJ.subj.sig+1/2=")
        );
        assert_eq!(
            parsed_te.get("subject_token_type").map(String::as_str),
            Some("urn:ietf:params:oauth:token-type:jwt")
        );
        assert_eq!(
            parsed_te.get("requested_token_type").map(String::as_str),
            Some("urn:ietf:params:oauth:token-type:access_token")
        );
        assert_eq!(
            parsed_te.get("audience").map(String::as_str),
            Some("//iam.example.com/pools/p1/providers/k8s")
        );
        assert_eq!(
            parsed_te.get("scope").map(String::as_str),
            Some("https://example.com/auth/telemetry.write")
        );
        assert_eq!(
            parsed_te.get("resource").map(String::as_str),
            Some("https://otlp.example.com")
        );

        // 2. RFC 6749 client_credentials + client_secret_file
        let cfg_cc = StsAuthConfig {
            grant_type: StsGrantType::ClientCredentials,
            subject_token_file: None,
            requested_token_type: None,
            audience: None,
            resource: None,
            client_id: Some("collector-1".to_owned()),
            client_secret_file: Some(secret),
            ..cfg_te.clone()
        };
        let encoded_cc = encode_sts_form_body(&cfg_cc).unwrap();
        let parsed_cc: HashMap<String, String> = form_urlencoded::parse(encoded_cc.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(
            parsed_cc.get("grant_type").map(String::as_str),
            Some("client_credentials")
        );
        assert_eq!(
            parsed_cc.get("client_id").map(String::as_str),
            Some("collector-1")
        );
        assert_eq!(
            parsed_cc.get("client_secret").map(String::as_str),
            Some("s3cr3t&val=9")
        );
        assert!(!parsed_cc.contains_key("subject_token"));

        // 3. RFC 7523 client_assertion_file
        let cfg_jwt = StsAuthConfig {
            grant_type: StsGrantType::ClientCredentials,
            subject_token_file: None,
            requested_token_type: None,
            client_id: Some("collector-jwt".to_owned()),
            client_secret_file: None,
            client_assertion_file: Some(assertion),
            client_assertion_type: Some(
                "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".to_owned(),
            ),
            ..cfg_te
        };
        let encoded_jwt = encode_sts_form_body(&cfg_jwt).unwrap();
        let parsed_jwt: HashMap<String, String> = form_urlencoded::parse(encoded_jwt.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(
            parsed_jwt.get("client_assertion_type").map(String::as_str),
            Some("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
        );
        assert_eq!(
            parsed_jwt.get("client_assertion").map(String::as_str),
            Some("eyJ.assert.sig")
        );
    }

    #[test]
    fn sts_refresh_delay_and_rfc3339_expiry_and_error_sanitization() {
        // Normal TTL > margin: expires_in - margin
        assert_eq!(
            compute_sts_refresh_delay(Duration::from_secs(3600), Duration::from_secs(60)),
            Duration::from_secs(3540)
        );
        // Tight margin floor to 1s when expires_in > margin
        assert_eq!(
            compute_sts_refresh_delay(Duration::from_millis(60_200), Duration::from_secs(60)),
            Duration::from_secs(1)
        );
        // Short TTL <= margin: 80% of expires_in
        assert_eq!(
            compute_sts_refresh_delay(Duration::from_secs(10), Duration::from_secs(60)),
            Duration::from_secs(8)
        );
        assert_eq!(
            compute_sts_refresh_delay(Duration::from_secs(2), Duration::from_secs(60)),
            Duration::from_millis(1600)
        );

        // RFC 3339 UTC + offset parsing
        let base = UNIX_EPOCH + Duration::from_secs(1_766_400_000); // 2025-12-22T10:40:00Z
        assert_eq!(
            parse_rfc3339_remaining_ttl("2025-12-22T10:50:00Z", base),
            Some(Duration::from_secs(600))
        );
        assert_eq!(
            parse_rfc3339_remaining_ttl("2025-12-22T12:50:00.123456+02:00", base),
            Some(Duration::from_secs(600))
        );
        assert_eq!(
            parse_rfc3339_remaining_ttl("2025-12-22T10:30:00Z", base),
            None
        );

        // OAuth error sanitization never echoes error_description or arbitrary payloads
        let body = br#"{"error":"invalid_grant","error_description":"leaked-secret-token"}"#;
        assert_eq!(
            extract_sanitized_oauth_error(body).as_deref(),
            Some("invalid_grant")
        );
        assert_eq!(extract_sanitized_oauth_error(b"raw secret html"), None);
    }
}
