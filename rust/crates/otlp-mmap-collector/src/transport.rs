#![deny(unsafe_code)]

//! Downstream gRPC transport security (TLS, mTLS, custom CA, SNI override) and standard
//! OpenTelemetry metadata header parsing/validation (`OTEL_EXPORTER_OTLP_HEADERS` /
//! `headers_list` / `headers`) shared across both OTLP/gRPC and OTAP/Arrow exporters (`R-16`).

use crate::config::{GrpcTlsConfig, RedactedHeaders};
use anyhow::{Context, Result, bail};
use std::path::Path;
use std::time::Duration;
use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, MetadataValue};
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

/// Maximum CA bundle PEM file size accepted into memory (10 MiB).
const MAX_CA_BUNDLE_BYTES: u64 = 10 * 1024 * 1024;
/// Maximum client certificate or private key PEM file size accepted into memory (1 MiB).
const MAX_CLIENT_PEM_BYTES: u64 = 1024 * 1024;
/// Maximum number of custom OTLP headers accepted to prevent pathological input amplification.
const MAX_HEADER_COUNT: usize = 128;

/// Kind of PEM material expected when validating certificate or key files eagerly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PemKind {
    /// One or more X.509 CA certificates (`-----BEGIN CERTIFICATE-----`).
    CaBundle,
    /// Client X.509 certificate chain (`-----BEGIN CERTIFICATE-----`).
    ClientCert,
    /// Unencrypted client private key (`PRIVATE KEY`, `RSA PRIVATE KEY`, or `EC PRIVATE KEY`).
    ClientKey,
}

impl PemKind {
    const fn label(self) -> &'static str {
        match self {
            Self::CaBundle => "CA certificate bundle",
            Self::ClientCert => "client TLS certificate",
            Self::ClientKey => "client TLS private key",
        }
    }

    const fn max_bytes(self) -> u64 {
        match self {
            Self::CaBundle => MAX_CA_BUNDLE_BYTES,
            Self::ClientCert | Self::ClientKey => MAX_CLIENT_PEM_BYTES,
        }
    }
}

/// Normalizes a raw endpoint string according to explicit scheme and TLS settings:
/// - Preserves explicit `http://` and `https://` schemes.
/// - Rejects empty endpoints and unsupported schemes (e.g. `ftp://`, `unix://`).
/// - For scheme-less `host:port`, defaults to `https://` when TLS is requested
///   (`tls.insecure == Some(false)` or any TLS option is set without `insecure: true`),
///   otherwise preserves backwards-compatible `http://`.
pub fn normalize_endpoint_with_tls(raw: String, tls: &GrpcTlsConfig) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("downstream OTLP/OTAP endpoint must not be empty");
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return Ok(trimmed.to_owned());
    }
    if let Some((scheme, _)) = trimmed.split_once("://") {
        bail!(
            "unsupported downstream endpoint scheme {scheme:?} in {trimmed:?}; expected \"http://\" or \"https://\""
        );
    }
    let wants_tls =
        tls.insecure == Some(false) || (tls.insecure != Some(true) && tls.has_tls_options());
    if wants_tls {
        Ok(format!("https://{trimmed}"))
    } else {
        Ok(format!("http://{trimmed}"))
    }
}

/// Validates TLS/plaintext configuration consistency and builds a configured `tonic::transport::Endpoint`
/// shared by both `OtlpGrpcExporter` (unary) and `OtapGrpcExporter` (bidirectional streaming).
///
/// Fails fast on:
/// - Half-configured mTLS (`cert_file` without `key_file` or vice versa).
/// - Combining `tls.insecure: true` with `https://` or TLS certificate/server-name options.
/// - Combining `tls.insecure: false` or TLS options with an explicit `http://` endpoint.
/// - Missing, non-regular, oversized, unreadable, or malformed PEM files.
/// - Empty/whitespace-only `tls.server_name`.
pub(crate) fn build_tonic_endpoint(
    raw_endpoint: impl Into<String>,
    tls: &GrpcTlsConfig,
    protocol_label: &str,
    connect_timeout: Duration,
    request_timeout: Option<Duration>,
) -> Result<(String, Endpoint)> {
    if tls.cert_file.is_some() != tls.key_file.is_some() {
        bail!(
            "incomplete mTLS configuration: both `tls.cert_file` (OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE) and `tls.key_file` (OTEL_EXPORTER_OTLP_CLIENT_KEY) must be specified together"
        );
    }
    if tls.insecure == Some(true) && tls.has_tls_options() {
        bail!(
            "conflicting TLS configuration: `tls.insecure: true` (OTEL_EXPORTER_OTLP_INSECURE=true) cannot be combined with `ca_file`, `cert_file`, `key_file`, or `server_name`"
        );
    }

    let endpoint = normalize_endpoint_with_tls(raw_endpoint.into(), tls)?;
    let is_https = endpoint.starts_with("https://");

    if is_https && tls.insecure == Some(true) {
        bail!(
            "conflicting TLS configuration: `tls.insecure: true` (OTEL_EXPORTER_OTLP_INSECURE=true) cannot be combined with an https:// endpoint ({endpoint})"
        );
    }
    if !is_https && tls.insecure == Some(false) {
        bail!(
            "conflicting TLS configuration: `tls.insecure: false` conflicts with plaintext http:// endpoint ({endpoint}); use an https:// endpoint or set `tls.insecure: true`"
        );
    }
    if !is_https && tls.has_tls_options() {
        bail!(
            "conflicting TLS configuration: TLS options (`ca_file`, `cert_file`, `key_file`, `server_name`) require an https:// endpoint, got {endpoint}"
        );
    }

    let mut ep = Endpoint::from_shared(endpoint.clone())
        .with_context(|| format!("invalid downstream {protocol_label} endpoint URL {endpoint:?}"))?
        .connect_timeout(connect_timeout);
    if let Some(timeout) = request_timeout {
        ep = ep.timeout(timeout);
    }

    if is_https {
        let mut tls_cfg = ClientTlsConfig::new();

        if let Some(ref ca_path) = tls.ca_file {
            let ca_pem = read_and_validate_pem_file(ca_path, PemKind::CaBundle)?;
            tls_cfg = tls_cfg.ca_certificate(Certificate::from_pem(ca_pem));
        } else {
            // Use the operating system's native root CA bundle when no custom CA is specified.
            tls_cfg = tls_cfg.with_native_roots();
        }

        if let (Some(cert_path), Some(key_path)) = (&tls.cert_file, &tls.key_file) {
            let cert_pem = read_and_validate_pem_file(cert_path, PemKind::ClientCert)?;
            let key_pem = read_and_validate_pem_file(key_path, PemKind::ClientKey)?;
            tls_cfg = tls_cfg.identity(Identity::from_pem(cert_pem, key_pem));
        }

        if let Some(ref server_name) = tls.server_name {
            let trimmed = server_name.trim();
            if trimmed.is_empty() {
                bail!("`tls.server_name` (OTLP_MMAP_TLS_SERVER_NAME) must not be empty");
            }
            tls_cfg = tls_cfg.domain_name(trimmed.to_owned());
        }

        ep = ep.tls_config(tls_cfg).with_context(|| {
            format!("failed to initialize rustls TLS configuration for {endpoint}")
        })?;
    } else if crate::exporter::is_plaintext_non_loopback(&endpoint) {
        if tls.insecure == Some(true) {
            tracing::info!(
                endpoint = %endpoint,
                protocol = protocol_label,
                "exporting telemetry over plaintext http:// to a non-loopback endpoint (tls.insecure explicitly enabled)"
            );
        } else {
            tracing::warn!(
                endpoint = %endpoint,
                protocol = protocol_label,
                "exporting telemetry over plaintext http:// to a non-loopback endpoint; configure https:// TLS or set tls.insecure: true to explicitly acknowledge plaintext"
            );
        }
    }

    Ok((endpoint, ep))
}

/// Validates that an exporter's endpoint, TLS/mTLS files, and headers can be initialized cleanly.
/// Used by `--validate-config` to catch unreadable or corrupt PEM files before deployment.
pub fn validate_exporter_transport(
    endpoint: &str,
    tls: &GrpcTlsConfig,
    headers: &RedactedHeaders,
    protocol_label: &str,
) -> Result<()> {
    let _ = build_tonic_endpoint(endpoint, tls, protocol_label, Duration::from_secs(5), None)?;
    validate_redacted_headers(
        headers
            .entries()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )?;
    Ok(())
}

/// Reads and eagerly validates a PEM file from disk.
///
/// Follows symlinks intentionally (Kubernetes Secret volume mounts use atomic `..data/` symlinks)
/// while enforcing that the target is a regular file within strict memory ceilings.
pub fn read_and_validate_pem_file(path: &Path, kind: PemKind) -> Result<Vec<u8>> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("failed to access {} at {}", kind.label(), path.display()))?;
    if !meta.is_file() {
        bail!(
            "{} at {} is not a regular file",
            kind.label(),
            path.display()
        );
    }
    let max_bytes = kind.max_bytes();
    if meta.len() > max_bytes {
        bail!(
            "{} at {} exceeds maximum allowed size ({} bytes > {} bytes)",
            kind.label(),
            path.display(),
            meta.len(),
            max_bytes
        );
    }
    let bytes = std::fs::read(path)
        .with_context(|| format!("failed to read {} at {}", kind.label(), path.display()))?;
    validate_pem_bytes(&bytes, kind)
        .with_context(|| format!("invalid {} in {}", kind.label(), path.display()))?;
    Ok(bytes)
}

/// Validates PEM block framing, labels, and Base64 payload syntax eagerly so invalid certificate
/// or private key files fail fast at startup (never logging key material).
pub fn validate_pem_bytes(bytes: &[u8], kind: PemKind) -> Result<()> {
    if bytes.is_empty() {
        bail!("PEM file is empty");
    }
    let text = std::str::from_utf8(bytes).context("PEM file is not valid UTF-8")?;

    let mut matched_blocks = 0usize;
    let mut current_label: Option<&str> = None;
    let mut current_b64_len = 0usize;
    let mut padding_count = 0usize;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix("-----BEGIN ") {
            if current_label.is_some() {
                bail!("nested or unclosed PEM BEGIN block");
            }
            let Some(label) = rest.strip_suffix("-----") else {
                bail!("malformed PEM BEGIN header");
            };
            if label.is_empty() {
                bail!("empty PEM BEGIN label");
            }
            if kind == PemKind::ClientKey && label == "ENCRYPTED PRIVATE KEY" {
                bail!(
                    "encrypted private keys (ENCRYPTED PRIVATE KEY) are not supported; supply an unencrypted PKCS#8, RSA, or EC private key"
                );
            }
            current_label = Some(label);
            current_b64_len = 0;
            padding_count = 0;
        } else if let Some(rest) = line.strip_prefix("-----END ") {
            let Some(end_label) = rest.strip_suffix("-----") else {
                bail!("malformed PEM END footer");
            };
            let Some(start_label) = current_label.take() else {
                bail!("unexpected PEM END footer without matching BEGIN header");
            };
            if start_label != end_label {
                bail!("mismatched PEM block labels (BEGIN {start_label:?} vs END {end_label:?})");
            }
            if current_b64_len == 0 || !current_b64_len.is_multiple_of(4) || padding_count > 2 {
                bail!("PEM block {start_label:?} contains empty or malformed Base64 data");
            }
            let accepted = match kind {
                PemKind::CaBundle | PemKind::ClientCert => start_label == "CERTIFICATE",
                PemKind::ClientKey => matches!(
                    start_label,
                    "PRIVATE KEY" | "RSA PRIVATE KEY" | "EC PRIVATE KEY"
                ),
            };
            if accepted {
                matched_blocks += 1;
            }
        } else if current_label.is_some() {
            if line.is_empty() {
                continue;
            }
            for &b in line.as_bytes() {
                if b == b'=' {
                    padding_count += 1;
                    if padding_count > 2 {
                        bail!("PEM block contains invalid Base64 padding");
                    }
                    current_b64_len += 1;
                } else if padding_count == 0
                    && (b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
                {
                    current_b64_len += 1;
                } else {
                    bail!("PEM block contains invalid Base64 characters");
                }
            }
        }
    }

    if let Some(unclosed) = current_label {
        bail!("truncated PEM block: missing END footer for {unclosed:?}");
    }
    if matched_blocks == 0 {
        match kind {
            PemKind::CaBundle | PemKind::ClientCert => {
                bail!("no CERTIFICATE PEM block found");
            }
            PemKind::ClientKey => {
                bail!(
                    "no supported private key PEM block found (expected PRIVATE KEY, RSA PRIVATE KEY, or EC PRIVATE KEY)"
                );
            }
        }
    }

    Ok(())
}

/// Parses comma-separated `key=value` entries from `OTEL_EXPORTER_OTLP_HEADERS` / `headers_list`
/// using RFC 3986 / W3C Baggage percent-decoding (trimming OWS before decoding; preserving `+`
/// literally for Base64 tokens; never leaking raw header values in error messages).
pub fn parse_otel_header_pairs(raw: &str) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for (idx, segment) in raw.split(',').enumerate() {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            bail!(
                "invalid OTLP header at entry #{}: expected \"key=value\" format (value redacted)",
                idx + 1
            );
        };
        let key_trimmed = raw_key.trim();
        let val_trimmed = raw_val.trim();
        let key = percent_decode_utf8(key_trimmed).map_err(|reason| {
            anyhow::anyhow!(
                "invalid percent-encoding in OTLP header key at entry #{}: {reason}",
                idx + 1
            )
        })?;
        let key_clean = key.trim();
        if key_clean.is_empty() {
            bail!(
                "invalid OTLP header at entry #{}: header key is empty",
                idx + 1
            );
        }
        let value = percent_decode_utf8(val_trimmed).map_err(|reason| {
            anyhow::anyhow!(
                "invalid percent-encoding in value for OTLP header {key_clean:?} at entry #{} (value redacted): {reason}",
                idx + 1
            )
        })?;
        out.push((key_clean.to_owned(), value));
    }
    Ok(out)
}

/// Validates and normalizes `(key, value)` pairs into a [`RedactedHeaders`] set:
/// - Lowercases keys to HTTP/2 gRPC metadata format.
/// - Rejects empty keys, HTTP/2 `:pseudo-headers`, invalid key characters, or invalid ASCII
///   metadata values (such as CRLF control characters), without ever echoing raw header values.
/// - Supports `-bin` binary gRPC metadata keys alongside standard ASCII headers.
/// - Deduplicates repeated keys with last-one-wins semantics and enforces `MAX_HEADER_COUNT`.
pub fn validate_redacted_headers<I, K, V>(pairs: I) -> Result<RedactedHeaders>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let mut normalized: Vec<(String, String)> = Vec::new();
    for (idx, (raw_key, raw_val)) in pairs.into_iter().enumerate() {
        let key_lc = raw_key.as_ref().trim().to_ascii_lowercase();
        let val = raw_val.as_ref();
        if key_lc.is_empty() {
            bail!(
                "invalid OTLP header at entry #{}: header key is empty",
                idx + 1
            );
        }
        if key_lc.starts_with(':') {
            bail!(
                "invalid OTLP header key {key_lc:?} at entry #{}: HTTP/2 pseudo-headers are not permitted",
                idx + 1
            );
        }

        if key_lc.ends_with("-bin") {
            BinaryMetadataKey::from_bytes(key_lc.as_bytes()).map_err(|_| {
                anyhow::anyhow!(
                    "invalid binary OTLP header key {key_lc:?} at entry #{}",
                    idx + 1
                )
            })?;
        } else {
            AsciiMetadataKey::from_bytes(key_lc.as_bytes()).map_err(|_| {
                anyhow::anyhow!("invalid OTLP header key {key_lc:?} at entry #{}", idx + 1)
            })?;
            val.parse::<AsciiMetadataValue>().map_err(|_| {
                anyhow::anyhow!(
                    "invalid ASCII value for OTLP header {key_lc:?} at entry #{} (value redacted; must contain printable ASCII 0x20..=0x7E)",
                    idx + 1
                )
            })?;
        }

        if let Some(existing) = normalized.iter_mut().find(|(k, _)| *k == key_lc) {
            existing.1 = val.to_owned();
        } else {
            if normalized.len() >= MAX_HEADER_COUNT {
                bail!("too many OTLP headers configured (maximum supported is {MAX_HEADER_COUNT})");
            }
            normalized.push((key_lc, val.to_owned()));
        }
    }
    Ok(RedactedHeaders::new(normalized))
}

/// Attaches configured ASCII and `-bin` binary gRPC headers from [`RedactedHeaders`] to a tonic request.
pub(crate) fn apply_redacted_headers<T>(req: &mut tonic::Request<T>, headers: &RedactedHeaders) {
    if headers.is_empty() {
        return;
    }
    let meta = req.metadata_mut();
    for (k, v) in headers.entries() {
        if k.ends_with("-bin") {
            if let Ok(key) = BinaryMetadataKey::from_bytes(k.as_bytes()) {
                meta.insert_bin(key, MetadataValue::from_bytes(v.as_bytes()));
            }
        } else if let (Ok(key), Ok(val)) = (
            AsciiMetadataKey::from_bytes(k.as_bytes()),
            v.parse::<AsciiMetadataValue>(),
        ) {
            meta.insert(key, val);
        }
    }
}

/// Decodes RFC 3986 `%XX` percent-escapes into UTF-8 without turning `+` into space.
pub(crate) fn percent_decode_utf8(input: &str) -> std::result::Result<String, &'static str> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("truncated percent escape");
            }
            let hi =
                decode_hex_nibble(bytes[i + 1]).ok_or("invalid hex digit in percent escape")?;
            let lo =
                decode_hex_nibble(bytes[i + 2]).ok_or("invalid hex digit in percent escape")?;
            decoded.push((hi << 4) | lo);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| "decoded bytes are not valid UTF-8")
}

#[inline]
const fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tempfile::tempdir;

    fn synthetic_pem(label: &str, body_b64: &str) -> String {
        format!("-----BEGIN {label}-----\n{body_b64}\n-----END {label}-----\n")
    }

    #[test]
    fn otlp_headers_parse_percent_decode_base64_and_redaction() {
        assert!(
            validate_redacted_headers(parse_otel_header_pairs("").unwrap())
                .unwrap()
                .is_empty()
        );
        assert!(
            validate_redacted_headers(parse_otel_header_pairs("  , , ").unwrap())
                .unwrap()
                .is_empty()
        );

        let raw = "Authorization = Bearer%20secret+tok%3D%3D , X-Tenant-Id=acme%2Cprod, x-tenant-id=acme-final, trace-meta-bin=abc123,";
        let headers = validate_redacted_headers(parse_otel_header_pairs(raw).unwrap()).unwrap();
        assert_eq!(headers.entries().len(), 3);
        assert_eq!(
            headers.key_names(),
            vec!["authorization", "x-tenant-id", "trace-meta-bin"]
        );

        let mut req = tonic::Request::new(());
        apply_redacted_headers(&mut req, &headers);
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer secret+tok=="
        );
        assert_eq!(
            req.metadata().get("x-tenant-id").unwrap().to_str().unwrap(),
            "acme-final"
        );
        assert_eq!(
            req.metadata()
                .get_bin("trace-meta-bin")
                .unwrap()
                .to_bytes()
                .unwrap()
                .as_ref(),
            b"abc123"
        );

        // Redaction: Debug and Display MUST NEVER leak secret header values!
        let dbg = format!("{headers:?}");
        let disp = format!("{headers}");
        assert!(!dbg.contains("secret+tok=="), "Debug leaked secret: {dbg}");
        assert!(
            !disp.contains("secret+tok=="),
            "Display leaked secret: {disp}"
        );
        assert!(dbg.contains("<REDACTED>"));
        assert!(dbg.contains("authorization"));
        assert!(disp.contains("<REDACTED>"));
    }

    #[test]
    fn otlp_headers_reject_malformed_and_redact_errors() {
        let err = parse_otel_header_pairs("Bearer-SuperSecretToken")
            .unwrap_err()
            .to_string();
        assert!(
            !err.contains("SuperSecretToken"),
            "error leaked value: {err}"
        );

        let err = parse_otel_header_pairs("authorization=SuperSecret%ZZ")
            .unwrap_err()
            .to_string();
        assert!(!err.contains("SuperSecret"), "error leaked value: {err}");
        assert!(err.contains("authorization"));

        assert!(parse_otel_header_pairs("authorization=tok%2").is_err());

        let pairs = parse_otel_header_pairs("authorization=SuperSecret%0D%0AX-Evil:1").unwrap();
        let err = validate_redacted_headers(pairs).unwrap_err().to_string();
        assert!(!err.contains("SuperSecret"), "error leaked value: {err}");
        assert!(!err.contains("X-Evil"), "error leaked value: {err}");

        assert!(
            validate_redacted_headers(parse_otel_header_pairs(":authority=evil.com").unwrap())
                .is_err()
        );
        assert!(parse_otel_header_pairs("=value").is_err());
    }

    #[test]
    fn pem_validation_accepts_valid_and_rejects_corrupt_files() {
        let cert_pem = synthetic_pem("CERTIFICATE", "MIIBIjANBgkqhkiG9w0BAQEF");
        assert!(validate_pem_bytes(cert_pem.as_bytes(), PemKind::CaBundle).is_ok());
        assert!(validate_pem_bytes(cert_pem.as_bytes(), PemKind::ClientCert).is_ok());
        assert!(validate_pem_bytes(cert_pem.as_bytes(), PemKind::ClientKey).is_err());

        let bundle = format!("{cert_pem}\n{cert_pem}");
        assert!(validate_pem_bytes(bundle.as_bytes(), PemKind::CaBundle).is_ok());

        for label in ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"] {
            let key_pem = synthetic_pem(label, "MIIEvQIBADANBgkqhkiG9w0B");
            assert!(validate_pem_bytes(key_pem.as_bytes(), PemKind::ClientKey).is_ok());
        }

        let enc_key = synthetic_pem("ENCRYPTED PRIVATE KEY", "MIIEvQIBADANBgkqhkiG9w0B");
        let err = validate_pem_bytes(enc_key.as_bytes(), PemKind::ClientKey)
            .unwrap_err()
            .to_string();
        assert!(err.contains("encrypted private keys"));

        assert!(validate_pem_bytes(b"", PemKind::CaBundle).is_err());
        assert!(validate_pem_bytes(b"not a pem", PemKind::CaBundle).is_err());
        assert!(
            validate_pem_bytes(
                b"-----BEGIN CERTIFICATE-----\nMIIBIjAN\n",
                PemKind::CaBundle
            )
            .is_err()
        );
        assert!(
            validate_pem_bytes(
                b"-----BEGIN CERTIFICATE-----\nMIIBIjAN\n-----END PRIVATE KEY-----\n",
                PemKind::CaBundle
            )
            .is_err()
        );
        assert!(
            validate_pem_bytes(
                b"-----BEGIN CERTIFICATE-----\n!!!invalid!!!\n-----END CERTIFICATE-----\n",
                PemKind::CaBundle
            )
            .is_err()
        );

        let dir = tempdir().unwrap();
        assert!(
            read_and_validate_pem_file(&dir.path().join("missing.pem"), PemKind::CaBundle).is_err()
        );
        assert!(read_and_validate_pem_file(dir.path(), PemKind::CaBundle).is_err());

        let valid_path = dir.path().join("ca.pem");
        std::fs::write(&valid_path, &cert_pem).unwrap();
        assert!(read_and_validate_pem_file(&valid_path, PemKind::CaBundle).is_ok());
    }

    #[test]
    fn endpoint_normalization_and_tls_consistency_fail_fast() {
        let default_tls = GrpcTlsConfig::default();
        assert_eq!(
            normalize_endpoint_with_tls("127.0.0.1:4317".to_owned(), &default_tls).unwrap(),
            "http://127.0.0.1:4317"
        );

        let with_ca = GrpcTlsConfig {
            ca_file: Some(PathBuf::from("/etc/ssl/ca.pem")),
            ..Default::default()
        };
        assert_eq!(
            normalize_endpoint_with_tls("otel.internal:4317".to_owned(), &with_ca).unwrap(),
            "https://otel.internal:4317"
        );

        assert!(normalize_endpoint_with_tls("ftp://otel:4317".to_owned(), &default_tls).is_err());
        assert!(normalize_endpoint_with_tls("   ".to_owned(), &default_tls).is_err());

        let insecure_cfg = GrpcTlsConfig {
            insecure: Some(true),
            ..Default::default()
        };
        assert!(
            build_tonic_endpoint(
                "https://otel.example.com:4317",
                &insecure_cfg,
                "OTLP",
                Duration::from_secs(5),
                None,
            )
            .is_err()
        );

        assert!(
            build_tonic_endpoint(
                "http://otel.example.com:4317",
                &with_ca,
                "OTLP",
                Duration::from_secs(5),
                None,
            )
            .is_err()
        );

        let half_mtls = GrpcTlsConfig {
            cert_file: Some(PathBuf::from("/tmp/client.crt")),
            ..Default::default()
        };
        assert!(
            build_tonic_endpoint(
                "https://otel.example.com:4317",
                &half_mtls,
                "OTLP",
                Duration::from_secs(5),
                None,
            )
            .is_err()
        );
    }
}
