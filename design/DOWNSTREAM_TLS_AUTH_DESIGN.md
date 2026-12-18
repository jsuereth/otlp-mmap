# Downstream TLS, mTLS, and Auth Headers Design (`R-16`)

- **Status**: Implemented & Verified on `feat/downstream-tls-auth` (integrated with OpenTelemetry Declarative Configuration `1.0`)
- **Threat Model Finding**: `R-16` ([`design/THREAT_MODEL.md`](THREAT_MODEL.md))
- **Scope**: Both `--export-protocol otlp` (`OtlpGrpcExporter`) and `--export-protocol otap` (`OtapGrpcExporter`)

---

## 1. Cargo Dependency & Lockfile Analysis

An audit of `rust/Cargo.lock` revealed that **every crate required for `tonic` + `rustls` + `ring` + native OS trust roots is already present in `rust/Cargo.lock`** (pulled in transitively by `otel-arrow-dfe-pdata` 0.68.0 / `reqwest` 0.13.5):

| Crate | Locked Version in `rust/Cargo.lock` | Role |
| :--- | :--- | :--- |
| `tonic` | `0.14.9` | Already lists `tokio-rustls` and `rustls-native-certs` in `Cargo.lock` |
| `tokio-rustls` | `0.26.6` | Async TLS stream integration for `tonic` |
| `rustls` | `0.23.48` | Pure-Rust TLS 1.2/1.3 engine |
| `rustls-native-certs` | `0.8.5` | Loads OS/container native CA roots (`tls-native-roots`) |
| `rustls-pki-types` | `1.16.0` | X.509 certificate and private key types |
| `rustls-webpki` | `0.103.17` | Certificate chain and hostname verifier (already depends on `ring`) |
| `ring` | `0.17.14` | Cryptographic provider for `tls-ring` (`aws-lc-rs` is not used) |

### Scoped `Cargo.toml` Change

To avoid bloating `otlp-mmap-csi-driver` (which only serves a local Unix domain socket `/csi/csi.sock`), TLS features are enabled **only** on `otlp-mmap-collector` in `rust/crates/otlp-mmap-collector/Cargo.toml`:

```toml
tonic = { workspace = true, features = ["tls-ring", "tls-native-roots"] }
```

### Lockfile Impact (`rust/Cargo.lock`)

Enabling `tonic`'s `tls-ring` feature activates `tokio-rustls/ring -> rustls/ring -> dep:ring`, adding a **single `"ring"` dependency edge** under `rustls 0.23.48` in `rust/Cargo.lock` (`+1` line, **zero new crates added**). Verified cleanly with `--locked`:

```bash
cd rust
cargo fmt --all -- --check
CARGO_BUILD_WARNINGS=deny cargo clippy --workspace --exclude otlp-mmap-pybindings --all-targets -- -D warnings
CARGO_BUILD_WARNINGS=deny cargo test --workspace --exclude otlp-mmap-pybindings --all-targets --locked
```

> **Note on `rustls` `CryptoProvider`**: Because `ring` is the sole compiled-in `rustls` crypto provider (no `aws-lc-rs`), `rustls 0.23` selects `ring::default_provider()` automatically without requiring a direct `rustls` dependency or manual `CryptoProvider::install_default()` call in `otlp-mmap-collector`.

---

## 2. Architecture & Security Invariants

### Shared Transport Layer (`src/transport.rs`) & Declarative Config `1.0` Integration

Both `OtlpGrpcExporter` (unary gRPC) and `OtapGrpcExporter` (long-lived bidirectional Arrow streams without a unary transport timeout) delegate endpoint construction to a single shared `build_tonic_endpoint(...)` helper consuming `GrpcTlsConfig` and `RedactedHeaders` directly from `SignalExporterSpec`:

1. **Declarative Configuration `1.0` & Default Env Substitution** (zero flat CLI flags):
   - Per-signal YAML exporter blocks (`otlp_grpc.tls` / `otap_grpc.tls`): `insecure`, `ca_file`, `cert_file`, `key_file`, `server_name`; plus `headers` (list) and `headers_list` (comma-separated, percent-decoded).
   - Embedded `default_config.yaml` (`distribution.otlp_mmap.export.default_tls` + `default_headers_list`) interpolates standard env vars:
     - `OTEL_EXPORTER_OTLP_ENDPOINT`
     - `OTEL_EXPORTER_OTLP_INSECURE`
     - `OTEL_EXPORTER_OTLP_CERTIFICATE`
     - `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE`
     - `OTEL_EXPORTER_OTLP_CLIENT_KEY`
     - `OTLP_MMAP_TLS_SERVER_NAME`
     - `OTEL_EXPORTER_OTLP_HEADERS`
   - `otlp-mmap-collector --validate-config` eagerly validates TLS/mTLS PEM files and header syntax across all configured signal exporters before rollout.
2. **Fail-Fast Validation**:
   - Rejects half-configured mTLS (`cert_file` without `key_file` or vice versa).
   - Rejects combining `tls.insecure: true` with `https://` or any TLS option, and rejects `tls.insecure: false` or TLS options on explicit `http://` endpoints.
   - Eagerly reads and validates PEM framing (regular-file check, 10 MiB CA / 1 MiB client size ceiling, strict `BEGIN`/`END` label matching, Base64 syntax & padding validation, actionable error on `ENCRYPTED PRIVATE KEY`).
   - Intentionally follows symlinks on certificate paths (`std::fs::metadata`) so Kubernetes Secret volume mounts (`..data/tls.crt`) work seamlessly while still rejecting non-regular files (directories, FIFOs, sockets).
3. **Unified Secret Redaction (`RedactedHeaders`)**:
   - Single `RedactedHeaders` type shared by `config/compiled.rs`, `transport.rs`, `exporter.rs`, and `otap.rs` (zero duplicate header structs).
   - `headers_list` / `OTEL_EXPORTER_OTLP_HEADERS` parsed per OTel/W3C Baggage percent-decoding rules (trim OWS before decoding, split on first `=` to preserve Base64 `==` padding, preserve literal `+`, lowercase HTTP/2 metadata keys, support `-bin` binary headers, last-one-wins duplicate key resolution with `headers` list taking precedence over `headers_list`, max 128 headers).
   - `RedactedHeaders` redacts values in `Debug` / `Display` (`["authorization=<REDACTED>"]`); parse errors report entry index and key name only — never raw header values.
4. **Zero-Alloc Hot Path & Zero-Key Test Hygiene**:
   - Header parsing and PEM validation occur once during config load / startup; `zero_alloc_audit` (mmap ring drain & metric aggregation) is untouched.
   - Loopback TLS/mTLS integration tests (`tests/tls_and_headers_e2e.rs`) generate ephemeral CA, server, client, and rogue-CA certificates at runtime via `openssl` in `tempfile::tempdir()` so zero private keys are committed to git (preserving Trivy `secret` scan compliance).

---

## 3. Container Image CA Bundle (`ca-certificates`)

When connecting to `https://` endpoints signed by public CAs (without `--otlp-ca-cert`), `tls-native-roots` reads the container's system CA bundle via `openssl-probe` / `SSL_CERT_FILE`.

- `rust/collector.Dockerfile` (`FROM scratch`) copies `/etc/ssl/certs/ca-certificates.crt` from the builder stage and exports `SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt`, so system-CA `https://` exports work out of the box with zero shell/OS userland.
