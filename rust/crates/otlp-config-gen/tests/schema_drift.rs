#![forbid(unsafe_code)]

//! Drift-detection integration test ensuring:
//! 1. `rust/crates/otlp-mmap-collector/src/config/generated_schema.rs` is byte-for-byte
//!    identical to the deterministic output of `otlp-config-gen` over the vendored
//!    upstream OpenTelemetry Declarative Configuration JSON Schema plus
//!    `spec/otlp-mmap-configuration.json`.
//! 2. `spec/upstream/opentelemetry-configuration/UPSTREAM_VERSION` and `SHA256SUMS`
//!    are present and well-formed.

use otlp_config_gen::{UpstreamVersion, generate_rust_schema_with_extensions};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("workspace crate resides at <repo>/rust/crates/otlp-config-gen")
        .to_path_buf()
}

#[test]
fn generated_schema_matches_vendored_upstream_and_extension_json_schemas() {
    let root = repo_root();
    let upstream_dir = root.join("spec/upstream/opentelemetry-configuration");
    let schema_path = upstream_dir.join("opentelemetry_configuration.json");
    let extensions_path = root.join("spec/otlp-mmap-configuration.json");
    let version_path = upstream_dir.join("UPSTREAM_VERSION");
    let sums_path = upstream_dir.join("SHA256SUMS");
    let generated_path =
        root.join("rust/crates/otlp-mmap-collector/src/config/generated_schema.rs");

    assert!(
        sums_path.is_file(),
        "missing vendored checksums manifest at {}",
        sums_path.display()
    );
    let sums_raw = fs::read_to_string(&sums_path).expect("read SHA256SUMS");
    assert!(
        sums_raw.contains("opentelemetry_configuration.json") && sums_raw.contains("LICENSE"),
        "SHA256SUMS must cover opentelemetry_configuration.json and LICENSE"
    );

    let schema_json = fs::read_to_string(&schema_path).expect("read vendored JSON Schema");
    let extensions_json =
        fs::read_to_string(&extensions_path).expect("read otlp-mmap extension JSON Schema");
    let version_raw = fs::read_to_string(&version_path).expect("read UPSTREAM_VERSION");
    let upstream = UpstreamVersion::parse(&version_raw).expect("parse UPSTREAM_VERSION");
    let expected =
        generate_rust_schema_with_extensions(&schema_json, Some(&extensions_json), &upstream)
            .expect("generate Rust schema");

    let actual = fs::read_to_string(&generated_path).expect("read generated_schema.rs");
    if actual != expected {
        panic!(
            "Schema drift detected!\n\
             `{}` does not match `{}` + `{}` ({}).\n\
             Regenerate with:\n  ./scripts/sync_otel_config_schema.sh\n\
             or:\n  cargo run --manifest-path rust/Cargo.toml --locked -p otlp-config-gen",
            generated_path.display(),
            schema_path.display(),
            extensions_path.display(),
            upstream.tag
        );
    }
}
