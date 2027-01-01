//! OpenTelemetry Resource SDK defaults and environment variable resolution.
//!
//! Implements normative OpenTelemetry Resource SDK precedence:
//! 1. SDK-provided defaults (`service.name`, `telemetry.sdk.name`,
//!    `telemetry.sdk.language`, `telemetry.sdk.version`)
//! 2. `OTEL_RESOURCE_ATTRIBUTES` (comma-separated, whitespace-trimmed, RFC 3986
//!    percent-decoded `key=value` pairs; malformed pairs ignored)
//! 3. `OTEL_SERVICE_NAME` (takes precedence over `service.name` in `OTEL_RESOURCE_ATTRIBUTES`)
//! 4. Explicit programmatic `service_name`
//! 5. Explicit programmatic `resource_attributes` (highest precedence)

use crate::AttrValue;
use opentelemetry::{KeyValue, otel_warn};

/// Canonical `telemetry.sdk.name` value emitted by `otlp-mmap` SDKs.
pub const TELEMETRY_SDK_NAME: &str = "otlp-mmap";

/// Canonical `telemetry.sdk.language` value for the Rust SDK.
pub const TELEMETRY_SDK_LANGUAGE: &str = "rust";

/// Canonical `telemetry.sdk.version` value derived from `Cargo.toml`.
pub const TELEMETRY_SDK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Computes the OTel semantic convention default `service.name`:
/// `unknown_service:<process.executable.name>`, or `unknown_service` if unavailable.
pub(crate) fn default_service_name() -> String {
    let exe_name = std::env::current_exe()
        .ok()
        .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()));
    default_service_name_from_exe(exe_name.as_deref())
}

pub(crate) fn default_service_name_from_exe(exe_name: Option<&str>) -> String {
    match exe_name.map(str::trim).filter(|s| !s.is_empty()) {
        Some(name) => format!("unknown_service:{name}"),
        None => "unknown_service".to_owned(),
    }
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Strictly decodes RFC 3986 percent-encoded UTF-8 strings (`%XX`).
///
/// Unlike form-urlencoded decoding, `+` is preserved literally.
/// Returns `None` on malformed escape sequences or invalid UTF-8 bytes.
pub(crate) fn percent_decode(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    if !bytes.contains(&b'%') {
        return Some(input.to_owned());
    }
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_nibble(bytes[i + 1])?;
            let lo = hex_nibble(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Parses `OTEL_RESOURCE_ATTRIBUTES` into deduplicated `(key, value)` pairs.
///
/// Trims unencoded whitespace around pairs, keys, and values before percent-decoding
/// so encoded boundary spaces (e.g. `%20`) are preserved. Malformed pairs are ignored.
pub(crate) fn parse_otel_resource_attributes(raw: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((raw_key, raw_val)) = trimmed.split_once('=') else {
            otel_warn!(
                name: "OtlpMmap.Resource.MalformedAttribute",
                reason = "missing '='",
                entry = trimmed
            );
            continue;
        };
        let raw_key = raw_key.trim();
        if raw_key.is_empty() {
            otel_warn!(
                name: "OtlpMmap.Resource.MalformedAttribute",
                reason = "empty key",
                entry = trimmed
            );
            continue;
        }
        let raw_val = raw_val.trim();
        let Some(key) = percent_decode(raw_key) else {
            otel_warn!(
                name: "OtlpMmap.Resource.MalformedAttribute",
                reason = "invalid key percent-encoding",
                entry = trimmed
            );
            continue;
        };
        if key.is_empty() {
            otel_warn!(
                name: "OtlpMmap.Resource.MalformedAttribute",
                reason = "empty decoded key",
                entry = trimmed
            );
            continue;
        }
        let Some(val) = percent_decode(raw_val) else {
            otel_warn!(
                name: "OtlpMmap.Resource.MalformedAttribute",
                reason = "invalid value percent-encoding",
                entry = trimmed
            );
            continue;
        };
        if let Some(existing) = out.iter_mut().find(|(k, _)| k == &key) {
            existing.1 = val;
        } else {
            out.push((key, val));
        }
    }
    out
}

fn upsert_kv(attrs: &mut Vec<KeyValue>, kv: KeyValue) {
    if kv.key.as_str().is_empty() {
        return;
    }
    if let Some(existing) = attrs.iter_mut().find(|e| e.key == kv.key) {
        *existing = kv;
    } else {
        attrs.push(kv);
    }
}

fn upsert_native(attrs: &mut Vec<(String, AttrValue)>, key: String, val: AttrValue) {
    if key.is_empty() {
        return;
    }
    if let Some(existing) = attrs.iter_mut().find(|(k, _)| k == &key) {
        existing.1 = val;
    } else {
        attrs.push((key, val));
    }
}

/// Resolves OpenTelemetry `KeyValue` resource attributes using the live process environment.
pub(crate) fn resolve_otel_resource_attributes(
    explicit_service_name: Option<&str>,
    user_attrs: Vec<KeyValue>,
) -> Vec<KeyValue> {
    resolve_otel_resource_attributes_with(
        explicit_service_name,
        user_attrs,
        |name| std::env::var(name).ok(),
        default_service_name(),
    )
}

pub(crate) fn resolve_otel_resource_attributes_with<F>(
    explicit_service_name: Option<&str>,
    user_attrs: Vec<KeyValue>,
    env_lookup: F,
    default_svc: String,
) -> Vec<KeyValue>
where
    F: Fn(&str) -> Option<String>,
{
    let mut merged = Vec::with_capacity(4 + user_attrs.len());

    // 1. SDK defaults
    upsert_kv(&mut merged, KeyValue::new("service.name", default_svc));
    upsert_kv(
        &mut merged,
        KeyValue::new("telemetry.sdk.name", TELEMETRY_SDK_NAME),
    );
    upsert_kv(
        &mut merged,
        KeyValue::new("telemetry.sdk.language", TELEMETRY_SDK_LANGUAGE),
    );
    upsert_kv(
        &mut merged,
        KeyValue::new("telemetry.sdk.version", TELEMETRY_SDK_VERSION),
    );

    // 2. OTEL_RESOURCE_ATTRIBUTES
    if let Some(raw) = env_lookup("OTEL_RESOURCE_ATTRIBUTES")
        && !raw.trim().is_empty()
    {
        for (k, v) in parse_otel_resource_attributes(&raw) {
            upsert_kv(&mut merged, KeyValue::new(k, v));
        }
    }

    // 3. OTEL_SERVICE_NAME (overrides OTEL_RESOURCE_ATTRIBUTES service.name)
    if let Some(svc) = env_lookup("OTEL_SERVICE_NAME") {
        let trimmed = svc.trim();
        if !trimmed.is_empty() {
            upsert_kv(
                &mut merged,
                KeyValue::new("service.name", trimmed.to_owned()),
            );
        }
    }

    // 4. Explicit programmatic service_name
    if let Some(svc) = explicit_service_name
        && !svc.is_empty()
    {
        upsert_kv(&mut merged, KeyValue::new("service.name", svc.to_owned()));
    }

    // 5. Explicit programmatic resource_attributes (highest precedence)
    for kv in user_attrs {
        upsert_kv(&mut merged, kv);
    }

    merged
}

/// Resolves native `OtlpMmapSdk` resource attributes using the live process environment.
pub(crate) fn resolve_native_resource_attributes(
    explicit_service_name: &str,
    user_attrs: Vec<(String, AttrValue)>,
) -> Vec<(String, AttrValue)> {
    resolve_native_resource_attributes_with(
        explicit_service_name,
        user_attrs,
        |name| std::env::var(name).ok(),
        default_service_name(),
    )
}

pub(crate) fn resolve_native_resource_attributes_with<F>(
    explicit_service_name: &str,
    user_attrs: Vec<(String, AttrValue)>,
    env_lookup: F,
    default_svc: String,
) -> Vec<(String, AttrValue)>
where
    F: Fn(&str) -> Option<String>,
{
    let mut merged = Vec::with_capacity(4 + user_attrs.len());

    // 1. SDK defaults
    upsert_native(
        &mut merged,
        "service.name".to_owned(),
        AttrValue::String(default_svc),
    );
    upsert_native(
        &mut merged,
        "telemetry.sdk.name".to_owned(),
        AttrValue::String(TELEMETRY_SDK_NAME.to_owned()),
    );
    upsert_native(
        &mut merged,
        "telemetry.sdk.language".to_owned(),
        AttrValue::String(TELEMETRY_SDK_LANGUAGE.to_owned()),
    );
    upsert_native(
        &mut merged,
        "telemetry.sdk.version".to_owned(),
        AttrValue::String(TELEMETRY_SDK_VERSION.to_owned()),
    );

    // 2. OTEL_RESOURCE_ATTRIBUTES
    if let Some(raw) = env_lookup("OTEL_RESOURCE_ATTRIBUTES")
        && !raw.trim().is_empty()
    {
        for (k, v) in parse_otel_resource_attributes(&raw) {
            upsert_native(&mut merged, k, AttrValue::String(v));
        }
    }

    // 3. OTEL_SERVICE_NAME
    if let Some(svc) = env_lookup("OTEL_SERVICE_NAME") {
        let trimmed = svc.trim();
        if !trimmed.is_empty() {
            upsert_native(
                &mut merged,
                "service.name".to_owned(),
                AttrValue::String(trimmed.to_owned()),
            );
        }
    }

    // 4. Explicit programmatic service_name
    if !explicit_service_name.is_empty() {
        upsert_native(
            &mut merged,
            "service.name".to_owned(),
            AttrValue::String(explicit_service_name.to_owned()),
        );
    }

    // 5. Explicit programmatic resource_attributes (highest precedence)
    for (k, v) in user_attrs {
        upsert_native(&mut merged, k, v);
    }

    merged
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::Value;
    use std::collections::HashMap;

    fn env_map(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |k: &str| map.get(k).cloned()
    }

    fn as_map(kvs: &[KeyValue]) -> HashMap<String, Value> {
        kvs.iter()
            .map(|kv| (kv.key.as_str().to_owned(), kv.value.clone()))
            .collect()
    }

    #[test]
    fn defaults_populated_with_executable_name_and_fallback() {
        assert_eq!(
            default_service_name_from_exe(Some("my-app")),
            "unknown_service:my-app"
        );
        assert_eq!(default_service_name_from_exe(None), "unknown_service");
        assert_eq!(default_service_name_from_exe(Some("  ")), "unknown_service");

        let attrs = resolve_otel_resource_attributes_with(
            None,
            vec![],
            env_map(&[]),
            default_service_name_from_exe(Some("worker")),
        );
        let map = as_map(&attrs);
        assert_eq!(attrs.len(), 4);
        assert_eq!(
            map.get("service.name"),
            Some(&Value::from("unknown_service:worker"))
        );
        assert_eq!(
            map.get("telemetry.sdk.name"),
            Some(&Value::from("otlp-mmap"))
        );
        assert_eq!(
            map.get("telemetry.sdk.language"),
            Some(&Value::from("rust"))
        );
        assert_eq!(
            map.get("telemetry.sdk.version"),
            Some(&Value::from(env!("CARGO_PKG_VERSION")))
        );
    }

    #[test]
    fn otel_resource_attributes_percent_decoding_trimming_and_malformed_pairs() {
        let raw = " cloud.region = us%20east%2C1 , eq.val = a%3Db , utf8.key = %E6%97%A5%E6%9C%AC%E8%AA%9E%F0%9F%9A%80 , plus.val = a+b , padded = %20hi%20 , empty.val = , malformed_no_eq , =empty_key , bad.hex = %ZZ , bad.trunc = %2 , bad.utf8 = %FF%FE , , dup = first , dup = second ";
        let parsed = parse_otel_resource_attributes(raw);
        let map: HashMap<String, String> = parsed.into_iter().collect();

        assert_eq!(
            map.get("cloud.region").map(String::as_str),
            Some("us east,1")
        );
        assert_eq!(map.get("eq.val").map(String::as_str), Some("a=b"));
        assert_eq!(map.get("utf8.key").map(String::as_str), Some("日本語🚀"));
        assert_eq!(map.get("plus.val").map(String::as_str), Some("a+b"));
        assert_eq!(map.get("padded").map(String::as_str), Some(" hi "));
        assert_eq!(map.get("empty.val").map(String::as_str), Some(""));
        assert_eq!(map.get("dup").map(String::as_str), Some("second"));
        assert!(!map.contains_key("malformed_no_eq"));
        assert!(!map.contains_key(""));
        assert!(!map.contains_key("bad.hex"));
        assert!(!map.contains_key("bad.trunc"));
        assert!(!map.contains_key("bad.utf8"));
    }

    #[test]
    fn precedence_defaults_lt_resource_attrs_lt_service_name_lt_programmatic() {
        // OTEL_RESOURCE_ATTRIBUTES overrides default service.name
        let a1 = resolve_otel_resource_attributes_with(
            None,
            vec![],
            env_map(&[(
                "OTEL_RESOURCE_ATTRIBUTES",
                "service.name=from-attr,env=prod",
            )]),
            "unknown_service:app".to_owned(),
        );
        let m1 = as_map(&a1);
        assert_eq!(m1.get("service.name"), Some(&Value::from("from-attr")));
        assert_eq!(m1.get("env"), Some(&Value::from("prod")));

        // OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES service.name
        let a2 = resolve_otel_resource_attributes_with(
            None,
            vec![],
            env_map(&[
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.name=from-attr,env=prod",
                ),
                ("OTEL_SERVICE_NAME", "from-service-env"),
            ]),
            "unknown_service:app".to_owned(),
        );
        let m2 = as_map(&a2);
        assert_eq!(
            m2.get("service.name"),
            Some(&Value::from("from-service-env"))
        );
        assert_eq!(m2.get("env"), Some(&Value::from("prod")));

        // Empty OTEL_SERVICE_NAME is treated as unset
        let a2_empty = resolve_otel_resource_attributes_with(
            None,
            vec![],
            env_map(&[
                ("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attr"),
                ("OTEL_SERVICE_NAME", "   "),
            ]),
            "unknown_service:app".to_owned(),
        );
        assert_eq!(
            as_map(&a2_empty).get("service.name"),
            Some(&Value::from("from-attr"))
        );

        // Explicit with_service_name overrides OTEL_SERVICE_NAME
        let a3 = resolve_otel_resource_attributes_with(
            Some("from-builder"),
            vec![],
            env_map(&[
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.name=from-attr,env=prod",
                ),
                ("OTEL_SERVICE_NAME", "from-service-env"),
            ]),
            "unknown_service:app".to_owned(),
        );
        assert_eq!(
            as_map(&a3).get("service.name"),
            Some(&Value::from("from-builder"))
        );

        // Explicit resource_attributes overrides everything (including cross-type override)
        let a4 = resolve_otel_resource_attributes_with(
            Some("from-builder"),
            vec![
                KeyValue::new("service.name", "from-user-attrs"),
                KeyValue::new("env", "staging"),
                KeyValue::new("count", 42_i64),
            ],
            env_map(&[
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.name=from-attr,env=prod,count=99",
                ),
                ("OTEL_SERVICE_NAME", "from-service-env"),
            ]),
            "unknown_service:app".to_owned(),
        );
        let m4 = as_map(&a4);
        assert_eq!(
            m4.get("service.name"),
            Some(&Value::from("from-user-attrs"))
        );
        assert_eq!(m4.get("env"), Some(&Value::from("staging")));
        assert_eq!(m4.get("count"), Some(&Value::from(42_i64)));
        // Ensure zero duplicate keys
        assert_eq!(a4.len(), m4.len());
    }

    #[test]
    fn native_sdk_resource_resolution_matches_precedence() {
        let resolved = resolve_native_resource_attributes_with(
            "",
            vec![("custom.key".to_owned(), AttrValue::Int(7))],
            env_map(&[
                ("OTEL_RESOURCE_ATTRIBUTES", "service.name=attr-svc,team=obs"),
                ("OTEL_SERVICE_NAME", "env-svc"),
            ]),
            "unknown_service:demo".to_owned(),
        );
        let map: HashMap<String, AttrValue> = resolved.iter().cloned().collect();
        assert_eq!(resolved.len(), map.len());
        assert_eq!(
            map.get("service.name"),
            Some(&AttrValue::String("env-svc".to_owned()))
        );
        assert_eq!(map.get("team"), Some(&AttrValue::String("obs".to_owned())));
        assert_eq!(map.get("custom.key"), Some(&AttrValue::Int(7)));
        assert_eq!(
            map.get("telemetry.sdk.name"),
            Some(&AttrValue::String("otlp-mmap".to_owned()))
        );
        assert_eq!(
            map.get("telemetry.sdk.language"),
            Some(&AttrValue::String("rust".to_owned()))
        );
        assert_eq!(
            map.get("telemetry.sdk.version"),
            Some(&AttrValue::String(env!("CARGO_PKG_VERSION").to_owned()))
        );
    }
}
