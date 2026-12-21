#![forbid(unsafe_code)]

//! Deterministic Rust schema code generator for OpenTelemetry Declarative Configuration
//! JSON Schema (`open-telemetry/opentelemetry-configuration`) plus `otlp-mmap` JSON Schema
//! extensions (`spec/otlp-mmap-configuration.json`).
//!
//! Reads the pinned Draft 2020-12 upstream JSON Schema (`opentelemetry_configuration.json`)
//! and optional `otlp-mmap` extension JSON Schema (`otlp-mmap-configuration.json`), merges
//! their `$defs` using standard JSON Schema semantics, and emits formatted,
//! `#![deny(unsafe_code)]` Serde Rust types with:
//! - `#[serde(deny_unknown_fields)]` on every closed object (`additionalProperties: false`),
//! - `#[serde(flatten)] pub additional_properties: BTreeMap<String, YamlNode>` on open
//!   objects/unions (`additionalProperties: true` or schema),
//! - typed `BTreeMap<String, T>` fields for object properties with typed
//!   `additionalProperties`,
//! - `#[serde(untagged)]` Rust enums for top-level `oneOf` `$defs`,
//! - automatic `$ref` cycle detection inserting `Box<T>` where needed, and
//! - typed Rust `enum`s with `#[serde(rename = "...")]` for string enums (except
//!   `SeverityNumber`, which is aliased to `YamlNode` for case-insensitive/numeric
//!   severity parsing and `log_level: off` compatibility).

use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

/// Metadata parsed from `spec/upstream/opentelemetry-configuration/UPSTREAM_VERSION`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamVersion {
    pub tag: String,
    pub commit: String,
    pub repo: String,
}

impl UpstreamVersion {
    /// Parses `KEY=VALUE` lines from `UPSTREAM_VERSION`, ignoring `#` comments and blanks.
    pub fn parse(content: &str) -> Result<Self> {
        let mut tag = None;
        let mut commit = None;
        let mut repo = None;

        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once('=') {
                match k.trim() {
                    "TAG" => tag = Some(v.trim().to_owned()),
                    "COMMIT" => commit = Some(v.trim().to_owned()),
                    "REPO" => repo = Some(v.trim().to_owned()),
                    _ => {}
                }
            }
        }

        let tag = tag.context("UPSTREAM_VERSION missing TAG=")?;
        let commit = commit.context("UPSTREAM_VERSION missing COMMIT=")?;
        let repo = repo.unwrap_or_else(|| {
            "https://github.com/open-telemetry/opentelemetry-configuration".to_owned()
        });
        Ok(Self { tag, commit, repo })
    }
}

/// Rust keywords that must be raw-escaped when used as field identifiers.
const RUST_KEYWORDS: &[&str] = &[
    "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum", "extern",
    "false", "fn", "for", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub",
    "ref", "return", "self", "Self", "static", "struct", "super", "trait", "true", "type",
    "unsafe", "use", "where", "while", "abstract", "become", "box", "do", "final", "macro",
    "override", "priv", "try", "typeof", "unsized", "virtual", "yield", "gen",
];

/// Upstream enum definitions emitted as `pub type <Name> = YamlNode;` so `otlp-mmap-collector`
/// can accept case-insensitive strings, `off`, empty env substitutions, and numeric severities.
const YAML_NODE_ENUM_OVERRIDES: &[&str] = &["SeverityNumber"];

/// Required object `$ref` properties that `otlp-mmap-collector` intentionally allows to be
/// omitted so `distribution.otlp_mmap.export.default_*` and default streams apply cleanly.
fn is_fallback_optional_property(struct_name: &str, prop_name: &str) -> bool {
    matches!(
        (struct_name, prop_name),
        (
            "PeriodicMetricReader"
                | "PullMetricReader"
                | "BatchSpanProcessor"
                | "SimpleSpanProcessor"
                | "BatchLogRecordProcessor"
                | "SimpleLogRecordProcessor",
            "exporter"
        ) | ("View", "stream")
            | ("ExperimentalJaegerRemoteSampler", "initial_sampler")
            | ("ExperimentalComposableParentThresholdSampler", "root")
    )
}

/// Generates Rust schema source from a single upstream Draft 2020-12 JSON Schema.
pub fn generate_rust_schema(schema_json: &str, upstream: &UpstreamVersion) -> Result<String> {
    generate_rust_schema_with_extensions(schema_json, None, upstream)
}

/// Generates the full Rust source for `generated_schema.rs` from the pinned upstream
/// Draft 2020-12 JSON Schema plus an optional `otlp-mmap` extension JSON Schema written
/// in the exact same JSON Schema Draft 2020-12 syntax.
pub fn generate_rust_schema_with_extensions(
    schema_json: &str,
    extensions_json: Option<&str>,
    upstream: &UpstreamVersion,
) -> Result<String> {
    let root: Value =
        serde_json::from_str(schema_json).context("failed to parse upstream JSON Schema")?;
    let root_obj = root
        .as_object()
        .context("upstream JSON Schema root must be a JSON object")?;

    let root_title = root_obj
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("OpenTelemetryConfiguration");

    let defs_map = root_obj
        .get("$defs")
        .and_then(Value::as_object)
        .context("upstream JSON Schema missing `$defs` object")?;

    // Collect owned definitions sorted alphabetically for 100% deterministic output.
    let mut defs: BTreeMap<String, Value> = BTreeMap::new();
    for (k, v) in defs_map {
        defs.insert(k.clone(), v.clone());
    }

    // Merge optional `otlp-mmap` JSON Schema extensions (`spec/otlp-mmap-configuration.json`).
    if let Some(ext_raw) = extensions_json {
        let ext_root: Value =
            serde_json::from_str(ext_raw).context("failed to parse extension JSON Schema")?;
        let ext_defs = ext_root
            .get("$defs")
            .and_then(Value::as_object)
            .context("extension JSON Schema missing `$defs` object")?;

        for (def_name, ext_def) in ext_defs {
            if let Some(existing) = defs.get_mut(def_name) {
                merge_extension_properties(def_name, existing, ext_def)?;
            } else {
                defs.insert(def_name.clone(), ext_def.clone());
            }
        }
    }

    let def_refs: BTreeMap<String, &Value> = defs.iter().map(|(k, v)| (k.clone(), v)).collect();

    // Detect direct (non-Vec) cycles in `$defs` so recursive fields get wrapped in `Box<T>`.
    let direct_edges = build_direct_ref_graph(&def_refs);
    let boxed_edges = compute_boxed_edges(&direct_edges);

    // Determine which `$defs` types implement `Default`.
    let default_capable = compute_default_capable(root_title, root_obj, &def_refs);

    let mut out = String::with_capacity(96 * 1024);

    writeln!(
        out,
        "// @generated by otlp-config-gen from spec/upstream/opentelemetry-configuration/opentelemetry_configuration.json"
    )?;
    if extensions_json.is_some() {
        writeln!(out, "// Extensions: spec/otlp-mmap-configuration.json")?;
    }
    writeln!(
        out,
        "// Upstream: {} @ {} ({})",
        upstream.repo, upstream.tag, upstream.commit
    )?;
    writeln!(
        out,
        "// DO NOT EDIT BY HAND. Regenerate with `./scripts/sync_otel_config_schema.sh` or"
    )?;
    writeln!(
        out,
        "// `cargo run --manifest-path rust/Cargo.toml --locked -p otlp-config-gen`."
    )?;
    writeln!(out)?;
    writeln!(out, "#![deny(unsafe_code)]")?;
    writeln!(out, "#![allow(dead_code)]")?;
    writeln!(out)?;
    writeln!(out, "use super::loader::YamlNode;")?;
    writeln!(out, "use serde::Deserialize;")?;
    writeln!(out, "use std::collections::BTreeMap;")?;
    writeln!(out)?;
    writeln!(
        out,
        "fn deserialize_present_or_default<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>"
    )?;
    writeln!(out, "where")?;
    writeln!(out, "    D: serde::Deserializer<'de>,")?;
    writeln!(out, "    T: Deserialize<'de> + Default,")?;
    writeln!(out, "{{")?;
    writeln!(out, "    Ok(Some(")?;
    writeln!(
        out,
        "        Option::<T>::deserialize(deserializer)?.unwrap_or_default(),"
    )?;
    writeln!(out, "    ))")?;
    writeln!(out, "}}")?;
    writeln!(out)?;
    writeln!(
        out,
        "fn deserialize_vec_or_null<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>"
    )?;
    writeln!(out, "where")?;
    writeln!(out, "    D: serde::Deserializer<'de>,")?;
    writeln!(out, "    T: Deserialize<'de>,")?;
    writeln!(out, "{{")?;
    writeln!(
        out,
        "    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())"
    )?;
    writeln!(out, "}}")?;
    if uses_typed_map_property(&root, &def_refs) {
        writeln!(out)?;
        writeln!(
            out,
            "fn deserialize_map_or_null<'de, D, T>(deserializer: D) -> Result<BTreeMap<String, T>, D::Error>"
        )?;
        writeln!(out, "where")?;
        writeln!(out, "    D: serde::Deserializer<'de>,")?;
        writeln!(out, "    T: Deserialize<'de>,")?;
        writeln!(out, "{{")?;
        writeln!(
            out,
            "    Ok(Option::<BTreeMap<String, T>>::deserialize(deserializer)?.unwrap_or_default())"
        )?;
        writeln!(out, "}}")?;
    }

    // Emit root struct first for readability.
    emit_struct(
        &mut out,
        root_title,
        &root,
        &def_refs,
        &boxed_edges,
        &default_capable,
    )?;

    // Emit all `$defs` in deterministic sorted order.
    for (name, schema) in &def_refs {
        if is_string_enum(schema) {
            emit_enum(&mut out, name, schema)?;
        } else if is_one_of_def(schema) {
            emit_one_of_enum(&mut out, name, schema, &def_refs)?;
        } else {
            emit_struct(
                &mut out,
                name,
                schema,
                &def_refs,
                &boxed_edges,
                &default_capable,
            )?;
        }
    }

    Ok(out)
}

/// Merges additional properties from an extension `$def` into an existing upstream `$def`
/// while preserving upstream `additionalProperties`, `minProperties`/`maxProperties`, and
/// `required` constraints. Rejects duplicate property names so upstream additions are
/// never silently shadowed.
fn merge_extension_properties(def_name: &str, base: &mut Value, ext: &Value) -> Result<()> {
    let base_obj = base
        .as_object_mut()
        .with_context(|| format!("upstream $def `{def_name}` must be a JSON object"))?;
    let ext_obj = ext
        .as_object()
        .with_context(|| format!("extension $def `{def_name}` must be a JSON object"))?;
    let Some(ext_props) = ext_obj.get("properties").and_then(Value::as_object) else {
        bail!("extension overlay for existing $def `{def_name}` must declare `properties`");
    };

    let base_props = base_obj
        .entry("properties".to_owned())
        .or_insert_with(|| Value::Object(serde_json::Map::new()))
        .as_object_mut()
        .with_context(|| format!("upstream $def `{def_name}.properties` must be an object"))?;

    for (prop_name, prop_schema) in ext_props {
        if base_props.contains_key(prop_name) {
            bail!(
                "extension $def `{def_name}` redeclares existing upstream property `{prop_name}`; remove the redundant overlay from spec/otlp-mmap-configuration.json"
            );
        }
        base_props.insert(prop_name.clone(), prop_schema.clone());
    }
    Ok(())
}

fn is_string_enum(schema: &Value) -> bool {
    schema.get("enum").and_then(Value::as_array).is_some()
}

fn is_one_of_def(schema: &Value) -> bool {
    schema.get("oneOf").and_then(Value::as_array).is_some()
}

fn is_non_struct_def(schema: &Value) -> bool {
    is_string_enum(schema) || is_one_of_def(schema)
}

fn has_additional_properties(schema: &Value) -> bool {
    match schema.get("additionalProperties") {
        Some(Value::Bool(false)) => false,
        Some(Value::Bool(true)) | Some(Value::Object(_)) => true,
        _ => false,
    }
}

fn is_single_key_union(schema: &Value) -> bool {
    schema.get("minProperties").and_then(Value::as_u64) == Some(1)
        && schema.get("maxProperties").and_then(Value::as_u64) == Some(1)
}

/// Extracts the `$defs` symbol name from either a local (`#/$defs/Foo`) or standard
/// JSON Schema relative-URI (`upstream/.../opentelemetry_configuration.json#/$defs/Foo`)
/// `$ref`.
fn extract_ref_name(schema: &Value) -> Option<&str> {
    let r = schema.get("$ref")?.as_str()?;
    r.rsplit_once("#/$defs/").map(|(_, name)| name)
}

/// Returns the typed `additionalProperties` sub-schema when an object property defines a
/// strongly-typed map (`"type": "object", "additionalProperties": { "$ref" | "type": ... }`)
/// with no fixed `properties`.
fn typed_map_value_schema(prop_schema: &Value) -> Option<&Value> {
    if primary_type(prop_schema) != Some("object") {
        return None;
    }
    if prop_schema
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|m| !m.is_empty())
    {
        return None;
    }
    let add_props = prop_schema.get("additionalProperties")?;
    if add_props.is_object() {
        Some(add_props)
    } else {
        None
    }
}

fn uses_typed_map_property(root: &Value, defs: &BTreeMap<String, &Value>) -> bool {
    let check_props = |schema: &Value| {
        schema
            .get("properties")
            .and_then(Value::as_object)
            .is_some_and(|props| props.values().any(|p| typed_map_value_schema(p).is_some()))
    };
    check_props(root) || defs.values().any(|s| check_props(s))
}

fn build_direct_ref_graph(defs: &BTreeMap<String, &Value>) -> BTreeMap<String, BTreeSet<String>> {
    let mut adj: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (name, schema) in defs {
        let mut targets = BTreeSet::new();
        if let Some(props) = schema.get("properties").and_then(Value::as_object) {
            for prop_schema in props.values() {
                // Only direct (non-Vec / non-BTreeMap) struct `$ref` edges can create
                // infinite-size types.
                if let Some(target) = extract_ref_name(prop_schema)
                    && defs.get(target).is_some_and(|s| !is_non_struct_def(s))
                {
                    targets.insert(target.to_owned());
                }
            }
        }
        adj.insert(name.clone(), targets);
    }
    adj
}

/// Returns the set of `(owner_struct, target_struct)` edges that participate in a
/// non-`Vec` cycle and therefore must be boxed (`Box<Target>`).
fn compute_boxed_edges(adj: &BTreeMap<String, BTreeSet<String>>) -> BTreeSet<(String, String)> {
    let mut boxed = BTreeSet::new();
    for (u, targets) in adj {
        for v in targets {
            if can_reach(adj, v, u) {
                boxed.insert((u.clone(), v.clone()));
            }
        }
    }
    boxed
}

fn can_reach(adj: &BTreeMap<String, BTreeSet<String>>, start: &str, goal: &str) -> bool {
    let mut visited = BTreeSet::new();
    let mut stack = vec![start];
    while let Some(curr) = stack.pop() {
        if curr == goal {
            return true;
        }
        if !visited.insert(curr) {
            continue;
        }
        if let Some(nexts) = adj.get(curr) {
            for n in nexts {
                stack.push(n.as_str());
            }
        }
    }
    false
}

fn is_required_non_nullable(
    struct_name: &str,
    prop_name: &str,
    prop_schema: &Value,
    required_set: &BTreeSet<&str>,
) -> bool {
    if !required_set.contains(prop_name) {
        return false;
    }
    if is_fallback_optional_property(struct_name, prop_name) {
        return false;
    }
    // Nullable types (`["string", "null"]`) are represented as `Option<T>`.
    if let Some(arr) = prop_schema.get("type").and_then(Value::as_array)
        && arr.iter().any(|v| v.as_str() == Some("null"))
    {
        return false;
    }
    true
}

fn compute_default_capable(
    root_title: &str,
    root_obj: &serde_json::Map<String, Value>,
    defs: &BTreeMap<String, &Value>,
) -> BTreeSet<String> {
    let mut all_structs: BTreeMap<String, &serde_json::Map<String, Value>> = BTreeMap::new();
    all_structs.insert(root_title.to_owned(), root_obj);
    for (name, schema) in defs {
        if !is_non_struct_def(schema)
            && let Some(obj) = schema.as_object()
        {
            all_structs.insert(name.clone(), obj);
        }
    }

    // Fixed-point iteration: start optimistic and remove any struct that has a non-Default
    // required field (e.g. `YamlNode` from `oneOf`, a required string/oneOf enum, or a
    // required non-Default struct).
    let mut capable: BTreeSet<String> = all_structs.keys().cloned().collect();
    loop {
        let mut changed = false;
        for (name, obj) in &all_structs {
            if !capable.contains(name) {
                continue;
            }
            let req_set: BTreeSet<&str> = obj
                .get("required")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();

            if let Some(props) = obj.get("properties").and_then(Value::as_object) {
                for (pname, pschema) in props {
                    let is_req = is_required_non_nullable(name, pname, pschema, &req_set);
                    if !is_req {
                        continue;
                    }
                    // Arrays and typed maps always default to empty collections.
                    if primary_type(pschema) == Some("array")
                        || typed_map_value_schema(pschema).is_some()
                    {
                        continue;
                    }
                    // `oneOf` produces `YamlNode`, which intentionally does not derive `Default`.
                    if pschema.get("oneOf").is_some() {
                        capable.remove(name);
                        changed = true;
                        break;
                    }
                    if let Some(target) = extract_ref_name(pschema)
                        && (defs.get(target).is_some_and(|s| is_non_struct_def(s))
                            || !capable.contains(target))
                    {
                        capable.remove(name);
                        changed = true;
                        break;
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }
    capable
}

fn primary_type(schema: &Value) -> Option<&str> {
    match schema.get("type") {
        Some(Value::String(s)) => Some(s.as_str()),
        Some(Value::Array(arr)) => arr.iter().filter_map(Value::as_str).find(|t| *t != "null"),
        _ => None,
    }
}

fn integer_rust_type(schema: &Value) -> &'static str {
    let min_non_neg = schema
        .get("minimum")
        .and_then(Value::as_f64)
        .is_some_and(|m| m >= 0.0);
    let excl_min_non_neg = schema
        .get("exclusiveMinimum")
        .and_then(Value::as_f64)
        .is_some_and(|m| m >= 0.0);
    if min_non_neg || excl_min_non_neg {
        "u64"
    } else {
        "i64"
    }
}

fn sanitize_ident(raw: &str) -> (String, bool) {
    let mut ident = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            ident.push(ch);
        } else {
            ident.push('_');
        }
    }
    if ident.is_empty() || ident.as_bytes()[0].is_ascii_digit() {
        ident.insert(0, '_');
    }
    let needs_rename = ident != raw;
    if RUST_KEYWORDS.contains(&ident.as_str()) {
        ident.insert_str(0, "r#");
    }
    (ident, needs_rename)
}

fn to_pascal_case(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut capitalize_next = true;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            if capitalize_next {
                out.push(ch.to_ascii_uppercase());
                capitalize_next = false;
            } else {
                out.push(ch);
            }
        } else {
            capitalize_next = true;
        }
    }
    if out.is_empty() || out.as_bytes()[0].is_ascii_digit() {
        out.insert(0, 'V');
    }
    out
}

fn emit_doc_comment(out: &mut String, indent: &str, description: Option<&str>) -> Result<()> {
    let Some(desc) = description else {
        return Ok(());
    };
    let lines: Vec<&str> = desc.lines().map(str::trim).collect();
    let start = lines.iter().position(|l| !l.is_empty());
    let end = lines.iter().rposition(|l| !l.is_empty());
    let (Some(start), Some(end)) = (start, end) else {
        return Ok(());
    };

    let mut prev_was_list_item = false;
    for line in &lines[start..=end] {
        if line.is_empty() {
            writeln!(out, "{indent}///")?;
            prev_was_list_item = false;
        } else {
            let is_list_item = line.starts_with("* ") || line.starts_with("- ");
            // Insert a blank doc line when transitioning from a bullet list back to a
            // regular paragraph to satisfy `clippy::doc_lazy_continuation`.
            if prev_was_list_item && !is_list_item {
                writeln!(out, "{indent}///")?;
            }
            let normalized = if let Some(rest) = line.strip_prefix("* ") {
                format!("- {rest}")
            } else {
                (*line).to_owned()
            };
            writeln!(out, "{indent}/// {}", escape_doc_line(&normalized))?;
            prev_was_list_item = is_list_item;
        }
    }
    Ok(())
}

/// Escapes bare `[...]` brackets outside inline code spans so doc comments compile
/// cleanly under strict `clippy -D warnings`.
fn escape_doc_line(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut in_code = false;
    for ch in line.chars() {
        if ch == '`' {
            in_code = !in_code;
            out.push(ch);
            continue;
        }
        if !in_code && (ch == '[' || ch == ']') {
            out.push('\\');
            out.push(ch);
        } else {
            out.push(ch);
        }
    }
    out
}

fn resolve_inline_value_type(
    owner: &str,
    schema: &Value,
    defs: &BTreeMap<String, &Value>,
) -> Result<String> {
    if let Some(target) = extract_ref_name(schema) {
        if !defs.contains_key(target) {
            bail!("unresolved $ref '#/$defs/{target}' in {owner}");
        }
        return Ok(target.to_owned());
    }
    match primary_type(schema) {
        Some("string") => Ok("String".to_owned()),
        Some("boolean") => Ok("bool".to_owned()),
        Some("integer") => Ok(integer_rust_type(schema).to_owned()),
        Some("number") => Ok("f64".to_owned()),
        Some("array") => {
            let elem = match schema.get("items") {
                Some(items) => resolve_inline_value_type(owner, items, defs)?,
                None => "YamlNode".to_owned(),
            };
            Ok(format!("Vec<{elem}>"))
        }
        _ => Ok("YamlNode".to_owned()),
    }
}

fn emit_enum(out: &mut String, name: &str, schema: &Value) -> Result<()> {
    let variants: Vec<&str> = schema
        .get("enum")
        .and_then(Value::as_array)
        .context("enum definition missing `enum` array")?
        .iter()
        .filter_map(Value::as_str)
        .collect();

    writeln!(out)?;
    if YAML_NODE_ENUM_OVERRIDES.contains(&name) {
        emit_doc_comment(out, "", schema.get("description").and_then(Value::as_str))?;
        writeln!(
            out,
            "/// OpenTelemetry `{name}` (upstream values: `{}`).",
            variants.join("`, `")
        )?;
        writeln!(
            out,
            "/// Represented as [`YamlNode`] so `otlp-mmap-collector` accepts case-insensitive names,"
        )?;
        writeln!(
            out,
            "/// `off`, empty environment substitutions, and numeric severity values (`0..=24`)."
        )?;
        writeln!(out, "pub type {name} = YamlNode;")?;
        return Ok(());
    }

    emit_doc_comment(out, "", schema.get("description").and_then(Value::as_str))?;
    writeln!(
        out,
        "#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]"
    )?;
    writeln!(out, "pub enum {name} {{")?;
    for v in &variants {
        let pascal = to_pascal_case(v);
        writeln!(out, "    #[serde(rename = \"{v}\")]")?;
        writeln!(out, "    {pascal},")?;
    }
    writeln!(out, "}}")?;
    writeln!(out)?;
    writeln!(out, "impl {name} {{")?;
    writeln!(out, "    pub const fn as_str(self) -> &'static str {{")?;
    writeln!(out, "        match self {{")?;
    for v in &variants {
        let pascal = to_pascal_case(v);
        let single_line = format!("            Self::{pascal} => \"{v}\",");
        if single_line.len() <= 100 {
            writeln!(out, "{single_line}")?;
        } else {
            writeln!(out, "            Self::{pascal} => {{")?;
            writeln!(out, "                \"{v}\"")?;
            writeln!(out, "            }}")?;
        }
    }
    writeln!(out, "        }}")?;
    writeln!(out, "    }}")?;
    writeln!(out, "}}")?;
    Ok(())
}

fn emit_one_of_enum(
    out: &mut String,
    name: &str,
    schema: &Value,
    defs: &BTreeMap<String, &Value>,
) -> Result<()> {
    let options = schema
        .get("oneOf")
        .and_then(Value::as_array)
        .context("oneOf definition missing `oneOf` array")?;

    writeln!(out)?;
    emit_doc_comment(out, "", schema.get("description").and_then(Value::as_str))?;
    writeln!(out, "#[derive(Debug, Clone, Deserialize)]")?;
    writeln!(out, "#[serde(untagged)]")?;
    writeln!(out, "pub enum {name} {{")?;
    for opt in options {
        let rust_ty = resolve_inline_value_type(name, opt, defs)?;
        let variant_name = if let Some(target) = extract_ref_name(opt) {
            target.to_owned()
        } else {
            match primary_type(opt) {
                Some("array") => "List".to_owned(),
                Some("string") => "Str".to_owned(),
                Some("boolean") => "Bool".to_owned(),
                Some("integer") => "Int".to_owned(),
                Some("number") => "Number".to_owned(),
                _ => "Value".to_owned(),
            }
        };
        writeln!(out, "    {variant_name}({rust_ty}),")?;
    }
    writeln!(out, "}}")?;
    Ok(())
}

fn emit_struct(
    out: &mut String,
    name: &str,
    schema: &Value,
    defs: &BTreeMap<String, &Value>,
    boxed_edges: &BTreeSet<(String, String)>,
    default_capable: &BTreeSet<String>,
) -> Result<()> {
    let props_opt = schema.get("properties").and_then(Value::as_object);
    let has_add_props = has_additional_properties(schema);
    let is_union = is_single_key_union(schema);
    let req_set: BTreeSet<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();

    // Sort properties alphabetically for deterministic generation.
    let mut sorted_props: BTreeMap<&str, &Value> = BTreeMap::new();
    if let Some(props) = props_opt {
        for (k, v) in props {
            sorted_props.insert(k.as_str(), v);
        }
    }

    let is_empty_struct = sorted_props.is_empty() && !has_add_props;

    writeln!(out)?;
    emit_doc_comment(out, "", schema.get("description").and_then(Value::as_str))?;
    if default_capable.contains(name) {
        writeln!(out, "#[derive(Debug, Clone, Default, Deserialize)]")?;
    } else {
        writeln!(out, "#[derive(Debug, Clone, Deserialize)]")?;
    }
    if !has_add_props {
        writeln!(out, "#[serde(deny_unknown_fields)]")?;
    }

    if is_empty_struct {
        writeln!(out, "pub struct {name} {{}}")?;
        return Ok(());
    }

    writeln!(out, "pub struct {name} {{")?;

    for (raw_prop, prop_schema) in &sorted_props {
        let (field_ident, needs_rename) = sanitize_ident(raw_prop);
        let is_req = is_required_non_nullable(name, raw_prop, prop_schema, &req_set);

        let (rust_ty, mut serde_attrs) = resolve_field_type(
            name,
            prop_schema,
            is_req,
            is_union,
            defs,
            boxed_edges,
            default_capable,
        )?;

        if needs_rename {
            serde_attrs.push(format!("rename = \"{raw_prop}\""));
        }

        // Compatibility alias: accept `logger_configurator` alongside
        // `logger_configurator/development` until upstream stabilizes the key name.
        if name == "LoggerProvider"
            && *raw_prop == "logger_configurator/development"
            && !sorted_props.contains_key("logger_configurator")
        {
            serde_attrs.push("alias = \"logger_configurator\"".to_owned());
        }

        emit_doc_comment(
            out,
            "    ",
            prop_schema.get("description").and_then(Value::as_str),
        )?;
        if !serde_attrs.is_empty() {
            let single = format!("    #[serde({})]", serde_attrs.join(", "));
            if single.len() <= 80 || serde_attrs.len() == 1 {
                writeln!(out, "{single}")?;
            } else {
                writeln!(out, "    #[serde(")?;
                for (i, attr) in serde_attrs.iter().enumerate() {
                    let comma = if i + 1 < serde_attrs.len() { "," } else { "" };
                    writeln!(out, "        {attr}{comma}")?;
                }
                writeln!(out, "    )]")?;
            }
        }
        writeln!(out, "    pub {field_ident}: {rust_ty},")?;
    }

    if has_add_props {
        writeln!(
            out,
            "    /// Extension/custom keys permitted by upstream `additionalProperties`."
        )?;
        writeln!(out, "    #[serde(flatten)]")?;
        writeln!(
            out,
            "    pub additional_properties: BTreeMap<String, YamlNode>,"
        )?;
    }

    writeln!(out, "}}")?;
    Ok(())
}

fn resolve_field_type(
    owner_struct: &str,
    prop_schema: &Value,
    is_req: bool,
    owner_is_union: bool,
    defs: &BTreeMap<String, &Value>,
    boxed_edges: &BTreeSet<(String, String)>,
    default_capable: &BTreeSet<String>,
) -> Result<(String, Vec<String>)> {
    // 1. `$ref` (local `#/$defs/Foo` or cross-file `...#/$defs/Foo`)
    if let Some(target) = extract_ref_name(prop_schema) {
        if !defs.contains_key(target) {
            bail!("unresolved $ref '#/$defs/{target}' in {owner_struct}");
        }
        let target_is_non_struct = is_non_struct_def(defs[target]);
        let boxed = boxed_edges.contains(&(owner_struct.to_owned(), target.to_owned()));
        let inner = if boxed {
            format!("Box<{target}>")
        } else {
            target.to_owned()
        };
        if is_req {
            return Ok((inner, Vec::new()));
        }
        let mut attrs = vec!["default".to_owned()];
        if owner_is_union && !target_is_non_struct && default_capable.contains(target) {
            attrs.push("deserialize_with = \"deserialize_present_or_default\"".to_owned());
        }
        return Ok((format!("Option<{inner}>"), attrs));
    }

    // 2. Inline `oneOf` (e.g. `AttributeNameValue.value`) -> untyped YAML scalar/array node.
    if prop_schema.get("oneOf").is_some() {
        if is_req {
            return Ok(("YamlNode".to_owned(), Vec::new()));
        }
        return Ok(("Option<YamlNode>".to_owned(), vec!["default".to_owned()]));
    }

    // 3. Typed map (`type: object`, `additionalProperties: { "$ref" | "type" }`)
    if let Some(val_schema) = typed_map_value_schema(prop_schema) {
        let val_ty = resolve_inline_value_type(owner_struct, val_schema, defs)?;
        return Ok((
            format!("BTreeMap<String, {val_ty}>"),
            vec![
                "default".to_owned(),
                "deserialize_with = \"deserialize_map_or_null\"".to_owned(),
            ],
        ));
    }

    // 4. Primitive / array / untyped object types.
    match primary_type(prop_schema) {
        Some("string") => {
            if is_req {
                Ok(("String".to_owned(), Vec::new()))
            } else {
                Ok(("Option<String>".to_owned(), vec!["default".to_owned()]))
            }
        }
        Some("boolean") => {
            if is_req {
                Ok(("bool".to_owned(), Vec::new()))
            } else {
                Ok(("Option<bool>".to_owned(), vec!["default".to_owned()]))
            }
        }
        Some("integer") => {
            let ty = integer_rust_type(prop_schema);
            if is_req {
                Ok((ty.to_owned(), Vec::new()))
            } else {
                Ok((format!("Option<{ty}>"), vec!["default".to_owned()]))
            }
        }
        Some("number") => {
            if is_req {
                Ok(("f64".to_owned(), Vec::new()))
            } else {
                Ok(("Option<f64>".to_owned(), vec!["default".to_owned()]))
            }
        }
        Some("array") => {
            let item_ty = match prop_schema.get("items") {
                Some(items) => resolve_inline_value_type(owner_struct, items, defs)?,
                None => "YamlNode".to_owned(),
            };
            if prop_schema.get("minItems").and_then(Value::as_u64) == Some(0) {
                // `minItems: 0` in OTel JSON Schema distinguishes omitted (use spec default)
                // from an explicit empty array `[]` (override to empty).
                Ok((
                    format!("Option<Vec<{item_ty}>>"),
                    vec!["default".to_owned()],
                ))
            } else {
                Ok((
                    format!("Vec<{item_ty}>"),
                    vec![
                        "default".to_owned(),
                        "deserialize_with = \"deserialize_vec_or_null\"".to_owned(),
                    ],
                ))
            }
        }
        Some("object") | None => {
            if is_req {
                Ok(("YamlNode".to_owned(), Vec::new()))
            } else {
                Ok(("Option<YamlNode>".to_owned(), vec!["default".to_owned()]))
            }
        }
        Some(other) => bail!("unsupported JSON Schema type '{other}' in {owner_struct}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_upstream_version_file() {
        let raw = r#"
# comment
# renovate: datasource=github-tags depName=open-telemetry/opentelemetry-configuration
TAG=v1.0.0
COMMIT=4351ebd2805746d047a23588f8d3abe89f40f79f
REPO=https://github.com/open-telemetry/opentelemetry-configuration
"#;
        let v = UpstreamVersion::parse(raw).unwrap();
        assert_eq!(v.tag, "v1.0.0");
        assert_eq!(v.commit, "4351ebd2805746d047a23588f8d3abe89f40f79f");
    }

    #[test]
    fn sanitizes_development_suffix_and_keywords() {
        assert_eq!(
            sanitize_ident("logger_configurator/development"),
            ("logger_configurator_development".to_owned(), true)
        );
        assert_eq!(sanitize_ident("type"), ("r#type".to_owned(), false));
        assert_eq!(sanitize_ident("endpoint"), ("endpoint".to_owned(), false));
    }

    #[test]
    fn converts_enum_variants_to_pascal_case() {
        assert_eq!(
            to_pascal_case("underscore_escaping_without_suffixes/development"),
            "UnderscoreEscapingWithoutSuffixesDevelopment"
        );
        assert_eq!(to_pascal_case("trace_based"), "TraceBased");
    }

    #[test]
    fn detects_recursive_cycles_and_generates_boxed_fields() {
        let schema = r##"{
            "title": "RootCfg",
            "type": "object",
            "additionalProperties": false,
            "required": ["file_format"],
            "properties": {
                "file_format": { "type": "string" },
                "sampler": { "$ref": "#/$defs/Sampler" }
            },
            "$defs": {
                "Sampler": {
                    "type": "object",
                    "additionalProperties": { "type": ["object", "null"] },
                    "minProperties": 1,
                    "maxProperties": 1,
                    "properties": {
                        "parent_based": { "$ref": "#/$defs/ParentBased" }
                    }
                },
                "ParentBased": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "root": { "$ref": "#/$defs/Sampler" }
                    }
                }
            }
        }"##;
        let v = UpstreamVersion {
            tag: "v1.0.0".to_owned(),
            commit: "0000".to_owned(),
            repo: "https://example.invalid/repo".to_owned(),
        };
        let code = generate_rust_schema(schema, &v).unwrap();
        assert!(code.contains("pub parent_based: Option<Box<ParentBased>>"));
        assert!(code.contains("pub root: Option<Box<Sampler>>"));
        assert!(code.contains("pub additional_properties: BTreeMap<String, YamlNode>"));
        assert!(code.contains("#[serde(deny_unknown_fields)]"));
    }

    #[test]
    fn merges_extension_json_schema_with_cross_file_refs_maps_and_one_of() {
        let upstream = r##"{
            "title": "RootCfg",
            "type": "object",
            "additionalProperties": false,
            "required": ["file_format"],
            "properties": {
                "file_format": { "type": "string" },
                "distribution": { "$ref": "#/$defs/Distribution" }
            },
            "$defs": {
                "Distribution": {
                    "type": "object",
                    "additionalProperties": { "type": "object" }
                },
                "SharedItem": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "name": { "type": "string" }
                    },
                    "required": ["name"]
                }
            }
        }"##;
        let extensions = r##"{
            "$defs": {
                "Distribution": {
                    "type": "object",
                    "properties": {
                        "otlp_mmap": { "$ref": "#/$defs/OtlpMmapDist" }
                    }
                },
                "OtlpMmapDist": {
                    "type": ["object", "null"],
                    "additionalProperties": false,
                    "properties": {
                        "items": {
                            "type": "array",
                            "items": { "$ref": "upstream/opentelemetry_configuration.json#/$defs/SharedItem" }
                        },
                        "policies": {
                            "type": "object",
                            "additionalProperties": { "$ref": "#/$defs/SharedItem" }
                        },
                        "signals": { "$ref": "#/$defs/StringOrStringList" }
                    }
                },
                "StringOrStringList": {
                    "oneOf": [
                        { "type": "array", "items": { "type": "string" } },
                        { "type": "string" }
                    ]
                }
            }
        }"##;
        let v = UpstreamVersion {
            tag: "v1.0.0".to_owned(),
            commit: "0000".to_owned(),
            repo: "https://example.invalid/repo".to_owned(),
        };
        let code = generate_rust_schema_with_extensions(upstream, Some(extensions), &v).unwrap();
        assert!(code.contains("pub otlp_mmap: Option<OtlpMmapDist>,"));
        assert!(code.contains("pub additional_properties: BTreeMap<String, YamlNode>,"));
        assert!(code.contains("pub items: Vec<SharedItem>,"));
        assert!(code.contains("pub policies: BTreeMap<String, SharedItem>,"));
        assert!(code.contains("pub enum StringOrStringList {"));
        assert!(code.contains("List(Vec<String>),"));
        assert!(code.contains("Str(String),"));
    }
}
