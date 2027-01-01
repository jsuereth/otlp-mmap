#![deny(unsafe_code)]

//! Hardened YAML configuration file reader, bounded `serde-saphyr` AST parser,
//! injection-proof scalar `${ENV:-default}` substitution, and `YamlNode` Serde deserializer.

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde::de::{
    self, DeserializeSeed, Deserializer, EnumAccess, IntoDeserializer, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use std::collections::HashMap;
use std::fmt;
use std::fs::OpenOptions;
use std::io::Read;
use std::path::Path;

/// Maximum configuration file size accepted on disk (`1 MiB`).
pub const MAX_CONFIG_FILE_BYTES: usize = 1024 * 1024;
/// Maximum YAML structural nesting depth enforced by `serde-saphyr::Budget`.
pub const MAX_YAML_DEPTH: usize = 32;
/// Maximum YAML aliases (`*ref`) enforced by `serde-saphyr::Budget`.
pub const MAX_YAML_ALIASES: usize = 64;
/// Maximum YAML anchors (`&anchor`) enforced by `serde-saphyr::Budget`.
pub const MAX_YAML_ANCHORS: usize = 64;
/// Maximum YAML parser events enforced by `serde-saphyr::Budget`.
pub const MAX_YAML_EVENTS: usize = 50_000;
/// Maximum length of a single substituted scalar value (`64 KiB`).
pub const MAX_SUBSTITUTED_SCALAR_BYTES: usize = 64 * 1024;
/// Maximum cumulative substituted bytes across an entire config document (`2 MiB`).
pub const MAX_TOTAL_SUBSTITUTED_BYTES: usize = 2 * 1024 * 1024;

/// Reads a configuration file safely using `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`,
/// verifying `S_ISREG` via `fstat`, and capping read bytes at `MAX_CONFIG_FILE_BYTES`.
pub fn read_config_file_hardened(path: &Path) -> Result<String> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC);
    }

    let file = opts
        .open(path)
        .with_context(|| format!("failed to open config file '{}'", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("failed to stat config file '{}'", path.display()))?;
    if !meta.file_type().is_file() {
        bail!(
            "config path '{}' must be a regular file (symlinks, FIFOs, and directories are rejected)",
            path.display()
        );
    }
    if meta.len() > MAX_CONFIG_FILE_BYTES as u64 {
        bail!(
            "config file '{}' size ({} bytes) exceeds maximum allowed {} bytes",
            path.display(),
            meta.len(),
            MAX_CONFIG_FILE_BYTES
        );
    }

    let mut raw = Vec::with_capacity((meta.len() as usize).min(MAX_CONFIG_FILE_BYTES));
    let mut bounded = file.take((MAX_CONFIG_FILE_BYTES as u64) + 1);
    bounded
        .read_to_end(&mut raw)
        .with_context(|| format!("failed to read config file '{}'", path.display()))?;
    if raw.len() > MAX_CONFIG_FILE_BYTES {
        bail!(
            "config file '{}' exceeded maximum allowed {} bytes while reading",
            path.display(),
            MAX_CONFIG_FILE_BYTES
        );
    }
    String::from_utf8(raw)
        .with_context(|| format!("config file '{}' is not valid UTF-8", path.display()))
}

/// Environment lookup abstraction (production uses `std::env::var`, tests use deterministic maps).
pub trait EnvLookup {
    fn get_var(&self, name: &str) -> Option<String>;
}

/// Production environment lookup backed by `std::env::var`.
pub struct ProcessEnv;

impl EnvLookup for ProcessEnv {
    fn get_var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

impl EnvLookup for HashMap<String, String> {
    fn get_var(&self, name: &str) -> Option<String> {
        self.get(name).cloned()
    }
}

/// Intermediate bounded YAML AST parsed by `serde-saphyr` BEFORE env substitution.
///
/// Performing `${VAR:-default}` substitution strictly on string leaves guarantees
/// that untrusted environment variable values containing newlines or YAML syntax can NEVER
/// inject new YAML keys or structure.
#[derive(Debug, Clone, PartialEq)]
pub enum YamlNode {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
    Seq(Vec<YamlNode>),
    Map(Vec<(String, YamlNode)>),
}

/// Span-preserving AST deserialized directly from `serde-saphyr` so env substitution can
/// distinguish plain (unquoted) YAML scalars from quoted/block/`!!str` scalars per
/// OpenTelemetry Declarative Configuration `1.0`.
enum RawYamlNode {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
    Seq(Vec<serde_saphyr::Spanned<RawYamlNode>>),
    Map(Vec<(String, serde_saphyr::Spanned<RawYamlNode>)>),
}

impl<'de> Deserialize<'de> for RawYamlNode {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RawNodeVisitor;

        impl<'de> Visitor<'de> for RawNodeVisitor {
            type Value = RawYamlNode;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any valid YAML value")
            }

            fn visit_unit<E>(self) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Null)
            }

            fn visit_none<E>(self) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Null)
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Int(v))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::UInt(v))
            }

            fn visit_f64<E>(self, v: f64) -> std::result::Result<RawYamlNode, E>
            where
                E: de::Error,
            {
                if !v.is_finite() {
                    return Err(E::custom("non-finite floating-point value is not allowed"));
                }
                Ok(RawYamlNode::Float(v))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Str(v.to_owned()))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<RawYamlNode, E> {
                Ok(RawYamlNode::Str(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<RawYamlNode, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element::<serde_saphyr::Spanned<RawYamlNode>>()? {
                    items.push(elem);
                }
                Ok(RawYamlNode::Seq(items))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<RawYamlNode, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut entries = Vec::new();
                while let Some((k, v)) =
                    map.next_entry::<String, serde_saphyr::Spanned<RawYamlNode>>()?
                {
                    entries.push((k, v));
                }
                Ok(RawYamlNode::Map(entries))
            }
        }

        deserializer.deserialize_any(RawNodeVisitor)
    }
}

impl<'de> Deserialize<'de> for YamlNode {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct NodeVisitor;

        impl<'de> Visitor<'de> for NodeVisitor {
            type Value = YamlNode;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any valid YAML value")
            }

            fn visit_unit<E>(self) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Null)
            }

            fn visit_none<E>(self) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Null)
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Int(v))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::UInt(v))
            }

            fn visit_f64<E>(self, v: f64) -> std::result::Result<YamlNode, E>
            where
                E: de::Error,
            {
                if !v.is_finite() {
                    return Err(E::custom("non-finite floating-point value is not allowed"));
                }
                Ok(YamlNode::Float(v))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Str(v.to_owned()))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<YamlNode, E> {
                Ok(YamlNode::Str(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<YamlNode, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element::<YamlNode>()? {
                    items.push(elem);
                }
                Ok(YamlNode::Seq(items))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<YamlNode, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut entries = Vec::new();
                while let Some((k, v)) = map.next_entry::<String, YamlNode>()? {
                    entries.push((k, v));
                }
                Ok(YamlNode::Map(entries))
            }
        }

        deserializer.deserialize_any(NodeVisitor)
    }
}

/// Parses raw YAML with strict `serde-saphyr` budgets, substitutes `${ENV:-default}` on
/// scalar string leaves, and deserializes into `T`.
pub fn parse_yaml_with_env<T, E>(yaml: &str, env: &E) -> Result<T>
where
    T: for<'de> Deserialize<'de>,
    E: EnvLookup,
{
    if yaml.len() > MAX_CONFIG_FILE_BYTES {
        bail!(
            "YAML input size ({} bytes) exceeds maximum allowed {} bytes",
            yaml.len(),
            MAX_CONFIG_FILE_BYTES
        );
    }

    let options = serde_saphyr::options! {
        budget: serde_saphyr::budget! {
            max_reader_input_bytes: Some(MAX_CONFIG_FILE_BYTES),
            max_depth: MAX_YAML_DEPTH,
            max_aliases: MAX_YAML_ALIASES,
            max_anchors: MAX_YAML_ANCHORS,
            max_events: MAX_YAML_EVENTS,
            max_documents: 1,
        },
        duplicate_keys: serde_saphyr::DuplicateKeyPolicy::Error,
        non_finite_float_policy: serde_saphyr::NonFiniteFloatPolicy::RejectAlways,
    };

    let raw_ast: serde_saphyr::Spanned<RawYamlNode> =
        serde_saphyr::from_str_with_options(yaml, options)
            .map_err(|e| anyhow::anyhow!("YAML parse error: {e}"))?;

    let mut total_bytes = 0usize;
    let ast = substitute_raw_node(raw_ast, yaml, env, &mut total_bytes, 0)?;

    T::deserialize(YamlNodeDeserializer(ast))
        .map_err(|e| anyhow::anyhow!("configuration schema error: {e}"))
}

/// Returns `true` if the YAML scalar defined at `loc` was written in plain (unquoted) style
/// without an explicit `!!str` tag, so post-substitution YAML 1.2 scalar typing applies.
fn is_plain_unquoted_scalar(yaml: &str, loc: &serde_saphyr::Location) -> bool {
    let Some(offset) = loc
        .span()
        .byte_offset()
        .and_then(|o| usize::try_from(o).ok())
    else {
        return true;
    };
    let bytes = yaml.as_bytes();
    if offset >= bytes.len() {
        return true;
    }
    if matches!(bytes[offset], b'"' | b'\'' | b'|' | b'>') {
        return false;
    }
    if yaml.is_char_boundary(offset) {
        let rest = &yaml[offset..];
        if rest.starts_with("!!str") || rest.starts_with("!<tag:yaml.org,2002:str>") {
            return false;
        }
        let line_start = yaml[..offset].rfind('\n').map_or(0, |p| p + 1);
        let prefix = yaml[line_start..offset].trim_end();
        if prefix.ends_with("!!str") || prefix.ends_with("!<tag:yaml.org,2002:str>") {
            return false;
        }
    }
    true
}

fn substitute_raw_node<E: EnvLookup>(
    node: serde_saphyr::Spanned<RawYamlNode>,
    yaml: &str,
    env: &E,
    total_bytes: &mut usize,
    depth: usize,
) -> Result<YamlNode> {
    if depth > MAX_YAML_DEPTH {
        bail!("YAML nesting depth exceeds maximum allowed {MAX_YAML_DEPTH}");
    }
    let defined = node.defined;
    match node.value {
        RawYamlNode::Null => Ok(YamlNode::Null),
        RawYamlNode::Bool(b) => Ok(YamlNode::Bool(b)),
        RawYamlNode::Int(i) => Ok(YamlNode::Int(i)),
        RawYamlNode::UInt(u) => Ok(YamlNode::UInt(u)),
        RawYamlNode::Float(f) => Ok(YamlNode::Float(f)),
        RawYamlNode::Str(s) => {
            let is_plain = is_plain_unquoted_scalar(yaml, &defined);
            substitute_scalar(s, is_plain, env, total_bytes)
        }
        RawYamlNode::Seq(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(substitute_raw_node(
                    item,
                    yaml,
                    env,
                    total_bytes,
                    depth + 1,
                )?);
            }
            Ok(YamlNode::Seq(out))
        }
        RawYamlNode::Map(entries) => {
            // Per OpenTelemetry Declarative Configuration spec, env substitution applies
            // strictly to scalar values, never mapping keys.
            let mut out = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                let sv = substitute_raw_node(v, yaml, env, total_bytes, depth + 1)?;
                out.push((k, sv));
            }
            Ok(YamlNode::Map(out))
        }
    }
}

/// Validates `[A-Za-z_][A-Za-z0-9_]*` per OTel Declarative Configuration ABNF.
fn is_valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Single-pass, non-recursive `${VAR}`, `${env:VAR}`, `${VAR:-default}`, `${env:VAR:-default}`
/// substitution per OpenTelemetry Declarative Configuration `1.0`.
///
/// Scans left-to-right identifying `$$` escape sequences BEFORE matching `${...}` references
/// so nested escapes (e.g. `${UNSET:-$${UNSET}}`, `$${VAR}`, `$$${VAR}`) resolve cleanly,
/// and applies YAML 1.2 Core Schema scalar typing to plain (unquoted) substituted values.
fn substitute_scalar<E: EnvLookup>(
    input: String,
    is_plain_unquoted: bool,
    env: &E,
    total_bytes: &mut usize,
) -> Result<YamlNode> {
    if !input.contains('$') {
        return Ok(YamlNode::Str(input));
    }

    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut seg_start = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'$' {
            substitute_segment(&input[seg_start..i], env, total_bytes, &mut out)?;
            if out.len().saturating_add(1) > MAX_SUBSTITUTED_SCALAR_BYTES {
                bail!(
                    "substituted scalar exceeds maximum allowed {MAX_SUBSTITUTED_SCALAR_BYTES} bytes"
                );
            }
            out.push('$');
            i += 2;
            seg_start = i;
        } else {
            i += 1;
        }
    }
    substitute_segment(&input[seg_start..], env, total_bytes, &mut out)?;

    if is_plain_unquoted {
        parse_yaml12_scalar(out)
    } else {
        Ok(YamlNode::Str(out))
    }
}

fn substitute_segment<E: EnvLookup>(
    seg: &str,
    env: &E,
    total_bytes: &mut usize,
    out: &mut String,
) -> Result<()> {
    let bytes = seg.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            let start = i + 2;
            if let Some(rel_end) = seg[start..].find('}') {
                let expr = &seg[start..start + rel_end];

                // Split optional `:-default`
                let (lhs, default_val) = match expr.find(":-") {
                    Some(pos) => (&expr[..pos], Some(&expr[pos + 2..])),
                    None => (expr, None),
                };

                // Optional `prefix:` before variable name (only `env` is allowed!)
                let var_name = match lhs.find(':') {
                    Some(colon) => {
                        let prefix = &lhs[..colon];
                        if prefix != "env" {
                            bail!(
                                "unsupported substitution prefix '{prefix}:' in '${{{expr}}}'; only 'env:' is permitted"
                            );
                        }
                        &lhs[colon + 1..]
                    }
                    None => lhs,
                };

                if !is_valid_env_name(var_name) {
                    bail!(
                        "invalid environment variable name '{var_name}' in '${{{expr}}}' (must match [A-Za-z_][A-Za-z0-9_]*)"
                    );
                }

                let resolved = match env.get_var(var_name) {
                    Some(v) if !v.is_empty() => {
                        if v.len() > MAX_SUBSTITUTED_SCALAR_BYTES {
                            bail!(
                                "environment variable '{var_name}' length ({} bytes) exceeds maximum {} bytes",
                                v.len(),
                                MAX_SUBSTITUTED_SCALAR_BYTES
                            );
                        }
                        Some(v)
                    }
                    _ => default_val.map(str::to_owned),
                };

                if let Some(val) = resolved {
                    if out.len().saturating_add(val.len()) > MAX_SUBSTITUTED_SCALAR_BYTES {
                        bail!(
                            "substituted scalar exceeds maximum allowed {MAX_SUBSTITUTED_SCALAR_BYTES} bytes"
                        );
                    }
                    *total_bytes = total_bytes.saturating_add(val.len());
                    if *total_bytes > MAX_TOTAL_SUBSTITUTED_BYTES {
                        bail!(
                            "cumulative environment substitution exceeds maximum allowed {MAX_TOTAL_SUBSTITUTED_BYTES} bytes"
                        );
                    }
                    out.push_str(&val);
                }

                i = start + rel_end + 1;
                continue;
            }
        }
        let ch = seg[i..].chars().next().expect("valid UTF-8");
        if out.len().saturating_add(ch.len_utf8()) > MAX_SUBSTITUTED_SCALAR_BYTES {
            bail!(
                "substituted scalar exceeds maximum allowed {MAX_SUBSTITUTED_SCALAR_BYTES} bytes"
            );
        }
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(())
}

/// Parses a YAML 1.2 Core Schema integer (`[-+]?[0-9]+`, `0x[0-9a-fA-F]+`, or `0o[0-7]+`)
/// into a signed `i64`.
pub(crate) fn parse_yaml12_i64(s: &str) -> Option<i64> {
    if let Some(hex) = s.strip_prefix("0x") {
        if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return i64::from_str_radix(hex, 16).ok();
        }
        return None;
    }
    if let Some(oct) = s.strip_prefix("0o") {
        if !oct.is_empty() && oct.bytes().all(|b| matches!(b, b'0'..=b'7')) {
            return i64::from_str_radix(oct, 8).ok();
        }
        return None;
    }
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return s.parse::<i64>().ok();
    }
    None
}

/// Parses a YAML 1.2 Core Schema non-negative integer (`+?[0-9]+`, `0x[0-9a-fA-F]+`,
/// or `0o[0-7]+`) into an unsigned `u64`.
pub(crate) fn parse_yaml12_u64(s: &str) -> Option<u64> {
    if let Some(hex) = s.strip_prefix("0x") {
        if !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return u64::from_str_radix(hex, 16).ok();
        }
        return None;
    }
    if let Some(oct) = s.strip_prefix("0o") {
        if !oct.is_empty() && oct.bytes().all(|b| matches!(b, b'0'..=b'7')) {
            return u64::from_str_radix(oct, 8).ok();
        }
        return None;
    }
    let digits = s.strip_prefix('+').unwrap_or(s);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return digits.parse::<u64>().ok();
    }
    None
}

/// Returns `true` if `s` matches YAML 1.2 Core Schema floating-point syntax
/// `[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?` (with either a decimal point
/// or an exponent, since pure integers are handled separately).
fn is_yaml12_float_syntax(s: &str) -> bool {
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    let (mantissa, has_exp) = match body.find(['e', 'E']) {
        Some(pos) => {
            let exp = &body[pos + 1..];
            let exp_digits = exp.strip_prefix(['+', '-']).unwrap_or(exp);
            if exp_digits.is_empty() || !exp_digits.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            (&body[..pos], true)
        }
        None => (body, false),
    };
    if let Some((int_part, frac_part)) = mantissa.split_once('.') {
        (!int_part.is_empty() || !frac_part.is_empty())
            && int_part.bytes().all(|b| b.is_ascii_digit())
            && frac_part.bytes().all(|b| b.is_ascii_digit())
    } else {
        has_exp && !mantissa.is_empty() && mantissa.bytes().all(|b| b.is_ascii_digit())
    }
}

/// Applies YAML 1.2 Core Schema scalar tag resolution to a plain (unquoted) post-substitution
/// value per OpenTelemetry Declarative Configuration `1.0`.
fn parse_yaml12_scalar(out: String) -> Result<YamlNode> {
    match out.as_str() {
        "" | "~" | "null" | "Null" | "NULL" => return Ok(YamlNode::Null),
        "true" | "True" | "TRUE" => return Ok(YamlNode::Bool(true)),
        "false" | "False" | "FALSE" => return Ok(YamlNode::Bool(false)),
        ".inf" | "+.inf" | "-.inf" | ".Inf" | "+.Inf" | "-.Inf" | ".INF" | "+.INF" | "-.INF"
        | ".nan" | ".NaN" | ".NAN" => {
            bail!("non-finite floating-point value '{out}' is not allowed");
        }
        _ => {}
    }

    if let Some(i) = parse_yaml12_i64(&out) {
        return Ok(YamlNode::Int(i));
    }
    if let Some(u) = parse_yaml12_u64(&out) {
        return Ok(YamlNode::UInt(u));
    }
    if is_yaml12_float_syntax(&out)
        && let Ok(f) = out.parse::<f64>()
    {
        if !f.is_finite() {
            bail!("non-finite floating-point value '{out}' is not allowed");
        }
        return Ok(YamlNode::Float(f));
    }

    Ok(YamlNode::Str(out))
}

// ---------------------------------------------------------------------------
// Typed Serde Deserializer over `YamlNode`
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct NodeDeError(String);

impl fmt::Display for NodeDeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NodeDeError {}

impl de::Error for NodeDeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

struct YamlNodeDeserializer(YamlNode);

impl YamlNodeDeserializer {
    fn parse_bool_str(s: &str) -> std::result::Result<bool, NodeDeError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            other => Err(NodeDeError(format!(
                "expected boolean ('true' or 'false'), got '{other}'"
            ))),
        }
    }

    fn parse_i64_str(s: &str) -> std::result::Result<i64, NodeDeError> {
        parse_yaml12_i64(s.trim())
            .ok_or_else(|| NodeDeError(format!("expected signed integer, got '{s}'")))
    }

    fn parse_u64_str(s: &str) -> std::result::Result<u64, NodeDeError> {
        parse_yaml12_u64(s.trim())
            .ok_or_else(|| NodeDeError(format!("expected unsigned integer, got '{s}'")))
    }

    fn parse_f64_str(s: &str) -> std::result::Result<f64, NodeDeError> {
        let v = s
            .trim()
            .parse::<f64>()
            .map_err(|_| NodeDeError(format!("expected finite float, got '{s}'")))?;
        if !v.is_finite() {
            return Err(NodeDeError(format!(
                "non-finite float '{s}' is not permitted"
            )));
        }
        Ok(v)
    }
}

impl<'de> Deserializer<'de> for YamlNodeDeserializer {
    type Error = NodeDeError;

    fn deserialize_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Null => visitor.visit_unit(),
            YamlNode::Bool(b) => visitor.visit_bool(b),
            YamlNode::Int(i) => visitor.visit_i64(i),
            YamlNode::UInt(u) => visitor.visit_u64(u),
            YamlNode::Float(f) => visitor.visit_f64(f),
            YamlNode::Str(s) => visitor.visit_string(s),
            YamlNode::Seq(items) => visitor.visit_seq(NodeSeqAccess(items.into_iter())),
            YamlNode::Map(entries) => visitor.visit_map(NodeMapAccess {
                iter: entries.into_iter(),
                pending_val: None,
            }),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Bool(b) => visitor.visit_bool(b),
            YamlNode::Str(s) => visitor.visit_bool(Self::parse_bool_str(&s)?),
            other => Err(NodeDeError(format!("expected bool, found {other:?}"))),
        }
    }

    fn deserialize_i8<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i16<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i32<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_i64(visitor)
    }

    fn deserialize_i64<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Int(i) => visitor.visit_i64(i),
            YamlNode::UInt(u) => i64::try_from(u)
                .map_err(|_| NodeDeError(format!("integer {u} out of i64 range")))
                .and_then(|i| visitor.visit_i64(i)),
            YamlNode::Str(s) => visitor.visit_i64(Self::parse_i64_str(&s)?),
            other => Err(NodeDeError(format!("expected integer, found {other:?}"))),
        }
    }

    fn deserialize_u8<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u16<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u32<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_u64(visitor)
    }

    fn deserialize_u64<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::UInt(u) => visitor.visit_u64(u),
            YamlNode::Int(i) if i >= 0 => visitor.visit_u64(i as u64),
            YamlNode::Str(s) => visitor.visit_u64(Self::parse_u64_str(&s)?),
            other => Err(NodeDeError(format!(
                "expected non-negative integer, found {other:?}"
            ))),
        }
    }

    fn deserialize_f32<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_f64(visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Float(f) => visitor.visit_f64(f),
            YamlNode::Int(i) => visitor.visit_f64(i as f64),
            YamlNode::UInt(u) => visitor.visit_f64(u as f64),
            YamlNode::Str(s) => visitor.visit_f64(Self::parse_f64_str(&s)?),
            other => Err(NodeDeError(format!("expected float, found {other:?}"))),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_string(visitor)
    }

    fn deserialize_str<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_string(visitor)
    }

    fn deserialize_string<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Str(s) => visitor.visit_string(s),
            YamlNode::Int(i) => visitor.visit_string(i.to_string()),
            YamlNode::UInt(u) => visitor.visit_string(u.to_string()),
            YamlNode::Float(f) => visitor.visit_string(f.to_string()),
            YamlNode::Bool(b) => visitor.visit_string(b.to_string()),
            other => Err(NodeDeError(format!("expected string, found {other:?}"))),
        }
    }

    fn deserialize_bytes<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_any(visitor)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_any(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Null => visitor.visit_none(),
            other => visitor.visit_some(YamlNodeDeserializer(other)),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Null => visitor.visit_unit(),
            YamlNode::Map(m) if m.is_empty() => visitor.visit_unit(),
            other => Err(NodeDeError(format!(
                "expected null or empty map, found {other:?}"
            ))),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Seq(items) => visitor.visit_seq(NodeSeqAccess(items.into_iter())),
            other => Err(NodeDeError(format!("expected sequence, found {other:?}"))),
        }
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_seq(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Map(entries) => visitor.visit_map(NodeMapAccess {
                iter: entries.into_iter(),
                pending_val: None,
            }),
            YamlNode::Null => visitor.visit_map(NodeMapAccess {
                iter: Vec::new().into_iter(),
                pending_val: None,
            }),
            other => Err(NodeDeError(format!("expected mapping, found {other:?}"))),
        }
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_map(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            YamlNode::Str(variant) => visitor.visit_enum(variant.into_deserializer()),
            YamlNode::Map(mut entries) => {
                if entries.len() != 1 {
                    return Err(NodeDeError(format!(
                        "expected single-key enum mapping, got {} entries",
                        entries.len()
                    )));
                }
                let (k, v) = entries.remove(0);
                visitor.visit_enum(NodeEnumAccess { key: k, value: v })
            }
            other => Err(NodeDeError(format!(
                "expected enum string or single-key mapping, found {other:?}"
            ))),
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        self.deserialize_string(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(
        self,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }
}

struct NodeSeqAccess(std::vec::IntoIter<YamlNode>);

impl<'de> SeqAccess<'de> for NodeSeqAccess {
    type Error = NodeDeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> std::result::Result<Option<T::Value>, Self::Error> {
        match self.0.next() {
            Some(v) => seed.deserialize(YamlNodeDeserializer(v)).map(Some),
            None => Ok(None),
        }
    }
}

struct NodeMapAccess {
    iter: std::vec::IntoIter<(String, YamlNode)>,
    pending_val: Option<YamlNode>,
}

impl<'de> MapAccess<'de> for NodeMapAccess {
    type Error = NodeDeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> std::result::Result<Option<K::Value>, Self::Error> {
        match self.iter.next() {
            Some((k, v)) => {
                self.pending_val = Some(v);
                seed.deserialize(k.into_deserializer()).map(Some)
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        let v = self
            .pending_val
            .take()
            .ok_or_else(|| NodeDeError("map value requested without key".to_owned()))?;
        seed.deserialize(YamlNodeDeserializer(v))
    }
}

struct NodeEnumAccess {
    key: String,
    value: YamlNode,
}

impl<'de> EnumAccess<'de> for NodeEnumAccess {
    type Error = NodeDeError;
    type Variant = NodeVariantAccess;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> std::result::Result<(V::Value, Self::Variant), Self::Error> {
        let variant = seed.deserialize(self.key.into_deserializer())?;
        Ok((variant, NodeVariantAccess(self.value)))
    }
}

struct NodeVariantAccess(YamlNode);

impl<'de> VariantAccess<'de> for NodeVariantAccess {
    type Error = NodeDeError;

    fn unit_variant(self) -> std::result::Result<(), Self::Error> {
        match self.0 {
            YamlNode::Null => Ok(()),
            YamlNode::Map(m) if m.is_empty() => Ok(()),
            other => Err(NodeDeError(format!(
                "expected empty mapping or null for unit variant, found {other:?}"
            ))),
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> std::result::Result<T::Value, Self::Error> {
        seed.deserialize(YamlNodeDeserializer(self.0))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        YamlNodeDeserializer(self.0).deserialize_seq(visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        YamlNodeDeserializer(self.0).deserialize_struct("", fields, visitor)
    }
}
