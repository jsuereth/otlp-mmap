use opentelemetry::logs::AnyValue as OtelLogAnyValue;
use opentelemetry::trace::SpanContext as OtelSpanContext;
use opentelemetry::{Array as OtelArray, Key, KeyValue, Value as OtelValue};
use otlp_mmap_core::dict::DictionaryWriter;
use otlp_mmap_core::error::DictError;
use otlp_mmap_core::layout::MAX_TLV_DEPTH;
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef};
use std::time::{SystemTime, UNIX_EPOCH};

/// OTLP `SpanFlags` bit indicating `IS_REMOTE` is populated.
pub(crate) const SPAN_FLAGS_HAS_IS_REMOTE: u32 = 0x100;
/// OTLP `SpanFlags` bit indicating the referenced context is remote.
pub(crate) const SPAN_FLAGS_IS_REMOTE: u32 = 0x200;

/// Converts a `SystemTime` into Unix epoch nanoseconds (saturating safely at `0` / `u64::MAX`).
#[inline]
pub(crate) fn system_time_to_nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Converts an OpenTelemetry `SpanContext` into wire `SpanContext` with 8-bit W3C trace flags
/// (suitable for `LogRecord` and metric exemplar correlation).
#[inline]
pub(crate) fn otel_sc_to_wire_8bit(sc: &OtelSpanContext) -> SpanContext {
    SpanContext {
        trace_id: sc.trace_id().to_bytes(),
        span_id: sc.span_id().to_bytes(),
        flags: u32::from(sc.trace_flags().to_u8()) & 0xFF,
    }
}

/// Computes 32-bit OTLP `SpanFlags` for a span or link (`trace_flags | HAS_IS_REMOTE [| IS_REMOTE]`).
#[inline]
pub(crate) fn span_flags_32bit(trace_flags: u8, is_remote: bool) -> u32 {
    let mut flags = u32::from(trace_flags) | SPAN_FLAGS_HAS_IS_REMOTE;
    if is_remote {
        flags |= SPAN_FLAGS_IS_REMOTE;
    }
    flags
}

/// Converts an OpenTelemetry `Value` (attributes on Resource, Scope, Span, Metric) to `OwnedAnyValue`.
pub(crate) fn otel_value_to_owned_any(v: &OtelValue) -> OwnedAnyValue {
    match v {
        OtelValue::Bool(b) => OwnedAnyValue::Bool(*b),
        OtelValue::I64(i) => OwnedAnyValue::Int(*i),
        OtelValue::F64(d) => OwnedAnyValue::Double(*d),
        OtelValue::String(s) => OwnedAnyValue::String(s.as_str().to_owned()),
        OtelValue::Array(arr) => match arr {
            OtelArray::Bool(vs) => {
                OwnedAnyValue::Array(vs.iter().copied().map(OwnedAnyValue::Bool).collect())
            }
            OtelArray::I64(vs) => {
                OwnedAnyValue::Array(vs.iter().copied().map(OwnedAnyValue::Int).collect())
            }
            OtelArray::F64(vs) => {
                OwnedAnyValue::Array(vs.iter().copied().map(OwnedAnyValue::Double).collect())
            }
            OtelArray::String(vs) => OwnedAnyValue::Array(
                vs.iter()
                    .map(|s| OwnedAnyValue::String(s.as_str().to_owned()))
                    .collect(),
            ),
            _ => OwnedAnyValue::Empty,
        },
        _ => OwnedAnyValue::Empty,
    }
}

/// Converts an OpenTelemetry `logs::AnyValue` recursively into `OwnedAnyValue`,
/// interning nested map keys into Dictionary v2 and enforcing `MAX_TLV_DEPTH`.
pub(crate) fn otel_log_any_to_owned_any(
    dict: &DictionaryWriter,
    v: &OtelLogAnyValue,
    depth: usize,
) -> Result<OwnedAnyValue, DictError> {
    if depth > MAX_TLV_DEPTH {
        return Ok(OwnedAnyValue::Empty);
    }
    match v {
        OtelLogAnyValue::Int(i) => Ok(OwnedAnyValue::Int(*i)),
        OtelLogAnyValue::Double(d) => Ok(OwnedAnyValue::Double(*d)),
        OtelLogAnyValue::String(s) => Ok(OwnedAnyValue::String(s.as_str().to_owned())),
        OtelLogAnyValue::Boolean(b) => Ok(OwnedAnyValue::Bool(*b)),
        OtelLogAnyValue::Bytes(b) => Ok(OwnedAnyValue::Bytes(b.as_ref().clone())),
        OtelLogAnyValue::ListAny(items) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Ok(OwnedAnyValue::Empty);
            }
            let mut out = Vec::with_capacity(items.len());
            for item in items.iter() {
                out.push(otel_log_any_to_owned_any(dict, item, depth + 1)?);
            }
            Ok(OwnedAnyValue::Array(out))
        }
        OtelLogAnyValue::Map(map) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Ok(OwnedAnyValue::Empty);
            }
            let mut entries: Vec<(&Key, &OtelLogAnyValue)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.as_str().as_bytes().cmp(b.0.as_str().as_bytes()));
            let mut out = Vec::with_capacity(entries.len());
            for (k, val) in entries {
                let key_ref = dict.intern_string(k.as_str())?;
                let owned_val = otel_log_any_to_owned_any(dict, val, depth + 1)?;
                out.push(OwnedTlvAttr {
                    key_ref: key_ref as u64,
                    value: owned_val,
                });
            }
            Ok(OwnedAnyValue::KvList(out))
        }
        _ => Ok(OwnedAnyValue::Empty),
    }
}

/// Converts OpenTelemetry `KeyValue` attributes into `OwnedTlvAttr`s, counting any keys
/// that could not be interned as dropped.
pub(crate) fn convert_kvs_with_drops<'a>(
    dict: &DictionaryWriter,
    kvs: impl IntoIterator<Item = &'a KeyValue>,
) -> (Vec<OwnedTlvAttr>, u32) {
    let iter = kvs.into_iter();
    let (lo, _) = iter.size_hint();
    let mut out = Vec::with_capacity(lo);
    let mut dropped = 0u32;
    for kv in iter {
        if kv.key.as_str().is_empty() {
            continue;
        }
        match dict.intern_string(kv.key.as_str()) {
            Ok(key_ref) => out.push(OwnedTlvAttr {
                key_ref: key_ref as u64,
                value: otel_value_to_owned_any(&kv.value),
            }),
            Err(_) => {
                dropped = dropped.saturating_add(1);
            }
        }
    }
    (out, dropped)
}

/// Deduplicates attributes by key (last-write-wins) and sorts canonically by key bytes,
/// dropping invalid empty attribute keys (`""`) per OpenTelemetry common spec.
///
/// Used for metric attribute sets and async series identity so duplicate keys
/// (e.g., `[("k", "1"), ("k", "2")]`) collapse identically to OTel `attribute.Set`.
pub(crate) fn canonicalize_metric_attrs(kvs: &[KeyValue]) -> Vec<KeyValue> {
    if kvs.is_empty() {
        return Vec::new();
    }
    let mut indexed: Vec<(usize, &KeyValue)> = kvs
        .iter()
        .enumerate()
        .filter(|(_, kv)| !kv.key.as_str().is_empty())
        .collect();
    if indexed.is_empty() {
        return Vec::new();
    }
    // Sort by key ascending, then original index ascending so last occurrence comes last.
    indexed.sort_by(|(ia, a), (ib, b)| {
        a.key
            .as_str()
            .as_bytes()
            .cmp(b.key.as_str().as_bytes())
            .then_with(|| ia.cmp(ib))
    });
    let mut out: Vec<KeyValue> = Vec::with_capacity(indexed.len());
    for (_, kv) in indexed {
        if let Some(last) = out.last_mut()
            && last.key.as_str() == kv.key.as_str()
        {
            *last = kv.clone();
            continue;
        }
        out.push(kv.clone());
    }
    out
}

/// Computes the maximum nesting depth of an `OwnedAnyValue` (`0` for scalars).
fn owned_val_depth(v: &OwnedAnyValue) -> usize {
    match v {
        OwnedAnyValue::Array(items) => 1 + items.iter().map(owned_val_depth).max().unwrap_or(0),
        OwnedAnyValue::KvList(kvs) => {
            1 + kvs
                .iter()
                .map(|kv| owned_val_depth(&kv.value))
                .max()
                .unwrap_or(0)
        }
        _ => 0,
    }
}

#[inline]
fn scalar_as_ref(v: &OwnedAnyValue) -> AnyValueRef<'_> {
    match v {
        OwnedAnyValue::Empty => AnyValueRef::Empty,
        OwnedAnyValue::String(s) => AnyValueRef::String(s.as_str()),
        OwnedAnyValue::Bool(b) => AnyValueRef::Bool(*b),
        OwnedAnyValue::Int(i) => AnyValueRef::Int(*i),
        OwnedAnyValue::Double(d) => AnyValueRef::Double(*d),
        OwnedAnyValue::Bytes(b) => AnyValueRef::Bytes(b.as_slice()),
        OwnedAnyValue::ValueRef(r) => AnyValueRef::ValueRef(*r),
        OwnedAnyValue::Array(_) | OwnedAnyValue::KvList(_) => AnyValueRef::Empty,
    }
}

enum FlatNode<'a> {
    Scalar(AnyValueRef<'a>),
    ArrayRange(usize, usize),
    KvRange(usize, usize),
}

struct LevelPlan<'a> {
    vals: Vec<FlatNode<'a>>,
    attrs: Vec<(u64, FlatNode<'a>)>,
}

fn collect_node<'a>(
    v: &'a OwnedAnyValue,
    depth: usize,
    levels: &mut [LevelPlan<'a>],
) -> FlatNode<'a> {
    match v {
        OwnedAnyValue::Array(items) => {
            let child_depth = depth + 1;
            let start = levels[child_depth].vals.len();
            let mut collected = Vec::with_capacity(items.len());
            for item in items {
                collected.push(collect_node(item, child_depth, levels));
            }
            levels[child_depth].vals.extend(collected);
            let end = levels[child_depth].vals.len();
            FlatNode::ArrayRange(start, end)
        }
        OwnedAnyValue::KvList(kvs) => {
            let child_depth = depth + 1;
            let start = levels[child_depth].attrs.len();
            let mut collected = Vec::with_capacity(kvs.len());
            for kv in kvs {
                let node = collect_node(&kv.value, child_depth, levels);
                collected.push((kv.key_ref, node));
            }
            levels[child_depth].attrs.extend(collected);
            let end = levels[child_depth].attrs.len();
            FlatNode::KvRange(start, end)
        }
        _ => FlatNode::Scalar(scalar_as_ref(v)),
    }
}

fn resolve_node<'a>(
    node: &FlatNode<'a>,
    child_vals: &'a [AnyValueRef<'a>],
    child_attrs: &'a [TlvAttrRef<'a>],
) -> AnyValueRef<'a> {
    match *node {
        FlatNode::Scalar(r) => r,
        FlatNode::ArrayRange(s, e) => AnyValueRef::Array(&child_vals[s..e]),
        FlatNode::KvRange(s, e) => AnyValueRef::KvList(&child_attrs[s..e]),
    }
}

fn recurse_levels<'a, R>(
    depth: usize,
    levels: &[LevelPlan<'a>],
    child_vals: &[AnyValueRef<'_>],
    child_attrs: &[TlvAttrRef<'_>],
    has_body: bool,
    f: impl FnOnce(&[TlvAttrRef<'_>], Option<AnyValueRef<'_>>) -> R,
) -> R {
    let plan = &levels[depth];
    let cur_vals: Vec<AnyValueRef<'_>> = plan
        .vals
        .iter()
        .map(|n| resolve_node(n, child_vals, child_attrs))
        .collect();
    let cur_attrs: Vec<TlvAttrRef<'_>> = plan
        .attrs
        .iter()
        .map(|(kr, n)| TlvAttrRef::new(*kr, resolve_node(n, child_vals, child_attrs)))
        .collect();

    if depth == 0 {
        let body = if has_body {
            cur_vals.first().copied()
        } else {
            None
        };
        f(&cur_attrs, body)
    } else {
        recurse_levels(depth - 1, levels, &cur_vals, &cur_attrs, has_body, f)
    }
}

/// Converts owned TLV attributes and optional owned body into borrowed zero-copy refs
/// for `otlp-mmap-core` encoders with zero `unsafe` code and a flat scalar fast path.
pub(crate) fn with_tlv_refs<R>(
    attrs: &[OwnedTlvAttr],
    body: Option<&OwnedAnyValue>,
    f: impl FnOnce(&[TlvAttrRef<'_>], Option<AnyValueRef<'_>>) -> R,
) -> R {
    let mut max_depth = body.map(owned_val_depth).unwrap_or(0);
    for a in attrs {
        max_depth = max_depth.max(owned_val_depth(&a.value));
    }

    if max_depth == 0 {
        let flat_attrs: Vec<TlvAttrRef<'_>> = attrs
            .iter()
            .map(|a| TlvAttrRef::new(a.key_ref, scalar_as_ref(&a.value)))
            .collect();
        let flat_body = body.map(scalar_as_ref);
        return f(&flat_attrs, flat_body);
    }

    let mut levels: Vec<LevelPlan<'_>> = (0..=max_depth)
        .map(|_| LevelPlan {
            vals: Vec::new(),
            attrs: Vec::new(),
        })
        .collect();

    if let Some(b) = body {
        let node = collect_node(b, 0, &mut levels);
        levels[0].vals.push(node);
    }
    for a in attrs {
        let node = collect_node(&a.value, 0, &mut levels);
        levels[0].attrs.push((a.key_ref, node));
    }

    recurse_levels(max_depth, &levels, &[], &[], body.is_some(), f)
}
