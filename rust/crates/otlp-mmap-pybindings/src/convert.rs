use otlp_mmap_core::dict::{DictionaryReader, DictionaryWriter};
use otlp_mmap_core::error::{CoreError, DictError, ProtocolError};
use otlp_mmap_core::layout::MAX_TLV_DEPTH;
use otlp_mmap_core::tlv::{
    AnyValueRef, AnyValueView, OwnedAnyValue, OwnedTlvAttr, SpanContext, TlvAttrRef,
};
use pyo3::exceptions::{PyIOError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyAny, PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PySequence,
    PyString, PyTuple,
};

/// Uninterned attribute / body value extracted from Python while holding the GIL.
#[derive(Debug, Clone)]
pub(crate) enum RawValue {
    Empty,
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<RawValue>),
    KvList(Vec<(String, RawValue)>),
}

/// Lossless, hashable canonical representation for `AttributeSet` deduplication.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum CanonicalVal {
    Empty,
    String(String),
    Bool(bool),
    Int(i64),
    Double(u64),
    Bytes(Vec<u8>),
    Array(Vec<CanonicalVal>),
    KvList(Vec<(String, CanonicalVal)>),
}

impl RawValue {
    pub(crate) fn to_canonical(&self) -> CanonicalVal {
        match self {
            Self::Empty => CanonicalVal::Empty,
            Self::String(s) => CanonicalVal::String(s.clone()),
            Self::Bool(b) => CanonicalVal::Bool(*b),
            Self::Int(i) => CanonicalVal::Int(*i),
            Self::Double(d) => CanonicalVal::Double(d.to_bits()),
            Self::Bytes(b) => CanonicalVal::Bytes(b.clone()),
            Self::Array(items) => {
                CanonicalVal::Array(items.iter().map(Self::to_canonical).collect())
            }
            Self::KvList(kvs) => {
                let mut sorted: Vec<(String, CanonicalVal)> = kvs
                    .iter()
                    .map(|(k, v)| (k.clone(), v.to_canonical()))
                    .collect();
                sorted.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
                CanonicalVal::KvList(sorted)
            }
        }
    }

    /// Exact encoded TLV `AnyValue` byte size (lower bound if dict > 4 GiB, exact otherwise).
    /// Used BEFORE interning keys to guarantee zero dictionary spilling on oversized frames.
    pub(crate) fn encoded_any_size(&self) -> usize {
        match self {
            Self::Empty | Self::Bool(_) => 1,
            Self::String(s) => 1 + if s.len() <= 255 { 1 } else { 2 } + s.len(),
            Self::Bytes(b) => 1 + if b.len() <= 255 { 1 } else { 2 } + b.len(),
            Self::Int(i) => {
                if i32::try_from(*i).is_ok() {
                    1 + 4
                } else {
                    1 + 8
                }
            }
            Self::Double(_) => 1 + 8,
            Self::Array(items) => 1 + 2 + items.iter().map(Self::encoded_any_size).sum::<usize>(),
            Self::KvList(kvs) => {
                1 + 2
                    + kvs
                        .iter()
                        .map(|(_, v)| v.encoded_tlv_attr_size())
                        .sum::<usize>()
            }
        }
    }

    /// Exact encoded `TlvAttr` byte size (`1 B tag + 4 B u32 key_ref + value payload`).
    #[inline]
    pub(crate) fn encoded_tlv_attr_size(&self) -> usize {
        4 + self.encoded_any_size()
    }

    /// Interns any nested `KvList` keys and converts to `OwnedAnyValue`.
    pub(crate) fn intern(&self, dict: &DictionaryWriter) -> Result<OwnedAnyValue, DictError> {
        match self {
            Self::Empty => Ok(OwnedAnyValue::Empty),
            Self::String(s) => Ok(OwnedAnyValue::String(s.clone())),
            Self::Bool(b) => Ok(OwnedAnyValue::Bool(*b)),
            Self::Int(i) => Ok(OwnedAnyValue::Int(*i)),
            Self::Double(d) => Ok(OwnedAnyValue::Double(*d)),
            Self::Bytes(b) => Ok(OwnedAnyValue::Bytes(b.clone())),
            Self::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.intern(dict)?);
                }
                Ok(OwnedAnyValue::Array(out))
            }
            Self::KvList(kvs) => {
                let mut out = Vec::with_capacity(kvs.len());
                for (k, v) in kvs {
                    let kr = dict.intern_string(k)?;
                    out.push(OwnedTlvAttr {
                        key_ref: kr as u64,
                        value: v.intern(dict)?,
                    });
                }
                Ok(OwnedAnyValue::KvList(out))
            }
        }
    }
}

pub(crate) fn encoded_attrs_size(attrs: &[(String, RawValue)]) -> usize {
    attrs.iter().map(|(_, v)| v.encoded_tlv_attr_size()).sum()
}

pub(crate) fn intern_attrs(
    attrs: &[(String, RawValue)],
    dict: &DictionaryWriter,
) -> Result<Vec<OwnedTlvAttr>, DictError> {
    let mut out = Vec::with_capacity(attrs.len());
    for (k, v) in attrs {
        let kr = dict.intern_string(k)?;
        out.push(OwnedTlvAttr {
            key_ref: kr as u64,
            value: v.intern(dict)?,
        });
    }
    Ok(out)
}

/// Extracts a Python value into `RawValue`, enforcing `MAX_TLV_DEPTH = 64`.
pub(crate) fn py_to_raw_value(obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<RawValue> {
    if depth > MAX_TLV_DEPTH {
        return Err(PyValueError::new_err(format!(
            "TLV nesting depth exceeds maximum ({MAX_TLV_DEPTH})"
        )));
    }
    if obj.is_none() {
        return Ok(RawValue::Empty);
    }
    // Check bool BEFORE int because bool is a subclass of int in Python!
    if obj.is_instance_of::<PyBool>() {
        return Ok(RawValue::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        return Ok(RawValue::Int(obj.extract::<i64>()?));
    }
    if obj.is_instance_of::<PyFloat>() {
        return Ok(RawValue::Double(obj.extract::<f64>()?));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(RawValue::String(obj.extract::<String>()?));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(RawValue::Bytes(b.as_bytes().to_vec()));
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        return Ok(RawValue::Bytes(ba.to_vec()));
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        let mut items = Vec::with_capacity(d.len());
        for (k, v) in d.iter() {
            let key = k
                .extract::<String>()
                .or_else(|_| Ok::<_, PyErr>(k.str()?.to_string()))?;
            items.push((key, py_to_raw_value(&v, depth + 1)?));
        }
        return Ok(RawValue::KvList(items));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut items = Vec::with_capacity(list.len());
        for elem in list.iter() {
            items.push(py_to_raw_value(&elem, depth + 1)?);
        }
        return Ok(RawValue::Array(items));
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut items = Vec::with_capacity(tuple.len());
        for elem in tuple.iter() {
            items.push(py_to_raw_value(&elem, depth + 1)?);
        }
        return Ok(RawValue::Array(items));
    }
    if let Ok(mapping) = obj.cast::<PyMapping>() {
        let keys = mapping.keys()?;
        let mut items = Vec::with_capacity(keys.len());
        for k in keys.iter() {
            let v = mapping.get_item(&k)?;
            let key = k
                .extract::<String>()
                .or_else(|_| Ok::<_, PyErr>(k.str()?.to_string()))?;
            items.push((key, py_to_raw_value(&v, depth + 1)?));
        }
        return Ok(RawValue::KvList(items));
    }
    if let Ok(seq) = obj.cast::<PySequence>() {
        let len = seq.len()?;
        let mut items = Vec::with_capacity(len);
        for i in 0..len {
            let elem = seq.get_item(i)?;
            items.push(py_to_raw_value(&elem, depth + 1)?);
        }
        return Ok(RawValue::Array(items));
    }
    Ok(RawValue::String(obj.str()?.to_string()))
}

/// Extracts optional Python mapping or iterable of `(k, v)` pairs into `Vec<(String, RawValue)>`.
pub(crate) fn py_to_raw_attrs(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, RawValue)>> {
    let Some(obj) = obj else {
        return Ok(Vec::new());
    };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        let mut out = Vec::with_capacity(d.len());
        for (k, v) in d.iter() {
            if v.is_none() {
                continue;
            }
            let key = k.extract::<String>()?;
            out.push((key, py_to_raw_value(&v, 0)?));
        }
        return Ok(out);
    }
    if let Ok(mapping) = obj.cast::<PyMapping>() {
        let keys = mapping.keys()?;
        let mut out = Vec::with_capacity(keys.len());
        for k in keys.iter() {
            let v = mapping.get_item(&k)?;
            if v.is_none() {
                continue;
            }
            let key = k.extract::<String>()?;
            out.push((key, py_to_raw_value(&v, 0)?));
        }
        return Ok(out);
    }
    let iter = obj.try_iter()?;
    let mut out = Vec::new();
    for item in iter {
        let item = item?;
        let (k, v): (String, Bound<'_, PyAny>) = item.extract()?;
        if v.is_none() {
            continue;
        }
        out.push((k, py_to_raw_value(&v, 0)?));
    }
    Ok(out)
}

/// Extracts a 16-byte W3C Trace ID from either `bytes` (len 16) or `int` (big-endian `u128`).
pub(crate) fn py_extract_trace_id(obj: &Bound<'_, PyAny>) -> PyResult<[u8; 16]> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        let slice = b.as_bytes();
        if slice.len() != 16 {
            return Err(PyValueError::new_err(format!(
                "trace_id bytes must have length 16, got {}",
                slice.len()
            )));
        }
        let mut out = [0u8; 16];
        out.copy_from_slice(slice);
        return Ok(out);
    }
    if obj.is_instance_of::<PyInt>() && !obj.is_instance_of::<PyBool>() {
        let v: u128 = obj.extract()?;
        return Ok(v.to_be_bytes());
    }
    Err(PyTypeError::new_err(
        "trace_id must be 16-byte bytes or 128-bit unsigned int",
    ))
}

/// Extracts an 8-byte W3C Span ID from either `bytes` (len 8) or `int` (big-endian `u64`).
pub(crate) fn py_extract_span_id(obj: &Bound<'_, PyAny>) -> PyResult<[u8; 8]> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        let slice = b.as_bytes();
        if slice.len() != 8 {
            return Err(PyValueError::new_err(format!(
                "span_id bytes must have length 8, got {}",
                slice.len()
            )));
        }
        let mut out = [0u8; 8];
        out.copy_from_slice(slice);
        return Ok(out);
    }
    if obj.is_instance_of::<PyInt>() && !obj.is_instance_of::<PyBool>() {
        let v: u64 = obj.extract()?;
        return Ok(v.to_be_bytes());
    }
    Err(PyTypeError::new_err(
        "span_id must be 8-byte bytes or 64-bit unsigned int",
    ))
}

/// Extracts a `SpanContext` from either a `(trace_id, span_id, flags)` tuple or an OTel `SpanContext` object.
pub(crate) fn py_extract_span_context(
    obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<SpanContext>> {
    let Some(obj) = obj else {
        return Ok(None);
    };
    if obj.is_none() {
        return Ok(None);
    }
    if let Ok(tup) = obj.cast::<PyTuple>()
        && (tup.len() == 2 || tup.len() == 3)
    {
        let trace_id = py_extract_trace_id(&tup.get_item(0)?)?;
        let span_id = py_extract_span_id(&tup.get_item(1)?)?;
        let flags = if tup.len() == 3 {
            tup.get_item(2)?.extract::<u32>()?
        } else {
            1
        };
        return Ok(Some(SpanContext {
            trace_id,
            span_id,
            flags,
        }));
    }
    let trace_id = py_extract_trace_id(&obj.getattr("trace_id")?)?;
    let span_id = py_extract_span_id(&obj.getattr("span_id")?)?;
    let mut flags: u32 = if let Ok(tf) = obj.getattr("trace_flags") {
        tf.extract::<u32>().unwrap_or(0)
    } else if let Ok(f) = obj.getattr("flags") {
        f.extract::<u32>().unwrap_or(0)
    } else {
        0
    };
    if let Ok(is_remote) = obj.getattr("is_remote")
        && let Ok(remote_bool) = is_remote.extract::<bool>()
    {
        flags |= 1 << 8; // HAS_IS_REMOTE
        if remote_bool {
            flags |= 1 << 9; // IS_REMOTE
        }
    }
    Ok(Some(SpanContext {
        trace_id,
        span_id,
        flags,
    }))
}

// ============================================================================
// Safe Owned -> Borrowed Ref Conversion (Supports Full 64-Level TLV Nesting)
// ============================================================================

fn owned_val_depth(v: &OwnedAnyValue) -> usize {
    match v {
        OwnedAnyValue::Array(items) => 1 + items.iter().map(owned_val_depth).max().unwrap_or(0),
        OwnedAnyValue::KvList(kvs) => {
            1 + kvs
                .iter()
                .map(|a| owned_val_depth(&a.value))
                .max()
                .unwrap_or(0)
        }
        _ => 0,
    }
}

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

/// Flattened level-indexed representation allowing 100% safe conversion of arbitrary
/// depth `OwnedAnyValue` / `OwnedTlvAttr` trees into borrowed `AnyValueRef` / `TlvAttrRef`.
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
/// for `otlp-mmap-core` encoders with zero `unsafe` code and a zero-overhead flat fast path.
pub(crate) fn with_tlv_refs<R>(
    attrs: &[OwnedTlvAttr],
    body: Option<&OwnedAnyValue>,
    f: impl FnOnce(&[TlvAttrRef<'_>], Option<AnyValueRef<'_>>) -> R,
) -> R {
    let mut max_depth = body.map(owned_val_depth).unwrap_or(0);
    for a in attrs {
        max_depth = max_depth.max(owned_val_depth(&a.value));
    }

    // Fast path: flat scalars (99.9% of telemetry)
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
    let mut root_attrs = Vec::with_capacity(attrs.len());
    for a in attrs {
        let node = collect_node(&a.value, 0, &mut levels);
        root_attrs.push((a.key_ref, node));
    }
    levels[0].attrs = root_attrs;

    recurse_levels(max_depth, &levels, &[], &[], body.is_some(), f)
}

// ============================================================================
// Rust -> Python Conversions (for TestReader readback)
// ============================================================================

pub(crate) fn owned_any_to_py(
    py: Python<'_>,
    val: &OwnedAnyValue,
    dict: &DictionaryReader,
) -> PyResult<Py<PyAny>> {
    match val {
        OwnedAnyValue::Empty => Ok(py.None()),
        OwnedAnyValue::String(s) => Ok(PyString::new(py, s).into_any().unbind()),
        OwnedAnyValue::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        OwnedAnyValue::Int(i) => Ok((*i).into_pyobject(py)?.into_any().unbind()),
        OwnedAnyValue::Double(d) => Ok((*d).into_pyobject(py)?.into_any().unbind()),
        OwnedAnyValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        OwnedAnyValue::ValueRef(r) => {
            let s = dict.get_string(*r as u32).map_err(dict_err_to_py)?;
            Ok(PyString::new(py, s.as_str()).into_any().unbind())
        }
        OwnedAnyValue::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(owned_any_to_py(py, item, dict)?)?;
            }
            Ok(list.into_any().unbind())
        }
        OwnedAnyValue::KvList(kvs) => {
            let out = PyDict::new(py);
            for kv in kvs {
                let k = dict.get_string(kv.key_ref as u32).map_err(dict_err_to_py)?;
                out.set_item(k.as_str(), owned_any_to_py(py, &kv.value, dict)?)?;
            }
            Ok(out.into_any().unbind())
        }
    }
}

pub(crate) fn owned_attrs_to_py_dict<'py>(
    py: Python<'py>,
    attrs: &[OwnedTlvAttr],
    dict: &DictionaryReader,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    for attr in attrs {
        let k = dict
            .get_string(attr.key_ref as u32)
            .map_err(dict_err_to_py)?;
        out.set_item(k.as_str(), owned_any_to_py(py, &attr.value, dict)?)?;
    }
    Ok(out)
}

pub(crate) fn any_view_to_owned_resolved(
    val: &AnyValueView<'_>,
) -> Result<OwnedAnyValue, ProtocolError> {
    val.to_owned_value()
}

pub(crate) fn core_err_to_py(err: CoreError) -> PyErr {
    match err {
        CoreError::Io(e) => PyIOError::new_err(e.to_string()),
        CoreError::InvalidConfig(msg) => PyValueError::new_err(msg),
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

pub(crate) fn dict_err_to_py(err: DictError) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

pub(crate) fn proto_err_to_py(err: ProtocolError) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}
