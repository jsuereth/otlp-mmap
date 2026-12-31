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

/// Maximum pre-allocation capacity when converting Python containers to Rust `Vec`s.
/// Prevents capacity-overflow panics from untrusted `__len__` implementations (e.g. `sys.maxsize`).
const MAX_PREALLOC_CAPACITY: usize = 4096;

/// Extraction budget bounding cumulative Rust heap allocations while holding the GIL.
#[derive(Debug, Clone)]
pub(crate) struct ExtractionBudget {
    max_bytes: usize,
    used_bytes: usize,
    max_key_bytes: usize,
    used_key_bytes: usize,
    max_items: usize,
    used_items: usize,
}

impl ExtractionBudget {
    pub(crate) fn new(max_bytes: usize, max_items: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            max_key_bytes: max_bytes.saturating_mul(8).clamp(4096, 65_536),
            used_key_bytes: 0,
            max_items,
            used_items: 0,
        }
    }

    /// Creates a budget sized for a single lane frame (`max_frame_size`).
    pub(crate) fn for_frame(max_frame_size: usize) -> Self {
        Self::new(max_frame_size, max_frame_size.min(MAX_PREALLOC_CAPACITY))
    }

    /// Creates a generous but bounded budget for Dictionary v2 metadata entries.
    pub(crate) fn for_dict() -> Self {
        Self::new(65_536, MAX_PREALLOC_CAPACITY)
    }

    #[inline]
    pub(crate) fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    #[inline]
    pub(crate) fn max_key_bytes(&self) -> usize {
        self.max_key_bytes
    }

    #[inline]
    pub(crate) fn remaining_items(&self) -> usize {
        self.max_items.saturating_sub(self.used_items)
    }

    #[inline]
    pub(crate) fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    #[inline]
    pub(crate) fn charge_item(&mut self, count: usize) -> Result<(), ExtractError> {
        let next = self.used_items.saturating_add(count);
        if next > self.max_items {
            return Err(ExtractError::BudgetExceeded(
                self.used_bytes.saturating_add(count),
            ));
        }
        self.used_items = next;
        Ok(())
    }

    #[inline]
    pub(crate) fn charge_bytes(&mut self, bytes: usize) -> Result<(), ExtractError> {
        let next = self.used_bytes.saturating_add(bytes);
        if next > self.max_bytes {
            return Err(ExtractError::BudgetExceeded(next));
        }
        self.used_bytes = next;
        Ok(())
    }

    #[inline]
    pub(crate) fn charge_key_bytes(&mut self, bytes: usize) -> Result<(), ExtractError> {
        let next = self.used_key_bytes.saturating_add(bytes);
        if next > self.max_key_bytes {
            return Err(ExtractError::BudgetExceeded(
                self.used_bytes.saturating_add(bytes),
            ));
        }
        self.used_key_bytes = next;
        Ok(())
    }
}

/// Error returned during bounded Python -> Rust value extraction.
pub(crate) enum ExtractError {
    /// Standard Python exception (e.g. `ValueError` for TLV nesting > 64, or user `__iter__` error).
    Py(PyErr),
    /// Cumulative byte or item budget exceeded BEFORE allocating oversized buffers.
    /// Carries estimated byte size for accurate drop telemetry (`dropped_bytes`).
    BudgetExceeded(usize),
}

impl From<PyErr> for ExtractError {
    fn from(err: PyErr) -> Self {
        Self::Py(err)
    }
}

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
            Self::Double(d) => {
                // Canonicalize all NaN bit patterns to one key so NaN cannot poison caches.
                let bits = if d.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    d.to_bits()
                };
                CanonicalVal::Double(bits)
            }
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
            Self::String(s) => 1usize
                .saturating_add(if s.len() <= 255 { 1 } else { 2 })
                .saturating_add(s.len()),
            Self::Bytes(b) => 1usize
                .saturating_add(if b.len() <= 255 { 1 } else { 2 })
                .saturating_add(b.len()),
            Self::Int(i) => {
                if i32::try_from(*i).is_ok() {
                    1 + 4
                } else {
                    1 + 8
                }
            }
            Self::Double(_) => 1 + 8,
            Self::Array(items) => items
                .iter()
                .fold(3usize, |acc, v| acc.saturating_add(v.encoded_any_size())),
            Self::KvList(kvs) => kvs.iter().fold(3usize, |acc, (_, v)| {
                acc.saturating_add(v.encoded_tlv_attr_size())
            }),
        }
    }

    /// Exact encoded `TlvAttr` byte size (`1 B tag + 4 B u32 key_ref + value payload`).
    #[inline]
    pub(crate) fn encoded_tlv_attr_size(&self) -> usize {
        4usize.saturating_add(self.encoded_any_size())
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
    attrs.iter().fold(0usize, |acc, (_, v)| {
        acc.saturating_add(v.encoded_tlv_attr_size())
    })
}

pub(crate) fn intern_attrs(
    attrs: &[(String, RawValue)],
    dict: &DictionaryWriter,
) -> Result<Vec<OwnedTlvAttr>, DictError> {
    let mut out = Vec::with_capacity(attrs.len());
    for (k, v) in attrs {
        if k.is_empty() {
            continue;
        }
        let kr = dict.intern_string(k)?;
        out.push(OwnedTlvAttr {
            key_ref: kr as u64,
            value: v.intern(dict)?,
        });
    }
    Ok(out)
}

fn py_str_bounded(
    py_s: &Bound<'_, PyString>,
    budget: &mut ExtractionBudget,
) -> Result<String, ExtractError> {
    if let Ok(char_len) = py_s.len()
        && char_len > budget.max_bytes()
    {
        return Err(ExtractError::BudgetExceeded(
            budget.used_bytes().saturating_add(char_len),
        ));
    }
    let cow = py_s.to_string_lossy();
    let wire_hdr = if cow.len() <= 255 { 2usize } else { 3usize };
    budget.charge_bytes(wire_hdr.saturating_add(cow.len()))?;
    Ok(cow.into_owned())
}

fn py_key_to_string(
    k: &Bound<'_, PyAny>,
    budget: &mut ExtractionBudget,
) -> Result<String, ExtractError> {
    let py_s = if let Ok(s) = k.cast::<PyString>() {
        s.clone()
    } else {
        k.str()?
    };
    if let Ok(char_len) = py_s.len()
        && char_len > budget.max_key_bytes()
    {
        return Err(ExtractError::BudgetExceeded(
            budget.used_bytes().saturating_add(char_len),
        ));
    }
    let cow = py_s.to_string_lossy();
    budget.charge_key_bytes(cow.len())?;
    budget.charge_bytes(4)?; // 4-byte u32 key_ref on wire
    Ok(cow.into_owned())
}

/// Extracts a Python `int` into `i64`, clamping out-of-range arbitrary-precision integers
/// instead of raising `OverflowError`.
pub(crate) fn py_extract_i64_clamped(obj: &Bound<'_, PyAny>) -> PyResult<i64> {
    if obj.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err("expected int, got bool"));
    }
    if !obj.is_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err("expected int"));
    }
    if let Ok(v) = obj.extract::<i64>() {
        return Ok(v);
    }
    if obj.lt(0).unwrap_or(false) {
        Ok(i64::MIN)
    } else {
        Ok(i64::MAX)
    }
}

/// Extracts a Python `int` into `u64`, clamping negative values to `0` and `>= 2^64` to `u64::MAX`
/// instead of raising `OverflowError`.
pub(crate) fn py_extract_u64_clamped(obj: &Bound<'_, PyAny>) -> PyResult<u64> {
    if obj.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err("expected unsigned int, got bool"));
    }
    if !obj.is_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err("expected unsigned int"));
    }
    if let Ok(v) = obj.extract::<u64>() {
        return Ok(v);
    }
    if obj.lt(0).unwrap_or(false) {
        Ok(0)
    } else {
        Ok(u64::MAX)
    }
}

/// Extracts a Python value into `RawValue`, enforcing `MAX_TLV_DEPTH = 64` and a cumulative
/// byte/item extraction budget to prevent pre-bounds heap exhaustion or Rust panics.
pub(crate) fn py_to_raw_value(
    obj: &Bound<'_, PyAny>,
    depth: usize,
    budget: &mut ExtractionBudget,
) -> Result<RawValue, ExtractError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ExtractError::Py(PyValueError::new_err(format!(
            "TLV nesting depth exceeds maximum ({MAX_TLV_DEPTH})"
        ))));
    }
    budget.charge_item(1)?;
    if obj.is_none() {
        budget.charge_bytes(1)?;
        return Ok(RawValue::Empty);
    }
    // Check bool BEFORE int because bool is a subclass of int in Python!
    if obj.is_instance_of::<PyBool>() {
        budget.charge_bytes(1)?;
        return Ok(RawValue::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            budget.charge_bytes(if i32::try_from(v).is_ok() { 5 } else { 9 })?;
            return Ok(RawValue::Int(v));
        }
        // Out-of-range arbitrary-precision Python int: stringify cleanly instead of OverflowError.
        return match obj.str() {
            Ok(py_s) => Ok(RawValue::String(py_str_bounded(&py_s, budget)?)),
            Err(_) => Err(ExtractError::BudgetExceeded(
                budget.used_bytes().saturating_add(4301),
            )),
        };
    }
    if obj.is_instance_of::<PyFloat>() {
        budget.charge_bytes(9)?;
        return Ok(RawValue::Double(obj.extract::<f64>()?));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(RawValue::String(py_str_bounded(s, budget)?));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        let slice = b.as_bytes();
        let wire_hdr = if slice.len() <= 255 { 2usize } else { 3usize };
        budget.charge_bytes(wire_hdr.saturating_add(slice.len()))?;
        return Ok(RawValue::Bytes(slice.to_vec()));
    }
    if let Ok(ba) = obj.cast::<PyByteArray>() {
        let len = ba.len();
        let wire_hdr = if len <= 255 { 2usize } else { 3usize };
        budget.charge_bytes(wire_hdr.saturating_add(len))?;
        return Ok(RawValue::Bytes(ba.to_vec()));
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        budget.charge_bytes(3)?;
        let cap = d
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut items = Vec::with_capacity(cap);
        for (k, v) in d.iter() {
            let key = py_key_to_string(&k, budget)?;
            items.push((key, py_to_raw_value(&v, depth + 1, budget)?));
        }
        return Ok(RawValue::KvList(items));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        budget.charge_bytes(3)?;
        let cap = list
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut items = Vec::with_capacity(cap);
        for elem in list.iter() {
            items.push(py_to_raw_value(&elem, depth + 1, budget)?);
        }
        return Ok(RawValue::Array(items));
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        budget.charge_bytes(3)?;
        let cap = tuple
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut items = Vec::with_capacity(cap);
        for elem in tuple.iter() {
            items.push(py_to_raw_value(&elem, depth + 1, budget)?);
        }
        return Ok(RawValue::Array(items));
    }
    if let Ok(mapping) = obj.cast::<PyMapping>() {
        budget.charge_bytes(3)?;
        let keys = mapping.keys()?;
        let cap = keys
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut items = Vec::with_capacity(cap);
        for k in keys.iter() {
            let v = mapping.get_item(&k)?;
            let key = py_key_to_string(&k, budget)?;
            items.push((key, py_to_raw_value(&v, depth + 1, budget)?));
        }
        return Ok(RawValue::KvList(items));
    }
    if let Ok(seq) = obj.cast::<PySequence>() {
        budget.charge_bytes(3)?;
        let len = seq.len()?;
        // Cap pre-allocation to prevent capacity-overflow Rust panics on adversarial __len__!
        let cap = len.min(MAX_PREALLOC_CAPACITY).min(budget.remaining_items());
        let mut items = Vec::with_capacity(cap);
        for i in 0..len {
            let elem = seq.get_item(i)?;
            items.push(py_to_raw_value(&elem, depth + 1, budget)?);
        }
        return Ok(RawValue::Array(items));
    }
    let py_s = obj.str()?;
    Ok(RawValue::String(py_str_bounded(&py_s, budget)?))
}

/// Extracts optional Python mapping or iterable of `(k, v)` pairs into `Vec<(String, RawValue)>`,
/// enforcing the provided extraction budget and stringifying non-`str` attribute keys consistently.
pub(crate) fn py_to_raw_attrs(
    obj: Option<&Bound<'_, PyAny>>,
    budget: &mut ExtractionBudget,
) -> Result<Vec<(String, RawValue)>, ExtractError> {
    let Some(obj) = obj else {
        return Ok(Vec::new());
    };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        let cap = d
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut out = Vec::with_capacity(cap);
        for (k, v) in d.iter() {
            if v.is_none() {
                continue;
            }
            let key = py_key_to_string(&k, budget)?;
            if key.is_empty() {
                continue;
            }
            out.push((key, py_to_raw_value(&v, 0, budget)?));
        }
        return Ok(out);
    }
    if let Ok(mapping) = obj.cast::<PyMapping>() {
        let keys = mapping.keys()?;
        let cap = keys
            .len()
            .min(MAX_PREALLOC_CAPACITY)
            .min(budget.remaining_items());
        let mut out = Vec::with_capacity(cap);
        for k in keys.iter() {
            let v = mapping.get_item(&k)?;
            if v.is_none() {
                continue;
            }
            let key = py_key_to_string(&k, budget)?;
            if key.is_empty() {
                continue;
            }
            out.push((key, py_to_raw_value(&v, 0, budget)?));
        }
        return Ok(out);
    }
    let iter = obj.try_iter()?;
    let mut out = Vec::new();
    for item in iter {
        let item = item?;
        let (k, v): (Bound<'_, PyAny>, Bound<'_, PyAny>) = item.extract()?;
        if v.is_none() {
            continue;
        }
        let key = py_key_to_string(&k, budget)?;
        if key.is_empty() {
            continue;
        }
        out.push((key, py_to_raw_value(&v, 0, budget)?));
    }
    Ok(out)
}

/// Convenience wrapper for Dictionary metadata extraction (maps `BudgetExceeded` to `PyValueError`).
pub(crate) fn py_to_raw_attrs_dict(
    obj: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<(String, RawValue)>> {
    let mut budget = ExtractionBudget::for_dict();
    py_to_raw_attrs(obj, &mut budget).map_err(|e| match e {
        ExtractError::Py(err) => err,
        ExtractError::BudgetExceeded(bytes) => PyValueError::new_err(format!(
            "attributes exceed maximum extraction budget ({bytes} bytes)"
        )),
    })
}

/// Extracts a 16-byte W3C Trace ID from either `bytes` (len 16) or `int` (big-endian `u128`).
/// Out-of-range integers are clamped cleanly instead of raising `OverflowError`.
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
        let v: u128 = if let Ok(n) = obj.extract::<u128>() {
            n
        } else if obj.lt(0).unwrap_or(false) {
            0
        } else {
            u128::MAX
        };
        return Ok(v.to_be_bytes());
    }
    Err(PyTypeError::new_err(
        "trace_id must be 16-byte bytes or 128-bit unsigned int",
    ))
}

/// Extracts an 8-byte W3C Span ID from either `bytes` (len 8) or `int` (big-endian `u64`).
/// Out-of-range integers are clamped cleanly instead of raising `OverflowError`.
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
        let v: u64 = py_extract_u64_clamped(obj)?;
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
            let r_u32 = u32::try_from(*r).map_err(|_| {
                PyValueError::new_err(format!("dictionary ValueRef exceeds u32::MAX: {r}"))
            })?;
            let s = dict.get_string(r_u32).map_err(dict_err_to_py)?;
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
                let kr_u32 = u32::try_from(kv.key_ref).map_err(|_| {
                    PyValueError::new_err(format!(
                        "dictionary key_ref exceeds u32::MAX: {}",
                        kv.key_ref
                    ))
                })?;
                let k = dict.get_string(kr_u32).map_err(dict_err_to_py)?;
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
        let kr_u32 = u32::try_from(attr.key_ref).map_err(|_| {
            PyValueError::new_err(format!(
                "dictionary key_ref exceeds u32::MAX: {}",
                attr.key_ref
            ))
        })?;
        let k = dict.get_string(kr_u32).map_err(dict_err_to_py)?;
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
