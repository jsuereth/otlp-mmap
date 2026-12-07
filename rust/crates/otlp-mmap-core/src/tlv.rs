#![deny(unsafe_code)]

use crate::error::ProtocolError;
use crate::layout::{
    MAX_TLV_DEPTH, read_f64_le, read_i32_le, read_i64_le, read_u16_le, read_u32_le, read_u64_le,
};

/// TLV `val_kind` discriminant constants (bits `0..3`).
pub mod val_kind {
    pub const EMPTY: u8 = 0;
    pub const STRING: u8 = 1;
    pub const BOOL_FALSE: u8 = 2;
    pub const BOOL_TRUE: u8 = 3;
    pub const INT32: u8 = 4;
    pub const INT64: u8 = 5;
    pub const DOUBLE: u8 = 6;
    pub const BYTES: u8 = 7;
    pub const VALUE_REF32: u8 = 8;
    pub const VALUE_REF64: u8 = 9;
    pub const ARRAY: u8 = 10;
    pub const KVLIST: u8 = 11;
}

/// TLV tag bit flags.
pub const TAG_KEY_REF64: u8 = 0x40;
pub const TAG_SHORT_LEN: u8 = 0x80;
pub const TAG_ATTR_RESERVED: u8 = 0x30;
pub const TAG_VALUE_RESERVED: u8 = 0x70;

/// Fixed `28`-byte `SpanContext` preserving all 32 bits of OTLP `SpanFlags`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SpanContext {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u32,
}

impl SpanContext {
    pub const ENCODED_SIZE: usize = 28;

    #[inline]
    pub fn write_to(&self, w: &mut SliceWriter<'_>) -> Result<(), ProtocolError> {
        w.write_bytes(&self.trace_id)?;
        w.write_bytes(&self.span_id)?;
        w.write_u32(self.flags)
    }

    #[inline]
    pub fn read_from(r: &mut SliceReader<'_>) -> Result<Self, ProtocolError> {
        let trace_id: [u8; 16] = r.read_array()?;
        let span_id: [u8; 8] = r.read_array()?;
        let flags = r.read_u32()?;
        Ok(Self {
            trace_id,
            span_id,
            flags,
        })
    }
}

/// Zero-alloc bounded cursor writing into a caller-supplied `&mut [u8]`.
pub struct SliceWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> SliceWriter<'a> {
    #[inline]
    pub fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    pub fn written(&self) -> &[u8] {
        &self.buf[..self.pos]
    }

    #[inline]
    pub fn write_u8(&mut self, v: u8) -> Result<(), ProtocolError> {
        if self.pos >= self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: self.pos + 1,
                actual: self.buf.len(),
            });
        }
        self.buf[self.pos] = v;
        self.pos += 1;
        Ok(())
    }

    #[inline]
    pub fn write_u16(&mut self, v: u16) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_le_bytes())
    }

    #[inline]
    pub fn write_u32(&mut self, v: u32) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_le_bytes())
    }

    #[inline]
    pub fn write_i32(&mut self, v: i32) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_le_bytes())
    }

    #[inline]
    pub fn write_u64(&mut self, v: u64) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_le_bytes())
    }

    #[inline]
    pub fn write_i64(&mut self, v: i64) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_le_bytes())
    }

    #[inline]
    pub fn write_f64(&mut self, v: f64) -> Result<(), ProtocolError> {
        self.write_bytes(&v.to_bits().to_le_bytes())
    }

    #[inline]
    pub fn write_bytes(&mut self, src: &[u8]) -> Result<(), ProtocolError> {
        let end = self
            .pos
            .checked_add(src.len())
            .ok_or(ProtocolError::BufferTooShort {
                expected: usize::MAX,
                actual: self.buf.len(),
            })?;
        if end > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.buf.len(),
            });
        }
        self.buf[self.pos..end].copy_from_slice(src);
        self.pos = end;
        Ok(())
    }

    #[inline]
    pub fn write_zeros(&mut self, count: usize) -> Result<(), ProtocolError> {
        let end = self
            .pos
            .checked_add(count)
            .ok_or(ProtocolError::BufferTooShort {
                expected: usize::MAX,
                actual: self.buf.len(),
            })?;
        if end > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.buf.len(),
            });
        }
        self.buf[self.pos..end].fill(0);
        self.pos = end;
        Ok(())
    }

    #[inline]
    pub fn align_to(&mut self, align: usize) -> Result<(), ProtocolError> {
        let rem = self.pos & (align - 1);
        if rem != 0 {
            self.write_zeros(align - rem)?;
        }
        Ok(())
    }

    #[inline]
    pub fn write_lp_str(&mut self, s: &str) -> Result<(), ProtocolError> {
        let len =
            u16::try_from(s.len()).map_err(|_| ProtocolError::InvalidLayout("LpStr > 65535"))?;
        self.write_u16(len)?;
        self.write_bytes(s.as_bytes())
    }

    #[inline]
    pub fn patch_u32(&mut self, offset: usize, v: u32) -> Result<(), ProtocolError> {
        if offset + 4 > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: offset + 4,
                actual: self.buf.len(),
            });
        }
        self.buf[offset..offset + 4].copy_from_slice(&v.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub fn patch_i32(&mut self, offset: usize, v: i32) -> Result<(), ProtocolError> {
        if offset + 4 > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: offset + 4,
                actual: self.buf.len(),
            });
        }
        self.buf[offset..offset + 4].copy_from_slice(&v.to_le_bytes());
        Ok(())
    }
}

/// Zero-copy bounded cursor reading from an immutable `&'a [u8]`.
#[derive(Clone)]
pub struct SliceReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> SliceReader<'a> {
    #[inline]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    pub fn remaining_slice(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }

    #[inline]
    pub fn set_pos(&mut self, pos: usize) -> Result<(), ProtocolError> {
        if pos > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: pos,
                actual: self.buf.len(),
            });
        }
        self.pos = pos;
        Ok(())
    }

    #[inline]
    pub fn read_u8(&mut self) -> Result<u8, ProtocolError> {
        if self.pos >= self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: self.pos + 1,
                actual: self.buf.len(),
            });
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    #[inline]
    pub fn read_u16(&mut self) -> Result<u16, ProtocolError> {
        let slice = self.read_bytes(2)?;
        Ok(read_u16_le(slice, 0))
    }

    #[inline]
    pub fn read_u32(&mut self) -> Result<u32, ProtocolError> {
        let slice = self.read_bytes(4)?;
        Ok(read_u32_le(slice, 0))
    }

    #[inline]
    pub fn read_i32(&mut self) -> Result<i32, ProtocolError> {
        let slice = self.read_bytes(4)?;
        Ok(read_i32_le(slice, 0))
    }

    #[inline]
    pub fn read_u64(&mut self) -> Result<u64, ProtocolError> {
        let slice = self.read_bytes(8)?;
        Ok(read_u64_le(slice, 0))
    }

    #[inline]
    pub fn read_i64(&mut self) -> Result<i64, ProtocolError> {
        let slice = self.read_bytes(8)?;
        Ok(read_i64_le(slice, 0))
    }

    #[inline]
    pub fn read_f64(&mut self) -> Result<f64, ProtocolError> {
        let slice = self.read_bytes(8)?;
        Ok(read_f64_le(slice, 0))
    }

    #[inline]
    pub fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], ProtocolError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(ProtocolError::BufferTooShort {
                expected: usize::MAX,
                actual: self.buf.len(),
            })?;
        if end > self.buf.len() {
            return Err(ProtocolError::BufferTooShort {
                expected: end,
                actual: self.buf.len(),
            });
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline]
    pub fn read_array<const N: usize>(&mut self) -> Result<[u8; N], ProtocolError> {
        let slice = self.read_bytes(N)?;
        let mut arr = [0u8; N];
        arr.copy_from_slice(slice);
        Ok(arr)
    }

    #[inline]
    pub fn read_lp_str(&mut self) -> Result<&'a str, ProtocolError> {
        let len = self.read_u16()? as usize;
        let bytes = self.read_bytes(len)?;
        std::str::from_utf8(bytes).map_err(|_| ProtocolError::InvalidUtf8)
    }

    #[inline]
    pub fn ensure_zero_bytes(&mut self, len: usize) -> Result<(), ProtocolError> {
        let bytes = self.read_bytes(len)?;
        if bytes.iter().any(|&b| b != 0) {
            return Err(ProtocolError::NonZeroReserved);
        }
        Ok(())
    }

    #[inline]
    pub fn align_to_zero(&mut self, align: usize) -> Result<(), ProtocolError> {
        let rem = self.pos & (align - 1);
        if rem != 0 {
            self.ensure_zero_bytes(align - rem)?;
        }
        Ok(())
    }
}

/// Zero-copy borrowed TLV `AnyValue` view.
#[derive(Debug, Clone, PartialEq)]
pub enum AnyValueView<'a> {
    Empty,
    String(&'a str),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(&'a [u8]),
    ValueRef(u64),
    /// Borrowed raw slice of `count` encoded `AnyValue` elements (validated recursively up to depth 64).
    Array {
        count: u16,
        raw: &'a [u8],
    },
    /// Borrowed raw slice of `count` encoded `TlvAttr` elements (validated recursively up to depth 64).
    KvList {
        count: u16,
        raw: &'a [u8],
    },
}

impl<'a> AnyValueView<'a> {
    /// Iterates array elements without heap allocation.
    pub fn array_iter(&self) -> Option<AnyValueArrayIter<'a>> {
        match *self {
            Self::Array { count, raw } => Some(AnyValueArrayIter {
                reader: SliceReader::new(raw),
                remaining: count,
            }),
            _ => None,
        }
    }

    /// Iterates kvlist entries without heap allocation.
    pub fn kvlist_iter(&self) -> Option<TlvAttrIter<'a>> {
        match *self {
            Self::KvList { count, raw } => Some(TlvAttrIter {
                reader: SliceReader::new(raw),
                remaining: count,
            }),
            _ => None,
        }
    }

    /// Converts this borrowed view into an owned representation.
    pub fn to_owned_value(&self) -> Result<OwnedAnyValue, ProtocolError> {
        self.to_owned_depth(0)
    }

    fn to_owned_depth(&self, depth: usize) -> Result<OwnedAnyValue, ProtocolError> {
        if depth > MAX_TLV_DEPTH {
            return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
        }
        Ok(match *self {
            Self::Empty => OwnedAnyValue::Empty,
            Self::String(s) => OwnedAnyValue::String(s.to_owned()),
            Self::Bool(b) => OwnedAnyValue::Bool(b),
            Self::Int(i) => OwnedAnyValue::Int(i),
            Self::Double(d) => OwnedAnyValue::Double(d),
            Self::Bytes(b) => OwnedAnyValue::Bytes(b.to_vec()),
            Self::ValueRef(r) => OwnedAnyValue::ValueRef(r),
            Self::Array { count, raw } => {
                let mut reader = SliceReader::new(raw);
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    let v = decode_any_value_depth(&mut reader, depth + 1)?;
                    items.push(v.to_owned_depth(depth + 1)?);
                }
                OwnedAnyValue::Array(items)
            }
            Self::KvList { count, raw } => {
                let mut reader = SliceReader::new(raw);
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    let attr = decode_tlv_attr_depth(&mut reader, depth + 1)?;
                    items.push(OwnedTlvAttr {
                        key_ref: attr.key_ref,
                        value: attr.value.to_owned_depth(depth + 1)?,
                    });
                }
                OwnedAnyValue::KvList(items)
            }
        })
    }
}

/// Borrowed TLV attribute (`TlvAttr`).
#[derive(Debug, Clone, PartialEq)]
pub struct TlvAttrView<'a> {
    pub key_ref: u64,
    pub value: AnyValueView<'a>,
}

/// Owned representation of a TLV `AnyValue` (used in Dictionary caches and SDK builders).
#[derive(Debug, Clone, PartialEq)]
pub enum OwnedAnyValue {
    Empty,
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    ValueRef(u64),
    Array(Vec<OwnedAnyValue>),
    KvList(Vec<OwnedTlvAttr>),
}

/// Owned representation of a TLV attribute (`TlvAttr`).
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedTlvAttr {
    pub key_ref: u64,
    pub value: OwnedAnyValue,
}

/// Borrowed write-input value for zero-alloc encoding.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AnyValueRef<'a> {
    Empty,
    String(&'a str),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(&'a [u8]),
    ValueRef(u64),
    Array(&'a [AnyValueRef<'a>]),
    KvList(&'a [TlvAttrRef<'a>]),
}

/// Borrowed write-input attribute for zero-alloc encoding.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TlvAttrRef<'a> {
    pub key_ref: u64,
    pub value: AnyValueRef<'a>,
}

impl<'a> TlvAttrRef<'a> {
    #[inline]
    pub const fn new(key_ref: u64, value: AnyValueRef<'a>) -> Self {
        Self { key_ref, value }
    }
}

/// Zero-alloc iterator over encoded `AnyValue` elements inside an `Array`.
pub struct AnyValueArrayIter<'a> {
    reader: SliceReader<'a>,
    remaining: u16,
}

impl<'a> Iterator for AnyValueArrayIter<'a> {
    type Item = Result<AnyValueView<'a>, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(decode_any_value_depth(&mut self.reader, 1))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.remaining as usize;
        (r, Some(r))
    }
}

/// Zero-alloc iterator over encoded `TlvAttr` entries.
#[derive(Clone)]
pub struct TlvAttrIter<'a> {
    reader: SliceReader<'a>,
    remaining: u16,
}

impl<'a> TlvAttrIter<'a> {
    #[inline]
    pub fn new(raw: &'a [u8], count: u16) -> Self {
        Self {
            reader: SliceReader::new(raw),
            remaining: count,
        }
    }
}

impl<'a> Iterator for TlvAttrIter<'a> {
    type Item = Result<TlvAttrView<'a>, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(decode_tlv_attr_depth(&mut self.reader, 0))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.remaining as usize;
        (r, Some(r))
    }
}

/// Encodes a standalone `AnyValueRef` into `w` (enforcing depth `<= 64`).
pub fn encode_any_value_ref(
    w: &mut SliceWriter<'_>,
    val: &AnyValueRef<'_>,
) -> Result<(), ProtocolError> {
    encode_any_value_ref_depth(w, val, 0)
}

fn encode_any_value_ref_depth(
    w: &mut SliceWriter<'_>,
    val: &AnyValueRef<'_>,
    depth: usize,
) -> Result<(), ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let tag = compute_value_tag_ref(val);
    w.write_u8(tag)?;
    encode_value_payload_ref(w, val, depth)
}

/// Encodes a `TlvAttrRef` into `w` (enforcing depth `<= 64`).
pub fn encode_tlv_attr_ref(
    w: &mut SliceWriter<'_>,
    attr: &TlvAttrRef<'_>,
) -> Result<(), ProtocolError> {
    encode_tlv_attr_ref_depth(w, attr, 0)
}

fn encode_tlv_attr_ref_depth(
    w: &mut SliceWriter<'_>,
    attr: &TlvAttrRef<'_>,
    depth: usize,
) -> Result<(), ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let mut tag = compute_value_tag_ref(&attr.value);
    if attr.key_ref > u32::MAX as u64 {
        tag |= TAG_KEY_REF64;
        w.write_u8(tag)?;
        w.write_u64(attr.key_ref)?;
    } else {
        w.write_u8(tag)?;
        w.write_u32(attr.key_ref as u32)?;
    }
    encode_value_payload_ref(w, &attr.value, depth)
}

fn compute_value_tag_ref(val: &AnyValueRef<'_>) -> u8 {
    match *val {
        AnyValueRef::Empty => val_kind::EMPTY,
        AnyValueRef::String(s) => {
            if s.len() <= 255 {
                val_kind::STRING | TAG_SHORT_LEN
            } else {
                val_kind::STRING
            }
        }
        AnyValueRef::Bool(false) => val_kind::BOOL_FALSE,
        AnyValueRef::Bool(true) => val_kind::BOOL_TRUE,
        AnyValueRef::Int(v) => {
            if i32::try_from(v).is_ok() {
                val_kind::INT32
            } else {
                val_kind::INT64
            }
        }
        AnyValueRef::Double(_) => val_kind::DOUBLE,
        AnyValueRef::Bytes(b) => {
            if b.len() <= 255 {
                val_kind::BYTES | TAG_SHORT_LEN
            } else {
                val_kind::BYTES
            }
        }
        AnyValueRef::ValueRef(r) => {
            if r <= u32::MAX as u64 {
                val_kind::VALUE_REF32
            } else {
                val_kind::VALUE_REF64
            }
        }
        AnyValueRef::Array(_) => val_kind::ARRAY,
        AnyValueRef::KvList(_) => val_kind::KVLIST,
    }
}

fn encode_value_payload_ref(
    w: &mut SliceWriter<'_>,
    val: &AnyValueRef<'_>,
    depth: usize,
) -> Result<(), ProtocolError> {
    match *val {
        AnyValueRef::Empty | AnyValueRef::Bool(_) => Ok(()),
        AnyValueRef::String(s) => {
            if s.len() <= 255 {
                w.write_u8(s.len() as u8)?;
            } else {
                let len = u16::try_from(s.len())
                    .map_err(|_| ProtocolError::InvalidLayout("TLV string > 65535"))?;
                w.write_u16(len)?;
            }
            w.write_bytes(s.as_bytes())
        }
        AnyValueRef::Int(v) => {
            if let Ok(v32) = i32::try_from(v) {
                w.write_i32(v32)
            } else {
                w.write_i64(v)
            }
        }
        AnyValueRef::Double(d) => w.write_f64(d),
        AnyValueRef::Bytes(b) => {
            if b.len() <= 255 {
                w.write_u8(b.len() as u8)?;
            } else {
                let len = u16::try_from(b.len())
                    .map_err(|_| ProtocolError::InvalidLayout("TLV bytes > 65535"))?;
                w.write_u16(len)?;
            }
            w.write_bytes(b)
        }
        AnyValueRef::ValueRef(r) => {
            if let Ok(r32) = u32::try_from(r) {
                w.write_u32(r32)
            } else {
                w.write_u64(r)
            }
        }
        AnyValueRef::Array(items) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = u16::try_from(items.len())
                .map_err(|_| ProtocolError::InvalidLayout("TLV array > 65535"))?;
            w.write_u16(count)?;
            for item in items {
                encode_any_value_ref_depth(w, item, depth + 1)?;
            }
            Ok(())
        }
        AnyValueRef::KvList(attrs) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = u16::try_from(attrs.len())
                .map_err(|_| ProtocolError::InvalidLayout("TLV kvlist > 65535"))?;
            w.write_u16(count)?;
            for attr in attrs {
                encode_tlv_attr_ref_depth(w, attr, depth + 1)?;
            }
            Ok(())
        }
    }
}

/// Encodes an `OwnedAnyValue` into `Vec<u8>`.
pub fn encode_owned_any_value(out: &mut Vec<u8>, val: &OwnedAnyValue) -> Result<(), ProtocolError> {
    encode_owned_any_value_depth(out, val, 0)
}

fn encode_owned_any_value_depth(
    out: &mut Vec<u8>,
    val: &OwnedAnyValue,
    depth: usize,
) -> Result<(), ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let tag = compute_owned_value_tag(val);
    out.push(tag);
    encode_owned_value_payload(out, val, depth)
}

/// Encodes an `OwnedTlvAttr` into `Vec<u8>`.
pub fn encode_owned_tlv_attr(out: &mut Vec<u8>, attr: &OwnedTlvAttr) -> Result<(), ProtocolError> {
    encode_owned_tlv_attr_depth(out, attr, 0)
}

fn encode_owned_tlv_attr_depth(
    out: &mut Vec<u8>,
    attr: &OwnedTlvAttr,
    depth: usize,
) -> Result<(), ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let mut tag = compute_owned_value_tag(&attr.value);
    if attr.key_ref > u32::MAX as u64 {
        tag |= TAG_KEY_REF64;
        out.push(tag);
        out.extend_from_slice(&attr.key_ref.to_le_bytes());
    } else {
        out.push(tag);
        out.extend_from_slice(&(attr.key_ref as u32).to_le_bytes());
    }
    encode_owned_value_payload(out, &attr.value, depth)
}

fn compute_owned_value_tag(val: &OwnedAnyValue) -> u8 {
    match val {
        OwnedAnyValue::Empty => val_kind::EMPTY,
        OwnedAnyValue::String(s) => {
            if s.len() <= 255 {
                val_kind::STRING | TAG_SHORT_LEN
            } else {
                val_kind::STRING
            }
        }
        OwnedAnyValue::Bool(false) => val_kind::BOOL_FALSE,
        OwnedAnyValue::Bool(true) => val_kind::BOOL_TRUE,
        OwnedAnyValue::Int(v) => {
            if i32::try_from(*v).is_ok() {
                val_kind::INT32
            } else {
                val_kind::INT64
            }
        }
        OwnedAnyValue::Double(_) => val_kind::DOUBLE,
        OwnedAnyValue::Bytes(b) => {
            if b.len() <= 255 {
                val_kind::BYTES | TAG_SHORT_LEN
            } else {
                val_kind::BYTES
            }
        }
        OwnedAnyValue::ValueRef(r) => {
            if *r <= u32::MAX as u64 {
                val_kind::VALUE_REF32
            } else {
                val_kind::VALUE_REF64
            }
        }
        OwnedAnyValue::Array(_) => val_kind::ARRAY,
        OwnedAnyValue::KvList(_) => val_kind::KVLIST,
    }
}

fn encode_owned_value_payload(
    out: &mut Vec<u8>,
    val: &OwnedAnyValue,
    depth: usize,
) -> Result<(), ProtocolError> {
    match val {
        OwnedAnyValue::Empty | OwnedAnyValue::Bool(_) => Ok(()),
        OwnedAnyValue::String(s) => {
            if s.len() <= 255 {
                out.push(s.len() as u8);
            } else {
                let len = u16::try_from(s.len())
                    .map_err(|_| ProtocolError::InvalidLayout("TLV string > 65535"))?;
                out.extend_from_slice(&len.to_le_bytes());
            }
            out.extend_from_slice(s.as_bytes());
            Ok(())
        }
        OwnedAnyValue::Int(v) => {
            if let Ok(v32) = i32::try_from(*v) {
                out.extend_from_slice(&v32.to_le_bytes());
            } else {
                out.extend_from_slice(&v.to_le_bytes());
            }
            Ok(())
        }
        OwnedAnyValue::Double(d) => {
            out.extend_from_slice(&d.to_bits().to_le_bytes());
            Ok(())
        }
        OwnedAnyValue::Bytes(b) => {
            if b.len() <= 255 {
                out.push(b.len() as u8);
            } else {
                let len = u16::try_from(b.len())
                    .map_err(|_| ProtocolError::InvalidLayout("TLV bytes > 65535"))?;
                out.extend_from_slice(&len.to_le_bytes());
            }
            out.extend_from_slice(b);
            Ok(())
        }
        OwnedAnyValue::ValueRef(r) => {
            if let Ok(r32) = u32::try_from(*r) {
                out.extend_from_slice(&r32.to_le_bytes());
            } else {
                out.extend_from_slice(&r.to_le_bytes());
            }
            Ok(())
        }
        OwnedAnyValue::Array(items) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = u16::try_from(items.len())
                .map_err(|_| ProtocolError::InvalidLayout("TLV array > 65535"))?;
            out.extend_from_slice(&count.to_le_bytes());
            for item in items {
                encode_owned_any_value_depth(out, item, depth + 1)?;
            }
            Ok(())
        }
        OwnedAnyValue::KvList(attrs) => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = u16::try_from(attrs.len())
                .map_err(|_| ProtocolError::InvalidLayout("TLV kvlist > 65535"))?;
            out.extend_from_slice(&count.to_le_bytes());
            for attr in attrs {
                encode_owned_tlv_attr_depth(out, attr, depth + 1)?;
            }
            Ok(())
        }
    }
}

/// Decodes and fully validates a standalone `AnyValueView<'a>` (enforcing depth `<= 64`).
pub fn decode_any_value<'a>(r: &mut SliceReader<'a>) -> Result<AnyValueView<'a>, ProtocolError> {
    decode_any_value_depth(r, 0)
}

pub(crate) fn decode_any_value_depth<'a>(
    r: &mut SliceReader<'a>,
    depth: usize,
) -> Result<AnyValueView<'a>, ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let tag = r.read_u8()?;
    if tag & TAG_VALUE_RESERVED != 0 {
        return Err(ProtocolError::InvalidValueTag(tag));
    }
    let kind = tag & 0x0F;
    let short_len = (tag & TAG_SHORT_LEN) != 0;
    decode_value_payload(r, kind, short_len, tag, depth)
}

/// Decodes and fully validates a `TlvAttrView<'a>` (enforcing depth `<= 64`).
pub fn decode_tlv_attr<'a>(r: &mut SliceReader<'a>) -> Result<TlvAttrView<'a>, ProtocolError> {
    decode_tlv_attr_depth(r, 0)
}

pub(crate) fn decode_tlv_attr_depth<'a>(
    r: &mut SliceReader<'a>,
    depth: usize,
) -> Result<TlvAttrView<'a>, ProtocolError> {
    if depth > MAX_TLV_DEPTH {
        return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
    }
    let tag = r.read_u8()?;
    if tag & TAG_ATTR_RESERVED != 0 {
        return Err(ProtocolError::InvalidValueTag(tag));
    }
    let kind = tag & 0x0F;
    let key_ref = if (tag & TAG_KEY_REF64) != 0 {
        r.read_u64()?
    } else {
        r.read_u32()? as u64
    };
    let short_len = (tag & TAG_SHORT_LEN) != 0;
    let value = decode_value_payload(r, kind, short_len, tag, depth)?;
    Ok(TlvAttrView { key_ref, value })
}

fn decode_value_payload<'a>(
    r: &mut SliceReader<'a>,
    kind: u8,
    short_len: bool,
    raw_tag: u8,
    depth: usize,
) -> Result<AnyValueView<'a>, ProtocolError> {
    if short_len && kind != val_kind::STRING && kind != val_kind::BYTES {
        return Err(ProtocolError::InvalidValueTag(raw_tag));
    }
    match kind {
        val_kind::EMPTY => Ok(AnyValueView::Empty),
        val_kind::STRING => {
            let len = if short_len {
                r.read_u8()? as usize
            } else {
                r.read_u16()? as usize
            };
            let bytes = r.read_bytes(len)?;
            let s = std::str::from_utf8(bytes).map_err(|_| ProtocolError::InvalidUtf8)?;
            Ok(AnyValueView::String(s))
        }
        val_kind::BOOL_FALSE => Ok(AnyValueView::Bool(false)),
        val_kind::BOOL_TRUE => Ok(AnyValueView::Bool(true)),
        val_kind::INT32 => Ok(AnyValueView::Int(r.read_i32()? as i64)),
        val_kind::INT64 => Ok(AnyValueView::Int(r.read_i64()?)),
        val_kind::DOUBLE => Ok(AnyValueView::Double(r.read_f64()?)),
        val_kind::BYTES => {
            let len = if short_len {
                r.read_u8()? as usize
            } else {
                r.read_u16()? as usize
            };
            let bytes = r.read_bytes(len)?;
            Ok(AnyValueView::Bytes(bytes))
        }
        val_kind::VALUE_REF32 => Ok(AnyValueView::ValueRef(r.read_u32()? as u64)),
        val_kind::VALUE_REF64 => Ok(AnyValueView::ValueRef(r.read_u64()?)),
        val_kind::ARRAY => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = r.read_u16()?;
            let start = r.pos();
            for _ in 0..count {
                let _ = decode_any_value_depth(r, depth + 1)?;
            }
            let end = r.pos();
            let raw = &r.buf[start..end];
            Ok(AnyValueView::Array { count, raw })
        }
        val_kind::KVLIST => {
            if depth + 1 > MAX_TLV_DEPTH {
                return Err(ProtocolError::MaxDepthExceeded(MAX_TLV_DEPTH));
            }
            let count = r.read_u16()?;
            let start = r.pos();
            for _ in 0..count {
                let _ = decode_tlv_attr_depth(r, depth + 1)?;
            }
            let end = r.pos();
            let raw = &r.buf[start..end];
            Ok(AnyValueView::KvList { count, raw })
        }
        _ => Err(ProtocolError::InvalidValueTag(raw_tag)),
    }
}

/// Validates and advances past `count` consecutive `TlvAttr` entries, returning their raw slice.
pub(crate) fn validate_tlv_attrs_slice<'a>(
    r: &mut SliceReader<'a>,
    count: u16,
) -> Result<&'a [u8], ProtocolError> {
    let start = r.pos();
    for _ in 0..count {
        let _ = decode_tlv_attr_depth(r, 0)?;
    }
    let end = r.pos();
    Ok(&r.buf[start..end])
}
