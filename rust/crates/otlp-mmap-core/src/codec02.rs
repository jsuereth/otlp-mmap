#![deny(unsafe_code)]

use crate::codec01::{
    LinkRecordIter, LinkRecordWrite, MetricValue, SpanEventKind, decode_link_record,
    encode_link_record,
};
use crate::error::ProtocolError;
use crate::layout::{
    FRAME_ENVELOPE_SIZE, MAX_COLUMNAR_ATTRS, MAX_COLUMNAR_FRAME_SIZE, MAX_COLUMNAR_ROWS,
    read_i32_le, read_u16_le, read_u32_le, read_u64_le,
};
use crate::tlv::{
    AnyValueRef, AnyValueView, SliceReader, SliceWriter, SpanContext, TlvAttrRef, TlvAttrView,
    decode_any_value, encode_any_value_ref,
};

/// Batch header flags (`ColumnarBatchHeader.batch_flags`).
pub mod batch_flags {
    pub const DELTA_TS_U32: u16 = 0x0001;
    pub const UNIFORM_REF: u16 = 0x0002;
    pub const HAS_AUX: u16 = 0x0004;
    pub const HAS_ATTR_SETS: u16 = 0x0008;
    pub const ALL_KNOWN_MASK: u16 = DELTA_TS_U32 | UNIFORM_REF | HAS_AUX | HAS_ATTR_SETS;
}

/// Metrics `row_flags[i]` bit masks.
pub mod metric_row_flags {
    pub const VAL_IS_DOUBLE: u8 = 0x01;
    pub const HAS_EXEMPLAR: u8 = 0x02;
    pub const NO_RECORDED_VALUE: u8 = 0x04;
    pub const USES_ATTR_SET: u8 = 0x08;
    pub const ALL_KNOWN_MASK: u8 = VAL_IS_DOUBLE | HAS_EXEMPLAR | NO_RECORDED_VALUE | USES_ATTR_SET;
}

/// Logs `row_flags[i]` bit masks.
pub mod log_row_flags {
    pub const HAS_OBSERVED_TS: u8 = 0x01;
    pub const HAS_SEVERITY_TEXT: u8 = 0x02;
    pub const HAS_SPAN_CTX: u8 = 0x04;
    pub const HAS_DROPPED_ATTRS: u8 = 0x08;
    pub const ALL_KNOWN_MASK: u8 =
        HAS_OBSERVED_TS | HAS_SEVERITY_TEXT | HAS_SPAN_CTX | HAS_DROPPED_ATTRS;
}

/// Columnar attribute / log body tag values (Spec Section 8.2.C).
pub mod col_tag {
    pub const EMPTY: u8 = 0;
    pub const STRING: u8 = 1;
    pub const BOOL_FALSE: u8 = 2;
    pub const BOOL_TRUE: u8 = 3;
    pub const INT32: u8 = 4;
    pub const INT64_WIDE: u8 = 5;
    pub const DOUBLE_WIDE: u8 = 6;
    pub const BYTES: u8 = 7;
    pub const VALUE_REF32: u8 = 8;
    pub const VALUE_REF64_WIDE: u8 = 9;
    pub const NESTED_TLV: u8 = 10;
}

pub const COLUMNAR_HEADER_SIZE: usize = 32;

/// Decoded `32 B` Columnar Batch Header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnarBatchHeader {
    pub row_count: u16,
    pub batch_flags: u16,
    pub uniform_ref: u32,
    pub base_timestamp_ns: u64,
    pub total_attrs: u16,
    pub wide_val_count: u16,
    pub string_arena_bytes: u16,
    pub bytes_arena_bytes: u16,
    pub aux_section_offset: u32,
}

impl ColumnarBatchHeader {
    pub fn write_to(&self, w: &mut SliceWriter<'_>) -> Result<(), ProtocolError> {
        w.write_u16(self.row_count)?;
        w.write_u16(self.batch_flags)?;
        w.write_u32(self.uniform_ref)?;
        w.write_u64(self.base_timestamp_ns)?;
        w.write_u16(self.total_attrs)?;
        w.write_u16(self.wide_val_count)?;
        w.write_u16(self.string_arena_bytes)?;
        w.write_u16(self.bytes_arena_bytes)?;
        w.write_u32(self.aux_section_offset)?;
        w.write_u32(0)?; // reserved
        Ok(())
    }

    pub fn read_from(
        r: &mut SliceReader<'_>,
        allow_attr_sets: bool,
    ) -> Result<Self, ProtocolError> {
        let row_count = r.read_u16()?;
        if row_count == 0 || (row_count as usize) > MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch(
                "row_count must be in 1..=256",
            ));
        }
        let batch_flags = r.read_u16()?;
        let allowed_mask = if allow_attr_sets {
            batch_flags::ALL_KNOWN_MASK
        } else {
            batch_flags::ALL_KNOWN_MASK & !batch_flags::HAS_ATTR_SETS
        };
        if batch_flags & !allowed_mask != 0 {
            return Err(ProtocolError::UnknownFlags(batch_flags as u32));
        }
        let uniform_ref = r.read_u32()?;
        let base_timestamp_ns = r.read_u64()?;
        let total_attrs = r.read_u16()?;
        if (total_attrs as usize) > MAX_COLUMNAR_ATTRS {
            return Err(ProtocolError::InvalidColumnarBatch("total_attrs > 4096"));
        }
        let wide_val_count = r.read_u16()?;
        let string_arena_bytes = r.read_u16()?;
        let bytes_arena_bytes = r.read_u16()?;
        let aux_section_offset = r.read_u32()?;
        let reserved = r.read_u32()?;
        if reserved != 0 {
            return Err(ProtocolError::NonZeroReserved);
        }
        if (batch_flags & batch_flags::UNIFORM_REF) == 0 && uniform_ref != 0 {
            return Err(ProtocolError::InvalidColumnarBatch(
                "uniform_ref must be 0 when UNIFORM_REF flag is clear",
            ));
        }
        if (batch_flags & batch_flags::DELTA_TS_U32) == 0 && base_timestamp_ns != 0 {
            return Err(ProtocolError::InvalidColumnarBatch(
                "base_timestamp_ns must be 0 when DELTA_TS_U32 flag is clear",
            ));
        }
        if (batch_flags & batch_flags::HAS_AUX) == 0 && aux_section_offset != 0 {
            return Err(ProtocolError::InvalidColumnarBatch(
                "aux_section_offset must be 0 when HAS_AUX is clear",
            ));
        }
        Ok(Self {
            row_count,
            batch_flags,
            uniform_ref,
            base_timestamp_ns,
            total_attrs,
            wide_val_count,
            string_arena_bytes,
            bytes_arena_bytes,
            aux_section_offset,
        })
    }
}

/// Packs `(offset, len)` into the Codec `0x02` arena slice representation.
#[inline]
pub fn pack_arena_span(offset: usize, len: usize) -> Result<u32, ProtocolError> {
    let off = u16::try_from(offset)
        .map_err(|_| ProtocolError::InvalidColumnarBatch("arena offset > u16"))?;
    let l =
        u16::try_from(len).map_err(|_| ProtocolError::InvalidColumnarBatch("arena len > u16"))?;
    Ok((off as u32) | ((l as u32) << 16))
}

#[inline]
fn unpack_arena_span(packed: u32) -> (usize, usize) {
    let off = (packed & 0xFFFF) as usize;
    let len = (packed >> 16) as usize;
    (off, len)
}

#[inline]
fn slice_string_arena(arena: &str, packed: u32) -> Result<&str, ProtocolError> {
    let (off, len) = unpack_arena_span(packed);
    let end = off
        .checked_add(len)
        .ok_or(ProtocolError::InvalidColumnarBatch(
            "string arena span overflow",
        ))?;
    if end > arena.len() || !arena.is_char_boundary(off) || !arena.is_char_boundary(end) {
        return Err(ProtocolError::InvalidColumnarBatch(
            "string arena span out of bounds or not UTF-8 char boundary",
        ));
    }
    Ok(&arena[off..end])
}

#[inline]
fn slice_bytes_arena(arena: &[u8], packed: u32) -> Result<&[u8], ProtocolError> {
    let (off, len) = unpack_arena_span(packed);
    let end = off
        .checked_add(len)
        .ok_or(ProtocolError::InvalidColumnarBatch(
            "bytes arena span overflow",
        ))?;
    if end > arena.len() {
        return Err(ProtocolError::InvalidColumnarBatch(
            "bytes arena span out of bounds",
        ));
    }
    Ok(&arena[off..end])
}

/// Shared validated CSR attribute & arena view (identical across Metrics, Traces, Logs).
#[derive(Debug, Clone, Copy)]
pub struct ColumnarCsrView<'a> {
    wide_vals_raw: &'a [u8],
    wide_val_count: usize,
    attr_key_refs_raw: &'a [u8],
    attr_val_u32_raw: &'a [u8],
    attr_offsets_raw: &'a [u8],
    attr_val_tags: &'a [u8],
    string_arena: &'a str,
    bytes_arena: &'a [u8],
    total_attrs: usize,
}

impl<'a> ColumnarCsrView<'a> {
    #[inline]
    pub fn string_arena(&self) -> &'a str {
        self.string_arena
    }

    #[inline]
    pub fn bytes_arena(&self) -> &'a [u8] {
        self.bytes_arena
    }

    #[inline]
    pub fn total_attrs(&self) -> usize {
        self.total_attrs
    }

    #[inline]
    pub fn wide_val(&self, idx: usize) -> Result<u64, ProtocolError> {
        if idx >= self.wide_val_count {
            return Err(ProtocolError::InvalidColumnarBatch(
                "wide_val index out of bounds",
            ));
        }
        Ok(read_u64_le(self.wide_vals_raw, idx * 8))
    }

    /// Returns the CSR attribute range `[start..end)` for `row_idx`.
    #[inline]
    pub fn row_attr_range(&self, row_idx: usize) -> (usize, usize) {
        if self.total_attrs == 0 {
            return (0, 0);
        }
        let start = read_u16_le(self.attr_offsets_raw, row_idx * 2) as usize;
        let end = read_u16_le(self.attr_offsets_raw, (row_idx + 1) * 2) as usize;
        (start, end)
    }

    /// Zero-alloc iterator over the attributes belonging to `row_idx`.
    #[inline]
    pub fn row_attrs(&self, row_idx: usize) -> ColumnarRowAttrIter<'a> {
        let (start, end) = self.row_attr_range(row_idx);
        ColumnarRowAttrIter {
            csr: *self,
            idx: start,
            end,
        }
    }

    /// Resolves a `(tag, val_u32)` pair into an `AnyValueView<'a>` with zero heap allocations.
    #[inline]
    pub fn decode_col_value(
        &self,
        tag: u8,
        val_u32: u32,
    ) -> Result<AnyValueView<'a>, ProtocolError> {
        match tag {
            col_tag::EMPTY => Ok(AnyValueView::Empty),
            col_tag::STRING => Ok(AnyValueView::String(slice_string_arena(
                self.string_arena,
                val_u32,
            )?)),
            col_tag::BOOL_FALSE => Ok(AnyValueView::Bool(false)),
            col_tag::BOOL_TRUE => Ok(AnyValueView::Bool(true)),
            col_tag::INT32 => Ok(AnyValueView::Int(val_u32 as i32 as i64)),
            col_tag::INT64_WIDE => Ok(AnyValueView::Int(self.wide_val(val_u32 as usize)? as i64)),
            col_tag::DOUBLE_WIDE => Ok(AnyValueView::Double(f64::from_bits(
                self.wide_val(val_u32 as usize)?,
            ))),
            col_tag::BYTES => Ok(AnyValueView::Bytes(slice_bytes_arena(
                self.bytes_arena,
                val_u32,
            )?)),
            col_tag::VALUE_REF32 => Ok(AnyValueView::ValueRef(val_u32 as u64)),
            col_tag::VALUE_REF64_WIDE => {
                Ok(AnyValueView::ValueRef(self.wide_val(val_u32 as usize)?))
            }
            col_tag::NESTED_TLV => {
                let raw = slice_bytes_arena(self.bytes_arena, val_u32)?;
                let mut reader = SliceReader::new(raw);
                let val = decode_any_value(&mut reader)?;
                if reader.remaining() != 0 {
                    return Err(ProtocolError::TrailingBytes(reader.remaining()));
                }
                Ok(val)
            }
            other => Err(ProtocolError::InvalidValueTag(other)),
        }
    }

    fn parse(r: &mut SliceReader<'a>, hdr: &ColumnarBatchHeader) -> Result<Self, ProtocolError> {
        let wide_val_count = hdr.wide_val_count as usize;
        let wide_vals_raw = if wide_val_count > 0 {
            r.align_to_zero(8)?;
            r.read_bytes(wide_val_count * 8)?
        } else {
            &[]
        };

        let total_attrs = hdr.total_attrs as usize;
        let (attr_key_refs_raw, attr_val_u32_raw, attr_offsets_raw, attr_val_tags) =
            if total_attrs > 0 {
                r.align_to_zero(4)?;
                let keys = r.read_bytes(total_attrs * 4)?;
                r.align_to_zero(4)?;
                let vals = r.read_bytes(total_attrs * 4)?;
                r.align_to_zero(2)?;
                let offsets = r.read_bytes((hdr.row_count as usize + 1) * 2)?;
                let tags = r.read_bytes(total_attrs)?;
                (keys, vals, offsets, tags)
            } else {
                (&[][..], &[][..], &[][..], &[][..])
            };

        let string_arena_bytes = r.read_bytes(hdr.string_arena_bytes as usize)?;
        let string_arena =
            std::str::from_utf8(string_arena_bytes).map_err(|_| ProtocolError::InvalidUtf8)?;
        let bytes_arena = r.read_bytes(hdr.bytes_arena_bytes as usize)?;

        let view = Self {
            wide_vals_raw,
            wide_val_count,
            attr_key_refs_raw,
            attr_val_u32_raw,
            attr_offsets_raw,
            attr_val_tags,
            string_arena,
            bytes_arena,
            total_attrs,
        };

        // Strict CSR offset validation
        if total_attrs > 0 {
            let first = read_u16_le(attr_offsets_raw, 0) as usize;
            if first != 0 {
                return Err(ProtocolError::InvalidColumnarBatch(
                    "attr_offsets[0] must be 0",
                ));
            }
            let mut prev = 0usize;
            for i in 1..=(hdr.row_count as usize) {
                let cur = read_u16_le(attr_offsets_raw, i * 2) as usize;
                if cur < prev || cur > total_attrs {
                    return Err(ProtocolError::InvalidColumnarBatch(
                        "attr_offsets must be monotonic and <= total_attrs",
                    ));
                }
                prev = cur;
            }
            if prev != total_attrs {
                return Err(ProtocolError::InvalidColumnarBatch(
                    "attr_offsets[row_count] must equal total_attrs",
                ));
            }
            // Validate every attribute tag + arena/wide bounds upfront so iterators cannot see malformed data.
            for (idx, &tag) in attr_val_tags.iter().enumerate().take(total_attrs) {
                let val_u32 = read_u32_le(attr_val_u32_raw, idx * 4);
                let _ = view.decode_col_value(tag, val_u32)?;
            }
        }

        Ok(view)
    }
}

/// Zero-alloc iterator over CSR attributes for a single row.
pub struct ColumnarRowAttrIter<'a> {
    csr: ColumnarCsrView<'a>,
    idx: usize,
    end: usize,
}

impl<'a> Iterator for ColumnarRowAttrIter<'a> {
    type Item = Result<TlvAttrView<'a>, ProtocolError>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.idx >= self.end {
            return None;
        }
        let i = self.idx;
        self.idx += 1;
        let key_ref = read_u32_le(self.csr.attr_key_refs_raw, i * 4) as u64;
        let tag = self.csr.attr_val_tags[i];
        let val_u32 = read_u32_le(self.csr.attr_val_u32_raw, i * 4);
        Some(
            self.csr
                .decode_col_value(tag, val_u32)
                .map(|value| TlvAttrView { key_ref, value }),
        )
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = self.end - self.idx;
        (rem, Some(rem))
    }
}

// ============================================================================
// Reusable CSR + Arena Staging Buffer for Builders
// ============================================================================

#[derive(Default)]
struct CsrStaging {
    wide_vals: Vec<u64>,
    attr_key_refs: Vec<u32>,
    attr_val_u32: Vec<u32>,
    attr_offsets: Vec<u16>,
    attr_val_tags: Vec<u8>,
    string_arena: Vec<u8>,
    string_entries: Vec<(u16, u16)>,
    bytes_arena: Vec<u8>,
}

impl CsrStaging {
    fn clear(&mut self) {
        self.wide_vals.clear();
        self.attr_key_refs.clear();
        self.attr_val_u32.clear();
        self.attr_offsets.clear();
        self.attr_offsets.push(0);
        self.attr_val_tags.clear();
        self.string_arena.clear();
        self.string_entries.clear();
        self.bytes_arena.clear();
    }

    /// Deduplicates `s` inside `string_arena` and returns packed `(off | len << 16)`.
    fn intern_string(&mut self, s: &str) -> Result<u32, ProtocolError> {
        let bytes = s.as_bytes();
        for &(off, len) in &self.string_entries {
            if len as usize == bytes.len()
                && &self.string_arena[off as usize..off as usize + len as usize] == bytes
            {
                return Ok((off as u32) | ((len as u32) << 16));
            }
        }
        let off = self.string_arena.len();
        let packed = pack_arena_span(off, bytes.len())?;
        self.string_arena.extend_from_slice(bytes);
        self.string_entries.push((off as u16, bytes.len() as u16));
        Ok(packed)
    }

    fn append_bytes(&mut self, b: &[u8]) -> Result<u32, ProtocolError> {
        let off = self.bytes_arena.len();
        let packed = pack_arena_span(off, b.len())?;
        self.bytes_arena.extend_from_slice(b);
        Ok(packed)
    }

    fn push_wide(&mut self, bits: u64) -> Result<u32, ProtocolError> {
        let idx = u16::try_from(self.wide_vals.len())
            .map_err(|_| ProtocolError::InvalidColumnarBatch("wide_val_count > u16"))?;
        self.wide_vals.push(bits);
        Ok(idx as u32)
    }

    fn encode_value(&mut self, val: &AnyValueRef<'_>) -> Result<(u8, u32), ProtocolError> {
        match *val {
            AnyValueRef::Empty => Ok((col_tag::EMPTY, 0)),
            AnyValueRef::String(s) => Ok((col_tag::STRING, self.intern_string(s)?)),
            AnyValueRef::Bool(false) => Ok((col_tag::BOOL_FALSE, 0)),
            AnyValueRef::Bool(true) => Ok((col_tag::BOOL_TRUE, 0)),
            AnyValueRef::Int(v) => {
                if let Ok(v32) = i32::try_from(v) {
                    Ok((col_tag::INT32, v32 as u32))
                } else {
                    Ok((col_tag::INT64_WIDE, self.push_wide(v as u64)?))
                }
            }
            AnyValueRef::Double(d) => Ok((col_tag::DOUBLE_WIDE, self.push_wide(d.to_bits())?)),
            AnyValueRef::Bytes(b) => Ok((col_tag::BYTES, self.append_bytes(b)?)),
            AnyValueRef::ValueRef(r) => {
                if let Ok(r32) = u32::try_from(r) {
                    Ok((col_tag::VALUE_REF32, r32))
                } else {
                    Ok((col_tag::VALUE_REF64_WIDE, self.push_wide(r)?))
                }
            }
            AnyValueRef::Array(_) | AnyValueRef::KvList(_) => {
                let mut tmp = [0u8; 4096];
                let mut sw = SliceWriter::new(&mut tmp);
                encode_any_value_ref(&mut sw, val)?;
                let len = sw.pos();
                let packed = self.append_bytes(&tmp[..len])?;
                Ok((col_tag::NESTED_TLV, packed))
            }
        }
    }

    fn push_row_attrs(&mut self, attrs: &[TlvAttrRef<'_>]) -> Result<(), ProtocolError> {
        if self.attr_key_refs.len() + attrs.len() > MAX_COLUMNAR_ATTRS {
            return Err(ProtocolError::InvalidColumnarBatch("total_attrs > 4096"));
        }
        for attr in attrs {
            let key_ref = u32::try_from(attr.key_ref)
                .map_err(|_| ProtocolError::InvalidColumnarBatch("columnar key_ref > u32::MAX"))?;
            let (tag, val_u32) = self.encode_value(&attr.value)?;
            self.attr_key_refs.push(key_ref);
            self.attr_val_u32.push(val_u32);
            self.attr_val_tags.push(tag);
        }
        self.attr_offsets.push(self.attr_key_refs.len() as u16);
        Ok(())
    }

    fn write_to(&self, w: &mut SliceWriter<'_>) -> Result<(), ProtocolError> {
        if !self.wide_vals.is_empty() {
            w.align_to(8)?;
            for &v in &self.wide_vals {
                w.write_u64(v)?;
            }
        }
        if !self.attr_key_refs.is_empty() {
            w.align_to(4)?;
            for &k in &self.attr_key_refs {
                w.write_u32(k)?;
            }
            w.align_to(4)?;
            for &v in &self.attr_val_u32 {
                w.write_u32(v)?;
            }
            w.align_to(2)?;
            for &off in &self.attr_offsets {
                w.write_u16(off)?;
            }
            w.write_bytes(&self.attr_val_tags)?;
        }
        if !self.string_arena.is_empty() {
            w.write_bytes(&self.string_arena)?;
        }
        if !self.bytes_arena.is_empty() {
            w.write_bytes(&self.bytes_arena)?;
        }
        Ok(())
    }

    fn approx_bytes(&self) -> usize {
        self.wide_vals.len() * 8
            + self.attr_key_refs.len() * 9
            + self.attr_offsets.len() * 2
            + self.string_arena.len()
            + self.bytes_arena.len()
            + 24
    }
}

// ============================================================================
// Metrics Columnar SoA (signal_kind = 1)
// ============================================================================

/// Exemplar auxiliary entry attached to a row in a Metrics Columnar batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExemplarEntry {
    pub row_idx: u16,
    pub span_context: SpanContext,
}

/// Reusable zero-steady-state-alloc builder for Codec `0x02` Metrics batches.
pub struct MetricsBatchBuilder {
    values: Vec<u64>,
    timestamps: Vec<u64>,
    metric_refs: Vec<u32>,
    attr_set_refs: Vec<u32>,
    row_flags: Vec<u8>,
    exemplars: Vec<ExemplarEntry>,
    has_any_attr_set: bool,
    csr: CsrStaging,
    max_frame_size: usize,
}

impl MetricsBatchBuilder {
    pub fn new(max_frame_size: usize) -> Self {
        let mut b = Self {
            values: Vec::with_capacity(MAX_COLUMNAR_ROWS),
            timestamps: Vec::with_capacity(MAX_COLUMNAR_ROWS),
            metric_refs: Vec::with_capacity(MAX_COLUMNAR_ROWS),
            attr_set_refs: Vec::with_capacity(MAX_COLUMNAR_ROWS),
            row_flags: Vec::with_capacity(MAX_COLUMNAR_ROWS),
            exemplars: Vec::with_capacity(16),
            has_any_attr_set: false,
            csr: CsrStaging::default(),
            max_frame_size: max_frame_size.min(MAX_COLUMNAR_FRAME_SIZE as usize),
        };
        b.clear();
        b
    }

    pub fn clear(&mut self) {
        self.values.clear();
        self.timestamps.clear();
        self.metric_refs.clear();
        self.attr_set_refs.clear();
        self.row_flags.clear();
        self.exemplars.clear();
        self.has_any_attr_set = false;
        self.csr.clear();
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Rough upper bound on total framed size (`8 + payload_len`) to decide when to flush.
    #[inline]
    pub fn estimated_framed_bytes(&self) -> usize {
        let n = self.values.len();
        FRAME_ENVELOPE_SIZE
            + COLUMNAR_HEADER_SIZE
            + n * (8 + 8 + 4 + 4 + 1)
            + self.csr.approx_bytes()
            + if self.exemplars.is_empty() {
                0
            } else {
                8 + self.exemplars.len() * 32
            }
            + 32
    }

    /// Attempts to append one measurement row. Returns `Ok(true)` if added,
    /// `Ok(false)` if the batch is full (row cap, attr cap, or estimated frame size).
    #[allow(clippy::too_many_arguments)]
    pub fn try_push(
        &mut self,
        metric_ref: u32,
        time_unix_nano: u64,
        value: MetricValue,
        no_recorded_value: bool,
        attr_set_ref: Option<u32>,
        exemplar: Option<SpanContext>,
        attrs: &[TlvAttrRef<'_>],
    ) -> Result<bool, ProtocolError> {
        if self.values.len() >= MAX_COLUMNAR_ROWS {
            return Ok(false);
        }
        if self.csr.attr_key_refs.len() + attrs.len() > MAX_COLUMNAR_ATTRS {
            return Ok(false);
        }
        // Conservative check so finish() stays within max_frame_size.
        let added_est = 32 + attrs.len() * 16 + if exemplar.is_some() { 32 } else { 0 };
        if !self.values.is_empty()
            && self.estimated_framed_bytes() + added_est > self.max_frame_size
        {
            return Ok(false);
        }

        let row_idx = self.values.len() as u16;
        let mut flags = 0u8;
        if value.is_double() {
            flags |= metric_row_flags::VAL_IS_DOUBLE;
        }
        if let Some(ctx) = exemplar {
            flags |= metric_row_flags::HAS_EXEMPLAR;
            self.exemplars.push(ExemplarEntry {
                row_idx,
                span_context: ctx,
            });
        }
        if no_recorded_value {
            flags |= metric_row_flags::NO_RECORDED_VALUE;
        }
        if let Some(asr) = attr_set_ref {
            flags |= metric_row_flags::USES_ATTR_SET;
            self.has_any_attr_set = true;
            self.attr_set_refs.push(asr);
        } else {
            self.attr_set_refs.push(0);
        }

        self.values.push(value.to_bits());
        self.timestamps.push(time_unix_nano);
        self.metric_refs.push(metric_ref);
        self.row_flags.push(flags);
        self.csr.push_row_attrs(attrs)?;
        Ok(true)
    }

    /// Serializes the batch payload into `out`, returning payload byte length (not including 8 B frame envelope).
    pub fn finish(&self, out: &mut [u8]) -> Result<usize, ProtocolError> {
        let n = self.values.len();
        if n == 0 || n > MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch(
                "metrics batch row_count must be in 1..=256",
            ));
        }

        let uniform = self.metric_refs.iter().all(|&r| r == self.metric_refs[0]);
        let uniform_ref = if uniform { self.metric_refs[0] } else { 0 };

        let min_ts = self.timestamps.iter().copied().min().unwrap_or(0);
        let max_ts = self.timestamps.iter().copied().max().unwrap_or(0);
        let delta_ts = max_ts.saturating_sub(min_ts) <= u32::MAX as u64;
        let base_timestamp_ns = if delta_ts { min_ts } else { 0 };

        let has_aux = !self.exemplars.is_empty();
        let mut bflags = 0u16;
        if delta_ts {
            bflags |= batch_flags::DELTA_TS_U32;
        }
        if uniform {
            bflags |= batch_flags::UNIFORM_REF;
        }
        if has_aux {
            bflags |= batch_flags::HAS_AUX;
        }
        if self.has_any_attr_set {
            bflags |= batch_flags::HAS_ATTR_SETS;
        }

        let hdr = ColumnarBatchHeader {
            row_count: n as u16,
            batch_flags: bflags,
            uniform_ref,
            base_timestamp_ns,
            total_attrs: self.csr.attr_key_refs.len() as u16,
            wide_val_count: self.csr.wide_vals.len() as u16,
            string_arena_bytes: self.csr.string_arena.len() as u16,
            bytes_arena_bytes: self.csr.bytes_arena.len() as u16,
            aux_section_offset: 0,
        };

        let mut w = SliceWriter::new(out);
        hdr.write_to(&mut w)?;

        // 1. values[row_count]: u64[] (align 8, already at 32)
        for &v in &self.values {
            w.write_u64(v)?;
        }
        // 2. timestamps[row_count]
        if delta_ts {
            w.align_to(4)?;
            for &ts in &self.timestamps {
                w.write_u32((ts - base_timestamp_ns) as u32)?;
            }
        } else {
            w.align_to(8)?;
            for &ts in &self.timestamps {
                w.write_u64(ts)?;
            }
        }
        // 3. metric_refs[row_count] (omitted if UNIFORM_REF)
        if !uniform {
            w.align_to(4)?;
            for &r in &self.metric_refs {
                w.write_u32(r)?;
            }
        }
        // 4. attr_set_refs[row_count] (omitted if HAS_ATTR_SETS == 0)
        if self.has_any_attr_set {
            w.align_to(4)?;
            for &r in &self.attr_set_refs {
                w.write_u32(r)?;
            }
        }
        // 5. row_flags[row_count]: u8[]
        w.write_bytes(&self.row_flags)?;

        // 6. Shared CSR Attribute & Arena Section
        self.csr.write_to(&mut w)?;

        // 7. Sparse Aux Section — Exemplars
        if has_aux {
            w.align_to(4)?;
            let aux_off = w.pos() as u32;
            w.patch_u32(24, aux_off)?;
            w.write_u16(self.exemplars.len() as u16)?;
            w.write_u16(0)?;
            for ex in &self.exemplars {
                w.write_u16(ex.row_idx)?;
                w.write_u16(0)?;
                ex.span_context.write_to(&mut w)?;
            }
        }

        let payload_len = w.pos();
        if FRAME_ENVELOPE_SIZE + payload_len > self.max_frame_size {
            return Err(ProtocolError::InvalidFrameLen {
                len: (FRAME_ENVELOPE_SIZE + payload_len) as i32,
                max_frame_size: self.max_frame_size as u32,
            });
        }
        Ok(payload_len)
    }
}

/// Zero-copy decoded view of a Codec `0x02` Metrics batch.
#[derive(Debug, Clone)]
pub struct MetricsBatchView<'a> {
    pub header: ColumnarBatchHeader,
    values_raw: &'a [u8],
    timestamps_raw: &'a [u8],
    metric_refs_raw: Option<&'a [u8]>,
    attr_set_refs_raw: Option<&'a [u8]>,
    row_flags: &'a [u8],
    pub csr: ColumnarCsrView<'a>,
    exemplars_raw: Option<&'a [u8]>,
    exemplar_count: usize,
}

impl<'a> MetricsBatchView<'a> {
    #[inline]
    pub fn row_count(&self) -> usize {
        self.header.row_count as usize
    }

    #[inline]
    pub fn metric_ref(&self, row: usize) -> u32 {
        match self.metric_refs_raw {
            Some(buf) => read_u32_le(buf, row * 4),
            None => self.header.uniform_ref,
        }
    }

    #[inline]
    pub fn timestamp_ns(&self, row: usize) -> u64 {
        if (self.header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
            let delta = read_u32_le(self.timestamps_raw, row * 4) as u64;
            self.header.base_timestamp_ns.wrapping_add(delta)
        } else {
            read_u64_le(self.timestamps_raw, row * 8)
        }
    }

    #[inline]
    pub fn row_flags(&self, row: usize) -> u8 {
        self.row_flags[row]
    }

    #[inline]
    pub fn value(&self, row: usize) -> MetricValue {
        let bits = read_u64_le(self.values_raw, row * 8);
        if (self.row_flags[row] & metric_row_flags::VAL_IS_DOUBLE) != 0 {
            MetricValue::Double(f64::from_bits(bits))
        } else {
            MetricValue::Int(bits as i64)
        }
    }

    #[inline]
    pub fn attr_set_ref(&self, row: usize) -> Option<u32> {
        let buf = self.attr_set_refs_raw?;
        let r = read_u32_le(buf, row * 4);
        if r == 0 || (self.row_flags[row] & metric_row_flags::USES_ATTR_SET) == 0 {
            None
        } else {
            Some(r)
        }
    }

    #[inline]
    pub fn exemplar_count(&self) -> usize {
        self.exemplar_count
    }

    #[inline]
    pub fn exemplar(&self, idx: usize) -> Option<ExemplarEntry> {
        if idx >= self.exemplar_count {
            return None;
        }
        let buf = self.exemplars_raw?;
        let base = idx * 32;
        let row_idx = read_u16_le(buf, base);
        let mut trace_id = [0u8; 16];
        trace_id.copy_from_slice(&buf[base + 4..base + 20]);
        let mut span_id = [0u8; 8];
        span_id.copy_from_slice(&buf[base + 20..base + 28]);
        let flags = read_u32_le(buf, base + 28);
        Some(ExemplarEntry {
            row_idx,
            span_context: SpanContext {
                trace_id,
                span_id,
                flags,
            },
        })
    }

    #[inline]
    pub fn exemplar_for_row(&self, row: usize) -> Option<SpanContext> {
        if (self.row_flags[row] & metric_row_flags::HAS_EXEMPLAR) == 0 {
            return None;
        }
        for i in 0..self.exemplar_count {
            if let Some(ex) = self.exemplar(i)
                && ex.row_idx as usize == row
            {
                return Some(ex.span_context);
            }
        }
        None
    }
}

/// Decodes and validates a Codec `0x02` Metrics payload with zero heap allocations.
pub fn decode_metrics_batch<'a>(payload: &'a [u8]) -> Result<MetricsBatchView<'a>, ProtocolError> {
    if FRAME_ENVELOPE_SIZE + payload.len() > MAX_COLUMNAR_FRAME_SIZE as usize {
        return Err(ProtocolError::InvalidFrameLen {
            len: (FRAME_ENVELOPE_SIZE + payload.len()) as i32,
            max_frame_size: MAX_COLUMNAR_FRAME_SIZE,
        });
    }
    let mut r = SliceReader::new(payload);
    let header = ColumnarBatchHeader::read_from(&mut r, true)?;
    let n = header.row_count as usize;

    // 1. values[n]: u64[]
    r.align_to_zero(8)?;
    let values_raw = r.read_bytes(n * 8)?;

    // 2. timestamps[n]
    let timestamps_raw = if (header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
        r.align_to_zero(4)?;
        r.read_bytes(n * 4)?
    } else {
        r.align_to_zero(8)?;
        r.read_bytes(n * 8)?
    };

    // 3. metric_refs[n]
    let metric_refs_raw = if (header.batch_flags & batch_flags::UNIFORM_REF) == 0 {
        r.align_to_zero(4)?;
        Some(r.read_bytes(n * 4)?)
    } else {
        None
    };

    // 4. attr_set_refs[n]
    let attr_set_refs_raw = if (header.batch_flags & batch_flags::HAS_ATTR_SETS) != 0 {
        r.align_to_zero(4)?;
        Some(r.read_bytes(n * 4)?)
    } else {
        None
    };

    // 5. row_flags[n]
    let row_flags = r.read_bytes(n)?;
    for &f in row_flags {
        if f & !metric_row_flags::ALL_KNOWN_MASK != 0 {
            return Err(ProtocolError::UnknownFlags(f as u32));
        }
    }

    // 6. CSR + arenas
    let csr = ColumnarCsrView::parse(&mut r, &header)?;

    // 7. Sparse Aux Section — Exemplars
    let (exemplars_raw, exemplar_count) = if (header.batch_flags & batch_flags::HAS_AUX) != 0 {
        r.align_to_zero(4)?;
        if r.pos() as u32 != header.aux_section_offset {
            return Err(ProtocolError::InvalidColumnarBatch(
                "aux_section_offset mismatch",
            ));
        }
        let count = r.read_u16()? as usize;
        let reserved = r.read_u16()?;
        if reserved != 0 {
            return Err(ProtocolError::NonZeroReserved);
        }
        let raw = r.read_bytes(count * 32)?;
        for i in 0..count {
            let row_idx = read_u16_le(raw, i * 32) as usize;
            let entry_res = read_u16_le(raw, i * 32 + 2);
            if entry_res != 0 {
                return Err(ProtocolError::NonZeroReserved);
            }
            if row_idx >= n {
                return Err(ProtocolError::InvalidColumnarBatch(
                    "exemplar row_idx out of bounds",
                ));
            }
        }
        (Some(raw), count)
    } else {
        (None, 0)
    };

    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(MetricsBatchView {
        header,
        values_raw,
        timestamps_raw,
        metric_refs_raw,
        attr_set_refs_raw,
        row_flags,
        csr,
        exemplars_raw,
        exemplar_count,
    })
}

// ============================================================================
// Traces Columnar SoA (signal_kind = 2)
// ============================================================================

/// Trace sparse aux entry variants (Spec Section 8.2.E).
#[derive(Debug, Clone)]
pub enum TraceAuxWrite<'a> {
    StartAux {
        row_idx: u16,
        parent_span_id: [u8; 8],
        trace_state: &'a str,
        dropped_attributes_count: u32,
    },
    EndDroppedAux {
        row_idx: u16,
        dropped_attributes_count: u32,
        dropped_events_count: u32,
        dropped_links_count: u32,
    },
    LinksAux {
        row_idx: u16,
        links: &'a [LinkRecordWrite<'a>],
    },
    DroppedAttrsAux {
        row_idx: u16,
        dropped_attributes_count: u32,
    },
}

/// Decoded trace aux entry view.
#[derive(Debug, Clone, PartialEq)]
pub enum TraceAuxView<'a> {
    StartAux {
        row_idx: u16,
        parent_span_id: [u8; 8],
        trace_state: &'a str,
        dropped_attributes_count: u32,
    },
    EndDroppedAux {
        row_idx: u16,
        dropped_attributes_count: u32,
        dropped_events_count: u32,
        dropped_links_count: u32,
    },
    LinksAux {
        row_idx: u16,
        link_count: u16,
        links_raw: &'a [u8],
    },
    DroppedAttrsAux {
        row_idx: u16,
        dropped_attributes_count: u32,
    },
}

impl<'a> TraceAuxView<'a> {
    #[inline]
    pub fn row_idx(&self) -> u16 {
        match *self {
            Self::StartAux { row_idx, .. }
            | Self::EndDroppedAux { row_idx, .. }
            | Self::LinksAux { row_idx, .. }
            | Self::DroppedAttrsAux { row_idx, .. } => row_idx,
        }
    }

    pub fn links(&self) -> Option<LinkRecordIter<'a>> {
        match *self {
            Self::LinksAux {
                link_count,
                links_raw,
                ..
            } => Some(LinkRecordIter::new(links_raw, link_count)),
            _ => None,
        }
    }
}

/// Builder for Codec `0x02` Traces batches.
pub struct TracesBatchBuilder {
    timestamps: Vec<u64>,
    scope_refs: Vec<u32>,
    span_flags: Vec<u32>,
    name_spans: Vec<u32>,
    trace_ids: Vec<[u8; 16]>,
    span_ids: Vec<[u8; 8]>,
    event_kinds: Vec<u8>,
    row_meta: Vec<u8>,
    aux_bytes: Vec<u8>,
    aux_count: u16,
    csr: CsrStaging,
    max_frame_size: usize,
}

impl TracesBatchBuilder {
    pub fn new(max_frame_size: usize) -> Self {
        let mut b = Self {
            timestamps: Vec::with_capacity(64),
            scope_refs: Vec::with_capacity(64),
            span_flags: Vec::with_capacity(64),
            name_spans: Vec::with_capacity(64),
            trace_ids: Vec::with_capacity(64),
            span_ids: Vec::with_capacity(64),
            event_kinds: Vec::with_capacity(64),
            row_meta: Vec::with_capacity(64),
            aux_bytes: Vec::with_capacity(256),
            aux_count: 0,
            csr: CsrStaging::default(),
            max_frame_size: max_frame_size.min(MAX_COLUMNAR_FRAME_SIZE as usize),
        };
        b.clear();
        b
    }

    pub fn clear(&mut self) {
        self.timestamps.clear();
        self.scope_refs.clear();
        self.span_flags.clear();
        self.name_spans.clear();
        self.trace_ids.clear();
        self.span_ids.clear();
        self.event_kinds.clear();
        self.row_meta.clear();
        self.aux_bytes.clear();
        self.aux_count = 0;
        self.csr.clear();
    }

    pub fn len(&self) -> usize {
        self.timestamps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push_row(
        &mut self,
        timestamp_ns: u64,
        scope_ref: u32,
        span_flags: u32,
        name: &str,
        trace_id: [u8; 16],
        span_id: [u8; 8],
        event_kind: SpanEventKind,
        meta_low4: u8,
        attrs: &[TlvAttrRef<'_>],
        aux: Option<TraceAuxWrite<'_>>,
    ) -> Result<(), ProtocolError> {
        if self.timestamps.len() >= MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch("row_count > 256"));
        }
        let name_span = if name.is_empty() {
            0
        } else {
            self.csr.intern_string(name)?
        };
        let row_idx = self.timestamps.len() as u16;
        let mut meta = meta_low4 & 0x0F;
        if let Some(aux_entry) = aux {
            meta |= 0x10;
            self.aux_count = self
                .aux_count
                .checked_add(1)
                .ok_or(ProtocolError::InvalidColumnarBatch("aux_count overflow"))?;
            match aux_entry {
                TraceAuxWrite::StartAux {
                    parent_span_id,
                    trace_state,
                    dropped_attributes_count,
                    ..
                } => {
                    let ts_span = if trace_state.is_empty() {
                        0
                    } else {
                        self.csr.intern_string(trace_state)?
                    };
                    self.aux_bytes.extend_from_slice(&row_idx.to_le_bytes());
                    self.aux_bytes.push(1);
                    self.aux_bytes.push(0);
                    self.aux_bytes.extend_from_slice(&parent_span_id);
                    self.aux_bytes.extend_from_slice(&ts_span.to_le_bytes());
                    self.aux_bytes
                        .extend_from_slice(&dropped_attributes_count.to_le_bytes());
                }
                TraceAuxWrite::EndDroppedAux {
                    dropped_attributes_count,
                    dropped_events_count,
                    dropped_links_count,
                    ..
                } => {
                    self.aux_bytes.extend_from_slice(&row_idx.to_le_bytes());
                    self.aux_bytes.push(2);
                    self.aux_bytes.push(0);
                    self.aux_bytes
                        .extend_from_slice(&dropped_attributes_count.to_le_bytes());
                    self.aux_bytes
                        .extend_from_slice(&dropped_events_count.to_le_bytes());
                    self.aux_bytes
                        .extend_from_slice(&dropped_links_count.to_le_bytes());
                }
                TraceAuxWrite::LinksAux { links, .. } => {
                    self.aux_bytes.extend_from_slice(&row_idx.to_le_bytes());
                    self.aux_bytes.push(3);
                    self.aux_bytes.push(0);
                    let link_count = u16::try_from(links.len())
                        .map_err(|_| ProtocolError::InvalidColumnarBatch("link_count > u16"))?;
                    self.aux_bytes.extend_from_slice(&link_count.to_le_bytes());
                    self.aux_bytes.extend_from_slice(&0u16.to_le_bytes());
                    let mut tmp = [0u8; 4096];
                    let mut sw = SliceWriter::new(&mut tmp);
                    for link in links {
                        encode_link_record(&mut sw, link)?;
                    }
                    self.aux_bytes.extend_from_slice(sw.written());
                }
                TraceAuxWrite::DroppedAttrsAux {
                    dropped_attributes_count,
                    ..
                } => {
                    self.aux_bytes.extend_from_slice(&row_idx.to_le_bytes());
                    self.aux_bytes.push(4);
                    self.aux_bytes.push(0);
                    self.aux_bytes
                        .extend_from_slice(&dropped_attributes_count.to_le_bytes());
                }
            }
        }
        self.timestamps.push(timestamp_ns);
        self.scope_refs.push(scope_ref);
        self.span_flags.push(span_flags);
        self.name_spans.push(name_span);
        self.trace_ids.push(trace_id);
        self.span_ids.push(span_id);
        self.event_kinds.push(event_kind as u8);
        self.row_meta.push(meta);
        self.csr.push_row_attrs(attrs)?;
        Ok(())
    }

    pub fn finish(&self, out: &mut [u8]) -> Result<usize, ProtocolError> {
        let n = self.timestamps.len();
        if n == 0 || n > MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch(
                "traces batch row_count must be in 1..=256",
            ));
        }
        let uniform = self.scope_refs.iter().all(|&r| r == self.scope_refs[0]);
        let uniform_ref = if uniform { self.scope_refs[0] } else { 0 };
        let min_ts = self.timestamps.iter().copied().min().unwrap_or(0);
        let max_ts = self.timestamps.iter().copied().max().unwrap_or(0);
        let delta_ts = max_ts.saturating_sub(min_ts) <= u32::MAX as u64;
        let base_timestamp_ns = if delta_ts { min_ts } else { 0 };
        let has_aux = self.aux_count > 0;

        let mut bflags = 0u16;
        if delta_ts {
            bflags |= batch_flags::DELTA_TS_U32;
        }
        if uniform {
            bflags |= batch_flags::UNIFORM_REF;
        }
        if has_aux {
            bflags |= batch_flags::HAS_AUX;
        }

        let hdr = ColumnarBatchHeader {
            row_count: n as u16,
            batch_flags: bflags,
            uniform_ref,
            base_timestamp_ns,
            total_attrs: self.csr.attr_key_refs.len() as u16,
            wide_val_count: self.csr.wide_vals.len() as u16,
            string_arena_bytes: self.csr.string_arena.len() as u16,
            bytes_arena_bytes: self.csr.bytes_arena.len() as u16,
            aux_section_offset: 0,
        };

        let mut w = SliceWriter::new(out);
        hdr.write_to(&mut w)?;

        // 1. timestamps
        if delta_ts {
            w.align_to(4)?;
            for &ts in &self.timestamps {
                w.write_u32((ts - base_timestamp_ns) as u32)?;
            }
        } else {
            w.align_to(8)?;
            for &ts in &self.timestamps {
                w.write_u64(ts)?;
            }
        }
        // 2. scope_refs
        if !uniform {
            w.align_to(4)?;
            for &r in &self.scope_refs {
                w.write_u32(r)?;
            }
        }
        // 3. span_flags
        w.align_to(4)?;
        for &f in &self.span_flags {
            w.write_u32(f)?;
        }
        // 4. name_spans
        w.align_to(4)?;
        for &ns in &self.name_spans {
            w.write_u32(ns)?;
        }
        // 5. trace_ids
        for tid in &self.trace_ids {
            w.write_bytes(tid)?;
        }
        // 6. span_ids
        for sid in &self.span_ids {
            w.write_bytes(sid)?;
        }
        // 7. event_kinds
        w.write_bytes(&self.event_kinds)?;
        // 8. row_meta
        w.write_bytes(&self.row_meta)?;
        // 9. CSR
        self.csr.write_to(&mut w)?;
        // 10. Sparse aux
        if has_aux {
            w.align_to(4)?;
            let aux_off = w.pos() as u32;
            w.patch_u32(24, aux_off)?;
            w.write_u16(self.aux_count)?;
            w.write_u16(0)?;
            w.write_bytes(&self.aux_bytes)?;
        }

        let payload_len = w.pos();
        if FRAME_ENVELOPE_SIZE + payload_len > self.max_frame_size {
            return Err(ProtocolError::InvalidFrameLen {
                len: (FRAME_ENVELOPE_SIZE + payload_len) as i32,
                max_frame_size: self.max_frame_size as u32,
            });
        }
        Ok(payload_len)
    }
}

/// Zero-copy decoded view of a Codec `0x02` Traces batch.
#[derive(Debug, Clone)]
pub struct TracesBatchView<'a> {
    pub header: ColumnarBatchHeader,
    timestamps_raw: &'a [u8],
    scope_refs_raw: Option<&'a [u8]>,
    span_flags_raw: &'a [u8],
    name_spans_raw: &'a [u8],
    trace_ids_raw: &'a [u8],
    span_ids_raw: &'a [u8],
    event_kinds: &'a [u8],
    row_meta: &'a [u8],
    pub csr: ColumnarCsrView<'a>,
    aux_raw: Option<&'a [u8]>,
    aux_count: u16,
}

impl<'a> TracesBatchView<'a> {
    #[inline]
    pub fn row_count(&self) -> usize {
        self.header.row_count as usize
    }

    #[inline]
    pub fn timestamp_ns(&self, row: usize) -> u64 {
        if (self.header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
            let delta = read_u32_le(self.timestamps_raw, row * 4) as u64;
            self.header.base_timestamp_ns.wrapping_add(delta)
        } else {
            read_u64_le(self.timestamps_raw, row * 8)
        }
    }

    #[inline]
    pub fn scope_ref(&self, row: usize) -> u32 {
        match self.scope_refs_raw {
            Some(buf) => read_u32_le(buf, row * 4),
            None => self.header.uniform_ref,
        }
    }

    #[inline]
    pub fn span_flags(&self, row: usize) -> u32 {
        read_u32_le(self.span_flags_raw, row * 4)
    }

    #[inline]
    pub fn name(&self, row: usize) -> &'a str {
        let packed = read_u32_le(self.name_spans_raw, row * 4);
        if packed == 0 {
            ""
        } else {
            slice_string_arena(self.csr.string_arena(), packed).unwrap_or("")
        }
    }

    #[inline]
    pub fn trace_id(&self, row: usize) -> [u8; 16] {
        let mut out = [0u8; 16];
        out.copy_from_slice(&self.trace_ids_raw[row * 16..(row + 1) * 16]);
        out
    }

    #[inline]
    pub fn span_id(&self, row: usize) -> [u8; 8] {
        let mut out = [0u8; 8];
        out.copy_from_slice(&self.span_ids_raw[row * 8..(row + 1) * 8]);
        out
    }

    #[inline]
    pub fn event_kind(&self, row: usize) -> Result<SpanEventKind, ProtocolError> {
        SpanEventKind::from_u8(self.event_kinds[row])
    }

    #[inline]
    pub fn row_meta_low4(&self, row: usize) -> u8 {
        self.row_meta[row] & 0x0F
    }

    #[inline]
    pub fn has_aux_row(&self, row: usize) -> bool {
        (self.row_meta[row] & 0x10) != 0
    }

    pub fn aux_iter(&self) -> TraceAuxIter<'a> {
        TraceAuxIter {
            reader: SliceReader::new(self.aux_raw.unwrap_or(&[])),
            remaining: self.aux_count,
            string_arena: self.csr.string_arena(),
        }
    }
}

pub struct TraceAuxIter<'a> {
    reader: SliceReader<'a>,
    remaining: u16,
    string_arena: &'a str,
}

impl<'a> Iterator for TraceAuxIter<'a> {
    type Item = Result<TraceAuxView<'a>, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(decode_trace_aux(&mut self.reader, self.string_arena))
    }
}

fn decode_trace_aux<'a>(
    r: &mut SliceReader<'a>,
    string_arena: &'a str,
) -> Result<TraceAuxView<'a>, ProtocolError> {
    let row_idx = r.read_u16()?;
    let aux_kind = r.read_u8()?;
    let reserved = r.read_u8()?;
    if reserved != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    match aux_kind {
        1 => {
            let parent_span_id: [u8; 8] = r.read_array()?;
            let ts_span = r.read_u32()?;
            let trace_state = if ts_span == 0 {
                ""
            } else {
                slice_string_arena(string_arena, ts_span)?
            };
            let dropped_attributes_count = r.read_u32()?;
            Ok(TraceAuxView::StartAux {
                row_idx,
                parent_span_id,
                trace_state,
                dropped_attributes_count,
            })
        }
        2 => Ok(TraceAuxView::EndDroppedAux {
            row_idx,
            dropped_attributes_count: r.read_u32()?,
            dropped_events_count: r.read_u32()?,
            dropped_links_count: r.read_u32()?,
        }),
        3 => {
            let link_count = r.read_u16()?;
            let res = r.read_u16()?;
            if res != 0 {
                return Err(ProtocolError::NonZeroReserved);
            }
            let start = r.pos();
            let all = r.remaining_slice();
            for _ in 0..link_count {
                let _ = decode_link_record(r)?;
            }
            let consumed = r.pos() - start;
            Ok(TraceAuxView::LinksAux {
                row_idx,
                link_count,
                links_raw: &all[..consumed],
            })
        }
        4 => Ok(TraceAuxView::DroppedAttrsAux {
            row_idx,
            dropped_attributes_count: r.read_u32()?,
        }),
        _ => Err(ProtocolError::InvalidColumnarBatch(
            "unknown trace aux_kind",
        )),
    }
}

/// Decodes and validates a Codec `0x02` Traces payload with zero heap allocations.
pub fn decode_traces_batch<'a>(payload: &'a [u8]) -> Result<TracesBatchView<'a>, ProtocolError> {
    if FRAME_ENVELOPE_SIZE + payload.len() > MAX_COLUMNAR_FRAME_SIZE as usize {
        return Err(ProtocolError::InvalidFrameLen {
            len: (FRAME_ENVELOPE_SIZE + payload.len()) as i32,
            max_frame_size: MAX_COLUMNAR_FRAME_SIZE,
        });
    }
    let mut r = SliceReader::new(payload);
    let header = ColumnarBatchHeader::read_from(&mut r, false)?;
    let n = header.row_count as usize;

    let timestamps_raw = if (header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
        r.align_to_zero(4)?;
        r.read_bytes(n * 4)?
    } else {
        r.align_to_zero(8)?;
        r.read_bytes(n * 8)?
    };
    let scope_refs_raw = if (header.batch_flags & batch_flags::UNIFORM_REF) == 0 {
        r.align_to_zero(4)?;
        Some(r.read_bytes(n * 4)?)
    } else {
        None
    };
    r.align_to_zero(4)?;
    let span_flags_raw = r.read_bytes(n * 4)?;
    r.align_to_zero(4)?;
    let name_spans_raw = r.read_bytes(n * 4)?;
    let trace_ids_raw = r.read_bytes(n * 16)?;
    let span_ids_raw = r.read_bytes(n * 8)?;
    let event_kinds = r.read_bytes(n)?;
    for &ek in event_kinds {
        let _ = SpanEventKind::from_u8(ek)?;
    }
    let row_meta = r.read_bytes(n)?;
    for &m in row_meta {
        if m & !0x1F != 0 {
            return Err(ProtocolError::UnknownFlags(m as u32));
        }
    }
    let csr = ColumnarCsrView::parse(&mut r, &header)?;

    // Validate all name spans against string_arena
    for i in 0..n {
        let packed = read_u32_le(name_spans_raw, i * 4);
        if packed != 0 {
            let _ = slice_string_arena(csr.string_arena(), packed)?;
        }
    }

    let (aux_raw, aux_count) = if (header.batch_flags & batch_flags::HAS_AUX) != 0 {
        r.align_to_zero(4)?;
        if r.pos() as u32 != header.aux_section_offset {
            return Err(ProtocolError::InvalidColumnarBatch(
                "aux_section_offset mismatch",
            ));
        }
        let aux_count = r.read_u16()?;
        let res = r.read_u16()?;
        if res != 0 {
            return Err(ProtocolError::NonZeroReserved);
        }
        let start = r.pos();
        for _ in 0..aux_count {
            let entry = decode_trace_aux(&mut r, csr.string_arena())?;
            if entry.row_idx() as usize >= n {
                return Err(ProtocolError::InvalidColumnarBatch(
                    "trace aux row_idx out of bounds",
                ));
            }
        }
        let end = r.pos();
        (Some(&payload[start..end]), aux_count)
    } else {
        (None, 0)
    };

    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(TracesBatchView {
        header,
        timestamps_raw,
        scope_refs_raw,
        span_flags_raw,
        name_spans_raw,
        trace_ids_raw,
        span_ids_raw,
        event_kinds,
        row_meta,
        csr,
        aux_raw,
        aux_count,
    })
}

// ============================================================================
// Logs Columnar SoA (signal_kind = 3)
// ============================================================================

/// Decoded sparse aux entry for a Logs Columnar row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogAuxView<'a> {
    pub row_idx: u16,
    pub observed_time_unix_nano: Option<u64>,
    pub severity_text: Option<&'a str>,
    pub span_context: Option<SpanContext>,
    pub dropped_attributes_count: u32,
}

/// Builder for Codec `0x02` Logs batches.
pub struct LogsBatchBuilder {
    timestamps: Vec<u64>,
    scope_refs: Vec<u32>,
    event_name_refs: Vec<u32>,
    body_val_u32: Vec<u32>,
    severity_numbers: Vec<u8>,
    body_val_tags: Vec<u8>,
    row_flags: Vec<u8>,
    aux_bytes: Vec<u8>,
    aux_count: u16,
    csr: CsrStaging,
    max_frame_size: usize,
}

impl LogsBatchBuilder {
    pub fn new(max_frame_size: usize) -> Self {
        let mut b = Self {
            timestamps: Vec::with_capacity(64),
            scope_refs: Vec::with_capacity(64),
            event_name_refs: Vec::with_capacity(64),
            body_val_u32: Vec::with_capacity(64),
            severity_numbers: Vec::with_capacity(64),
            body_val_tags: Vec::with_capacity(64),
            row_flags: Vec::with_capacity(64),
            aux_bytes: Vec::with_capacity(256),
            aux_count: 0,
            csr: CsrStaging::default(),
            max_frame_size: max_frame_size.min(MAX_COLUMNAR_FRAME_SIZE as usize),
        };
        b.clear();
        b
    }

    pub fn clear(&mut self) {
        self.timestamps.clear();
        self.scope_refs.clear();
        self.event_name_refs.clear();
        self.body_val_u32.clear();
        self.severity_numbers.clear();
        self.body_val_tags.clear();
        self.row_flags.clear();
        self.aux_bytes.clear();
        self.aux_count = 0;
        self.csr.clear();
    }

    pub fn len(&self) -> usize {
        self.timestamps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push_row(
        &mut self,
        timestamp_ns: u64,
        scope_ref: u32,
        event_name_ref: u32,
        severity_number: u8,
        body: AnyValueRef<'_>,
        observed_time_unix_nano: Option<u64>,
        severity_text: Option<&str>,
        span_context: Option<SpanContext>,
        dropped_attributes_count: Option<u32>,
        attrs: &[TlvAttrRef<'_>],
    ) -> Result<(), ProtocolError> {
        if self.timestamps.len() >= MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch("row_count > 256"));
        }
        if severity_number > 24 {
            return Err(ProtocolError::InvalidColumnarBatch("severity_number > 24"));
        }
        let (body_tag, body_u32) = self.csr.encode_value(&body)?;
        let row_idx = self.timestamps.len() as u16;
        let mut rflags = 0u8;
        if observed_time_unix_nano.is_some() {
            rflags |= log_row_flags::HAS_OBSERVED_TS;
        }
        if severity_text.is_some() {
            rflags |= log_row_flags::HAS_SEVERITY_TEXT;
        }
        if span_context.is_some() {
            rflags |= log_row_flags::HAS_SPAN_CTX;
        }
        if dropped_attributes_count.is_some() {
            rflags |= log_row_flags::HAS_DROPPED_ATTRS;
        }

        if rflags != 0 {
            self.aux_count = self
                .aux_count
                .checked_add(1)
                .ok_or(ProtocolError::InvalidColumnarBatch("aux_count overflow"))?;
            self.aux_bytes.extend_from_slice(&row_idx.to_le_bytes());
            self.aux_bytes.push(rflags);
            self.aux_bytes.push(0);
            if let Some(obs) = observed_time_unix_nano {
                self.aux_bytes.extend_from_slice(&obs.to_le_bytes());
            }
            if let Some(st) = severity_text {
                let packed = self.csr.intern_string(st)?;
                self.aux_bytes.extend_from_slice(&packed.to_le_bytes());
            }
            if let Some(ctx) = span_context {
                self.aux_bytes.extend_from_slice(&ctx.trace_id);
                self.aux_bytes.extend_from_slice(&ctx.span_id);
                self.aux_bytes.extend_from_slice(&ctx.flags.to_le_bytes());
            }
            if let Some(dropped) = dropped_attributes_count {
                self.aux_bytes.extend_from_slice(&dropped.to_le_bytes());
            }
        }

        self.timestamps.push(timestamp_ns);
        self.scope_refs.push(scope_ref);
        self.event_name_refs.push(event_name_ref);
        self.body_val_u32.push(body_u32);
        self.severity_numbers.push(severity_number);
        self.body_val_tags.push(body_tag);
        self.row_flags.push(rflags);
        self.csr.push_row_attrs(attrs)?;
        Ok(())
    }

    pub fn finish(&self, out: &mut [u8]) -> Result<usize, ProtocolError> {
        let n = self.timestamps.len();
        if n == 0 || n > MAX_COLUMNAR_ROWS {
            return Err(ProtocolError::InvalidColumnarBatch(
                "logs batch row_count must be in 1..=256",
            ));
        }
        let uniform = self.scope_refs.iter().all(|&r| r == self.scope_refs[0]);
        let uniform_ref = if uniform { self.scope_refs[0] } else { 0 };
        let min_ts = self.timestamps.iter().copied().min().unwrap_or(0);
        let max_ts = self.timestamps.iter().copied().max().unwrap_or(0);
        let delta_ts = max_ts.saturating_sub(min_ts) <= u32::MAX as u64;
        let base_timestamp_ns = if delta_ts { min_ts } else { 0 };
        let has_aux = self.aux_count > 0;

        let mut bflags = 0u16;
        if delta_ts {
            bflags |= batch_flags::DELTA_TS_U32;
        }
        if uniform {
            bflags |= batch_flags::UNIFORM_REF;
        }
        if has_aux {
            bflags |= batch_flags::HAS_AUX;
        }

        let hdr = ColumnarBatchHeader {
            row_count: n as u16,
            batch_flags: bflags,
            uniform_ref,
            base_timestamp_ns,
            total_attrs: self.csr.attr_key_refs.len() as u16,
            wide_val_count: self.csr.wide_vals.len() as u16,
            string_arena_bytes: self.csr.string_arena.len() as u16,
            bytes_arena_bytes: self.csr.bytes_arena.len() as u16,
            aux_section_offset: 0,
        };

        let mut w = SliceWriter::new(out);
        hdr.write_to(&mut w)?;

        // 1. timestamps
        if delta_ts {
            w.align_to(4)?;
            for &ts in &self.timestamps {
                w.write_u32((ts - base_timestamp_ns) as u32)?;
            }
        } else {
            w.align_to(8)?;
            for &ts in &self.timestamps {
                w.write_u64(ts)?;
            }
        }
        // 2. scope_refs
        if !uniform {
            w.align_to(4)?;
            for &r in &self.scope_refs {
                w.write_u32(r)?;
            }
        }
        // 3. event_name_refs
        w.align_to(4)?;
        for &r in &self.event_name_refs {
            w.write_u32(r)?;
        }
        // 4. body_val_u32
        w.align_to(4)?;
        for &v in &self.body_val_u32 {
            w.write_u32(v)?;
        }
        // 5. severity_numbers
        w.write_bytes(&self.severity_numbers)?;
        // 6. body_val_tags
        w.write_bytes(&self.body_val_tags)?;
        // 7. row_flags
        w.write_bytes(&self.row_flags)?;
        // 8. CSR
        self.csr.write_to(&mut w)?;
        // 9. Sparse aux
        if has_aux {
            w.align_to(4)?;
            let aux_off = w.pos() as u32;
            w.patch_u32(24, aux_off)?;
            w.write_u16(self.aux_count)?;
            w.write_u16(0)?;
            w.write_bytes(&self.aux_bytes)?;
        }

        let payload_len = w.pos();
        if FRAME_ENVELOPE_SIZE + payload_len > self.max_frame_size {
            return Err(ProtocolError::InvalidFrameLen {
                len: (FRAME_ENVELOPE_SIZE + payload_len) as i32,
                max_frame_size: self.max_frame_size as u32,
            });
        }
        Ok(payload_len)
    }
}

/// Zero-copy decoded view of a Codec `0x02` Logs batch.
#[derive(Debug, Clone)]
pub struct LogsBatchView<'a> {
    pub header: ColumnarBatchHeader,
    timestamps_raw: &'a [u8],
    scope_refs_raw: Option<&'a [u8]>,
    event_name_refs_raw: &'a [u8],
    body_val_u32_raw: &'a [u8],
    severity_numbers: &'a [u8],
    body_val_tags: &'a [u8],
    row_flags: &'a [u8],
    pub csr: ColumnarCsrView<'a>,
    aux_raw: Option<&'a [u8]>,
    aux_count: u16,
}

impl<'a> LogsBatchView<'a> {
    #[inline]
    pub fn row_count(&self) -> usize {
        self.header.row_count as usize
    }

    #[inline]
    pub fn timestamp_ns(&self, row: usize) -> u64 {
        if (self.header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
            let delta = read_u32_le(self.timestamps_raw, row * 4) as u64;
            self.header.base_timestamp_ns.wrapping_add(delta)
        } else {
            read_u64_le(self.timestamps_raw, row * 8)
        }
    }

    #[inline]
    pub fn scope_ref(&self, row: usize) -> u32 {
        match self.scope_refs_raw {
            Some(buf) => read_u32_le(buf, row * 4),
            None => self.header.uniform_ref,
        }
    }

    #[inline]
    pub fn event_name_ref(&self, row: usize) -> u32 {
        read_u32_le(self.event_name_refs_raw, row * 4)
    }

    #[inline]
    pub fn severity_number(&self, row: usize) -> u8 {
        self.severity_numbers[row]
    }

    #[inline]
    pub fn row_flags(&self, row: usize) -> u8 {
        self.row_flags[row]
    }

    #[inline]
    pub fn body(&self, row: usize) -> Result<AnyValueView<'a>, ProtocolError> {
        let tag = self.body_val_tags[row];
        let val_u32 = read_u32_le(self.body_val_u32_raw, row * 4);
        self.csr.decode_col_value(tag, val_u32)
    }

    pub fn aux_iter(&self) -> LogAuxIter<'a> {
        LogAuxIter {
            reader: SliceReader::new(self.aux_raw.unwrap_or(&[])),
            remaining: self.aux_count,
            string_arena: self.csr.string_arena(),
        }
    }
}

pub struct LogAuxIter<'a> {
    reader: SliceReader<'a>,
    remaining: u16,
    string_arena: &'a str,
}

impl<'a> Iterator for LogAuxIter<'a> {
    type Item = Result<LogAuxView<'a>, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(decode_log_aux(&mut self.reader, self.string_arena))
    }
}

fn decode_log_aux<'a>(
    r: &mut SliceReader<'a>,
    string_arena: &'a str,
) -> Result<LogAuxView<'a>, ProtocolError> {
    let row_idx = r.read_u16()?;
    let aux_flags = r.read_u8()?;
    if aux_flags & !log_row_flags::ALL_KNOWN_MASK != 0 {
        return Err(ProtocolError::UnknownFlags(aux_flags as u32));
    }
    let reserved = r.read_u8()?;
    if reserved != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let observed_time_unix_nano = if (aux_flags & log_row_flags::HAS_OBSERVED_TS) != 0 {
        Some(r.read_u64()?)
    } else {
        None
    };
    let severity_text = if (aux_flags & log_row_flags::HAS_SEVERITY_TEXT) != 0 {
        let packed = r.read_u32()?;
        Some(slice_string_arena(string_arena, packed)?)
    } else {
        None
    };
    let span_context = if (aux_flags & log_row_flags::HAS_SPAN_CTX) != 0 {
        Some(SpanContext::read_from(r)?)
    } else {
        None
    };
    let dropped_attributes_count = if (aux_flags & log_row_flags::HAS_DROPPED_ATTRS) != 0 {
        r.read_u32()?
    } else {
        0
    };
    Ok(LogAuxView {
        row_idx,
        observed_time_unix_nano,
        severity_text,
        span_context,
        dropped_attributes_count,
    })
}

/// Decodes and validates a Codec `0x02` Logs payload with zero heap allocations.
pub fn decode_logs_batch<'a>(payload: &'a [u8]) -> Result<LogsBatchView<'a>, ProtocolError> {
    if FRAME_ENVELOPE_SIZE + payload.len() > MAX_COLUMNAR_FRAME_SIZE as usize {
        return Err(ProtocolError::InvalidFrameLen {
            len: (FRAME_ENVELOPE_SIZE + payload.len()) as i32,
            max_frame_size: MAX_COLUMNAR_FRAME_SIZE,
        });
    }
    let mut r = SliceReader::new(payload);
    let header = ColumnarBatchHeader::read_from(&mut r, false)?;
    let n = header.row_count as usize;

    let timestamps_raw = if (header.batch_flags & batch_flags::DELTA_TS_U32) != 0 {
        r.align_to_zero(4)?;
        r.read_bytes(n * 4)?
    } else {
        r.align_to_zero(8)?;
        r.read_bytes(n * 8)?
    };
    let scope_refs_raw = if (header.batch_flags & batch_flags::UNIFORM_REF) == 0 {
        r.align_to_zero(4)?;
        Some(r.read_bytes(n * 4)?)
    } else {
        None
    };
    r.align_to_zero(4)?;
    let event_name_refs_raw = r.read_bytes(n * 4)?;
    r.align_to_zero(4)?;
    let body_val_u32_raw = r.read_bytes(n * 4)?;
    let severity_numbers = r.read_bytes(n)?;
    for &s in severity_numbers {
        if s > 24 {
            return Err(ProtocolError::InvalidColumnarBatch("severity_number > 24"));
        }
    }
    let body_val_tags = r.read_bytes(n)?;
    let row_flags = r.read_bytes(n)?;
    for &f in row_flags {
        if f & !log_row_flags::ALL_KNOWN_MASK != 0 {
            return Err(ProtocolError::UnknownFlags(f as u32));
        }
    }
    let csr = ColumnarCsrView::parse(&mut r, &header)?;

    // Validate all log body entries upfront
    for (i, &tag) in body_val_tags.iter().enumerate().take(n) {
        let _ = csr.decode_col_value(tag, read_u32_le(body_val_u32_raw, i * 4))?;
    }

    let (aux_raw, aux_count) = if (header.batch_flags & batch_flags::HAS_AUX) != 0 {
        r.align_to_zero(4)?;
        if r.pos() as u32 != header.aux_section_offset {
            return Err(ProtocolError::InvalidColumnarBatch(
                "aux_section_offset mismatch",
            ));
        }
        let aux_count = r.read_u16()?;
        let res = r.read_u16()?;
        if res != 0 {
            return Err(ProtocolError::NonZeroReserved);
        }
        let start = r.pos();
        for _ in 0..aux_count {
            let entry = decode_log_aux(&mut r, csr.string_arena())?;
            if entry.row_idx as usize >= n {
                return Err(ProtocolError::InvalidColumnarBatch(
                    "log aux row_idx out of bounds",
                ));
            }
        }
        let end = r.pos();
        (Some(&payload[start..end]), aux_count)
    } else {
        (None, 0)
    };

    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    // Silence unused helper warning if read_i32_le isn't needed directly here
    let _ = read_i32_le;

    Ok(LogsBatchView {
        header,
        timestamps_raw,
        scope_refs_raw,
        event_name_refs_raw,
        body_val_u32_raw,
        severity_numbers,
        body_val_tags,
        row_flags,
        csr,
        aux_raw,
        aux_count,
    })
}
