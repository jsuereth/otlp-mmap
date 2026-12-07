#![deny(unsafe_code)]

use crate::error::ProtocolError;
use crate::layout::{CodecId, FRAME_ENVELOPE_SIZE, SignalKind, align_up};
use crate::tlv::{
    AnyValueRef, AnyValueView, SliceReader, SliceWriter, SpanContext, TlvAttrIter, TlvAttrRef,
    decode_any_value, encode_any_value_ref, encode_tlv_attr_ref, validate_tlv_attrs_slice,
};

/// Decoded 8-byte frame envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameEnvelope {
    pub frame_len: i32,
    pub codec_id: CodecId,
    pub signal_kind: SignalKind,
    pub frame_flags: u16,
}

impl FrameEnvelope {
    pub fn decode(buf: &[u8]) -> Result<Self, ProtocolError> {
        if buf.len() < FRAME_ENVELOPE_SIZE {
            return Err(ProtocolError::BufferTooShort {
                expected: FRAME_ENVELOPE_SIZE,
                actual: buf.len(),
            });
        }
        let frame_len = i32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let codec_id = CodecId::from_u8(buf[4])?;
        let signal_kind = SignalKind::from_u8(buf[5])?;
        let frame_flags = u16::from_le_bytes([buf[6], buf[7]]);
        if frame_flags != 0 {
            return Err(ProtocolError::UnknownFlags(frame_flags as u32));
        }
        Ok(Self {
            frame_len,
            codec_id,
            signal_kind,
            frame_flags,
        })
    }
}

/// Encodes a complete 8-byte-aligned framed record (envelope + payload + 0..7 zero pad)
/// into `out`, returning the aligned byte length written (`align_up(8 + payload.len(), 8)`).
pub fn encode_framed(
    out: &mut [u8],
    codec_id: CodecId,
    signal_kind: SignalKind,
    payload: &[u8],
) -> Result<usize, ProtocolError> {
    let frame_len = FRAME_ENVELOPE_SIZE
        .checked_add(payload.len())
        .ok_or(ProtocolError::InvalidLayout("frame_len overflow"))?;
    let aligned_len = align_up(frame_len, 8);
    if aligned_len > out.len() {
        return Err(ProtocolError::BufferTooShort {
            expected: aligned_len,
            actual: out.len(),
        });
    }
    let frame_len_i32 = i32::try_from(frame_len)
        .map_err(|_| ProtocolError::InvalidLayout("frame_len > i32::MAX"))?;
    out[0..4].copy_from_slice(&frame_len_i32.to_le_bytes());
    out[4] = codec_id as u8;
    out[5] = signal_kind as u8;
    out[6..8].copy_from_slice(&0u16.to_le_bytes());
    out[8..frame_len].copy_from_slice(payload);
    out[frame_len..aligned_len].fill(0);
    Ok(aligned_len)
}

// ============================================================================
// Measurement (signal_kind = 1)
// ============================================================================

pub mod meas_flags {
    pub const VAL_IS_DOUBLE: u8 = 0x01;
    pub const HAS_SPAN_CTX: u8 = 0x02;
    pub const HAS_ATTR_SET_REF: u8 = 0x04;
    pub const NO_RECORDED_VALUE: u8 = 0x08;
    pub const ALL_KNOWN_MASK: u8 =
        VAL_IS_DOUBLE | HAS_SPAN_CTX | HAS_ATTR_SET_REF | NO_RECORDED_VALUE;
}

/// Numeric value for a metric measurement.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MetricValue {
    Int(i64),
    Double(f64),
}

impl MetricValue {
    #[inline]
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Int(v) => v as f64,
            Self::Double(v) => v,
        }
    }

    #[inline]
    pub fn is_double(self) -> bool {
        matches!(self, Self::Double(_))
    }

    #[inline]
    pub fn to_bits(self) -> u64 {
        match self {
            Self::Int(v) => v as u64,
            Self::Double(v) => v.to_bits(),
        }
    }
}

/// Zero-alloc write specification for a Codec `0x01` `Measurement`.
#[derive(Debug, Clone, Copy)]
pub struct MeasurementWrite<'a> {
    pub metric_ref: u32,
    pub time_unix_nano: u64,
    pub value: MetricValue,
    pub no_recorded_value: bool,
    pub attr_set_ref: Option<u32>,
    pub span_context: Option<SpanContext>,
    pub attrs: &'a [TlvAttrRef<'a>],
}

/// Encodes a Codec `0x01` `Measurement` payload into `buf`, returning payload byte length.
pub fn encode_measurement(
    buf: &mut [u8],
    m: &MeasurementWrite<'_>,
) -> Result<usize, ProtocolError> {
    let attr_count = u8::try_from(m.attrs.len())
        .map_err(|_| ProtocolError::InvalidLayout("measurement attr_count > 255"))?;
    let mut flags = 0u8;
    if m.value.is_double() {
        flags |= meas_flags::VAL_IS_DOUBLE;
    }
    if m.span_context.is_some() {
        flags |= meas_flags::HAS_SPAN_CTX;
    }
    if m.attr_set_ref.is_some() {
        flags |= meas_flags::HAS_ATTR_SET_REF;
    }
    if m.no_recorded_value {
        flags |= meas_flags::NO_RECORDED_VALUE;
    }

    let mut w = SliceWriter::new(buf);
    w.write_u8(flags)?;
    w.write_u8(attr_count)?;
    w.write_u16(0)?;
    w.write_u32(m.metric_ref)?;
    w.write_u64(m.time_unix_nano)?;
    w.write_u64(m.value.to_bits())?;

    if let Some(attr_set_ref) = m.attr_set_ref {
        w.write_u32(attr_set_ref)?;
    }
    if let Some(ctx) = &m.span_context {
        ctx.write_to(&mut w)?;
    }
    for attr in m.attrs {
        encode_tlv_attr_ref(&mut w, attr)?;
    }
    Ok(w.pos())
}

/// Zero-copy decoded view of a Codec `0x01` `Measurement`.
#[derive(Debug, Clone, PartialEq)]
pub struct MeasurementView<'a> {
    pub metric_ref: u32,
    pub time_unix_nano: u64,
    pub value: MetricValue,
    pub no_recorded_value: bool,
    pub attr_set_ref: Option<u32>,
    pub span_context: Option<SpanContext>,
    pub attr_count: u8,
    attrs_raw: &'a [u8],
}

impl<'a> MeasurementView<'a> {
    /// Zero-alloc iterator over inline attributes.
    #[inline]
    pub fn attrs(&self) -> TlvAttrIter<'a> {
        TlvAttrIter::new(self.attrs_raw, self.attr_count as u16)
    }
}

/// Decodes and validates a Codec `0x01` `Measurement` payload with zero heap allocations.
pub fn decode_measurement<'a>(payload: &'a [u8]) -> Result<MeasurementView<'a>, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let flags = r.read_u8()?;
    if flags & !meas_flags::ALL_KNOWN_MASK != 0 {
        return Err(ProtocolError::UnknownFlags(flags as u32));
    }
    let attr_count = r.read_u8()?;
    let reserved = r.read_u16()?;
    if reserved != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let metric_ref = r.read_u32()?;
    let time_unix_nano = r.read_u64()?;
    let value_bits = r.read_u64()?;
    let value = if (flags & meas_flags::VAL_IS_DOUBLE) != 0 {
        MetricValue::Double(f64::from_bits(value_bits))
    } else {
        MetricValue::Int(value_bits as i64)
    };
    let no_recorded_value = (flags & meas_flags::NO_RECORDED_VALUE) != 0;

    let attr_set_ref = if (flags & meas_flags::HAS_ATTR_SET_REF) != 0 {
        Some(r.read_u32()?)
    } else {
        None
    };
    let span_context = if (flags & meas_flags::HAS_SPAN_CTX) != 0 {
        Some(SpanContext::read_from(&mut r)?)
    } else {
        None
    };

    let attrs_raw = validate_tlv_attrs_slice(&mut r, attr_count as u16)?;
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(MeasurementView {
        metric_ref,
        time_unix_nano,
        value,
        no_recorded_value,
        attr_set_ref,
        span_context,
        attr_count,
        attrs_raw,
    })
}

// ============================================================================
// SpanEvent (signal_kind = 2)
// ============================================================================

/// SpanEvent kind discriminants (`1..=7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SpanEventKind {
    StartSpan = 1,
    EndSpan = 2,
    ChangeSpanName = 3,
    UpdateAttributes = 4,
    AddLink = 5,
    SetStatus = 6,
    AddEvent = 7,
}

impl SpanEventKind {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            1 => Ok(Self::StartSpan),
            2 => Ok(Self::EndSpan),
            3 => Ok(Self::ChangeSpanName),
            4 => Ok(Self::UpdateAttributes),
            5 => Ok(Self::AddLink),
            6 => Ok(Self::SetStatus),
            7 => Ok(Self::AddEvent),
            other => Err(ProtocolError::InvalidSpanEventKind(other)),
        }
    }
}

pub mod start_span_mask {
    pub const HAS_PARENT_SPAN_ID: u8 = 0x01;
    pub const HAS_TRACE_STATE: u8 = 0x02;
    pub const HAS_DROPPED_ATTRS: u8 = 0x04;
    pub const ALL_KNOWN_MASK: u8 = HAS_PARENT_SPAN_ID | HAS_TRACE_STATE | HAS_DROPPED_ATTRS;
}

pub mod end_span_mask {
    pub const HAS_STATUS_MSG: u8 = 0x01;
    pub const HAS_DROPPED_COUNTS: u8 = 0x02;
    pub const ALL_KNOWN_MASK: u8 = HAS_STATUS_MSG | HAS_DROPPED_COUNTS;
}

pub mod status_mask {
    pub const HAS_STATUS_MSG: u8 = 0x01;
}

pub mod dropped_attrs_mask {
    pub const HAS_DROPPED_ATTRS: u8 = 0x01;
}

/// Borrowed write input for a `LinkRecord` (used in `AddLink` and Codec `0x02` `LinksAux`).
#[derive(Debug, Clone, Copy)]
pub struct LinkRecordWrite<'a> {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u32,
    pub dropped_attributes_count: u32,
    pub trace_state: &'a str,
    pub attrs: &'a [TlvAttrRef<'a>],
}

/// Zero-copy decoded `LinkRecord`.
#[derive(Debug, Clone, PartialEq)]
pub struct LinkRecordView<'a> {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub flags: u32,
    pub dropped_attributes_count: u32,
    pub trace_state: &'a str,
    pub attr_count: u16,
    attrs_raw: &'a [u8],
}

impl<'a> LinkRecordView<'a> {
    #[inline]
    pub fn attrs(&self) -> TlvAttrIter<'a> {
        TlvAttrIter::new(self.attrs_raw, self.attr_count)
    }
}

/// Zero-alloc iterator over encoded `LinkRecord`s.
#[derive(Clone)]
pub struct LinkRecordIter<'a> {
    reader: SliceReader<'a>,
    remaining: u16,
}

impl<'a> LinkRecordIter<'a> {
    #[inline]
    pub(crate) fn new(raw: &'a [u8], count: u16) -> Self {
        Self {
            reader: SliceReader::new(raw),
            remaining: count,
        }
    }
}

impl<'a> Iterator for LinkRecordIter<'a> {
    type Item = Result<LinkRecordView<'a>, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(decode_link_record(&mut self.reader))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let r = self.remaining as usize;
        (r, Some(r))
    }
}

pub(crate) fn encode_link_record(
    w: &mut SliceWriter<'_>,
    link: &LinkRecordWrite<'_>,
) -> Result<(), ProtocolError> {
    let attr_count = u16::try_from(link.attrs.len())
        .map_err(|_| ProtocolError::InvalidLayout("link_attr_count > 65535"))?;
    let ts_len = u16::try_from(link.trace_state.len())
        .map_err(|_| ProtocolError::InvalidLayout("link trace_state > 65535"))?;
    w.write_bytes(&link.trace_id)?;
    w.write_bytes(&link.span_id)?;
    w.write_u32(link.flags)?;
    w.write_u32(link.dropped_attributes_count)?;
    w.write_u16(attr_count)?;
    w.write_u16(ts_len)?;
    w.write_bytes(link.trace_state.as_bytes())?;
    for attr in link.attrs {
        encode_tlv_attr_ref(w, attr)?;
    }
    Ok(())
}

pub(crate) fn decode_link_record<'a>(
    r: &mut SliceReader<'a>,
) -> Result<LinkRecordView<'a>, ProtocolError> {
    let trace_id: [u8; 16] = r.read_array()?;
    let span_id: [u8; 8] = r.read_array()?;
    let flags = r.read_u32()?;
    let dropped_attributes_count = r.read_u32()?;
    let attr_count = r.read_u16()?;
    let ts_len = r.read_u16()? as usize;
    let ts_bytes = r.read_bytes(ts_len)?;
    let trace_state = std::str::from_utf8(ts_bytes).map_err(|_| ProtocolError::InvalidUtf8)?;
    let attrs_raw = validate_tlv_attrs_slice(r, attr_count)?;
    Ok(LinkRecordView {
        trace_id,
        span_id,
        flags,
        dropped_attributes_count,
        trace_state,
        attr_count,
        attrs_raw,
    })
}

/// Zero-alloc write specification for any of the 7 `SpanEvent` kinds.
#[derive(Debug, Clone, Copy)]
pub struct SpanEventWrite<'a> {
    pub scope_ref: u32,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub timestamp_ns: u64,
    pub body: SpanEventBodyWrite<'a>,
}

#[derive(Debug, Clone, Copy)]
pub enum SpanEventBodyWrite<'a> {
    StartSpan {
        span_kind: u8,
        flags: u32,
        parent_span_id: Option<[u8; 8]>,
        dropped_attributes_count: Option<u32>,
        name: &'a str,
        trace_state: Option<&'a str>,
        attrs: &'a [TlvAttrRef<'a>],
    },
    EndSpan {
        status_code: u8,
        dropped_counts: Option<(u32, u32, u32)>,
        status_message: Option<&'a str>,
    },
    ChangeSpanName {
        name: &'a str,
    },
    UpdateAttributes {
        dropped_attributes_count: Option<u32>,
        attrs: &'a [TlvAttrRef<'a>],
    },
    AddLink {
        links: &'a [LinkRecordWrite<'a>],
    },
    SetStatus {
        status_code: u8,
        status_message: Option<&'a str>,
    },
    AddEvent {
        dropped_attributes_count: Option<u32>,
        name: &'a str,
        attrs: &'a [TlvAttrRef<'a>],
    },
}

/// Encodes a Codec `0x01` `SpanEvent` payload into `buf`, returning payload byte length.
pub fn encode_span_event(buf: &mut [u8], ev: &SpanEventWrite<'_>) -> Result<usize, ProtocolError> {
    let mut w = SliceWriter::new(buf);
    let (event_kind, presence_mask, item_count) = match ev.body {
        SpanEventBodyWrite::StartSpan {
            parent_span_id,
            dropped_attributes_count,
            trace_state,
            attrs,
            ..
        } => {
            let mut mask = 0u8;
            if parent_span_id.is_some() {
                mask |= start_span_mask::HAS_PARENT_SPAN_ID;
            }
            if trace_state.is_some() {
                mask |= start_span_mask::HAS_TRACE_STATE;
            }
            if dropped_attributes_count.is_some() {
                mask |= start_span_mask::HAS_DROPPED_ATTRS;
            }
            let count = u16::try_from(attrs.len())
                .map_err(|_| ProtocolError::InvalidLayout("StartSpan attr_count > 65535"))?;
            (SpanEventKind::StartSpan as u8, mask, count)
        }
        SpanEventBodyWrite::EndSpan {
            dropped_counts,
            status_message,
            ..
        } => {
            let mut mask = 0u8;
            if status_message.is_some() {
                mask |= end_span_mask::HAS_STATUS_MSG;
            }
            if dropped_counts.is_some() {
                mask |= end_span_mask::HAS_DROPPED_COUNTS;
            }
            (SpanEventKind::EndSpan as u8, mask, 0)
        }
        SpanEventBodyWrite::ChangeSpanName { .. } => (SpanEventKind::ChangeSpanName as u8, 0, 0),
        SpanEventBodyWrite::UpdateAttributes {
            dropped_attributes_count,
            attrs,
        } => {
            let mask = if dropped_attributes_count.is_some() {
                dropped_attrs_mask::HAS_DROPPED_ATTRS
            } else {
                0
            };
            let count = u16::try_from(attrs.len())
                .map_err(|_| ProtocolError::InvalidLayout("UpdateAttributes count > 65535"))?;
            (SpanEventKind::UpdateAttributes as u8, mask, count)
        }
        SpanEventBodyWrite::AddLink { links } => {
            if links.is_empty() {
                return Err(ProtocolError::InvalidLayout("AddLink requires >= 1 link"));
            }
            let count = u16::try_from(links.len())
                .map_err(|_| ProtocolError::InvalidLayout("AddLink link_count > 65535"))?;
            (SpanEventKind::AddLink as u8, 0, count)
        }
        SpanEventBodyWrite::SetStatus { status_message, .. } => {
            let mask = if status_message.is_some() {
                status_mask::HAS_STATUS_MSG
            } else {
                0
            };
            (SpanEventKind::SetStatus as u8, mask, 0)
        }
        SpanEventBodyWrite::AddEvent {
            dropped_attributes_count,
            attrs,
            ..
        } => {
            let mask = if dropped_attributes_count.is_some() {
                dropped_attrs_mask::HAS_DROPPED_ATTRS
            } else {
                0
            };
            let count = u16::try_from(attrs.len())
                .map_err(|_| ProtocolError::InvalidLayout("AddEvent attr_count > 65535"))?;
            (SpanEventKind::AddEvent as u8, mask, count)
        }
    };

    // Common 40-byte header
    w.write_u8(event_kind)?;
    w.write_u8(presence_mask)?;
    w.write_u16(item_count)?;
    w.write_u32(ev.scope_ref)?;
    w.write_bytes(&ev.trace_id)?;
    w.write_bytes(&ev.span_id)?;
    w.write_u64(ev.timestamp_ns)?;

    // Body starting at offset 40
    match ev.body {
        SpanEventBodyWrite::StartSpan {
            span_kind,
            flags,
            parent_span_id,
            dropped_attributes_count,
            name,
            trace_state,
            attrs,
        } => {
            w.write_u8(span_kind)?;
            w.write_zeros(3)?;
            w.write_u32(flags)?;
            if let Some(pid) = parent_span_id {
                w.write_bytes(&pid)?;
            }
            if let Some(dropped) = dropped_attributes_count {
                w.write_u32(dropped)?;
            }
            w.write_lp_str(name)?;
            if let Some(ts) = trace_state {
                w.write_lp_str(ts)?;
            }
            for attr in attrs {
                encode_tlv_attr_ref(&mut w, attr)?;
            }
        }
        SpanEventBodyWrite::EndSpan {
            status_code,
            dropped_counts,
            status_message,
        } => {
            w.write_u8(status_code)?;
            w.write_zeros(3)?;
            if let Some((da, de, dl)) = dropped_counts {
                w.write_u32(da)?;
                w.write_u32(de)?;
                w.write_u32(dl)?;
            }
            if let Some(msg) = status_message {
                w.write_lp_str(msg)?;
            }
        }
        SpanEventBodyWrite::ChangeSpanName { name } => {
            w.write_lp_str(name)?;
        }
        SpanEventBodyWrite::UpdateAttributes {
            dropped_attributes_count,
            attrs,
        } => {
            if let Some(dropped) = dropped_attributes_count {
                w.write_u32(dropped)?;
            }
            for attr in attrs {
                encode_tlv_attr_ref(&mut w, attr)?;
            }
        }
        SpanEventBodyWrite::AddLink { links } => {
            for link in links {
                encode_link_record(&mut w, link)?;
            }
        }
        SpanEventBodyWrite::SetStatus {
            status_code,
            status_message,
        } => {
            w.write_u8(status_code)?;
            w.write_zeros(3)?;
            if let Some(msg) = status_message {
                w.write_lp_str(msg)?;
            }
        }
        SpanEventBodyWrite::AddEvent {
            dropped_attributes_count,
            name,
            attrs,
        } => {
            if let Some(dropped) = dropped_attributes_count {
                w.write_u32(dropped)?;
            }
            w.write_lp_str(name)?;
            for attr in attrs {
                encode_tlv_attr_ref(&mut w, attr)?;
            }
        }
    }

    Ok(w.pos())
}

/// Zero-copy decoded view of a Codec `0x01` `SpanEvent`.
#[derive(Debug, Clone, PartialEq)]
pub struct SpanEventView<'a> {
    pub scope_ref: u32,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub timestamp_ns: u64,
    pub body: SpanEventBodyView<'a>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SpanEventBodyView<'a> {
    StartSpan {
        span_kind: u8,
        flags: u32,
        parent_span_id: Option<[u8; 8]>,
        dropped_attributes_count: u32,
        name: &'a str,
        trace_state: Option<&'a str>,
        attr_count: u16,
        attrs_raw: &'a [u8],
    },
    EndSpan {
        status_code: u8,
        dropped_attributes_count: u32,
        dropped_events_count: u32,
        dropped_links_count: u32,
        status_message: Option<&'a str>,
    },
    ChangeSpanName {
        name: &'a str,
    },
    UpdateAttributes {
        dropped_attributes_count: u32,
        attr_count: u16,
        attrs_raw: &'a [u8],
    },
    AddLink {
        link_count: u16,
        links_raw: &'a [u8],
    },
    SetStatus {
        status_code: u8,
        status_message: Option<&'a str>,
    },
    AddEvent {
        dropped_attributes_count: u32,
        name: &'a str,
        attr_count: u16,
        attrs_raw: &'a [u8],
    },
}

impl<'a> SpanEventBodyView<'a> {
    pub fn attrs(&self) -> Option<TlvAttrIter<'a>> {
        match *self {
            Self::StartSpan {
                attr_count,
                attrs_raw,
                ..
            }
            | Self::UpdateAttributes {
                attr_count,
                attrs_raw,
                ..
            }
            | Self::AddEvent {
                attr_count,
                attrs_raw,
                ..
            } => Some(TlvAttrIter::new(attrs_raw, attr_count)),
            _ => None,
        }
    }

    pub fn links(&self) -> Option<LinkRecordIter<'a>> {
        match *self {
            Self::AddLink {
                link_count,
                links_raw,
            } => Some(LinkRecordIter::new(links_raw, link_count)),
            _ => None,
        }
    }
}

/// Decodes and validates a Codec `0x01` `SpanEvent` payload with zero heap allocations.
pub fn decode_span_event<'a>(payload: &'a [u8]) -> Result<SpanEventView<'a>, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let event_kind = SpanEventKind::from_u8(r.read_u8()?)?;
    let presence_mask = r.read_u8()?;
    let item_count = r.read_u16()?;
    let scope_ref = r.read_u32()?;
    let trace_id: [u8; 16] = r.read_array()?;
    let span_id: [u8; 8] = r.read_array()?;
    let timestamp_ns = r.read_u64()?;

    let body = match event_kind {
        SpanEventKind::StartSpan => {
            if presence_mask & !start_span_mask::ALL_KNOWN_MASK != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            let span_kind = r.read_u8()?;
            r.ensure_zero_bytes(3)?;
            let flags = r.read_u32()?;
            let parent_span_id = if (presence_mask & start_span_mask::HAS_PARENT_SPAN_ID) != 0 {
                Some(r.read_array()?)
            } else {
                None
            };
            let dropped_attributes_count =
                if (presence_mask & start_span_mask::HAS_DROPPED_ATTRS) != 0 {
                    r.read_u32()?
                } else {
                    0
                };
            let name = r.read_lp_str()?;
            let trace_state = if (presence_mask & start_span_mask::HAS_TRACE_STATE) != 0 {
                Some(r.read_lp_str()?)
            } else {
                None
            };
            let attrs_raw = validate_tlv_attrs_slice(&mut r, item_count)?;
            SpanEventBodyView::StartSpan {
                span_kind,
                flags,
                parent_span_id,
                dropped_attributes_count,
                name,
                trace_state,
                attr_count: item_count,
                attrs_raw,
            }
        }
        SpanEventKind::EndSpan => {
            if presence_mask & !end_span_mask::ALL_KNOWN_MASK != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            if item_count != 0 {
                return Err(ProtocolError::InvalidLayout("EndSpan item_count must be 0"));
            }
            let status_code = r.read_u8()?;
            r.ensure_zero_bytes(3)?;
            let (dropped_attributes_count, dropped_events_count, dropped_links_count) =
                if (presence_mask & end_span_mask::HAS_DROPPED_COUNTS) != 0 {
                    (r.read_u32()?, r.read_u32()?, r.read_u32()?)
                } else {
                    (0, 0, 0)
                };
            let status_message = if (presence_mask & end_span_mask::HAS_STATUS_MSG) != 0 {
                Some(r.read_lp_str()?)
            } else {
                None
            };
            SpanEventBodyView::EndSpan {
                status_code,
                dropped_attributes_count,
                dropped_events_count,
                dropped_links_count,
                status_message,
            }
        }
        SpanEventKind::ChangeSpanName => {
            if presence_mask != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            if item_count != 0 {
                return Err(ProtocolError::InvalidLayout(
                    "ChangeSpanName item_count must be 0",
                ));
            }
            let name = r.read_lp_str()?;
            SpanEventBodyView::ChangeSpanName { name }
        }
        SpanEventKind::UpdateAttributes => {
            if presence_mask & !dropped_attrs_mask::HAS_DROPPED_ATTRS != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            let dropped_attributes_count =
                if (presence_mask & dropped_attrs_mask::HAS_DROPPED_ATTRS) != 0 {
                    r.read_u32()?
                } else {
                    0
                };
            let attrs_raw = validate_tlv_attrs_slice(&mut r, item_count)?;
            SpanEventBodyView::UpdateAttributes {
                dropped_attributes_count,
                attr_count: item_count,
                attrs_raw,
            }
        }
        SpanEventKind::AddLink => {
            if presence_mask != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            if item_count == 0 {
                return Err(ProtocolError::InvalidLayout(
                    "AddLink link_count must be >= 1",
                ));
            }
            let start = r.pos();
            for _ in 0..item_count {
                let _ = decode_link_record(&mut r)?;
            }
            let links_raw = &payload[start..r.pos()];
            SpanEventBodyView::AddLink {
                link_count: item_count,
                links_raw,
            }
        }
        SpanEventKind::SetStatus => {
            if presence_mask & !status_mask::HAS_STATUS_MSG != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            if item_count != 0 {
                return Err(ProtocolError::InvalidLayout(
                    "SetStatus item_count must be 0",
                ));
            }
            let status_code = r.read_u8()?;
            r.ensure_zero_bytes(3)?;
            let status_message = if (presence_mask & status_mask::HAS_STATUS_MSG) != 0 {
                Some(r.read_lp_str()?)
            } else {
                None
            };
            SpanEventBodyView::SetStatus {
                status_code,
                status_message,
            }
        }
        SpanEventKind::AddEvent => {
            if presence_mask & !dropped_attrs_mask::HAS_DROPPED_ATTRS != 0 {
                return Err(ProtocolError::UnknownFlags(presence_mask as u32));
            }
            let dropped_attributes_count =
                if (presence_mask & dropped_attrs_mask::HAS_DROPPED_ATTRS) != 0 {
                    r.read_u32()?
                } else {
                    0
                };
            let name = r.read_lp_str()?;
            let attrs_raw = validate_tlv_attrs_slice(&mut r, item_count)?;
            SpanEventBodyView::AddEvent {
                dropped_attributes_count,
                name,
                attr_count: item_count,
                attrs_raw,
            }
        }
    };

    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(SpanEventView {
        scope_ref,
        trace_id,
        span_id,
        timestamp_ns,
        body,
    })
}

// ============================================================================
// LogEvent (signal_kind = 3)
// ============================================================================

pub mod log_mask {
    pub const HAS_OBSERVED_TS: u8 = 0x01;
    pub const HAS_EVENT_NAME: u8 = 0x02;
    pub const HAS_SEVERITY_TEXT: u8 = 0x04;
    pub const HAS_SPAN_CTX: u8 = 0x08;
    pub const HAS_BODY: u8 = 0x10;
    pub const HAS_DROPPED_ATTRS: u8 = 0x20;
    pub const ALL_KNOWN_MASK: u8 = HAS_OBSERVED_TS
        | HAS_EVENT_NAME
        | HAS_SEVERITY_TEXT
        | HAS_SPAN_CTX
        | HAS_BODY
        | HAS_DROPPED_ATTRS;
}

/// Zero-alloc write specification for a Codec `0x01` `LogEvent`.
#[derive(Debug, Clone, Copy)]
pub struct LogEventWrite<'a> {
    pub scope_ref: u32,
    pub time_unix_nano: u64,
    pub observed_time_unix_nano: Option<u64>,
    pub severity_number: u8,
    pub severity_text: Option<&'a str>,
    pub event_name_ref: Option<u32>,
    pub dropped_attributes_count: Option<u32>,
    pub span_context: Option<SpanContext>,
    pub body: Option<AnyValueRef<'a>>,
    pub attrs: &'a [TlvAttrRef<'a>],
}

/// Encodes a Codec `0x01` `LogEvent` payload into `buf`, returning payload byte length.
pub fn encode_log_event(buf: &mut [u8], log: &LogEventWrite<'_>) -> Result<usize, ProtocolError> {
    if log.severity_number > 24 {
        return Err(ProtocolError::InvalidLayout(
            "LogEvent severity_number > 24",
        ));
    }
    let attr_count = u16::try_from(log.attrs.len())
        .map_err(|_| ProtocolError::InvalidLayout("LogEvent attr_count > 65535"))?;
    let mut mask = 0u8;
    if log.observed_time_unix_nano.is_some() {
        mask |= log_mask::HAS_OBSERVED_TS;
    }
    if log.event_name_ref.is_some() {
        mask |= log_mask::HAS_EVENT_NAME;
    }
    if log.severity_text.is_some() {
        mask |= log_mask::HAS_SEVERITY_TEXT;
    }
    if log.span_context.is_some() {
        mask |= log_mask::HAS_SPAN_CTX;
    }
    if log.body.is_some() {
        mask |= log_mask::HAS_BODY;
    }
    if log.dropped_attributes_count.is_some() {
        mask |= log_mask::HAS_DROPPED_ATTRS;
    }

    let mut w = SliceWriter::new(buf);
    w.write_u8(mask)?;
    w.write_u8(log.severity_number)?;
    w.write_u16(attr_count)?;
    w.write_u32(log.scope_ref)?;
    w.write_u64(log.time_unix_nano)?;

    // Strict trailer order (Spec Section 8.1.C)
    if let Some(obs) = log.observed_time_unix_nano {
        w.write_u64(obs)?;
    }
    if let Some(ev_ref) = log.event_name_ref {
        w.write_u32(ev_ref)?;
    }
    if let Some(dropped) = log.dropped_attributes_count {
        w.write_u32(dropped)?;
    }
    if let Some(ctx) = &log.span_context {
        ctx.write_to(&mut w)?;
    }
    if let Some(sev_text) = log.severity_text {
        w.write_lp_str(sev_text)?;
    }
    if let Some(body) = &log.body {
        encode_any_value_ref(&mut w, body)?;
    }
    for attr in log.attrs {
        encode_tlv_attr_ref(&mut w, attr)?;
    }
    Ok(w.pos())
}

/// Zero-copy decoded view of a Codec `0x01` `LogEvent`.
#[derive(Debug, Clone, PartialEq)]
pub struct LogEventView<'a> {
    pub scope_ref: u32,
    pub time_unix_nano: u64,
    pub observed_time_unix_nano: Option<u64>,
    pub severity_number: u8,
    pub severity_text: Option<&'a str>,
    pub event_name_ref: Option<u32>,
    pub dropped_attributes_count: u32,
    pub span_context: Option<SpanContext>,
    pub body: Option<AnyValueView<'a>>,
    pub attr_count: u16,
    attrs_raw: &'a [u8],
}

impl<'a> LogEventView<'a> {
    #[inline]
    pub fn attrs(&self) -> TlvAttrIter<'a> {
        TlvAttrIter::new(self.attrs_raw, self.attr_count)
    }
}

/// Decodes and validates a Codec `0x01` `LogEvent` payload with zero heap allocations.
pub fn decode_log_event<'a>(payload: &'a [u8]) -> Result<LogEventView<'a>, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let mask = r.read_u8()?;
    if mask & !log_mask::ALL_KNOWN_MASK != 0 {
        return Err(ProtocolError::UnknownFlags(mask as u32));
    }
    let severity_number = r.read_u8()?;
    if severity_number > 24 {
        return Err(ProtocolError::InvalidLayout(
            "LogEvent severity_number > 24",
        ));
    }
    let attr_count = r.read_u16()?;
    let scope_ref = r.read_u32()?;
    let time_unix_nano = r.read_u64()?;

    let observed_time_unix_nano = if (mask & log_mask::HAS_OBSERVED_TS) != 0 {
        Some(r.read_u64()?)
    } else {
        None
    };
    let event_name_ref = if (mask & log_mask::HAS_EVENT_NAME) != 0 {
        Some(r.read_u32()?)
    } else {
        None
    };
    let dropped_attributes_count = if (mask & log_mask::HAS_DROPPED_ATTRS) != 0 {
        r.read_u32()?
    } else {
        0
    };
    let span_context = if (mask & log_mask::HAS_SPAN_CTX) != 0 {
        Some(SpanContext::read_from(&mut r)?)
    } else {
        None
    };
    let severity_text = if (mask & log_mask::HAS_SEVERITY_TEXT) != 0 {
        Some(r.read_lp_str()?)
    } else {
        None
    };
    let body = if (mask & log_mask::HAS_BODY) != 0 {
        Some(decode_any_value(&mut r)?)
    } else {
        None
    };
    let attrs_raw = validate_tlv_attrs_slice(&mut r, attr_count)?;
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(LogEventView {
        scope_ref,
        time_unix_nano,
        observed_time_unix_nano,
        severity_number,
        severity_text,
        event_name_ref,
        dropped_attributes_count,
        span_context,
        body,
        attr_count,
        attrs_raw,
    })
}
