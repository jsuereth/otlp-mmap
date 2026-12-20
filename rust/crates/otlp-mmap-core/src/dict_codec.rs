#![deny(unsafe_code)]

use crate::error::ProtocolError;
use crate::layout::{MAX_HISTOGRAM_BOUNDARIES, MAX_SUMMARY_QUANTILES, checked_align_up};
use crate::tlv::{OwnedTlvAttr, SliceReader, decode_tlv_attr, encode_owned_tlv_attr};

/// Dictionary v2 entry kind discriminants (Spec Section 9.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DictEntryKind {
    String = 1,
    Resource = 2,
    InstrumentationScope = 3,
    MetricRef = 4,
    AttributeSet = 5,
}

impl DictEntryKind {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            1 => Ok(Self::String),
            2 => Ok(Self::Resource),
            3 => Ok(Self::InstrumentationScope),
            4 => Ok(Self::MetricRef),
            5 => Ok(Self::AttributeSet),
            other => Err(ProtocolError::InvalidLayout(match other {
                0 => "dict entry kind 0 is invalid",
                _ => "unknown dict entry kind",
            })),
        }
    }
}

/// Aggregation kind in `MetricRef` (`entry_kind = 4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum AggregationKind {
    Gauge = 1,
    Sum = 2,
    ExplicitHistogram = 3,
    ExponentialHistogram = 4,
    Summary = 5,
}

impl AggregationKind {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            1 => Ok(Self::Gauge),
            2 => Ok(Self::Sum),
            3 => Ok(Self::ExplicitHistogram),
            4 => Ok(Self::ExponentialHistogram),
            5 => Ok(Self::Summary),
            other => Err(ProtocolError::InvalidAggregationKind(other)),
        }
    }
}

/// Aggregation temporality in `MetricRef`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Temporality {
    Unspecified = 0,
    Delta = 1,
    Cumulative = 2,
}

impl Temporality {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Delta),
            2 => Ok(Self::Cumulative),
            other => Err(ProtocolError::InvalidTemporality(other)),
        }
    }
}

/// `MetricRef.agg_flags` bit masks.
pub mod agg_flags {
    pub const IS_MONOTONIC: u8 = 0x01;
    pub const NO_MIN_MAX: u8 = 0x02;
    pub const IS_ASYNCHRONOUS: u8 = 0x04;
    pub const ALL_KNOWN_MASK: u8 = IS_MONOTONIC | NO_MIN_MAX | IS_ASYNCHRONOUS;
}

/// Entity reference attached to a `Resource` dictionary entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRefEntry {
    pub schema_url_ref: u32,
    pub type_ref: u32,
    pub id_key_refs: Vec<u32>,
    pub desc_key_refs: Vec<u32>,
}

/// Kind `2`: `Resource` dictionary entry.
#[derive(Debug, Clone, PartialEq)]
pub struct ResourceEntry {
    pub schema_url_ref: u32,
    pub dropped_attributes_count: u32,
    pub attributes: Vec<OwnedTlvAttr>,
    pub entity_refs: Vec<EntityRefEntry>,
}

/// Kind `3`: `InstrumentationScope` dictionary entry.
#[derive(Debug, Clone, PartialEq)]
pub struct ScopeEntry {
    pub resource_ref: u32,
    pub name_ref: u32,
    pub version_ref: u32,
    pub schema_url_ref: u32,
    pub dropped_attributes_count: u32,
    pub attributes: Vec<OwnedTlvAttr>,
}

/// Aggregation-specific configuration inside `MetricRef`.
#[derive(Debug, Clone, PartialEq)]
pub enum AggregationConfig {
    Gauge,
    Sum {
        is_monotonic: bool,
    },
    ExplicitHistogram {
        no_min_max: bool,
        boundaries: Vec<f64>,
    },
    ExponentialHistogram {
        no_min_max: bool,
        max_buckets: u32,
        max_scale: i32,
        zero_threshold: f64,
    },
    Summary {
        quantiles: Vec<f64>,
    },
}

impl AggregationConfig {
    pub fn kind(&self) -> AggregationKind {
        match self {
            Self::Gauge => AggregationKind::Gauge,
            Self::Sum { .. } => AggregationKind::Sum,
            Self::ExplicitHistogram { .. } => AggregationKind::ExplicitHistogram,
            Self::ExponentialHistogram { .. } => AggregationKind::ExponentialHistogram,
            Self::Summary { .. } => AggregationKind::Summary,
        }
    }

    pub fn flags(&self) -> u8 {
        match self {
            Self::Gauge | Self::Summary { .. } => 0,
            Self::Sum { is_monotonic } => {
                if *is_monotonic {
                    agg_flags::IS_MONOTONIC
                } else {
                    0
                }
            }
            Self::ExplicitHistogram { no_min_max, .. }
            | Self::ExponentialHistogram { no_min_max, .. } => {
                if *no_min_max {
                    agg_flags::NO_MIN_MAX
                } else {
                    0
                }
            }
        }
    }
}

/// Kind `4`: `MetricRef` dictionary entry.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricRefEntry {
    pub scope_ref: u32,
    pub name_ref: u32,
    pub description_ref: u32,
    pub unit_ref: u32,
    pub start_time_unix_nano: u64,
    pub temporality: Temporality,
    pub aggregation: AggregationConfig,
    pub is_async: bool,
    pub allowed_attr_key_refs: Vec<u32>,
    pub metadata_attrs: Vec<OwnedTlvAttr>,
}

/// Kind `5`: `AttributeSet` dictionary entry.
#[derive(Debug, Clone, PartialEq)]
pub struct AttributeSetEntry {
    pub attributes: Vec<OwnedTlvAttr>,
}

/// Decoded Dictionary v2 entry (all 5 kinds).
#[derive(Debug, Clone, PartialEq)]
pub enum DictEntry {
    String(String),
    Resource(ResourceEntry),
    Scope(ScopeEntry),
    MetricRef(MetricRefEntry),
    AttributeSet(AttributeSetEntry),
}

/// Wraps a raw payload with the 8-byte Dictionary Entry Envelope and zero-pads to 8-byte alignment.
pub fn frame_dict_entry(kind: DictEntryKind, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    let entry_len = 8usize
        .checked_add(payload.len())
        .and_then(|v| u32::try_from(v).ok())
        .ok_or(ProtocolError::InvalidLayout("dict entry_len overflow"))?;
    let aligned_len = checked_align_up(entry_len as usize, 8)
        .ok_or(ProtocolError::InvalidLayout("dict aligned_len overflow"))?;
    let mut out = vec![0u8; aligned_len];
    out[0..4].copy_from_slice(&entry_len.to_le_bytes());
    out[4] = kind as u8;
    // out[5] = entry_flags = 0; out[6..8] = reserved = 0;
    out[8..8 + payload.len()].copy_from_slice(payload);
    Ok(out)
}

/// Encodes a Kind `1` (`String`) dictionary entry (including 8 B envelope + trailing 8 B align pad).
pub fn encode_string_entry(s: &str) -> Result<Vec<u8>, ProtocolError> {
    frame_dict_entry(DictEntryKind::String, s.as_bytes())
}

/// Encodes a Kind `2` (`Resource`) dictionary entry (including envelope + pad).
pub fn encode_resource_entry(entry: &ResourceEntry) -> Result<Vec<u8>, ProtocolError> {
    let attr_count = u16::try_from(entry.attributes.len())
        .map_err(|_| ProtocolError::InvalidLayout("resource attr_count > 65535"))?;
    let entity_count = u16::try_from(entry.entity_refs.len())
        .map_err(|_| ProtocolError::InvalidLayout("resource entity_ref_count > 65535"))?;
    let mut payload = Vec::with_capacity(12 + entry.attributes.len() * 12);
    payload.extend_from_slice(&entry.schema_url_ref.to_le_bytes());
    payload.extend_from_slice(&entry.dropped_attributes_count.to_le_bytes());
    payload.extend_from_slice(&attr_count.to_le_bytes());
    payload.extend_from_slice(&entity_count.to_le_bytes());
    for attr in &entry.attributes {
        encode_owned_tlv_attr(&mut payload, attr)?;
    }
    for ent in &entry.entity_refs {
        let id_count = u16::try_from(ent.id_key_refs.len())
            .map_err(|_| ProtocolError::InvalidLayout("entity id_key_count > 65535"))?;
        let desc_count = u16::try_from(ent.desc_key_refs.len())
            .map_err(|_| ProtocolError::InvalidLayout("entity desc_key_count > 65535"))?;
        payload.extend_from_slice(&ent.schema_url_ref.to_le_bytes());
        payload.extend_from_slice(&ent.type_ref.to_le_bytes());
        payload.extend_from_slice(&id_count.to_le_bytes());
        payload.extend_from_slice(&desc_count.to_le_bytes());
        for &r in &ent.id_key_refs {
            payload.extend_from_slice(&r.to_le_bytes());
        }
        for &r in &ent.desc_key_refs {
            payload.extend_from_slice(&r.to_le_bytes());
        }
    }
    frame_dict_entry(DictEntryKind::Resource, &payload)
}

/// Encodes a Kind `3` (`InstrumentationScope`) dictionary entry (including envelope + pad).
pub fn encode_scope_entry(entry: &ScopeEntry) -> Result<Vec<u8>, ProtocolError> {
    let attr_count = u16::try_from(entry.attributes.len())
        .map_err(|_| ProtocolError::InvalidLayout("scope attr_count > 65535"))?;
    let mut payload = Vec::with_capacity(24 + entry.attributes.len() * 12);
    payload.extend_from_slice(&entry.resource_ref.to_le_bytes());
    payload.extend_from_slice(&entry.name_ref.to_le_bytes());
    payload.extend_from_slice(&entry.version_ref.to_le_bytes());
    payload.extend_from_slice(&entry.schema_url_ref.to_le_bytes());
    payload.extend_from_slice(&entry.dropped_attributes_count.to_le_bytes());
    payload.extend_from_slice(&attr_count.to_le_bytes());
    payload.extend_from_slice(&0u16.to_le_bytes()); // reserved
    for attr in &entry.attributes {
        encode_owned_tlv_attr(&mut payload, attr)?;
    }
    frame_dict_entry(DictEntryKind::InstrumentationScope, &payload)
}

/// Encodes a Kind `4` (`MetricRef`) dictionary entry (including envelope + pad).
pub fn encode_metric_ref_entry(entry: &MetricRefEntry) -> Result<Vec<u8>, ProtocolError> {
    let allowed_count = u16::try_from(entry.allowed_attr_key_refs.len())
        .map_err(|_| ProtocolError::InvalidLayout("allowed_attr_key_count > 65535"))?;
    let meta_count = u16::try_from(entry.metadata_attrs.len())
        .map_err(|_| ProtocolError::InvalidLayout("metadata_attr_count > 65535"))?;
    let mut payload = Vec::with_capacity(48);
    payload.extend_from_slice(&entry.scope_ref.to_le_bytes());
    payload.extend_from_slice(&entry.name_ref.to_le_bytes());
    payload.extend_from_slice(&entry.description_ref.to_le_bytes());
    payload.extend_from_slice(&entry.unit_ref.to_le_bytes());
    payload.extend_from_slice(&entry.start_time_unix_nano.to_le_bytes());
    payload.push(entry.aggregation.kind() as u8);
    payload.push(entry.temporality as u8);
    let mut flags = entry.aggregation.flags();
    if entry.is_async {
        flags |= agg_flags::IS_ASYNCHRONOUS;
    }
    payload.push(flags);
    payload.push(0); // reserved_0
    payload.extend_from_slice(&allowed_count.to_le_bytes());
    payload.extend_from_slice(&meta_count.to_le_bytes());

    match &entry.aggregation {
        AggregationConfig::Gauge | AggregationConfig::Sum { .. } => {}
        AggregationConfig::ExplicitHistogram { boundaries, .. } => {
            let count = u16::try_from(boundaries.len())
                .map_err(|_| ProtocolError::InvalidLayout("boundary_count > 65535"))?;
            payload.extend_from_slice(&count.to_le_bytes());
            payload.extend_from_slice(&0u16.to_le_bytes());
            for &b in boundaries {
                payload.extend_from_slice(&b.to_bits().to_le_bytes());
            }
        }
        AggregationConfig::ExponentialHistogram {
            max_buckets,
            max_scale,
            zero_threshold,
            ..
        } => {
            payload.extend_from_slice(&max_buckets.to_le_bytes());
            payload.extend_from_slice(&max_scale.to_le_bytes());
            payload.extend_from_slice(&zero_threshold.to_bits().to_le_bytes());
        }
        AggregationConfig::Summary { quantiles } => {
            let count = u16::try_from(quantiles.len())
                .map_err(|_| ProtocolError::InvalidLayout("quantile_count > 65535"))?;
            payload.extend_from_slice(&count.to_le_bytes());
            payload.extend_from_slice(&0u16.to_le_bytes());
            for &q in quantiles {
                payload.extend_from_slice(&q.to_bits().to_le_bytes());
            }
        }
    }

    for &k in &entry.allowed_attr_key_refs {
        payload.extend_from_slice(&k.to_le_bytes());
    }
    for attr in &entry.metadata_attrs {
        encode_owned_tlv_attr(&mut payload, attr)?;
    }

    frame_dict_entry(DictEntryKind::MetricRef, &payload)
}

/// Encodes a Kind `5` (`AttributeSet`) dictionary entry (including envelope + pad).
pub fn encode_attribute_set_entry(entry: &AttributeSetEntry) -> Result<Vec<u8>, ProtocolError> {
    let attr_count = u16::try_from(entry.attributes.len())
        .map_err(|_| ProtocolError::InvalidLayout("attribute_set attr_count > 65535"))?;
    let mut payload = Vec::with_capacity(4 + entry.attributes.len() * 12);
    payload.extend_from_slice(&attr_count.to_le_bytes());
    payload.extend_from_slice(&0u16.to_le_bytes()); // reserved
    for attr in &entry.attributes {
        encode_owned_tlv_attr(&mut payload, attr)?;
    }
    frame_dict_entry(DictEntryKind::AttributeSet, &payload)
}

/// Decodes a framed Dictionary v2 entry (`8 B` envelope + payload; trailing pad ignored/validated).
pub fn decode_dict_entry(buf: &[u8]) -> Result<(DictEntry, usize), ProtocolError> {
    if buf.len() < 8 {
        return Err(ProtocolError::BufferTooShort {
            expected: 8,
            actual: buf.len(),
        });
    }
    let entry_len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if entry_len < 8 || entry_len > buf.len() {
        return Err(ProtocolError::BufferTooShort {
            expected: entry_len.max(8),
            actual: buf.len(),
        });
    }
    let kind = DictEntryKind::from_u8(buf[4])?;
    if buf[5] != 0 || buf[6] != 0 || buf[7] != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let payload = &buf[8..entry_len];
    let entry = decode_dict_payload(kind, payload)?;
    let aligned = checked_align_up(entry_len, 8)
        .ok_or(ProtocolError::InvalidLayout("dict aligned_len overflow"))?;
    Ok((entry, aligned))
}

/// Decodes a Dictionary v2 entry payload given its validated `DictEntryKind`.
pub fn decode_dict_payload(
    kind: DictEntryKind,
    payload: &[u8],
) -> Result<DictEntry, ProtocolError> {
    match kind {
        DictEntryKind::String => {
            let s = std::str::from_utf8(payload).map_err(|_| ProtocolError::InvalidUtf8)?;
            Ok(DictEntry::String(s.to_owned()))
        }
        DictEntryKind::Resource => Ok(DictEntry::Resource(decode_resource_payload(payload)?)),
        DictEntryKind::InstrumentationScope => Ok(DictEntry::Scope(decode_scope_payload(payload)?)),
        DictEntryKind::MetricRef => Ok(DictEntry::MetricRef(decode_metric_ref_payload(payload)?)),
        DictEntryKind::AttributeSet => Ok(DictEntry::AttributeSet(decode_attribute_set_payload(
            payload,
        )?)),
    }
}

pub fn decode_resource_payload(payload: &[u8]) -> Result<ResourceEntry, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let schema_url_ref = r.read_u32()?;
    let dropped_attributes_count = r.read_u32()?;
    let attr_count = r.read_u16()? as usize;
    let entity_ref_count = r.read_u16()? as usize;
    let mut attributes = Vec::with_capacity(attr_count.min(64));
    for _ in 0..attr_count {
        let view = decode_tlv_attr(&mut r)?;
        attributes.push(OwnedTlvAttr {
            key_ref: view.key_ref,
            value: view.value.to_owned_value()?,
        });
    }
    let mut entity_refs = Vec::with_capacity(entity_ref_count.min(16));
    for _ in 0..entity_ref_count {
        let schema_url_ref = r.read_u32()?;
        let type_ref = r.read_u32()?;
        let id_count = r.read_u16()? as usize;
        let desc_count = r.read_u16()? as usize;
        let mut id_key_refs = Vec::with_capacity(id_count.min(32));
        for _ in 0..id_count {
            id_key_refs.push(r.read_u32()?);
        }
        let mut desc_key_refs = Vec::with_capacity(desc_count.min(32));
        for _ in 0..desc_count {
            desc_key_refs.push(r.read_u32()?);
        }
        entity_refs.push(EntityRefEntry {
            schema_url_ref,
            type_ref,
            id_key_refs,
            desc_key_refs,
        });
    }
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }
    Ok(ResourceEntry {
        schema_url_ref,
        dropped_attributes_count,
        attributes,
        entity_refs,
    })
}

pub fn decode_scope_payload(payload: &[u8]) -> Result<ScopeEntry, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let resource_ref = r.read_u32()?;
    let name_ref = r.read_u32()?;
    let version_ref = r.read_u32()?;
    let schema_url_ref = r.read_u32()?;
    let dropped_attributes_count = r.read_u32()?;
    let attr_count = r.read_u16()? as usize;
    let reserved = r.read_u16()?;
    if reserved != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let mut attributes = Vec::with_capacity(attr_count.min(64));
    for _ in 0..attr_count {
        let view = decode_tlv_attr(&mut r)?;
        attributes.push(OwnedTlvAttr {
            key_ref: view.key_ref,
            value: view.value.to_owned_value()?,
        });
    }
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }
    Ok(ScopeEntry {
        resource_ref,
        name_ref,
        version_ref,
        schema_url_ref,
        dropped_attributes_count,
        attributes,
    })
}

pub fn decode_metric_ref_payload(payload: &[u8]) -> Result<MetricRefEntry, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let scope_ref = r.read_u32()?;
    let name_ref = r.read_u32()?;
    let description_ref = r.read_u32()?;
    let unit_ref = r.read_u32()?;
    let start_time_unix_nano = r.read_u64()?;
    let agg_kind = AggregationKind::from_u8(r.read_u8()?)?;
    let temporality = Temporality::from_u8(r.read_u8()?)?;
    let agg_flags = r.read_u8()?;
    if agg_flags & !agg_flags::ALL_KNOWN_MASK != 0 {
        return Err(ProtocolError::UnknownFlags(agg_flags as u32));
    }
    let is_async = (agg_flags & agg_flags::IS_ASYNCHRONOUS) != 0;
    let reserved_0 = r.read_u8()?;
    if reserved_0 != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let allowed_count = r.read_u16()? as usize;
    let meta_count = r.read_u16()? as usize;

    let aggregation = match agg_kind {
        AggregationKind::Gauge => AggregationConfig::Gauge,
        AggregationKind::Sum => AggregationConfig::Sum {
            is_monotonic: (agg_flags & agg_flags::IS_MONOTONIC) != 0,
        },
        AggregationKind::ExplicitHistogram => {
            let boundary_count = r.read_u16()? as usize;
            let reserved = r.read_u16()?;
            if reserved != 0 {
                return Err(ProtocolError::NonZeroReserved);
            }
            if boundary_count > MAX_HISTOGRAM_BOUNDARIES {
                return Err(ProtocolError::InvalidLayout(
                    "histogram boundary_count exceeds 1024",
                ));
            }
            let mut boundaries = Vec::with_capacity(boundary_count.min(64));
            let mut prev = f64::NEG_INFINITY;
            for _ in 0..boundary_count {
                let b = r.read_f64()?;
                if b.is_nan() || b <= prev {
                    return Err(ProtocolError::InvalidLayout(
                        "histogram boundaries must be strictly increasing",
                    ));
                }
                prev = b;
                boundaries.push(b);
            }
            AggregationConfig::ExplicitHistogram {
                no_min_max: (agg_flags & agg_flags::NO_MIN_MAX) != 0,
                boundaries,
            }
        }
        AggregationKind::ExponentialHistogram => {
            let max_buckets = r.read_u32()?;
            let max_scale = r.read_i32()?;
            let zero_threshold = r.read_f64()?;
            if zero_threshold.is_nan() || zero_threshold < 0.0 {
                return Err(ProtocolError::InvalidLayout(
                    "exponential histogram zero_threshold must be >= 0",
                ));
            }
            AggregationConfig::ExponentialHistogram {
                no_min_max: (agg_flags & agg_flags::NO_MIN_MAX) != 0,
                max_buckets,
                max_scale,
                zero_threshold,
            }
        }
        AggregationKind::Summary => {
            let quantile_count = r.read_u16()? as usize;
            let reserved = r.read_u16()?;
            if reserved != 0 {
                return Err(ProtocolError::NonZeroReserved);
            }
            if quantile_count > MAX_SUMMARY_QUANTILES {
                return Err(ProtocolError::InvalidLayout(
                    "summary quantile_count exceeds 64",
                ));
            }
            let mut quantiles = Vec::with_capacity(quantile_count.min(32));
            let mut prev = -1.0f64;
            for _ in 0..quantile_count {
                let q = r.read_f64()?;
                if q.is_nan() || !(0.0..=1.0).contains(&q) || q <= prev {
                    return Err(ProtocolError::InvalidLayout(
                        "summary quantiles must be strictly increasing in [0.0, 1.0]",
                    ));
                }
                prev = q;
                quantiles.push(q);
            }
            AggregationConfig::Summary { quantiles }
        }
    };

    let mut allowed_attr_key_refs = Vec::with_capacity(allowed_count.min(64));
    for _ in 0..allowed_count {
        allowed_attr_key_refs.push(r.read_u32()?);
    }
    let mut metadata_attrs = Vec::with_capacity(meta_count.min(64));
    for _ in 0..meta_count {
        let view = decode_tlv_attr(&mut r)?;
        metadata_attrs.push(OwnedTlvAttr {
            key_ref: view.key_ref,
            value: view.value.to_owned_value()?,
        });
    }
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }

    Ok(MetricRefEntry {
        scope_ref,
        name_ref,
        description_ref,
        unit_ref,
        start_time_unix_nano,
        temporality,
        aggregation,
        is_async,
        allowed_attr_key_refs,
        metadata_attrs,
    })
}

pub fn decode_attribute_set_payload(payload: &[u8]) -> Result<AttributeSetEntry, ProtocolError> {
    let mut r = SliceReader::new(payload);
    let attr_count = r.read_u16()? as usize;
    let reserved = r.read_u16()?;
    if reserved != 0 {
        return Err(ProtocolError::NonZeroReserved);
    }
    let mut attributes = Vec::with_capacity(attr_count.min(64));
    for _ in 0..attr_count {
        let view = decode_tlv_attr(&mut r)?;
        attributes.push(OwnedTlvAttr {
            key_ref: view.key_ref,
            value: view.value.to_owned_value()?,
        });
    }
    if r.remaining() != 0 {
        return Err(ProtocolError::TrailingBytes(r.remaining()));
    }
    Ok(AttributeSetEntry { attributes })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_ref_is_asynchronous_flag_round_trip_and_unknown_bit_rejected() {
        let async_gauge = MetricRefEntry {
            scope_ref: 256,
            name_ref: 64,
            description_ref: 0,
            unit_ref: 0,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation: AggregationConfig::Gauge,
            is_async: true,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        };
        let encoded = encode_metric_ref_entry(&async_gauge).expect("encode async gauge");
        // Envelope is 8 B; agg_flags sits at payload[26] => byte 34.
        assert_eq!(encoded[8 + 26], agg_flags::IS_ASYNCHRONOUS);

        let (decoded, _) = decode_dict_entry(&encoded).expect("decode async gauge");
        assert_eq!(decoded, DictEntry::MetricRef(async_gauge));

        // Unset bit defaults to is_async = false (backward compatibility).
        let mut sync_bytes = encoded.clone();
        sync_bytes[8 + 26] = 0x00;
        let (decoded_sync, _) = decode_dict_entry(&sync_bytes).expect("decode sync gauge");
        match decoded_sync {
            DictEntry::MetricRef(m) => assert!(!m.is_async),
            other => panic!("expected MetricRef, got {other:?}"),
        }

        // Unknown flag bit 0x08 must still be rejected.
        let mut bad_bytes = encoded;
        bad_bytes[8 + 26] = 0x08;
        assert_eq!(
            decode_dict_entry(&bad_bytes),
            Err(ProtocolError::UnknownFlags(0x08))
        );
    }
}
