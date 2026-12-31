#![deny(unsafe_code)]

use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoValue;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue as ProtoAnyValue, ArrayValue, EntityRef as ProtoEntityRef,
    InstrumentationScope as ProtoScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::resource::v1::Resource as ProtoResource;
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{ResourceEntry, ScopeEntry};
use otlp_mmap_core::tlv::{AnyValueView, OwnedAnyValue, OwnedTlvAttr, TlvAttrView};

/// Safely resolves a 64-bit TLV dictionary reference, rejecting values `> u32::MAX`
/// instead of silently truncating via `as u32` (`R-17`).
#[inline]
fn resolve_dict_ref64(dict: &DictionaryReader, r: u64) -> String {
    u32::try_from(r)
        .ok()
        .and_then(|r32| dict.get_string(r32).ok())
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default()
}

/// Converts a borrowed `AnyValueView` into an OTLP protobuf `AnyValue`.
pub fn any_value_view_to_proto(val: &AnyValueView<'_>, dict: &DictionaryReader) -> ProtoAnyValue {
    let inner = match *val {
        AnyValueView::Empty => None,
        AnyValueView::String(s) => Some(ProtoValue::StringValue(s.to_owned())),
        AnyValueView::Bool(b) => Some(ProtoValue::BoolValue(b)),
        AnyValueView::Int(i) => Some(ProtoValue::IntValue(i)),
        AnyValueView::Double(d) => Some(ProtoValue::DoubleValue(d)),
        AnyValueView::Bytes(b) => Some(ProtoValue::BytesValue(b.to_vec())),
        AnyValueView::ValueRef(r) => Some(ProtoValue::StringValue(resolve_dict_ref64(dict, r))),
        AnyValueView::Array { .. } => {
            let mut values = Vec::new();
            if let Some(iter) = val.array_iter() {
                for item in iter.flatten() {
                    values.push(any_value_view_to_proto(&item, dict));
                }
            }
            Some(ProtoValue::ArrayValue(ArrayValue { values }))
        }
        AnyValueView::KvList { .. } => {
            let mut values = Vec::new();
            if let Some(iter) = val.kvlist_iter() {
                for attr in iter.flatten() {
                    values.push(tlv_attr_view_to_proto(&attr, dict));
                }
            }
            Some(ProtoValue::KvlistValue(KeyValueList { values }))
        }
    };
    ProtoAnyValue { value: inner }
}

/// Converts a borrowed `TlvAttrView` into an OTLP protobuf `KeyValue`.
pub fn tlv_attr_view_to_proto(attr: &TlvAttrView<'_>, dict: &DictionaryReader) -> KeyValue {
    let key = resolve_dict_ref64(dict, attr.key_ref);
    KeyValue {
        key,
        key_strindex: 0,
        value: Some(any_value_view_to_proto(&attr.value, dict)),
    }
}

/// Converts an owned `OwnedAnyValue` into an OTLP protobuf `AnyValue`.
pub fn owned_any_value_to_proto(val: &OwnedAnyValue, dict: &DictionaryReader) -> ProtoAnyValue {
    let inner = match val {
        OwnedAnyValue::Empty => None,
        OwnedAnyValue::String(s) => Some(ProtoValue::StringValue(s.clone())),
        OwnedAnyValue::Bool(b) => Some(ProtoValue::BoolValue(*b)),
        OwnedAnyValue::Int(i) => Some(ProtoValue::IntValue(*i)),
        OwnedAnyValue::Double(d) => Some(ProtoValue::DoubleValue(*d)),
        OwnedAnyValue::Bytes(b) => Some(ProtoValue::BytesValue(b.clone())),
        OwnedAnyValue::ValueRef(r) => Some(ProtoValue::StringValue(resolve_dict_ref64(dict, *r))),
        OwnedAnyValue::Array(items) => Some(ProtoValue::ArrayValue(ArrayValue {
            values: items
                .iter()
                .map(|v| owned_any_value_to_proto(v, dict))
                .collect(),
        })),
        OwnedAnyValue::KvList(attrs) => Some(ProtoValue::KvlistValue(KeyValueList {
            values: attrs
                .iter()
                .map(|a| owned_tlv_attr_to_proto(a, dict))
                .collect(),
        })),
    };
    ProtoAnyValue { value: inner }
}

/// Converts an owned `OwnedTlvAttr` into an OTLP protobuf `KeyValue`.
pub fn owned_tlv_attr_to_proto(attr: &OwnedTlvAttr, dict: &DictionaryReader) -> KeyValue {
    let key = resolve_dict_ref64(dict, attr.key_ref);
    KeyValue {
        key,
        key_strindex: 0,
        value: Some(owned_any_value_to_proto(&attr.value, dict)),
    }
}

/// Converts a Dictionary v2 `ResourceEntry` into an OTLP protobuf `Resource` + `schema_url`.
pub fn resource_entry_to_proto(
    entry: &ResourceEntry,
    dict: &DictionaryReader,
) -> (ProtoResource, String) {
    let schema_url = dict
        .get_string(entry.schema_url_ref)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default();
    let attributes = entry
        .attributes
        .iter()
        .filter(|a| a.key_ref != 0)
        .map(|a| owned_tlv_attr_to_proto(a, dict))
        .filter(|kv| !kv.key.is_empty())
        .collect();
    let entity_refs = entry
        .entity_refs
        .iter()
        .map(|er| ProtoEntityRef {
            schema_url: dict
                .get_string(er.schema_url_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default(),
            r#type: dict
                .get_string(er.type_ref)
                .map(|a| a.as_str().to_owned())
                .unwrap_or_default(),
            id_keys: er
                .id_key_refs
                .iter()
                .map(|&r| {
                    dict.get_string(r)
                        .map(|a| a.as_str().to_owned())
                        .unwrap_or_default()
                })
                .collect(),
            description_keys: er
                .desc_key_refs
                .iter()
                .map(|&r| {
                    dict.get_string(r)
                        .map(|a| a.as_str().to_owned())
                        .unwrap_or_default()
                })
                .collect(),
        })
        .collect();
    let res = ProtoResource {
        attributes,
        dropped_attributes_count: entry.dropped_attributes_count,
        entity_refs,
    };
    (res, schema_url)
}

/// Converts a Dictionary v2 `ScopeEntry` into an OTLP protobuf `InstrumentationScope` + `schema_url`.
pub fn scope_entry_to_proto(entry: &ScopeEntry, dict: &DictionaryReader) -> (ProtoScope, String) {
    let name = dict
        .get_string(entry.name_ref)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default();
    let version = dict
        .get_string(entry.version_ref)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default();
    let schema_url = dict
        .get_string(entry.schema_url_ref)
        .map(|a| a.as_str().to_owned())
        .unwrap_or_default();
    let attributes = entry
        .attributes
        .iter()
        .filter(|a| a.key_ref != 0)
        .map(|a| owned_tlv_attr_to_proto(a, dict))
        .filter(|kv| !kv.key.is_empty())
        .collect();
    let scope = ProtoScope {
        name,
        version,
        attributes,
        dropped_attributes_count: entry.dropped_attributes_count,
    };
    (scope, schema_url)
}
