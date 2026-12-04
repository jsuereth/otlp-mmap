//! Helpers that can read dictionary items and auto-convert them to OTLP format.

use crate::Dictionary;
use crate::Error;

/// Maximum nesting / indirection depth allowed when resolving `AnyValue` / `ValueRef` entries.
/// Guards against cyclic `value_ref` chains in corrupted or malicious dictionaries.
const MAX_VALUE_REF_DEPTH: usize = 64;

/// Helper that can convert dictionary lookups from OTLP-MMAP into OTLP.
pub struct OtlpDictionary(Dictionary);

impl OtlpDictionary {
    /// Constructs a new OTLP Dictionary.
    pub(crate) fn new(d: Dictionary) -> OtlpDictionary {
        Self(d)
    }

    /// Lookup a raw string.
    pub fn try_lookup_string(&self, string_ref: i64) -> Result<String, Error> {
        self.0.try_read_string(string_ref)
    }

    /// Perform a resource lookup, including attribute and entity reference conversions.
    pub fn try_lookup_resource(
        &self,
        resource_ref: i64,
    ) -> Result<opentelemetry_proto::tonic::resource::v1::Resource, Error> {
        self.try_lookup_resource_with_schema(resource_ref)
            .map(|pr| pr.resource)
    }

    /// Perform a resource lookup, returning both the converted OTLP `Resource`
    /// (including `entity_refs`) and its associated `schema_url`.
    pub fn try_lookup_resource_with_schema(
        &self,
        resource_ref: i64,
    ) -> Result<PartialResource, Error> {
        let resource: otlp_mmap_protocol::Resource = self.0.try_read(resource_ref)?;
        let mut attributes = Vec::with_capacity(resource.attributes.len());
        for kv in resource.attributes {
            attributes.push(self.try_convert_kv(kv)?);
        }
        let mut entity_refs = Vec::with_capacity(resource.entity_refs.len());
        for entity_ref in resource.entity_refs {
            entity_refs.push(self.try_convert_entity_ref(entity_ref)?);
        }
        let schema_url = self.0.try_read_string(resource.schema_url_ref)?;
        Ok(PartialResource {
            resource: opentelemetry_proto::tonic::resource::v1::Resource {
                attributes,
                dropped_attributes_count: resource.dropped_attributes_count,
                entity_refs,
            },
            schema_url,
        })
    }

    /// Converts an OTLP-MMAP `EntityRef` into an OTLP `EntityRef`.
    fn try_convert_entity_ref(
        &self,
        entity_ref: otlp_mmap_protocol::EntityRef,
    ) -> Result<opentelemetry_proto::tonic::common::v1::EntityRef, Error> {
        let schema_url = self.0.try_read_string(entity_ref.schema_url_ref)?;
        let r#type = self.0.try_read_string(entity_ref.type_ref)?;
        let mut id_keys = Vec::with_capacity(entity_ref.id_keys.len());
        for key_ref in entity_ref.id_keys {
            id_keys.push(self.0.try_read_string(key_ref)?);
        }
        let mut description_keys = Vec::with_capacity(entity_ref.description_keys.len());
        for key_ref in entity_ref.description_keys {
            description_keys.push(self.0.try_read_string(key_ref)?);
        }
        Ok(opentelemetry_proto::tonic::common::v1::EntityRef {
            schema_url,
            r#type,
            id_keys,
            description_keys,
        })
    }

    /// Looks up the scope from the dictionary.
    ///
    /// Returns a "PartialScope" which is an OTLP InstrumentationScope, its schema URL,
    /// and the reference to the resource this scope belongs to.
    pub fn try_lookup_scope(&self, scope_ref: i64) -> Result<PartialScope, Error> {
        let scope: otlp_mmap_protocol::InstrumentationScope = self.0.try_read(scope_ref)?;
        let mut attributes = Vec::with_capacity(scope.attributes.len());
        for kv in scope.attributes {
            attributes.push(self.try_convert_kv(kv)?);
        }
        let name: String = self.0.try_read_string(scope.name_ref)?;
        let version: String = self.0.try_read_string(scope.version_ref)?;
        let schema_url: String = self.0.try_read_string(scope.schema_url_ref)?;
        Ok(PartialScope {
            scope: opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                name,
                version,
                attributes,
                dropped_attributes_count: scope.dropped_attributes_count,
            },
            resource_ref: scope.resource_ref,
            schema_url,
        })
    }

    /// Looks up a metric definition from the dictionary.
    ///
    /// Returns the otlp_mmap_protocol Metric specification, instead of OTLP.
    ///
    /// In OTLP-MMAP all measurements MUST be aggregated, so we return the raw 'config' for how to do so.
    pub fn try_lookup_metric_stream(
        &self,
        metric_ref: i64,
    ) -> Result<otlp_mmap_protocol::MetricRef, Error> {
        self.0.try_read(metric_ref)
    }

    /// Converts a vector of OTLP-MMAP KeyValueRef into a vector of OTLP KeyValues.
    pub fn try_lookup_attributes(
        &self,
        attributes: Vec<otlp_mmap_protocol::KeyValueRef>,
    ) -> Result<Vec<opentelemetry_proto::tonic::common::v1::KeyValue>, Error> {
        attributes
            .into_iter()
            .map(|kvr| self.try_convert_kv(kvr))
            .collect()
    }

    /// Converts an OTLP-MMAP KeyValueRef to an OTLP KeyValue.
    pub fn try_convert_kv(
        &self,
        kvr: otlp_mmap_protocol::KeyValueRef,
    ) -> Result<opentelemetry_proto::tonic::common::v1::KeyValue, Error> {
        self.try_convert_kv_with_depth(kvr, 0)
    }

    fn try_convert_kv_with_depth(
        &self,
        kvr: otlp_mmap_protocol::KeyValueRef,
        depth: usize,
    ) -> Result<opentelemetry_proto::tonic::common::v1::KeyValue, Error> {
        let key = self.0.try_read_string(kvr.key_ref)?;
        let value = if let Some(v) = kvr.value {
            self.try_convert_anyvalue_with_depth(v, depth)?
        } else {
            None
        };
        Ok(opentelemetry_proto::tonic::common::v1::KeyValue {
            key,
            value,
            ..Default::default()
        })
    }

    /// Converts an OTLP-MMAP AnyValue to an OTLP AnyValue.
    pub fn try_convert_anyvalue(
        &self,
        value: otlp_mmap_protocol::AnyValue,
    ) -> Result<Option<opentelemetry_proto::tonic::common::v1::AnyValue>, Error> {
        self.try_convert_anyvalue_with_depth(value, 0)
    }

    fn try_convert_anyvalue_with_depth(
        &self,
        value: otlp_mmap_protocol::AnyValue,
        depth: usize,
    ) -> Result<Option<opentelemetry_proto::tonic::common::v1::AnyValue>, Error> {
        if depth > MAX_VALUE_REF_DEPTH {
            return Err(Error::MaxReferenceDepthExceeded(MAX_VALUE_REF_DEPTH));
        }
        let result = match value.value {
            Some(otlp_mmap_protocol::any_value::Value::StringValue(v)) => {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(v))
            }
            Some(otlp_mmap_protocol::any_value::Value::BoolValue(v)) => {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::BoolValue(v))
            }
            Some(otlp_mmap_protocol::any_value::Value::IntValue(v)) => {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::IntValue(v))
            }
            Some(otlp_mmap_protocol::any_value::Value::DoubleValue(v)) => {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::DoubleValue(v))
            }
            Some(otlp_mmap_protocol::any_value::Value::BytesValue(v)) => {
                Some(opentelemetry_proto::tonic::common::v1::any_value::Value::BytesValue(v))
            }
            Some(otlp_mmap_protocol::any_value::Value::ArrayValue(v)) => {
                let mut values = Vec::with_capacity(v.values.len());
                for av in v.values {
                    if let Some(rav) = self.try_convert_anyvalue_with_depth(av, depth + 1)? {
                        values.push(rav);
                    }
                }
                Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::ArrayValue(
                        opentelemetry_proto::tonic::common::v1::ArrayValue { values },
                    ),
                )
            }
            Some(otlp_mmap_protocol::any_value::Value::KvlistValue(kvs)) => {
                let mut values = Vec::with_capacity(kvs.values.len());
                for kv in kvs.values {
                    values.push(self.try_convert_kv_with_depth(kv, depth + 1)?);
                }
                Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::KvlistValue(
                        opentelemetry_proto::tonic::common::v1::KeyValueList { values },
                    ),
                )
            }
            Some(otlp_mmap_protocol::any_value::Value::ValueRef(idx)) => {
                if idx == 0 {
                    None
                } else {
                    if depth >= MAX_VALUE_REF_DEPTH {
                        return Err(Error::MaxReferenceDepthExceeded(MAX_VALUE_REF_DEPTH));
                    }
                    let v: otlp_mmap_protocol::AnyValue = self.0.try_read(idx)?;
                    self.try_convert_anyvalue_with_depth(v, depth + 1)?
                        .and_then(|v| v.value)
                }
            }
            None => None,
        };
        Ok(result
            .map(|value| opentelemetry_proto::tonic::common::v1::AnyValue { value: Some(value) }))
    }
}

/// A resource along with its associated schema URL.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialResource {
    /// The OTLP resource.
    pub resource: opentelemetry_proto::tonic::resource::v1::Resource,
    /// Schema URL associated with this resource (empty if unknown/unset).
    pub schema_url: String,
}

/// A scope with reference to its resource in the dictionary and its schema URL.
#[derive(Debug, Clone, PartialEq)]
pub struct PartialScope {
    /// The instrumentation scope.
    pub scope: opentelemetry_proto::tonic::common::v1::InstrumentationScope,
    /// Reference to a resource in the dictionary.
    pub resource_ref: i64,
    /// Schema URL associated with this instrumentation scope (empty if unknown/unset).
    pub schema_url: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{
        AnyValue as OtlpAnyValue, ArrayValue as OtlpArrayValue, EntityRef as OtlpEntityRef,
        KeyValue as OtlpKeyValue, KeyValueList as OtlpKeyValueList, any_value::Value as OtlpValue,
    };
    use otlp_mmap_protocol::{
        AnyValue, ArrayValue, EntityRef, InstrumentationScope, KeyValueList, KeyValueRef, Resource,
        any_value::Value,
    };
    use prost::Message;
    use std::fs::OpenOptions;
    use std::io::{Seek, Write};
    use tempfile::NamedTempFile;

    fn create_test_dict() -> (NamedTempFile, Dictionary, OtlpDictionary) {
        let file = NamedTempFile::new().expect("Failed to create temp file");
        let offset = 64u64;
        let f_writer = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file.path())
            .expect("Failed to open writer");
        f_writer
            .set_len(offset + 4096)
            .expect("Failed to set file length");
        let writer_dict =
            Dictionary::try_new(f_writer, offset, None).expect("Failed to create writer dict");

        let f_reader = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file.path())
            .expect("Failed to open reader");
        let reader_dict = OtlpDictionary::new(
            Dictionary::try_new(f_reader, offset, None).expect("Failed to create reader dict"),
        );

        (file, writer_dict, reader_dict)
    }

    #[test]
    fn test_lookup_resource_with_schema_and_entity_refs() -> Result<(), Error> {
        let (_file, writer, reader) = create_test_dict();

        let schema_ref = writer.try_write_string("https://opentelemetry.io/schemas/1.26.0")?;
        let service_name_key = writer.try_write_string("service.name")?;
        let service_version_key = writer.try_write_string("service.version")?;
        let host_id_key = writer.try_write_string("host.id")?;
        let host_name_key = writer.try_write_string("host.name")?;
        let service_type = writer.try_write_string("service")?;
        let host_type = writer.try_write_string("host")?;
        let host_schema = writer.try_write_string("https://opentelemetry.io/schemas/1.25.0")?;

        let resource_ref = writer.try_write(&Resource {
            attributes: vec![
                KeyValueRef {
                    key_ref: service_name_key,
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("checkout".to_string())),
                    }),
                },
                KeyValueRef {
                    key_ref: service_version_key,
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("2.1.0".to_string())),
                    }),
                },
                KeyValueRef {
                    key_ref: host_id_key,
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("i-12345".to_string())),
                    }),
                },
                KeyValueRef {
                    key_ref: host_name_key,
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("prod-1".to_string())),
                    }),
                },
            ],
            dropped_attributes_count: 3,
            entity_refs: vec![
                EntityRef {
                    schema_url_ref: 0,
                    type_ref: service_type,
                    id_keys: vec![service_name_key],
                    description_keys: vec![service_version_key],
                },
                EntityRef {
                    schema_url_ref: host_schema,
                    type_ref: host_type,
                    id_keys: vec![host_id_key],
                    description_keys: vec![host_name_key],
                },
            ],
            schema_url_ref: schema_ref,
        })?;

        let partial = reader.try_lookup_resource_with_schema(resource_ref)?;
        assert_eq!(
            partial.schema_url,
            "https://opentelemetry.io/schemas/1.26.0"
        );
        assert_eq!(partial.resource.dropped_attributes_count, 3);
        assert_eq!(partial.resource.attributes.len(), 4);
        assert_eq!(
            partial.resource.entity_refs,
            vec![
                OtlpEntityRef {
                    schema_url: "".to_string(),
                    r#type: "service".to_string(),
                    id_keys: vec!["service.name".to_string()],
                    description_keys: vec!["service.version".to_string()],
                },
                OtlpEntityRef {
                    schema_url: "https://opentelemetry.io/schemas/1.25.0".to_string(),
                    r#type: "host".to_string(),
                    id_keys: vec!["host.id".to_string()],
                    description_keys: vec!["host.name".to_string()],
                },
            ]
        );

        // Also verify try_lookup_resource returns the same Resource including entity_refs.
        let resource_only = reader.try_lookup_resource(resource_ref)?;
        assert_eq!(resource_only, partial.resource);

        Ok(())
    }

    #[test]
    fn test_lookup_scope_with_schema_url() -> Result<(), Error> {
        let (_file, writer, reader) = create_test_dict();

        let name_ref = writer.try_write_string("io.opentelemetry.http")?;
        let version_ref = writer.try_write_string("1.4.2")?;
        let schema_url_ref = writer.try_write_string("https://opentelemetry.io/schemas/1.27.0")?;
        let attr_key = writer.try_write_string("scope.attr")?;

        let scope_ref = writer.try_write(&InstrumentationScope {
            name_ref,
            version_ref,
            attributes: vec![KeyValueRef {
                key_ref: attr_key,
                value: Some(AnyValue {
                    value: Some(Value::BoolValue(true)),
                }),
            }],
            dropped_attributes_count: 1,
            resource_ref: 999,
            schema_url_ref,
        })?;

        let partial = reader.try_lookup_scope(scope_ref)?;
        assert_eq!(partial.resource_ref, 999);
        assert_eq!(
            partial.schema_url,
            "https://opentelemetry.io/schemas/1.27.0"
        );
        assert_eq!(partial.scope.name, "io.opentelemetry.http");
        assert_eq!(partial.scope.version, "1.4.2");
        assert_eq!(partial.scope.dropped_attributes_count, 1);
        assert_eq!(
            partial.scope.attributes,
            vec![OtlpKeyValue {
                key: "scope.attr".to_string(),
                value: Some(OtlpAnyValue {
                    value: Some(OtlpValue::BoolValue(true)),
                }),
                ..Default::default()
            }]
        );

        // Scope with unset schema_url_ref (0) resolves to empty string.
        let scope_no_schema_ref = writer.try_write(&InstrumentationScope {
            name_ref,
            version_ref: 0,
            attributes: vec![],
            dropped_attributes_count: 0,
            resource_ref: 999,
            schema_url_ref: 0,
        })?;
        let partial_no_schema = reader.try_lookup_scope(scope_no_schema_ref)?;
        assert_eq!(partial_no_schema.schema_url, "");
        assert_eq!(partial_no_schema.scope.version, "");

        Ok(())
    }

    #[test]
    fn test_convert_anyvalue_all_types_nested_and_value_ref() -> Result<(), Error> {
        let (_file, writer, reader) = create_test_dict();

        let nested_key = writer.try_write_string("nested.bytes")?;
        let inner_key = writer.try_write_string("inner.int")?;

        // Write a referenced AnyValue, and another ValueRef pointing to it (2-hop indirection).
        let leaf_ref = writer.try_write(&AnyValue {
            value: Some(Value::StringValue("interned-val".to_string())),
        })?;
        let chained_ref = writer.try_write(&AnyValue {
            value: Some(Value::ValueRef(leaf_ref)),
        })?;

        let complex = AnyValue {
            value: Some(Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(Value::StringValue("hello".to_string())),
                    },
                    AnyValue {
                        value: Some(Value::BoolValue(false)),
                    },
                    AnyValue {
                        value: Some(Value::IntValue(-42)),
                    },
                    AnyValue {
                        value: Some(Value::DoubleValue(2.5)),
                    },
                    AnyValue {
                        value: Some(Value::BytesValue(vec![0xDE, 0xAD, 0xBE, 0xEF])),
                    },
                    AnyValue {
                        value: Some(Value::ValueRef(chained_ref)),
                    },
                    AnyValue {
                        value: Some(Value::ValueRef(0)),
                    },
                    AnyValue { value: None },
                    AnyValue {
                        value: Some(Value::KvlistValue(KeyValueList {
                            values: vec![
                                KeyValueRef {
                                    key_ref: nested_key,
                                    value: Some(AnyValue {
                                        value: Some(Value::BytesValue(vec![1, 2, 3])),
                                    }),
                                },
                                KeyValueRef {
                                    key_ref: inner_key,
                                    value: Some(AnyValue {
                                        value: Some(Value::IntValue(7)),
                                    }),
                                },
                            ],
                        })),
                    },
                ],
            })),
        };

        let converted = reader
            .try_convert_anyvalue(complex)?
            .expect("Expected Some(AnyValue)");
        assert_eq!(
            converted,
            OtlpAnyValue {
                value: Some(OtlpValue::ArrayValue(OtlpArrayValue {
                    values: vec![
                        OtlpAnyValue {
                            value: Some(OtlpValue::StringValue("hello".to_string())),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::BoolValue(false)),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::IntValue(-42)),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::DoubleValue(2.5)),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::BytesValue(vec![0xDE, 0xAD, 0xBE, 0xEF])),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::StringValue("interned-val".to_string())),
                        },
                        OtlpAnyValue {
                            value: Some(OtlpValue::KvlistValue(OtlpKeyValueList {
                                values: vec![
                                    OtlpKeyValue {
                                        key: "nested.bytes".to_string(),
                                        value: Some(OtlpAnyValue {
                                            value: Some(OtlpValue::BytesValue(vec![1, 2, 3])),
                                        }),
                                        ..Default::default()
                                    },
                                    OtlpKeyValue {
                                        key: "inner.int".to_string(),
                                        value: Some(OtlpAnyValue {
                                            value: Some(OtlpValue::IntValue(7)),
                                        }),
                                        ..Default::default()
                                    },
                                ],
                            })),
                        },
                    ],
                })),
            }
        );

        Ok(())
    }

    #[test]
    fn test_cyclic_value_ref_returns_error() -> Result<(), Error> {
        let file = NamedTempFile::new()?;
        let offset = 64u64;
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file.path())?;
        f.set_len(offset + 4096)?;

        // Write a self-referential ValueRef at entry_offset = offset + 128.
        let self_idx = (offset + 128) as i64;
        let self_cycle_msg = AnyValue {
            value: Some(Value::ValueRef(self_idx)),
        };
        let mut self_buf = Vec::new();
        self_cycle_msg.encode_length_delimited(&mut self_buf)?;
        f.seek(std::io::SeekFrom::Start(self_idx as u64))?;
        f.write_all(&self_buf)?;

        // Write an indirect cycle: array_idx -> ArrayValue([ValueRef(array_idx)]).
        let array_idx = (offset + 256) as i64;
        let array_cycle_msg = AnyValue {
            value: Some(Value::ArrayValue(ArrayValue {
                values: vec![AnyValue {
                    value: Some(Value::ValueRef(array_idx)),
                }],
            })),
        };
        let mut array_buf = Vec::new();
        array_cycle_msg.encode_length_delimited(&mut array_buf)?;
        f.seek(std::io::SeekFrom::Start(array_idx as u64))?;
        f.write_all(&array_buf)?;
        f.flush()?;

        let reader_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(file.path())?;
        let reader = OtlpDictionary::new(Dictionary::try_new(reader_file, offset, None)?);

        // Direct self-cycle must return MaxReferenceDepthExceeded.
        let err = reader.try_convert_anyvalue(AnyValue {
            value: Some(Value::ValueRef(self_idx)),
        });
        assert!(
            matches!(
                err,
                Err(Error::MaxReferenceDepthExceeded(MAX_VALUE_REF_DEPTH))
            ),
            "Expected MaxReferenceDepthExceeded for self-cycle, got {err:?}"
        );

        // Indirect cycle through ArrayValue must also return MaxReferenceDepthExceeded.
        let err2 = reader.try_convert_anyvalue(AnyValue {
            value: Some(Value::ValueRef(array_idx)),
        });
        assert!(
            matches!(
                err2,
                Err(Error::MaxReferenceDepthExceeded(MAX_VALUE_REF_DEPTH))
            ),
            "Expected MaxReferenceDepthExceeded for array cycle, got {err2:?}"
        );

        Ok(())
    }
}
