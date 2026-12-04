//! Implementation of key SDK features for OTLP-MMAP, including high-performance, concurrent hashing.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use otlp_mmap_core::{OtlpMmapWriter, RingBufferWriter};
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple,
};
use scc::HashIndex;

use crate::core_to_py_err;

const MAX_ANY_VALUE_DEPTH: usize = 64;

/// Helper for writing values to OTLP-MMAP that will attempt to re-use/cache dictionary items across
/// various SDK calls.
pub(crate) struct SdkWriter {
    /// Writer of values to the OTLP-MMAP file.
    writer: OtlpMmapWriter,
    /// Configured security-boundary maximum byte size for a single span ring-buffer slot.
    spans_buffer_size: usize,
    /// Optional OTLP-style maximum character length for string attribute values.
    max_attribute_value_length: Option<usize>,
    /// Number of events/items dropped because their encoded size exceeded the ring buffer's
    /// configured maximum slot size.
    dropped_oversized_events: AtomicU64,
    /// Cache of previously written keys in the dictionary.
    key_cache: HashIndex<String, i64>,
    /// Cache of previously written resources.
    resource_cache: HashIndex<ResourceCacheKey, i64>,
    /// Cache of previously written instrumentation scopes.
    scope_cache: HashIndex<InstrumentationScopeCacheKey, i64>,
    /// Cache of previously written metric definitions.
    metric_cache: HashIndex<MetricCacheKey, i64>,
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) enum HashableAnyValue {
    Empty,
    String(String),
    Bool(bool),
    Int(i64),
    Double(u64),
    Bytes(Vec<u8>),
    Array(Vec<HashableAnyValue>),
    KvList(Vec<HashableKeyValue>),
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) struct HashableKeyValue {
    pub key_ref: i64,
    pub value: Option<HashableAnyValue>,
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) struct ResourceCacheKey {
    pub attributes: Vec<HashableKeyValue>,
    pub schema_url: Option<String>,
    pub entity_refs: Vec<otlp_mmap_protocol::EntityRef>,
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) struct InstrumentationScopeCacheKey {
    pub resource_ref: i64,
    pub name: String,
    pub version: Option<String>,
    pub schema_url: Option<String>,
    pub attributes: Vec<HashableKeyValue>,
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) enum HashableAggregation {
    Gauge,
    Sum {
        temporality: i32,
        is_monotonic: bool,
    },
    Histogram {
        temporality: i32,
        buckets: Vec<u64>, // bits of f64
        no_min_max: bool,
    },
    ExpHist {
        temporality: i32,
        max_buckets: i64,
        max_scale: i64,
        zero_threshold: u64, // bits of f64
        no_min_max: bool,
    },
    Summary {
        quantiles: Vec<u64>, // bits of f64
    },
}

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) struct MetricCacheKey {
    pub scope_ref: i64,
    pub name: String,
    pub description: String,
    pub unit: String,
    pub aggregation: HashableAggregation,
    pub metadata: Vec<HashableKeyValue>,
    pub allowed_attribute_keys: Vec<i64>,
}

impl SdkWriter {
    /// Constructs a new SdkWriter with default attribute limits.
    #[allow(dead_code)]
    pub fn new(path: &Path, config: &otlp_mmap_core::OtlpMmapConfig) -> PyResult<Self> {
        Self::new_with_limits(path, config, None)
    }

    /// Constructs a new SdkWriter with an optional string attribute length limit.
    pub fn new_with_limits(
        path: &Path,
        config: &otlp_mmap_core::OtlpMmapConfig,
        max_attribute_value_length: Option<usize>,
    ) -> PyResult<Self> {
        Ok(Self {
            writer: OtlpMmapWriter::new(Path::new(path), config).map_err(core_to_py_err)?,
            spans_buffer_size: config.spans.buffer_size,
            max_attribute_value_length,
            dropped_oversized_events: AtomicU64::new(0),
            key_cache: HashIndex::new(),
            resource_cache: HashIndex::new(),
            scope_cache: HashIndex::new(),
            metric_cache: HashIndex::new(),
        })
    }

    /// Returns the number of events/items dropped for exceeding the ring buffer's max slot size.
    pub fn dropped_oversized_events(&self) -> u64 {
        self.dropped_oversized_events.load(Ordering::Relaxed)
    }

    /// Helper to record a span event into the ring buffer.
    pub fn record_span_event(
        &self,
        py: Python<'_>,
        scope_ref: i64,
        trace_id: Vec<u8>,
        span_id: Vec<u8>,
        event: otlp_mmap_protocol::span_event::Event,
    ) -> PyResult<()> {
        let s = otlp_mmap_protocol::SpanEvent {
            scope_ref,
            trace_id,
            span_id,
            event: Some(event),
        };
        spin_lock_write(py, self.writer.spans(), &s, &self.dropped_oversized_events)
    }

    /// Records a `StartSpan` event. If attributes push the message over `spans_buffer_size`,
    /// splits the attributes into follow-up `UpdateAttributes` events so the start event stays
    /// within the configured slot size security boundary.
    pub fn record_span_start(
        &self,
        py: Python<'_>,
        scope_ref: i64,
        trace_id: Vec<u8>,
        span_id: Vec<u8>,
        mut start_span: otlp_mmap_protocol::span_event::StartSpan,
    ) -> PyResult<()> {
        let probe = otlp_mmap_protocol::SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(otlp_mmap_protocol::span_event::Event::Start(
                start_span.clone(),
            )),
        };
        if encoded_delimited_len(&probe) <= self.spans_buffer_size
            || start_span.attributes.is_empty()
        {
            return spin_lock_write(
                py,
                self.writer.spans(),
                &probe,
                &self.dropped_oversized_events,
            );
        }

        let overflow_attrs = std::mem::take(&mut start_span.attributes);
        let start_only = otlp_mmap_protocol::SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(otlp_mmap_protocol::span_event::Event::Start(start_span)),
        };
        spin_lock_write(
            py,
            self.writer.spans(),
            &start_only,
            &self.dropped_oversized_events,
        )?;
        self.record_span_update_attributes(py, scope_ref, trace_id, span_id, overflow_attrs, 0)
    }

    /// Records span attributes, splitting across multiple `UpdateAttributes` events when a batch
    /// exceeds `spans_buffer_size`. Any individual attribute that alone exceeds `spans_buffer_size`
    /// is dropped (counted in `dropped_oversized_events` and `dropped_attributes_count`).
    pub fn record_span_update_attributes(
        &self,
        py: Python<'_>,
        scope_ref: i64,
        trace_id: Vec<u8>,
        span_id: Vec<u8>,
        attributes: Vec<otlp_mmap_protocol::KeyValueRef>,
        dropped_attributes_count: u32,
    ) -> PyResult<()> {
        let full = otlp_mmap_protocol::SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(otlp_mmap_protocol::span_event::Event::Attributes(
                otlp_mmap_protocol::span_event::UpdateAttributes {
                    attributes: attributes.clone(),
                    dropped_attributes_count,
                },
            )),
        };
        if encoded_delimited_len(&full) <= self.spans_buffer_size {
            return spin_lock_write(
                py,
                self.writer.spans(),
                &full,
                &self.dropped_oversized_events,
            );
        }

        let mut chunk: Vec<otlp_mmap_protocol::KeyValueRef> = Vec::new();
        let mut pending_dropped = dropped_attributes_count;

        for attr in attributes {
            chunk.push(attr);
            let candidate = otlp_mmap_protocol::SpanEvent {
                scope_ref,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(otlp_mmap_protocol::span_event::Event::Attributes(
                    otlp_mmap_protocol::span_event::UpdateAttributes {
                        attributes: chunk.clone(),
                        dropped_attributes_count: pending_dropped,
                    },
                )),
            };
            if encoded_delimited_len(&candidate) > self.spans_buffer_size {
                let last = chunk.pop().expect("just pushed");
                if !chunk.is_empty() {
                    let flush = otlp_mmap_protocol::SpanEvent {
                        scope_ref,
                        trace_id: trace_id.clone(),
                        span_id: span_id.clone(),
                        event: Some(otlp_mmap_protocol::span_event::Event::Attributes(
                            otlp_mmap_protocol::span_event::UpdateAttributes {
                                attributes: std::mem::take(&mut chunk),
                                dropped_attributes_count: pending_dropped,
                            },
                        )),
                    };
                    pending_dropped = 0;
                    spin_lock_write(
                        py,
                        self.writer.spans(),
                        &flush,
                        &self.dropped_oversized_events,
                    )?;
                }
                // Check whether `last` fits in its own event.
                let single = otlp_mmap_protocol::SpanEvent {
                    scope_ref,
                    trace_id: trace_id.clone(),
                    span_id: span_id.clone(),
                    event: Some(otlp_mmap_protocol::span_event::Event::Attributes(
                        otlp_mmap_protocol::span_event::UpdateAttributes {
                            attributes: vec![last.clone()],
                            dropped_attributes_count: pending_dropped,
                        },
                    )),
                };
                if encoded_delimited_len(&single) <= self.spans_buffer_size {
                    chunk.push(last);
                } else {
                    self.dropped_oversized_events
                        .fetch_add(1, Ordering::Relaxed);
                    pending_dropped = pending_dropped.saturating_add(1);
                }
            }
        }

        if !chunk.is_empty() || pending_dropped > 0 {
            let flush = otlp_mmap_protocol::SpanEvent {
                scope_ref,
                trace_id,
                span_id,
                event: Some(otlp_mmap_protocol::span_event::Event::Attributes(
                    otlp_mmap_protocol::span_event::UpdateAttributes {
                        attributes: chunk,
                        dropped_attributes_count: pending_dropped,
                    },
                )),
            };
            spin_lock_write(
                py,
                self.writer.spans(),
                &flush,
                &self.dropped_oversized_events,
            )?;
        }
        Ok(())
    }

    /// Records span links, splitting across multiple `AddLink` events when a batch exceeds
    /// `spans_buffer_size`. Any individual link exceeding `spans_buffer_size` is dropped.
    pub fn record_span_add_links(
        &self,
        py: Python<'_>,
        scope_ref: i64,
        trace_id: Vec<u8>,
        span_id: Vec<u8>,
        links: Vec<otlp_mmap_protocol::span_event::add_link::Link>,
    ) -> PyResult<()> {
        let full = otlp_mmap_protocol::SpanEvent {
            scope_ref,
            trace_id: trace_id.clone(),
            span_id: span_id.clone(),
            event: Some(otlp_mmap_protocol::span_event::Event::Link(
                otlp_mmap_protocol::span_event::AddLink {
                    links: links.clone(),
                },
            )),
        };
        if encoded_delimited_len(&full) <= self.spans_buffer_size {
            return spin_lock_write(
                py,
                self.writer.spans(),
                &full,
                &self.dropped_oversized_events,
            );
        }

        let mut chunk: Vec<otlp_mmap_protocol::span_event::add_link::Link> = Vec::new();
        for link in links {
            chunk.push(link);
            let candidate = otlp_mmap_protocol::SpanEvent {
                scope_ref,
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                event: Some(otlp_mmap_protocol::span_event::Event::Link(
                    otlp_mmap_protocol::span_event::AddLink {
                        links: chunk.clone(),
                    },
                )),
            };
            if encoded_delimited_len(&candidate) > self.spans_buffer_size {
                let last = chunk.pop().expect("just pushed");
                if !chunk.is_empty() {
                    let flush = otlp_mmap_protocol::SpanEvent {
                        scope_ref,
                        trace_id: trace_id.clone(),
                        span_id: span_id.clone(),
                        event: Some(otlp_mmap_protocol::span_event::Event::Link(
                            otlp_mmap_protocol::span_event::AddLink {
                                links: std::mem::take(&mut chunk),
                            },
                        )),
                    };
                    spin_lock_write(
                        py,
                        self.writer.spans(),
                        &flush,
                        &self.dropped_oversized_events,
                    )?;
                }
                let single = otlp_mmap_protocol::SpanEvent {
                    scope_ref,
                    trace_id: trace_id.clone(),
                    span_id: span_id.clone(),
                    event: Some(otlp_mmap_protocol::span_event::Event::Link(
                        otlp_mmap_protocol::span_event::AddLink {
                            links: vec![last.clone()],
                        },
                    )),
                };
                if encoded_delimited_len(&single) <= self.spans_buffer_size {
                    chunk.push(last);
                } else {
                    self.dropped_oversized_events
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        if !chunk.is_empty() {
            let flush = otlp_mmap_protocol::SpanEvent {
                scope_ref,
                trace_id,
                span_id,
                event: Some(otlp_mmap_protocol::span_event::Event::Link(
                    otlp_mmap_protocol::span_event::AddLink { links: chunk },
                )),
            };
            spin_lock_write(
                py,
                self.writer.spans(),
                &flush,
                &self.dropped_oversized_events,
            )?;
        }
        Ok(())
    }

    /// spin-lock write of measurement to our ring buffer.
    pub fn record_measurement(
        &self,
        py: Python<'_>,
        measurement: otlp_mmap_protocol::Measurement,
    ) -> PyResult<()> {
        spin_lock_write(
            py,
            self.writer.measurements(),
            &measurement,
            &self.dropped_oversized_events,
        )
    }

    /// spin-lock write of events to our ring buffer.
    pub fn record_event(&self, py: Python<'_>, event: otlp_mmap_protocol::Event) -> PyResult<()> {
        spin_lock_write(
            py,
            self.writer.events(),
            &event,
            &self.dropped_oversized_events,
        )
    }

    /// Records the string in the dictionary or returns cached previous recording.
    pub fn intern_string(&self, value: &str) -> PyResult<i64> {
        if let Some(idx) = self.key_cache.get_sync(value) {
            return Ok(*idx.get());
        }
        let idx = self
            .writer
            .dictionary()
            .try_write_string(value)
            .map_err(core_to_py_err)?;
        let _ = self.key_cache.insert_sync(value.to_owned(), idx);
        Ok(idx)
    }

    /// Interns an optional string, returning 0 if None or empty.
    pub fn intern_string_opt(&self, value: Option<&str>) -> PyResult<i64> {
        match value {
            Some(s) if !s.is_empty() => self.intern_string(s),
            _ => Ok(0),
        }
    }

    /// Converts an optional sequence of Python entity_ref dicts into protocol EntityRefs.
    fn convert_entity_refs(
        &self,
        entity_refs: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Vec<otlp_mmap_protocol::EntityRef>> {
        let Some(er_any) = entity_refs else {
            return Ok(Vec::new());
        };
        if er_any.is_none() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for item in er_any.try_iter()? {
            let item = item?;
            let d = item.cast::<PyDict>()?;
            let schema_url = match d.get_item("schema_url")? {
                Some(v) if !v.is_none() => Some(v.extract::<String>()?),
                _ => None,
            };
            let entity_type = match d.get_item("type")? {
                Some(v) if !v.is_none() => Some(v.extract::<String>()?),
                _ => None,
            };
            let id_key_strs = match d.get_item("id_keys")? {
                Some(v) if !v.is_none() => v.extract::<Vec<String>>()?,
                _ => Vec::new(),
            };
            let desc_key_strs = match d.get_item("description_keys")? {
                Some(v) if !v.is_none() => v.extract::<Vec<String>>()?,
                _ => Vec::new(),
            };

            let schema_url_ref = self.intern_string_opt(schema_url.as_deref())?;
            let type_ref = self.intern_string_opt(entity_type.as_deref())?;
            let mut id_keys = Vec::with_capacity(id_key_strs.len());
            for k in &id_key_strs {
                id_keys.push(self.intern_string(k)?);
            }
            let mut description_keys = Vec::with_capacity(desc_key_strs.len());
            for k in &desc_key_strs {
                description_keys.push(self.intern_string(k)?);
            }

            out.push(otlp_mmap_protocol::EntityRef {
                schema_url_ref,
                type_ref,
                id_keys,
                description_keys,
            });
        }
        Ok(out)
    }

    /// Records the resource in the dictionary or returns cached previous recording.
    pub fn intern_resource(
        &self,
        attributes: &Bound<'_, PyDict>,
        schema_url: Option<&str>,
        entity_refs: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        let (attributes, hashable) = self.convert_attributes_hashable(attributes)?;
        let norm_schema_url = schema_url.filter(|s| !s.is_empty());
        let entity_refs_proto = self.convert_entity_refs(entity_refs)?;
        let key = ResourceCacheKey {
            attributes: hashable,
            schema_url: norm_schema_url.map(|s| s.to_owned()),
            entity_refs: entity_refs_proto.clone(),
        };

        if let Some(idx) = self.resource_cache.get_sync(&key) {
            return Ok(*idx.get());
        }

        let schema_url_ref = self.intern_string_opt(norm_schema_url)?;
        let resource = otlp_mmap_protocol::Resource {
            attributes,
            dropped_attributes_count: 0,
            entity_refs: entity_refs_proto,
            schema_url_ref,
        };
        let result = self
            .writer
            .dictionary()
            .try_write(&resource)
            .map_err(core_to_py_err)?;
        let _ = self.resource_cache.insert_sync(key, result);
        Ok(result)
    }

    /// Records the instrumentation scope in the dictionary or returns cached previous recording.
    pub fn intern_instrumentation_scope(
        &self,
        resource_ref: i64,
        name: &str,
        version: Option<&str>,
        attributes: Option<&Bound<'_, PyDict>>,
        schema_url: Option<&str>,
    ) -> PyResult<i64> {
        let (kvs, hashable_kvs) = if let Some(a) = attributes {
            self.convert_attributes_hashable(a)?
        } else {
            (Vec::new(), Vec::new())
        };
        let norm_version = version.filter(|s| !s.is_empty());
        let norm_schema_url = schema_url.filter(|s| !s.is_empty());

        let key = InstrumentationScopeCacheKey {
            resource_ref,
            name: name.to_owned(),
            version: norm_version.map(|s| s.to_owned()),
            schema_url: norm_schema_url.map(|s| s.to_owned()),
            attributes: hashable_kvs,
        };

        if let Some(idx) = self.scope_cache.get_sync(&key) {
            return Ok(*idx.get());
        }

        let name_ref = self.intern_string_opt(Some(name))?;
        let version_ref = self.intern_string_opt(norm_version)?;
        let schema_url_ref = self.intern_string_opt(norm_schema_url)?;
        let scope = otlp_mmap_protocol::InstrumentationScope {
            name_ref,
            version_ref,
            attributes: kvs,
            dropped_attributes_count: 0,
            resource_ref,
            schema_url_ref,
        };
        let result = self
            .writer
            .dictionary()
            .try_write(&scope)
            .map_err(core_to_py_err)?;
        let _ = self.scope_cache.insert_sync(key, result);
        Ok(result)
    }

    /// Records the metric definition in the dictionary or returns cached previous recording.
    #[allow(clippy::too_many_arguments)]
    pub fn intern_metric_stream(
        &self,
        scope_ref: i64,
        name: &str,
        description: &str,
        unit: &str,
        aggregation: &Bound<'_, PyDict>,
        metadata: Option<&Bound<'_, PyDict>>,
        allowed_attribute_keys: Option<Vec<String>>,
    ) -> PyResult<i64> {
        let agg = convert_aggregation(aggregation)?;
        let h_agg = match &agg {
            otlp_mmap_protocol::metric_ref::Aggregation::Gauge(_) => HashableAggregation::Gauge,
            otlp_mmap_protocol::metric_ref::Aggregation::Sum(s) => HashableAggregation::Sum {
                temporality: s.aggregation_temporality,
                is_monotonic: s.is_monotonic,
            },
            otlp_mmap_protocol::metric_ref::Aggregation::Histogram(h) => {
                HashableAggregation::Histogram {
                    temporality: h.aggregation_temporality,
                    buckets: h.bucket_boundaries.iter().map(|f| f.to_bits()).collect(),
                    no_min_max: h.no_min_max,
                }
            }
            otlp_mmap_protocol::metric_ref::Aggregation::ExpHist(e) => {
                HashableAggregation::ExpHist {
                    temporality: e.aggregation_temporality,
                    max_buckets: e.max_buckets,
                    max_scale: e.max_scale,
                    zero_threshold: e.zero_threshold.to_bits(),
                    no_min_max: e.no_min_max,
                }
            }
            otlp_mmap_protocol::metric_ref::Aggregation::Summary(s) => {
                HashableAggregation::Summary {
                    quantiles: s.quantiles.iter().map(|f| f.to_bits()).collect(),
                }
            }
        };

        let (meta_kvs, hashable_meta) = if let Some(m) = metadata {
            self.convert_attributes_hashable(m)?
        } else {
            (Vec::new(), Vec::new())
        };

        let mut allowed_key_refs = Vec::new();
        if let Some(keys) = allowed_attribute_keys {
            allowed_key_refs.reserve(keys.len());
            for k in &keys {
                allowed_key_refs.push(self.intern_string(k)?);
            }
        }

        let key = MetricCacheKey {
            scope_ref,
            name: name.to_owned(),
            description: description.to_owned(),
            unit: unit.to_owned(),
            aggregation: h_agg,
            metadata: hashable_meta,
            allowed_attribute_keys: allowed_key_refs.clone(),
        };

        if let Some(idx) = self.metric_cache.get_sync(&key) {
            return Ok(*idx.get());
        }

        let metric = otlp_mmap_protocol::MetricRef {
            name: name.to_owned(),
            description: description.to_owned(),
            unit: unit.to_owned(),
            instrumentation_scope_ref: scope_ref,
            aggregation: Some(agg),
            metadata: meta_kvs,
            allowed_attribute_keys: allowed_key_refs,
        };
        let result = self
            .writer
            .dictionary()
            .try_write(&metric)
            .map_err(core_to_py_err)?;
        let _ = self.metric_cache.insert_sync(key, result);
        Ok(result)
    }

    /// Converts a python dictionary into OTLP-MMAP KeyValueRefs and hashable identity.
    pub fn convert_attributes_hashable(
        &self,
        dict: &Bound<'_, PyDict>,
    ) -> PyResult<(Vec<otlp_mmap_protocol::KeyValueRef>, Vec<HashableKeyValue>)> {
        self.convert_attributes_hashable_with_depth(dict, 0)
    }

    fn convert_attributes_hashable_with_depth(
        &self,
        dict: &Bound<'_, PyDict>,
        depth: usize,
    ) -> PyResult<(Vec<otlp_mmap_protocol::KeyValueRef>, Vec<HashableKeyValue>)> {
        if depth > MAX_ANY_VALUE_DEPTH {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "Maximum attribute nesting depth exceeded",
            ));
        }
        let mut attrs = Vec::with_capacity(dict.len());
        let mut hashable = Vec::with_capacity(dict.len());
        for (k, v) in dict {
            let key = k.extract::<String>()?;
            let key_ref = self.intern_string(&key)?;
            let (value, h_value) = self.convert_any_value_hashable_with_depth(&v, depth + 1)?;
            attrs.push(otlp_mmap_protocol::KeyValueRef {
                key_ref,
                value: Some(value),
            });
            hashable.push(HashableKeyValue {
                key_ref,
                value: h_value,
            });
        }
        // Sort for canonical representation
        attrs.sort_by_key(|a| a.key_ref);
        hashable.sort_by_key(|a| a.key_ref);
        Ok((attrs, hashable))
    }

    /// Converts a python dictionary into OTLP-MMAP KeyValueRefs stored inline in the event.
    /// Does not spill high-cardinality values into the dictionary.
    pub fn convert_attributes(
        &self,
        dict: &Bound<'_, PyDict>,
    ) -> PyResult<Vec<otlp_mmap_protocol::KeyValueRef>> {
        let (attrs, _) = self.convert_attributes_hashable(dict)?;
        Ok(attrs)
    }

    /// Converts a python any into an OTLP-MMAP AnyValue and hashable identity.
    fn convert_any_value_hashable(
        &self,
        v: &Bound<'_, PyAny>,
    ) -> PyResult<(otlp_mmap_protocol::AnyValue, Option<HashableAnyValue>)> {
        self.convert_any_value_hashable_with_depth(v, 0)
    }

    fn convert_any_value_hashable_with_depth(
        &self,
        v: &Bound<'_, PyAny>,
        depth: usize,
    ) -> PyResult<(otlp_mmap_protocol::AnyValue, Option<HashableAnyValue>)> {
        if depth > MAX_ANY_VALUE_DEPTH {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "Maximum AnyValue nesting depth exceeded",
            ));
        }
        if v.is_none() {
            Ok((
                otlp_mmap_protocol::AnyValue { value: None },
                Some(HashableAnyValue::Empty),
            ))
        } else if v.is_instance_of::<PyBool>() {
            // Check bool BEFORE int because in Python isinstance(True, int) is True.
            let b = v.extract::<bool>()?;
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::BoolValue(b)),
                },
                Some(HashableAnyValue::Bool(b)),
            ))
        } else if v.is_instance_of::<PyString>() {
            let mut s = v.extract::<String>()?;
            if let Some(max_len) = self.max_attribute_value_length
                && s.chars().count() > max_len
            {
                s = s.chars().take(max_len).collect();
            }
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::StringValue(s.clone())),
                },
                Some(HashableAnyValue::String(s)),
            ))
        } else if v.is_instance_of::<PyInt>() {
            if let Ok(i) = v.extract::<i64>() {
                Ok((
                    otlp_mmap_protocol::AnyValue {
                        value: Some(otlp_mmap_protocol::any_value::Value::IntValue(i)),
                    },
                    Some(HashableAnyValue::Int(i)),
                ))
            } else {
                let f = v.extract::<f64>()?;
                Ok((
                    otlp_mmap_protocol::AnyValue {
                        value: Some(otlp_mmap_protocol::any_value::Value::DoubleValue(f)),
                    },
                    Some(HashableAnyValue::Double(f.to_bits())),
                ))
            }
        } else if v.is_instance_of::<PyFloat>() {
            let f = v.extract::<f64>()?;
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::DoubleValue(f)),
                },
                Some(HashableAnyValue::Double(f.to_bits())),
            ))
        } else if let Ok(b) = v.cast::<PyBytes>() {
            let bytes = b.as_bytes().to_vec();
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::BytesValue(
                        bytes.clone(),
                    )),
                },
                Some(HashableAnyValue::Bytes(bytes)),
            ))
        } else if let Ok(ba) = v.cast::<PyByteArray>() {
            let bytes = ba.to_vec();
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::BytesValue(
                        bytes.clone(),
                    )),
                },
                Some(HashableAnyValue::Bytes(bytes)),
            ))
        } else if let Ok(d) = v.cast::<PyDict>() {
            let (kvs, hkvs) = self.convert_attributes_hashable_with_depth(d, depth + 1)?;
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::KvlistValue(
                        otlp_mmap_protocol::KeyValueList { values: kvs },
                    )),
                },
                Some(HashableAnyValue::KvList(hkvs)),
            ))
        } else if let Ok(list) = v.cast::<PyList>() {
            let mut values = Vec::with_capacity(list.len());
            let mut h_values = Vec::with_capacity(list.len());
            for item in list.iter() {
                let (av, hav) = self.convert_any_value_hashable_with_depth(&item, depth + 1)?;
                values.push(av);
                h_values.push(hav.unwrap_or(HashableAnyValue::Empty));
            }
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::ArrayValue(
                        otlp_mmap_protocol::ArrayValue { values },
                    )),
                },
                Some(HashableAnyValue::Array(h_values)),
            ))
        } else if let Ok(tuple) = v.cast::<PyTuple>() {
            let mut values = Vec::with_capacity(tuple.len());
            let mut h_values = Vec::with_capacity(tuple.len());
            for item in tuple.iter() {
                let (av, hav) = self.convert_any_value_hashable_with_depth(&item, depth + 1)?;
                values.push(av);
                h_values.push(hav.unwrap_or(HashableAnyValue::Empty));
            }
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::ArrayValue(
                        otlp_mmap_protocol::ArrayValue { values },
                    )),
                },
                Some(HashableAnyValue::Array(h_values)),
            ))
        } else if let Ok(b) = v.extract::<&[u8]>() {
            let bytes = b.to_vec();
            Ok((
                otlp_mmap_protocol::AnyValue {
                    value: Some(otlp_mmap_protocol::any_value::Value::BytesValue(
                        bytes.clone(),
                    )),
                },
                Some(HashableAnyValue::Bytes(bytes)),
            ))
        } else {
            Ok((
                otlp_mmap_protocol::AnyValue { value: None },
                Some(HashableAnyValue::Empty),
            ))
        }
    }

    /// Converts a python any into an OTLP-MMAP AnyValue stored inline in the event.
    /// Does not spill high-cardinality values into the dictionary.
    pub fn convert_any_value(
        &self,
        v: &Bound<'_, PyAny>,
    ) -> PyResult<otlp_mmap_protocol::AnyValue> {
        let (val, _) = self.convert_any_value_hashable(v)?;
        Ok(val)
    }
}

/// Helper method to convert our dictionary-based aggregation definition syntax in python to the proto.
fn convert_aggregation(
    dict: &Bound<'_, PyDict>,
) -> PyResult<otlp_mmap_protocol::metric_ref::Aggregation> {
    if dict.contains("gauge")? {
        Ok(otlp_mmap_protocol::metric_ref::Aggregation::Gauge(
            otlp_mmap_protocol::metric_ref::Gauge {},
        ))
    } else if let Some(sum_dict) = dict.get_item("sum")? {
        let d = sum_dict.cast::<PyDict>()?;
        // Safely extract fields
        let temp = if let Some(i) = d.get_item("aggregation_temporality")? {
            i.extract::<i32>()?
        } else {
            0
        };
        let mono = if let Some(i) = d.get_item("is_monotonic")? {
            i.extract::<bool>()?
        } else {
            false
        };
        Ok(otlp_mmap_protocol::metric_ref::Aggregation::Sum(
            otlp_mmap_protocol::metric_ref::Sum {
                aggregation_temporality: temp,
                is_monotonic: mono,
            },
        ))
    } else if let Some(hist_dict) = dict.get_item("histogram")? {
        let d = hist_dict.cast::<PyDict>()?;
        let temp = if let Some(i) = d.get_item("aggregation_temporality")? {
            i.extract::<i32>()?
        } else {
            0
        };
        let bounds = if let Some(i) = d.get_item("bucket_boundaries")? {
            i.extract::<Vec<f64>>()?
        } else {
            Vec::new()
        };
        let no_min_max = if let Some(i) = d.get_item("no_min_max")? {
            i.extract::<bool>()?
        } else {
            false
        };
        Ok(otlp_mmap_protocol::metric_ref::Aggregation::Histogram(
            otlp_mmap_protocol::metric_ref::Histogram {
                aggregation_temporality: temp,
                bucket_boundaries: bounds,
                no_min_max,
            },
        ))
    } else if let Some(exp_dict) = dict.get_item("exp_histogram")? {
        let d = exp_dict.cast::<PyDict>()?;
        let temp = if let Some(i) = d.get_item("aggregation_temporality")? {
            i.extract::<i32>()?
        } else {
            0
        };
        let buckets = if let Some(i) = d.get_item("max_buckets")? {
            i.extract::<i64>()?
        } else {
            0
        };
        let scale = if let Some(i) = d.get_item("max_scale")? {
            i.extract::<i64>()?
        } else {
            0
        };
        let zero_threshold = if let Some(i) = d.get_item("zero_threshold")? {
            i.extract::<f64>()?
        } else {
            0.0
        };
        let no_min_max = if let Some(i) = d.get_item("no_min_max")? {
            i.extract::<bool>()?
        } else {
            false
        };
        Ok(otlp_mmap_protocol::metric_ref::Aggregation::ExpHist(
            otlp_mmap_protocol::metric_ref::ExponentialHistogram {
                aggregation_temporality: temp,
                max_buckets: buckets,
                max_scale: scale,
                zero_threshold,
                no_min_max,
            },
        ))
    } else if let Some(sum_dict) = dict.get_item("summary")? {
        let d = sum_dict.cast::<PyDict>()?;
        let quantiles = if let Some(i) = d.get_item("quantiles")? {
            i.extract::<Vec<f64>>()?
        } else {
            Vec::new()
        };
        Ok(otlp_mmap_protocol::metric_ref::Aggregation::Summary(
            otlp_mmap_protocol::metric_ref::Summary { quantiles },
        ))
    } else {
        Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
            "Unknown aggregation type",
        ))
    }
}

fn encoded_delimited_len<T: prost::Message>(msg: &T) -> usize {
    let len = msg.encoded_len();
    prost::length_delimiter_len(len) + len
}

fn try_write_or_drop_oversized<T: prost::Message + std::fmt::Debug>(
    ring: &RingBufferWriter<T>,
    msg: &T,
    dropped_oversized_events: &AtomicU64,
) -> PyResult<bool> {
    match ring.try_write(msg) {
        Ok(written) => Ok(written),
        Err(otlp_mmap_core::Error::MessageTooLarge { .. }) => {
            // Security boundary: never spill high-cardinality events to the unbounded dictionary
            // and never wedge the ring buffer or raise into instrumented user code. Drop cleanly.
            dropped_oversized_events.fetch_add(1, Ordering::Relaxed);
            Ok(true)
        }
        Err(e) => Err(core_to_py_err(e)),
    }
}

fn spin_lock_write<T: prost::Message + std::fmt::Debug>(
    py: Python<'_>,
    ring: &RingBufferWriter<T>,
    msg: &T,
    dropped_oversized_events: &AtomicU64,
) -> PyResult<()> {
    // Fast spin
    for _ in 0..10 {
        if try_write_or_drop_oversized(ring, msg, dropped_oversized_events)? {
            return Ok(());
        } else {
            std::hint::spin_loop();
        }
    }
    // If we fail, we drop the GIL and enter a more aggressive yield
    py.detach(|| {
        for _ in 0..100 {
            if try_write_or_drop_oversized(ring, msg, dropped_oversized_events)? {
                return Ok(());
            } else {
                std::thread::yield_now();
            }
        }
        // Sleep spin, exponentially slower.
        // TODO - We probably don't need or *want* this in the hot path, we should just force-write the message as our
        // reader may be dead.
        // We copy this over just for solidarity with the mmap-collector side.
        let mut d = Duration::from_millis(1);
        loop {
            if try_write_or_drop_oversized(ring, msg, dropped_oversized_events)? {
                // println!("Read {} event on slow path", std::any::type_name::<T>());
                return Ok(());
            } else {
                std::thread::sleep(d);
            }
            if d.as_secs() < 1 {
                d *= 2;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use otlp_mmap_core::OtlpMmapConfig;
    use tempfile::NamedTempFile;

    #[test]
    fn test_caching() {
        Python::initialize();
        Python::attach(|py| {
            let temp_file = NamedTempFile::new().expect("failed to create temp file");
            let config = OtlpMmapConfig::default();
            let writer =
                SdkWriter::new(temp_file.path(), &config).expect("failed to create SdkWriter");

            // Resource caching
            let attrs1 = PyDict::new(py);
            attrs1
                .set_item("service.name", "test-service")
                .expect("failed to set service name");
            attrs1
                .set_item("service.version", "1.0.0")
                .expect("failed to set service version");

            let res1 = writer
                .intern_resource(&attrs1, None, None)
                .expect("failed to intern resource 1");
            let res2 = writer
                .intern_resource(&attrs1, None, None)
                .expect("failed to intern resource 2");
            assert_eq!(res1, res2, "Resource caching failed");

            // Resource caching distinguishes schema_url
            let res3 = writer
                .intern_resource(
                    &attrs1,
                    Some("https://opentelemetry.io/schemas/1.26.0"),
                    None,
                )
                .expect("failed to intern resource 3");
            assert_ne!(res1, res3, "Resource caching should distinguish schema_url");

            // InstrumentationScope caching
            let scope1 = writer
                .intern_instrumentation_scope(res1, "test-scope", Some("1.0"), Some(&attrs1), None)
                .expect("failed to intern scope 1");
            let scope2 = writer
                .intern_instrumentation_scope(res1, "test-scope", Some("1.0"), Some(&attrs1), None)
                .expect("failed to intern scope 2");
            assert_eq!(scope1, scope2, "Scope caching failed");

            let scope3 = writer
                .intern_instrumentation_scope(
                    res1,
                    "test-scope",
                    Some("1.0"),
                    Some(&attrs1),
                    Some("https://opentelemetry.io/schemas/1.26.0"),
                )
                .expect("failed to intern scope 3");
            assert_ne!(
                scope1, scope3,
                "Scope caching should distinguish schema_url"
            );

            // Metric caching
            let agg = PyDict::new(py);
            agg.set_item("gauge", PyDict::new(py))
                .expect("failed to set aggregation type");

            let m1 = writer
                .intern_metric_stream(scope1, "test-metric", "desc", "unit", &agg, None, None)
                .expect("failed to intern metric stream 1");
            let m2 = writer
                .intern_metric_stream(scope1, "test-metric", "desc", "unit", &agg, None, None)
                .expect("failed to intern metric stream 2");
            assert_eq!(m1, m2, "Metric caching failed");
        });
    }
}
