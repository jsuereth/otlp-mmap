use otlp_mmap_core::{OtlpMmapConfig, OtlpMmapReader};
use prost::Message as _;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyInt, PyList};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use crate::sdk::SdkWriter;

mod sdk;

#[pyclass]
struct OtlpMmapExporter {
    writer: Arc<SdkWriter>,
}

#[pymethods]
impl OtlpMmapExporter {
    fn record_string(&self, string: &str) -> PyResult<i64> {
        self.writer.intern_string(string)
    }

    #[pyo3(signature = (attributes, schema_url=None, entity_refs=None))]
    fn create_resource(
        &self,
        attributes: &Bound<'_, PyDict>,
        schema_url: Option<&str>,
        entity_refs: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        self.writer
            .intern_resource(attributes, schema_url, entity_refs)
    }

    #[pyo3(signature = (resource_ref, name, version=None, attributes=None, schema_url=None))]
    fn create_instrumentation_scope(
        &self,
        resource_ref: i64,
        name: &str,
        version: Option<&str>,
        attributes: Option<&Bound<'_, PyDict>>,
        schema_url: Option<&str>,
    ) -> PyResult<i64> {
        self.writer.intern_instrumentation_scope(
            resource_ref,
            name,
            version,
            attributes,
            schema_url,
        )
    }

    #[pyo3(signature = (scope_ref, name, description, unit, aggregation, metadata=None, allowed_attribute_keys=None))]
    #[allow(clippy::too_many_arguments)]
    fn create_metric_stream(
        &self,
        scope_ref: i64,
        name: &str,
        description: &str,
        unit: &str,
        aggregation: &Bound<'_, PyDict>,
        metadata: Option<&Bound<'_, PyDict>>,
        allowed_attribute_keys: Option<Vec<String>>,
    ) -> PyResult<i64> {
        self.writer.intern_metric_stream(
            scope_ref,
            name,
            description,
            unit,
            aggregation,
            metadata,
            allowed_attribute_keys,
        )
    }

    #[pyo3(signature = (metric_ref, attributes, time_unix_nano, value, span_context=None, flags=0, start_time_unix_nano=0))]
    #[allow(clippy::too_many_arguments)]
    fn record_measurement(
        &self,
        metric_ref: i64,
        attributes: &Bound<'_, PyDict>,
        time_unix_nano: u64,
        value: &Bound<'_, PyAny>,
        span_context: Option<&Bound<'_, PyDict>>,
        flags: u32,
        start_time_unix_nano: u64,
    ) -> PyResult<()> {
        let kvs = self.writer.convert_attributes(attributes)?;
        let ctx = if let Some(sc) = span_context {
            Some(convert_span_context(sc)?)
        } else {
            None
        };
        let val = if !value.is_instance_of::<PyBool>() && value.is_instance_of::<PyInt>() {
            if let Ok(i) = value.extract::<i64>() {
                otlp_mmap_protocol::measurement::Value::AsLong(i)
            } else {
                otlp_mmap_protocol::measurement::Value::AsDouble(value.extract::<f64>()?)
            }
        } else if let Ok(f) = value.extract::<f64>() {
            otlp_mmap_protocol::measurement::Value::AsDouble(f)
        } else {
            return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
                "Measurement value must be an int or float",
            ));
        };
        let m = otlp_mmap_protocol::Measurement {
            metric_ref,
            attributes: kvs,
            time_unix_nano,
            span_context: ctx,
            flags,
            start_time_unix_nano,
            value: Some(val),
        };
        self.writer.record_measurement(attributes.py(), m)
    }

    #[pyo3(signature = (scope_ref, span_context, event_name, time_unix_nano, severity_number, severity_text, attributes, body=None, observed_time_unix_nano=None, dropped_attributes_count=0))]
    #[allow(clippy::too_many_arguments)]
    fn record_event(
        &self,
        scope_ref: i64,
        span_context: &Bound<'_, PyAny>,
        event_name: &str,
        time_unix_nano: u64,
        severity_number: i32,
        severity_text: &str,
        attributes: &Bound<'_, PyDict>,
        body: Option<&Bound<'_, PyAny>>,
        observed_time_unix_nano: Option<u64>,
        dropped_attributes_count: u32,
    ) -> PyResult<()> {
        let kvs = self.writer.convert_attributes(attributes)?;
        let event_name_ref = if event_name.is_empty() {
            0
        } else {
            self.writer.intern_string(event_name)?
        };
        let ctx = if span_context.is_none() {
            None
        } else if let Ok(d) = span_context.cast::<PyDict>() {
            Some(convert_span_context(d)?)
        } else {
            None
        };
        let body_val = match body {
            Some(b) if !b.is_none() => Some(self.writer.convert_any_value(b)?),
            _ => None,
        };
        let e = otlp_mmap_protocol::Event {
            scope_ref,
            time_unix_nano,
            event_name_ref,
            span_context: ctx,
            attributes: kvs,
            severity_number,
            severity_text: severity_text.to_owned(),
            body: body_val,
            observed_time_unix_nano: observed_time_unix_nano.unwrap_or(0),
            dropped_attributes_count,
        };
        self.writer.record_event(attributes.py(), e)
    }

    #[pyo3(signature = (scope_ref, trace_id, span_id, parent_span_id, flags, name, kind, start_time_unix_nano, attributes, trace_state=None, dropped_attributes_count=None))]
    #[allow(clippy::too_many_arguments)]
    fn record_span_start(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        parent_span_id: &Bound<'_, PyAny>,
        flags: u32,
        name: &str,
        kind: i32,
        start_time_unix_nano: u64,
        attributes: &Bound<'_, PyDict>,
        trace_state: Option<&str>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<()> {
        let attributes = self.writer.convert_attributes(attributes)?;
        let parent_id = if parent_span_id.is_none() {
            Vec::new()
        } else if let Ok(b) = parent_span_id.extract::<&[u8]>() {
            b.to_vec()
        } else {
            Vec::new()
        };
        let start_span = otlp_mmap_protocol::span_event::StartSpan {
            trace_state: trace_state.unwrap_or("").to_string(),
            parent_span_id: parent_id,
            flags,
            name: name.to_string(),
            kind,
            start_time_unix_nano,
            attributes,
            dropped_attributes_count: dropped_attributes_count.unwrap_or(0),
        };

        self.writer.record_span_start(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            start_span,
        )
    }

    #[pyo3(signature = (scope_ref, trace_id, span_id, end_time_unix_nano, status_code=None, status_message=None, dropped_attributes_count=None, dropped_events_count=None, dropped_links_count=None))]
    #[allow(clippy::too_many_arguments)]
    fn record_span_end(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        end_time_unix_nano: u64,
        status_code: Option<i32>,
        status_message: Option<&str>,
        dropped_attributes_count: Option<u32>,
        dropped_events_count: Option<u32>,
        dropped_links_count: Option<u32>,
    ) -> PyResult<()> {
        let status = if status_code.is_some() || status_message.is_some() {
            Some(otlp_mmap_protocol::Status {
                code: status_code.unwrap_or(0),
                message: status_message.unwrap_or("").to_string(),
            })
        } else {
            None
        };
        let end_span = otlp_mmap_protocol::span_event::EndSpan {
            end_time_unix_nano,
            dropped_attributes_count: dropped_attributes_count.unwrap_or(0),
            dropped_events_count: dropped_events_count.unwrap_or(0),
            dropped_links_count: dropped_links_count.unwrap_or(0),
            status,
        };
        let event = otlp_mmap_protocol::span_event::Event::End(end_span);
        self.writer.record_span_event(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            event,
        )
    }

    fn record_span_update_name(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        name: &str,
    ) -> PyResult<()> {
        let change = otlp_mmap_protocol::span_event::ChangeSpanName {
            name: name.to_string(),
        };
        let event = otlp_mmap_protocol::span_event::Event::Name(change);
        self.writer.record_span_event(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            event,
        )
    }

    #[pyo3(signature = (scope_ref, trace_id, span_id, attributes, dropped_attributes_count=0))]
    fn record_span_set_attributes(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        attributes: &Bound<'_, PyDict>,
        dropped_attributes_count: u32,
    ) -> PyResult<()> {
        let kvs = self.writer.convert_attributes(attributes)?;
        self.writer.record_span_update_attributes(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            kvs,
            dropped_attributes_count,
        )
    }

    fn record_span_add_links(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        links: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let mut proto_links = Vec::new();
        for item in links.try_iter()? {
            let item = item?;
            let d = item.cast::<PyDict>()?;
            let link_trace_id = if let Some(v) = d.get_item("trace_id")? {
                v.extract::<&[u8]>()?.to_vec()
            } else {
                Vec::new()
            };
            let link_span_id = if let Some(v) = d.get_item("span_id")? {
                v.extract::<&[u8]>()?.to_vec()
            } else {
                Vec::new()
            };
            let trace_state = match d.get_item("trace_state")? {
                Some(v) if !v.is_none() => v.extract::<String>()?,
                _ => String::new(),
            };
            let attrs = match d.get_item("attributes")? {
                Some(v) if !v.is_none() => {
                    let ad = v.cast::<PyDict>()?;
                    self.writer.convert_attributes(ad)?
                }
                _ => Vec::new(),
            };
            let dropped_attributes_count = match d.get_item("dropped_attributes_count")? {
                Some(v) if !v.is_none() => v.extract::<u32>()?,
                _ => 0,
            };
            let flags = match d.get_item("flags")? {
                Some(v) if !v.is_none() => v.extract::<u32>()?,
                _ => 0,
            };
            proto_links.push(otlp_mmap_protocol::span_event::add_link::Link {
                trace_id: link_trace_id,
                span_id: link_span_id,
                trace_state,
                attributes: attrs,
                dropped_attributes_count,
                flags,
            });
        }
        self.writer.record_span_add_links(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            proto_links,
        )
    }

    #[pyo3(signature = (scope_ref, trace_id, span_id, name, time_unix_nano, attributes, dropped_attributes_count=0))]
    #[allow(clippy::too_many_arguments)]
    fn record_span_add_event(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        name: &str,
        time_unix_nano: u64,
        attributes: &Bound<'_, PyDict>,
        dropped_attributes_count: u32,
    ) -> PyResult<()> {
        let kvs = self.writer.convert_attributes(attributes)?;
        let add_event = otlp_mmap_protocol::span_event::AddEvent {
            time_unix_nano,
            name: name.to_string(),
            attributes: kvs,
            dropped_attributes_count,
        };
        let event = otlp_mmap_protocol::span_event::Event::AddEvent(add_event);
        self.writer.record_span_event(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            event,
        )
    }

    #[pyo3(signature = (scope_ref, trace_id, span_id, status_code, status_message=""))]
    fn record_span_set_status(
        &self,
        scope_ref: i64,
        trace_id: &Bound<'_, PyBytes>,
        span_id: &Bound<'_, PyBytes>,
        status_code: i32,
        status_message: &str,
    ) -> PyResult<()> {
        let set_status = otlp_mmap_protocol::span_event::SetStatus {
            status: Some(otlp_mmap_protocol::Status {
                code: status_code,
                message: status_message.to_string(),
            }),
        };
        let event = otlp_mmap_protocol::span_event::Event::SetStatus(set_status);
        self.writer.record_span_event(
            trace_id.py(),
            scope_ref,
            trace_id.extract()?,
            span_id.extract()?,
            event,
        )
    }

    /// Returns the number of events/items dropped because their encoded size exceeded the
    /// ring buffer's configured maximum slot size (security boundary).
    fn dropped_oversized_events(&self) -> u64 {
        self.writer.dropped_oversized_events()
    }
}

fn convert_span_context(dict: &Bound<'_, PyDict>) -> PyResult<otlp_mmap_protocol::SpanContext> {
    let trace_id = if let Some(item) = dict.get_item("trace_id")? {
        item.extract::<&[u8]>()?.to_vec()
    } else {
        Vec::new()
    };
    let span_id = if let Some(item) = dict.get_item("span_id")? {
        item.extract::<&[u8]>()?.to_vec()
    } else {
        Vec::new()
    };
    let flags = if let Some(item) = dict.get_item("flags")? {
        item.extract::<u32>()?
    } else {
        0
    };
    Ok(otlp_mmap_protocol::SpanContext {
        trace_id,
        span_id,
        flags,
    })
}

#[pyfunction]
#[pyo3(signature = (
    path,
    events_buffer_size=None,
    spans_buffer_size=None,
    measurements_buffer_size=None,
    num_buffers=None,
    max_attribute_value_length=None
))]
fn create_otlp_mmap_exporter(
    path: &str,
    events_buffer_size: Option<usize>,
    spans_buffer_size: Option<usize>,
    measurements_buffer_size: Option<usize>,
    num_buffers: Option<usize>,
    max_attribute_value_length: Option<usize>,
) -> PyResult<OtlpMmapExporter> {
    let mut config = OtlpMmapConfig::default();
    if let Some(n) = num_buffers {
        if n == 0 || !n.is_power_of_two() {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "num_buffers must be a non-zero power of two",
            ));
        }
        config.events.num_buffers = n;
        config.spans.num_buffers = n;
        config.measurements.num_buffers = n;
    }
    if let Some(sz) = events_buffer_size {
        if sz == 0 {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "events_buffer_size must be greater than 0",
            ));
        }
        config.events.buffer_size = sz;
    }
    if let Some(sz) = spans_buffer_size {
        if sz == 0 {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "spans_buffer_size must be greater than 0",
            ));
        }
        config.spans.buffer_size = sz;
    }
    if let Some(sz) = measurements_buffer_size {
        if sz == 0 {
            return Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "measurements_buffer_size must be greater than 0",
            ));
        }
        config.measurements.buffer_size = sz;
    }
    Ok(OtlpMmapExporter {
        writer: Arc::new(SdkWriter::new_with_limits(
            Path::new(path),
            &config,
            max_attribute_value_length,
        )?),
    })
}

/// Wire-compatible mirror of `opentelemetry.proto.common.v1.AnyValue` for decoding
/// OTLP values returned by `OtlpDictionary` into Python objects without adding
/// `opentelemetry-proto` as a direct crate dependency.
mod otlp_common_mirror {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct AnyValue {
        #[prost(oneof = "any_value::Value", tags = "1, 2, 3, 4, 5, 6, 7")]
        pub value: ::core::option::Option<any_value::Value>,
    }

    pub mod any_value {
        #[derive(Clone, PartialEq, ::prost::Oneof)]
        pub enum Value {
            #[prost(string, tag = "1")]
            String(::prost::alloc::string::String),
            #[prost(bool, tag = "2")]
            Bool(bool),
            #[prost(int64, tag = "3")]
            Int(i64),
            #[prost(double, tag = "4")]
            Double(f64),
            #[prost(message, tag = "5")]
            Array(super::ArrayValue),
            #[prost(message, tag = "6")]
            Kvlist(super::KeyValueList),
            #[prost(bytes, tag = "7")]
            Bytes(::prost::alloc::vec::Vec<u8>),
        }
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ArrayValue {
        #[prost(message, repeated, tag = "1")]
        pub values: ::prost::alloc::vec::Vec<AnyValue>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct KeyValueList {
        #[prost(message, repeated, tag = "1")]
        pub values: ::prost::alloc::vec::Vec<KeyValue>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct KeyValue {
        #[prost(string, tag = "1")]
        pub key: ::prost::alloc::string::String,
        #[prost(message, optional, tag = "2")]
        pub value: ::core::option::Option<AnyValue>,
    }
}

fn mirror_any_value_to_py<'a>(
    py: Python<'a>,
    value: Option<&otlp_common_mirror::AnyValue>,
) -> PyResult<Bound<'a, PyAny>> {
    use otlp_common_mirror::any_value::Value;
    let Some(av) = value else {
        return Ok(py.None().into_bound(py));
    };
    match &av.value {
        Some(Value::String(s)) => Ok(s.into_pyobject(py)?.into_any()),
        Some(Value::Bool(b)) => Ok(b.into_pyobject(py)?.to_owned().into_any()),
        Some(Value::Int(i)) => Ok(i.into_pyobject(py)?.into_any()),
        Some(Value::Double(f)) => Ok(f.into_pyobject(py)?.into_any()),
        Some(Value::Bytes(b)) => Ok(PyBytes::new(py, b).into_any()),
        Some(Value::Array(arr)) => {
            let list = PyList::empty(py);
            for item in &arr.values {
                list.append(mirror_any_value_to_py(py, Some(item))?)?;
            }
            Ok(list.into_any())
        }
        Some(Value::Kvlist(kvs)) => {
            let dict = PyDict::new(py);
            for kv in &kvs.values {
                dict.set_item(&kv.key, mirror_any_value_to_py(py, kv.value.as_ref())?)?;
            }
            Ok(dict.into_any())
        }
        None => Ok(py.None().into_bound(py)),
    }
}

fn otlp_any_value_msg_to_py<'a, T: prost::Message>(
    py: Python<'a>,
    msg: Option<&T>,
) -> PyResult<Bound<'a, PyAny>> {
    let Some(m) = msg else {
        return Ok(py.None().into_bound(py));
    };
    let bytes = m.encode_to_vec();
    let decoded = otlp_common_mirror::AnyValue::decode(bytes.as_slice())
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string()))?;
    mirror_any_value_to_py(py, Some(&decoded))
}

fn otlp_kvs_to_py_dict<'a, T: prost::Message>(
    py: Python<'a>,
    kvs: &[T],
) -> PyResult<Bound<'a, PyDict>> {
    let dict = PyDict::new(py);
    for kv in kvs {
        let bytes = kv.encode_to_vec();
        let decoded = otlp_common_mirror::KeyValue::decode(bytes.as_slice())
            .map_err(|e| PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string()))?;
        dict.set_item(
            &decoded.key,
            mirror_any_value_to_py(py, decoded.value.as_ref())?,
        )?;
    }
    Ok(dict)
}

fn span_context_to_py_dict<'a>(
    py: Python<'a>,
    sc: &otlp_mmap_protocol::SpanContext,
) -> PyResult<Bound<'a, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("trace_id", PyBytes::new(py, &sc.trace_id))?;
    dict.set_item("span_id", PyBytes::new(py, &sc.span_id))?;
    dict.set_item("flags", sc.flags)?;
    Ok(dict)
}

fn status_to_py<'a>(
    py: Python<'a>,
    status: Option<&otlp_mmap_protocol::Status>,
) -> PyResult<Bound<'a, PyAny>> {
    let Some(st) = status else {
        return Ok(py.None().into_bound(py));
    };
    let dict = PyDict::new(py);
    dict.set_item("code", st.code)?;
    dict.set_item("message", &st.message)?;
    Ok(dict.into_any())
}

/// An inefficient reader implementation used for testing Python SDK implementation only.
#[pyclass]
struct TestOtlpMmapReader {
    reader: Arc<Mutex<OtlpMmapReader>>,
}

#[pymethods]
impl TestOtlpMmapReader {
    fn read_string(&self, idx: i64) -> PyResult<String> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        reader
            .dictionary()
            .try_lookup_string(idx)
            .map_err(core_to_py_err)
    }

    fn read_resource<'a>(&self, py: Python<'a>, idx: i64) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let result = reader
            .dictionary()
            .try_lookup_resource_with_schema(idx)
            .map_err(core_to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item(
            "attributes",
            otlp_kvs_to_py_dict(py, &result.resource.attributes)?,
        )?;
        dict.set_item(
            "dropped_attributes_count",
            result.resource.dropped_attributes_count,
        )?;
        dict.set_item("schema_url", result.schema_url)?;
        let er_list = PyList::empty(py);
        for er in &result.resource.entity_refs {
            let er_dict = PyDict::new(py);
            er_dict.set_item("schema_url", &er.schema_url)?;
            er_dict.set_item("type", &er.r#type)?;
            er_dict.set_item("id_keys", &er.id_keys)?;
            er_dict.set_item("description_keys", &er.description_keys)?;
            er_list.append(er_dict)?;
        }
        dict.set_item("entity_refs", er_list)?;
        Ok(dict)
    }

    fn read_scope<'a>(&self, py: Python<'a>, idx: i64) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let result = reader
            .dictionary()
            .try_lookup_scope(idx)
            .map_err(core_to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item("resource_ref", result.resource_ref)?;
        dict.set_item("name", result.scope.name)?;
        dict.set_item("version", result.scope.version)?;
        dict.set_item("schema_url", result.schema_url)?;
        dict.set_item(
            "attributes",
            otlp_kvs_to_py_dict(py, &result.scope.attributes)?,
        )?;
        dict.set_item(
            "dropped_attributes_count",
            result.scope.dropped_attributes_count,
        )?;
        Ok(dict)
    }

    fn read_metric<'a>(&self, py: Python<'a>, idx: i64) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let result = reader
            .dictionary()
            .try_lookup_metric_stream(idx)
            .map_err(core_to_py_err)?;
        let dict = PyDict::new(py);
        dict.set_item(
            "instrumentation_scope_ref",
            result.instrumentation_scope_ref,
        )?;
        dict.set_item("name", result.name)?;
        dict.set_item("description", result.description)?;
        dict.set_item("unit", result.unit)?;

        let agg_dict = PyDict::new(py);
        if let Some(agg) = result.aggregation {
            match agg {
                otlp_mmap_protocol::metric_ref::Aggregation::Gauge(_) => {
                    agg_dict.set_item("gauge", PyDict::new(py))?;
                }
                otlp_mmap_protocol::metric_ref::Aggregation::Sum(s) => {
                    let d = PyDict::new(py);
                    d.set_item("aggregation_temporality", s.aggregation_temporality)?;
                    d.set_item("is_monotonic", s.is_monotonic)?;
                    agg_dict.set_item("sum", d)?;
                }
                otlp_mmap_protocol::metric_ref::Aggregation::Histogram(h) => {
                    let d = PyDict::new(py);
                    d.set_item("aggregation_temporality", h.aggregation_temporality)?;
                    d.set_item("bucket_boundaries", h.bucket_boundaries)?;
                    d.set_item("no_min_max", h.no_min_max)?;
                    agg_dict.set_item("histogram", d)?;
                }
                otlp_mmap_protocol::metric_ref::Aggregation::ExpHist(e) => {
                    let d = PyDict::new(py);
                    d.set_item("aggregation_temporality", e.aggregation_temporality)?;
                    d.set_item("max_buckets", e.max_buckets)?;
                    d.set_item("max_scale", e.max_scale)?;
                    d.set_item("zero_threshold", e.zero_threshold)?;
                    d.set_item("no_min_max", e.no_min_max)?;
                    agg_dict.set_item("exp_histogram", d)?;
                }
                otlp_mmap_protocol::metric_ref::Aggregation::Summary(s) => {
                    let d = PyDict::new(py);
                    d.set_item("quantiles", s.quantiles)?;
                    agg_dict.set_item("summary", d)?;
                }
            }
        }
        dict.set_item("aggregation", agg_dict)?;

        let meta_kvs = reader
            .dictionary()
            .try_lookup_attributes(result.metadata)
            .map_err(core_to_py_err)?;
        dict.set_item("metadata", otlp_kvs_to_py_dict(py, &meta_kvs)?)?;

        let mut allowed_keys = Vec::with_capacity(result.allowed_attribute_keys.len());
        for key_ref in result.allowed_attribute_keys {
            allowed_keys.push(
                reader
                    .dictionary()
                    .try_lookup_string(key_ref)
                    .map_err(core_to_py_err)?,
            );
        }
        dict.set_item("allowed_attribute_keys", allowed_keys)?;
        Ok(dict)
    }

    fn read_measurement<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let dict = PyDict::new(py);
        if let Some(result) = reader.metrics().try_read().map_err(core_to_py_err)? {
            dict.set_item("metric_ref", result.metric_ref)?;
            dict.set_item("time_unix_nano", result.time_unix_nano)?;
            dict.set_item("start_time_unix_nano", result.start_time_unix_nano)?;
            dict.set_item("flags", result.flags)?;
            match result.value {
                Some(otlp_mmap_protocol::measurement::Value::AsLong(v)) => {
                    dict.set_item("value", v)?;
                }
                Some(otlp_mmap_protocol::measurement::Value::AsDouble(v)) => {
                    dict.set_item("value", v)?;
                }
                None => {
                    dict.set_item("value", py.None())?;
                }
            }
            let attrs = reader
                .dictionary()
                .try_lookup_attributes(result.attributes)
                .map_err(core_to_py_err)?;
            dict.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
            match result.span_context {
                Some(ref sc) => dict.set_item("span_context", span_context_to_py_dict(py, sc)?)?,
                None => dict.set_item("span_context", py.None())?,
            }
        }
        Ok(dict)
    }

    fn read_span_event<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let dict = PyDict::new(py);
        if let Some(result) = reader.spans().try_read().map_err(core_to_py_err)? {
            dict.set_item("scope_ref", result.scope_ref)?;
            dict.set_item("trace_id", PyBytes::new(py, &result.trace_id))?;
            dict.set_item("span_id", PyBytes::new(py, &result.span_id))?;
            if let Some(ev) = result.event {
                match ev {
                    otlp_mmap_protocol::span_event::Event::Start(s) => {
                        dict.set_item("event_type", "start")?;
                        let d = PyDict::new(py);
                        d.set_item("trace_state", s.trace_state)?;
                        d.set_item("parent_span_id", PyBytes::new(py, &s.parent_span_id))?;
                        d.set_item("flags", s.flags)?;
                        d.set_item("name", s.name)?;
                        d.set_item("kind", s.kind)?;
                        d.set_item("start_time_unix_nano", s.start_time_unix_nano)?;
                        let attrs = reader
                            .dictionary()
                            .try_lookup_attributes(s.attributes)
                            .map_err(core_to_py_err)?;
                        d.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
                        d.set_item("dropped_attributes_count", s.dropped_attributes_count)?;
                        dict.set_item("start", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::End(e) => {
                        dict.set_item("event_type", "end")?;
                        let d = PyDict::new(py);
                        d.set_item("end_time_unix_nano", e.end_time_unix_nano)?;
                        d.set_item("dropped_attributes_count", e.dropped_attributes_count)?;
                        d.set_item("dropped_events_count", e.dropped_events_count)?;
                        d.set_item("dropped_links_count", e.dropped_links_count)?;
                        d.set_item("status", status_to_py(py, e.status.as_ref())?)?;
                        dict.set_item("end", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::Name(n) => {
                        dict.set_item("event_type", "name")?;
                        let d = PyDict::new(py);
                        d.set_item("name", n.name)?;
                        dict.set_item("name", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::Attributes(a) => {
                        dict.set_item("event_type", "attributes")?;
                        let d = PyDict::new(py);
                        let attrs = reader
                            .dictionary()
                            .try_lookup_attributes(a.attributes)
                            .map_err(core_to_py_err)?;
                        d.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
                        d.set_item("dropped_attributes_count", a.dropped_attributes_count)?;
                        dict.set_item("attributes", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::Link(l) => {
                        dict.set_item("event_type", "link")?;
                        let d = PyDict::new(py);
                        let link_list = PyList::empty(py);
                        for link in l.links {
                            let ld = PyDict::new(py);
                            ld.set_item("trace_id", PyBytes::new(py, &link.trace_id))?;
                            ld.set_item("span_id", PyBytes::new(py, &link.span_id))?;
                            ld.set_item("trace_state", link.trace_state)?;
                            let attrs = reader
                                .dictionary()
                                .try_lookup_attributes(link.attributes)
                                .map_err(core_to_py_err)?;
                            ld.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
                            ld.set_item("dropped_attributes_count", link.dropped_attributes_count)?;
                            ld.set_item("flags", link.flags)?;
                            link_list.append(ld)?;
                        }
                        d.set_item("links", link_list)?;
                        dict.set_item("link", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::SetStatus(s) => {
                        dict.set_item("event_type", "set_status")?;
                        let d = PyDict::new(py);
                        d.set_item("status", status_to_py(py, s.status.as_ref())?)?;
                        dict.set_item("set_status", d)?;
                    }
                    otlp_mmap_protocol::span_event::Event::AddEvent(ev) => {
                        dict.set_item("event_type", "add_event")?;
                        let d = PyDict::new(py);
                        d.set_item("time_unix_nano", ev.time_unix_nano)?;
                        d.set_item("name", ev.name)?;
                        let attrs = reader
                            .dictionary()
                            .try_lookup_attributes(ev.attributes)
                            .map_err(core_to_py_err)?;
                        d.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
                        d.set_item("dropped_attributes_count", ev.dropped_attributes_count)?;
                        dict.set_item("add_event", d)?;
                    }
                }
            }
        }
        Ok(dict)
    }

    fn read_event<'a>(&self, py: Python<'a>) -> PyResult<Bound<'a, PyDict>> {
        let reader = self.reader.lock().map_err(poison_to_py_err)?;
        let dict = PyDict::new(py);
        if let Some(result) = reader.events().try_read().map_err(core_to_py_err)? {
            dict.set_item("scope_ref", result.scope_ref)?;
            dict.set_item("time_unix_nano", result.time_unix_nano)?;
            dict.set_item("observed_time_unix_nano", result.observed_time_unix_nano)?;
            dict.set_item("severity_number", result.severity_number)?;
            dict.set_item("severity_text", result.severity_text)?;
            let event_name = reader
                .dictionary()
                .try_lookup_string(result.event_name_ref)
                .map_err(core_to_py_err)?;
            dict.set_item("event_name", event_name)?;
            let body = match result.body {
                Some(b) => {
                    let converted = reader
                        .dictionary()
                        .try_convert_anyvalue(b)
                        .map_err(core_to_py_err)?;
                    otlp_any_value_msg_to_py(py, converted.as_ref())?
                }
                None => py.None().into_bound(py),
            };
            dict.set_item("body", body)?;
            let attrs = reader
                .dictionary()
                .try_lookup_attributes(result.attributes)
                .map_err(core_to_py_err)?;
            dict.set_item("attributes", otlp_kvs_to_py_dict(py, &attrs)?)?;
            dict.set_item("dropped_attributes_count", result.dropped_attributes_count)?;
            match result.span_context {
                Some(ref sc) => dict.set_item("span_context", span_context_to_py_dict(py, sc)?)?,
                None => dict.set_item("span_context", py.None())?,
            }
        }
        Ok(dict)
    }
}

#[pyfunction]
fn create_test_otlp_mmap_reader(path: &str) -> PyResult<TestOtlpMmapReader> {
    Ok(TestOtlpMmapReader {
        reader: Arc::new(Mutex::new(
            OtlpMmapReader::new(Path::new(path)).map_err(core_to_py_err)?,
        )),
    })
}

#[pymodule]
mod otlp_mmap_internal {
    #[pymodule_export]
    use super::OtlpMmapExporter;
    #[pymodule_export]
    use super::TestOtlpMmapReader;
    #[pymodule_export]
    use super::create_otlp_mmap_exporter;
    #[pymodule_export]
    use super::create_test_otlp_mmap_reader;
}

/// Conversion from core errors to py errors.
pub(crate) fn core_to_py_err(e: otlp_mmap_core::Error) -> PyErr {
    PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
}

pub(crate) fn poison_to_py_err<T>(e: PoisonError<T>) -> PyErr {
    PyErr::new::<pyo3::exceptions::PyIOError, _>(e.to_string())
}
