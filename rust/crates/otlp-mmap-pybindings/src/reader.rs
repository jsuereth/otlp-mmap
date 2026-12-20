use crate::convert::{
    any_view_to_owned_resolved, core_err_to_py, dict_err_to_py, owned_any_to_py,
    owned_attrs_to_py_dict, proto_err_to_py,
};
use otlp_mmap_core::codec01::{
    MetricValue, SpanEventBodyView, decode_log_event, decode_measurement, decode_span_event,
};
use otlp_mmap_core::codec02::{decode_logs_batch, decode_metrics_batch, decode_traces_batch};
use otlp_mmap_core::dict::DictionaryReader;
use otlp_mmap_core::dict_codec::{AggregationConfig, Temporality};
use otlp_mmap_core::error::CoreError;
use otlp_mmap_core::file::MmapReader;
use otlp_mmap_core::layout::{CodecId, SignalKind};
use otlp_mmap_core::tlv::{OwnedAnyValue, OwnedTlvAttr, SpanContext};
use parking_lot::Mutex;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use std::path::Path;
use std::sync::Arc;

struct DecodedMeasurement {
    codec_id: u8,
    metric_ref: u32,
    time_unix_nano: u64,
    value: MetricValue,
    no_recorded_value: bool,
    attr_set_ref: Option<u32>,
    span_context: Option<SpanContext>,
    attrs: Vec<OwnedTlvAttr>,
}

struct DecodedLink {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    flags: u32,
    dropped_attributes_count: u32,
    trace_state: String,
    attrs: Vec<OwnedTlvAttr>,
}

struct DecodedSpanEvent {
    codec_id: u8,
    event_kind: u8,
    scope_ref: u32,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    timestamp_ns: u64,
    span_kind: Option<u8>,
    flags: Option<u32>,
    parent_span_id: Option<[u8; 8]>,
    trace_state: Option<String>,
    name: Option<String>,
    status_code: Option<u8>,
    status_message: Option<String>,
    dropped_attributes_count: u32,
    dropped_events_count: u32,
    dropped_links_count: u32,
    attrs: Vec<OwnedTlvAttr>,
    links: Vec<DecodedLink>,
}

struct DecodedLogEvent {
    codec_id: u8,
    scope_ref: u32,
    time_unix_nano: u64,
    observed_time_unix_nano: Option<u64>,
    severity_number: u8,
    severity_text: Option<String>,
    event_name_ref: Option<u32>,
    dropped_attributes_count: u32,
    span_context: Option<SpanContext>,
    body: Option<OwnedAnyValue>,
    attrs: Vec<OwnedTlvAttr>,
}

struct DrainedData {
    metrics: Vec<DecodedMeasurement>,
    spans: Vec<DecodedSpanEvent>,
    logs: Vec<DecodedLogEvent>,
    raw_frames: Vec<(u8, u8, Vec<u8>)>,
}

fn span_ctx_to_py<'py>(py: Python<'py>, ctx: SpanContext) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new(py);
    d.set_item("trace_id", u128::from_be_bytes(ctx.trace_id))?;
    d.set_item("trace_id_bytes", PyBytes::new(py, &ctx.trace_id))?;
    d.set_item("span_id", u64::from_be_bytes(ctx.span_id))?;
    d.set_item("span_id_bytes", PyBytes::new(py, &ctx.span_id))?;
    d.set_item("flags", ctx.flags)?;
    Ok(d)
}

fn temporality_str(t: Temporality) -> &'static str {
    match t {
        Temporality::Unspecified => "unspecified",
        Temporality::Delta => "delta",
        Temporality::Cumulative => "cumulative",
    }
}

/// Test & conformance reader wrapping `otlp_mmap_core::MmapReader`.
///
/// Allows Python pytest suites to verify full binary readback, Dictionary v2 entries,
/// Codec `0x01` & `0x02` decoding, drop counters, and raw conformance bytes.
#[pyclass]
pub struct TestReader {
    reader: Arc<Mutex<MmapReader>>,
}

#[cfg(unix)]
fn validate_regular_file_nofollow(path: &Path) -> std::io::Result<()> {
    use std::fs::OpenOptions;
    use std::os::unix::fs::OpenOptionsExt;

    // Platform-specific O_NOFOLLOW | O_NONBLOCK constants so we do not alter Cargo.lock.
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "powerpc",
            target_arch = "powerpc64"
        )
    ))]
    const OPEN_FLAGS: i32 = 0o100000 | 0o4000; // O_NOFOLLOW | O_NONBLOCK

    #[cfg(all(
        target_os = "linux",
        not(any(
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "powerpc",
            target_arch = "powerpc64",
            target_arch = "mips",
            target_arch = "mips64",
            target_arch = "sparc",
            target_arch = "sparc64"
        ))
    ))]
    const OPEN_FLAGS: i32 = 0o400000 | 0o4000; // O_NOFOLLOW | O_NONBLOCK

    #[cfg(all(target_os = "linux", any(target_arch = "mips", target_arch = "mips64")))]
    const OPEN_FLAGS: i32 = 0x20000 | 0x80; // O_NOFOLLOW | O_NONBLOCK

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "sparc", target_arch = "sparc64")
    ))]
    const OPEN_FLAGS: i32 = 0x20000 | 0x4000; // O_NOFOLLOW | O_NONBLOCK

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    const OPEN_FLAGS: i32 = 0x0100 | 0x0004; // O_NOFOLLOW | O_NONBLOCK

    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    const OPEN_FLAGS: i32 = 0;

    let file = OpenOptions::new()
        .read(true)
        .custom_flags(OPEN_FLAGS)
        .open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must refer to a regular file",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_regular_file_nofollow(path: &Path) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must refer to a regular file (symlinks rejected)",
        ));
    }
    Ok(())
}

#[pymethods]
impl TestReader {
    #[new]
    fn open(py: Python<'_>, path: &str) -> PyResult<Self> {
        let path_owned = path.to_owned();
        let reader = py
            .detach(move || -> Result<MmapReader, CoreError> {
                validate_regular_file_nofollow(Path::new(&path_owned))?;
                MmapReader::open(&path_owned)
            })
            .map_err(core_err_to_py)?;
        Ok(Self {
            reader: Arc::new(Mutex::new(reader)),
        })
    }

    /// Returns the decoded 256-byte File Header fields.
    fn header<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let h = self.reader.lock().header().clone();
        let d = PyDict::new(py);
        d.set_item("magic", PyBytes::new(py, &h.magic))?;
        d.set_item("version", h.version)?;
        d.set_item("feature_flags", h.feature_flags)?;
        d.set_item("start_time_unix_nano", h.start_time_unix_nano)?;
        d.set_item("lane_dir_offset", h.lane_dir_offset)?;
        d.set_item("dict_offset", h.dict_offset)?;
        d.set_item("max_dict_bytes", h.max_dict_bytes)?;
        d.set_item("file_generation", h.file_generation)?;
        d.set_item("producer_pid", h.producer_pid)?;
        d.set_item("producer_state", h.producer_state)?;
        Ok(d)
    }

    /// Returns all 3 `LaneDescriptor` entries.
    fn lanes<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let lanes = self.reader.lock().lanes().clone();
        let list = PyList::empty(py);
        for l in &lanes {
            let d = PyDict::new(py);
            d.set_item("signal_kind", l.signal_kind)?;
            d.set_item("num_spsc_shards", l.num_spsc_shards)?;
            d.set_item("spsc_base_offset", l.spsc_base_offset)?;
            d.set_item("spsc_shard_capacity", l.spsc_shard_capacity)?;
            d.set_item("mpsc_offset", l.mpsc_offset)?;
            d.set_item("mpsc_capacity", l.mpsc_capacity)?;
            d.set_item("max_frame_size", l.max_frame_size)?;
            d.set_item("default_codec", l.default_codec)?;
            d.set_item("claimed_spsc_mask", l.claimed_spsc_mask)?;
            d.set_item("lane_dropped_frames", l.lane_dropped_frames)?;
            list.append(d)?;
        }
        Ok(list)
    }

    /// Returns live drop & lifecycle stats from shared memory.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.reader.lock().stats();
        let d = PyDict::new(py);
        d.set_item("producer_state", s.producer_state)?;
        d.set_item("producer_pid", s.producer_pid)?;
        d.set_item("collector_pid", s.collector_pid)?;
        d.set_item("dropped_frames", s.dropped_frames)?;
        d.set_item("dropped_bytes", s.dropped_bytes)?;
        d.set_item("lane_dropped_frames", s.lane_dropped_frames.to_vec())?;
        Ok(d)
    }

    fn is_producer_dead_or_closed(&self, py: Python<'_>) -> bool {
        let reader = Arc::clone(&self.reader);
        py.detach(move || reader.lock().is_producer_dead_or_closed())
    }

    fn dict_get_string(&self, py: Python<'_>, dict_ref: u32) -> PyResult<String> {
        let dict = Arc::clone(self.reader.lock().dict());
        let s = py
            .detach(move || dict.get_string(dict_ref))
            .map_err(dict_err_to_py)?;
        Ok(s.as_str().to_owned())
    }

    fn dict_get_resource<'py>(
        &self,
        py: Python<'py>,
        dict_ref: u32,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = Arc::clone(self.reader.lock().dict());
        let entry = py
            .detach({
                let dict = Arc::clone(&dict);
                move || dict.get_resource(dict_ref)
            })
            .map_err(dict_err_to_py)?;
        let d = PyDict::new(py);
        let schema_url = dict
            .get_string(entry.schema_url_ref)
            .map_err(dict_err_to_py)?;
        d.set_item("schema_url", schema_url.as_str())?;
        d.set_item("dropped_attributes_count", entry.dropped_attributes_count)?;
        d.set_item(
            "attributes",
            owned_attrs_to_py_dict(py, &entry.attributes, &dict)?,
        )?;
        Ok(d)
    }

    fn dict_get_scope<'py>(&self, py: Python<'py>, dict_ref: u32) -> PyResult<Bound<'py, PyDict>> {
        let dict = Arc::clone(self.reader.lock().dict());
        let entry = py
            .detach({
                let dict = Arc::clone(&dict);
                move || dict.get_scope(dict_ref)
            })
            .map_err(dict_err_to_py)?;
        let d = PyDict::new(py);
        d.set_item("resource_ref", entry.resource_ref)?;
        d.set_item(
            "name",
            dict.get_string(entry.name_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item(
            "version",
            dict.get_string(entry.version_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item(
            "schema_url",
            dict.get_string(entry.schema_url_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item(
            "attributes",
            owned_attrs_to_py_dict(py, &entry.attributes, &dict)?,
        )?;
        Ok(d)
    }

    fn dict_get_metric_ref<'py>(
        &self,
        py: Python<'py>,
        dict_ref: u32,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = Arc::clone(self.reader.lock().dict());
        let entry = py
            .detach({
                let dict = Arc::clone(&dict);
                move || dict.get_metric_ref(dict_ref)
            })
            .map_err(dict_err_to_py)?;
        let d = PyDict::new(py);
        d.set_item("scope_ref", entry.scope_ref)?;
        d.set_item(
            "name",
            dict.get_string(entry.name_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item(
            "description",
            dict.get_string(entry.description_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item(
            "unit",
            dict.get_string(entry.unit_ref)
                .map_err(dict_err_to_py)?
                .as_str(),
        )?;
        d.set_item("start_time_unix_nano", entry.start_time_unix_nano)?;
        d.set_item("temporality", temporality_str(entry.temporality))?;
        d.set_item("is_async", entry.is_async)?;
        match &entry.aggregation {
            AggregationConfig::Gauge => {
                d.set_item("agg_kind", "gauge")?;
            }
            AggregationConfig::Sum { is_monotonic } => {
                d.set_item("agg_kind", "sum")?;
                d.set_item("is_monotonic", *is_monotonic)?;
            }
            AggregationConfig::ExplicitHistogram {
                no_min_max,
                boundaries,
            } => {
                d.set_item("agg_kind", "explicit_histogram")?;
                d.set_item("no_min_max", *no_min_max)?;
                d.set_item("boundaries", boundaries.clone())?;
            }
            AggregationConfig::ExponentialHistogram {
                no_min_max,
                max_buckets,
                max_scale,
                zero_threshold,
            } => {
                d.set_item("agg_kind", "exponential_histogram")?;
                d.set_item("no_min_max", *no_min_max)?;
                d.set_item("max_buckets", *max_buckets)?;
                d.set_item("max_scale", *max_scale)?;
                d.set_item("zero_threshold", *zero_threshold)?;
            }
            AggregationConfig::Summary { quantiles } => {
                d.set_item("agg_kind", "summary")?;
                d.set_item("quantiles", quantiles.clone())?;
            }
        }
        let mut allowed_keys = Vec::with_capacity(entry.allowed_attr_key_refs.len());
        for &kr in &entry.allowed_attr_key_refs {
            allowed_keys.push(
                dict.get_string(kr)
                    .map_err(dict_err_to_py)?
                    .as_str()
                    .to_owned(),
            );
        }
        d.set_item("allowed_attr_keys", allowed_keys)?;
        d.set_item(
            "metadata_attrs",
            owned_attrs_to_py_dict(py, &entry.metadata_attrs, &dict)?,
        )?;
        Ok(d)
    }

    fn dict_get_attribute_set<'py>(
        &self,
        py: Python<'py>,
        dict_ref: u32,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = Arc::clone(self.reader.lock().dict());
        let entry = py
            .detach({
                let dict = Arc::clone(&dict);
                move || dict.get_attribute_set(dict_ref)
            })
            .map_err(dict_err_to_py)?;
        owned_attrs_to_py_dict(py, &entry.attributes, &dict)
    }

    /// Drains all 3 signal lanes and decodes all Codec `0x01` and Codec `0x02` frames.
    #[pyo3(signature = (max_frames_per_lane=10000, batch_bytes=1048576))]
    fn drain_all<'py>(
        &self,
        py: Python<'py>,
        max_frames_per_lane: usize,
        batch_bytes: usize,
    ) -> PyResult<Bound<'py, PyDict>> {
        let reader_arc = Arc::clone(&self.reader);
        let (drained, dict) = py
            .detach(move || {
                let mut reader = reader_arc.lock();
                let dict = Arc::clone(reader.dict());
                let mut data = DrainedData {
                    metrics: Vec::new(),
                    spans: Vec::new(),
                    logs: Vec::new(),
                    raw_frames: Vec::new(),
                };
                let mut decode_err: Option<otlp_mmap_core::error::ProtocolError> = None;

                reader.drain_all_lanes(
                    max_frames_per_lane,
                    batch_bytes,
                    |codec, sig, payload| {
                        data.raw_frames
                            .push((codec as u8, sig as u8, payload.to_vec()));
                        if decode_err.is_some() {
                            return;
                        }
                        if let Err(e) = decode_frame_into(&mut data, codec, sig, payload) {
                            decode_err = Some(e);
                        }
                    },
                )?;

                if let Some(e) = decode_err {
                    return Err(e);
                }
                Ok((data, dict))
            })
            .map_err(proto_err_to_py)?;

        build_drained_py_dict(py, &drained, &dict)
    }

    /// Drains raw `(codec_id, signal_kind, payload_bytes)` tuples across all 3 lanes.
    #[pyo3(signature = (max_frames_per_lane=10000, batch_bytes=1048576))]
    fn drain_raw<'py>(
        &self,
        py: Python<'py>,
        max_frames_per_lane: usize,
        batch_bytes: usize,
    ) -> PyResult<Bound<'py, PyList>> {
        let reader_arc = Arc::clone(&self.reader);
        let frames = py
            .detach(move || {
                let mut reader = reader_arc.lock();
                let mut out = Vec::new();
                reader.drain_all_lanes(
                    max_frames_per_lane,
                    batch_bytes,
                    |codec, sig, payload| {
                        out.push((codec as u8, sig as u8, payload.to_vec()));
                    },
                )?;
                Ok::<_, otlp_mmap_core::error::ProtocolError>(out)
            })
            .map_err(proto_err_to_py)?;

        let list = PyList::empty(py);
        for (codec, sig, payload) in frames {
            let tup = PyTuple::new(
                py,
                [
                    codec.into_pyobject(py)?.into_any(),
                    sig.into_pyobject(py)?.into_any(),
                    PyBytes::new(py, &payload).into_any(),
                ],
            )?;
            list.append(tup)?;
        }
        Ok(list)
    }
}

fn decode_frame_into(
    out: &mut DrainedData,
    codec: CodecId,
    signal: SignalKind,
    payload: &[u8],
) -> Result<(), otlp_mmap_core::error::ProtocolError> {
    match (signal, codec) {
        (SignalKind::Metrics, CodecId::CompactBinary) => {
            let m = decode_measurement(payload)?;
            let mut attrs = Vec::new();
            for attr in m.attrs() {
                let a = attr?;
                attrs.push(OwnedTlvAttr {
                    key_ref: a.key_ref,
                    value: any_view_to_owned_resolved(&a.value)?,
                });
            }
            out.metrics.push(DecodedMeasurement {
                codec_id: codec as u8,
                metric_ref: m.metric_ref,
                time_unix_nano: m.time_unix_nano,
                value: m.value,
                no_recorded_value: m.no_recorded_value,
                attr_set_ref: m.attr_set_ref,
                span_context: m.span_context,
                attrs,
            });
        }
        (SignalKind::Metrics, CodecId::ColumnarSoa) => {
            let batch = decode_metrics_batch(payload)?;
            let exemplars: Vec<_> = (0..batch.exemplar_count())
                .filter_map(|i| batch.exemplar(i))
                .collect();
            for row in 0..batch.row_count() {
                let mut attrs = Vec::new();
                for attr in batch.csr.row_attrs(row) {
                    let a = attr?;
                    attrs.push(OwnedTlvAttr {
                        key_ref: a.key_ref,
                        value: any_view_to_owned_resolved(&a.value)?,
                    });
                }
                let span_context = exemplars
                    .iter()
                    .find(|ex| ex.row_idx as usize == row)
                    .map(|ex| ex.span_context);
                let no_recorded_value = (batch.row_flags(row) & 0x04) != 0;
                out.metrics.push(DecodedMeasurement {
                    codec_id: codec as u8,
                    metric_ref: batch.metric_ref(row),
                    time_unix_nano: batch.timestamp_ns(row),
                    value: batch.value(row),
                    no_recorded_value,
                    attr_set_ref: batch.attr_set_ref(row),
                    span_context,
                    attrs,
                });
            }
        }
        (SignalKind::Traces, CodecId::CompactBinary) => {
            let ev = decode_span_event(payload)?;
            let event_kind = match ev.body {
                SpanEventBodyView::StartSpan { .. } => 1,
                SpanEventBodyView::EndSpan { .. } => 2,
                SpanEventBodyView::ChangeSpanName { .. } => 3,
                SpanEventBodyView::UpdateAttributes { .. } => 4,
                SpanEventBodyView::AddLink { .. } => 5,
                SpanEventBodyView::SetStatus { .. } => 6,
                SpanEventBodyView::AddEvent { .. } => 7,
            };
            let mut decoded = DecodedSpanEvent {
                codec_id: codec as u8,
                event_kind,
                scope_ref: ev.scope_ref,
                trace_id: ev.trace_id,
                span_id: ev.span_id,
                timestamp_ns: ev.timestamp_ns,
                span_kind: None,
                flags: None,
                parent_span_id: None,
                trace_state: None,
                name: None,
                status_code: None,
                status_message: None,
                dropped_attributes_count: 0,
                dropped_events_count: 0,
                dropped_links_count: 0,
                attrs: Vec::new(),
                links: Vec::new(),
            };
            if let Some(iter) = ev.body.attrs() {
                for attr in iter {
                    let a = attr?;
                    decoded.attrs.push(OwnedTlvAttr {
                        key_ref: a.key_ref,
                        value: any_view_to_owned_resolved(&a.value)?,
                    });
                }
            }
            match ev.body {
                SpanEventBodyView::StartSpan {
                    span_kind,
                    flags,
                    parent_span_id,
                    dropped_attributes_count,
                    name,
                    trace_state,
                    ..
                } => {
                    decoded.span_kind = Some(span_kind);
                    decoded.flags = Some(flags);
                    decoded.parent_span_id = parent_span_id;
                    decoded.dropped_attributes_count = dropped_attributes_count;
                    decoded.name = Some(name.to_owned());
                    decoded.trace_state = trace_state.map(str::to_owned);
                }
                SpanEventBodyView::EndSpan {
                    status_code,
                    dropped_attributes_count,
                    dropped_events_count,
                    dropped_links_count,
                    status_message,
                } => {
                    decoded.status_code = Some(status_code);
                    decoded.dropped_attributes_count = dropped_attributes_count;
                    decoded.dropped_events_count = dropped_events_count;
                    decoded.dropped_links_count = dropped_links_count;
                    decoded.status_message = status_message.map(str::to_owned);
                }
                SpanEventBodyView::ChangeSpanName { name } => {
                    decoded.name = Some(name.to_owned());
                }
                SpanEventBodyView::UpdateAttributes {
                    dropped_attributes_count,
                    ..
                } => {
                    decoded.dropped_attributes_count = dropped_attributes_count;
                }
                SpanEventBodyView::AddLink { .. } => {
                    if let Some(iter) = ev.body.links() {
                        for lr in iter {
                            let l = lr?;
                            let mut lattrs = Vec::new();
                            for attr in l.attrs() {
                                let a = attr?;
                                lattrs.push(OwnedTlvAttr {
                                    key_ref: a.key_ref,
                                    value: any_view_to_owned_resolved(&a.value)?,
                                });
                            }
                            decoded.links.push(DecodedLink {
                                trace_id: l.trace_id,
                                span_id: l.span_id,
                                flags: l.flags,
                                dropped_attributes_count: l.dropped_attributes_count,
                                trace_state: l.trace_state.to_owned(),
                                attrs: lattrs,
                            });
                        }
                    }
                }
                SpanEventBodyView::SetStatus {
                    status_code,
                    status_message,
                } => {
                    decoded.status_code = Some(status_code);
                    decoded.status_message = status_message.map(str::to_owned);
                }
                SpanEventBodyView::AddEvent {
                    dropped_attributes_count,
                    name,
                    ..
                } => {
                    decoded.dropped_attributes_count = dropped_attributes_count;
                    decoded.name = Some(name.to_owned());
                }
            }
            out.spans.push(decoded);
        }
        (SignalKind::Traces, CodecId::ColumnarSoa) => {
            let batch = decode_traces_batch(payload)?;
            for row in 0..batch.row_count() {
                let mut attrs = Vec::new();
                for attr in batch.csr.row_attrs(row) {
                    let a = attr?;
                    attrs.push(OwnedTlvAttr {
                        key_ref: a.key_ref,
                        value: any_view_to_owned_resolved(&a.value)?,
                    });
                }
                let name_str = batch.name(row);
                out.spans.push(DecodedSpanEvent {
                    codec_id: codec as u8,
                    event_kind: batch.event_kind(row)? as u8,
                    scope_ref: batch.scope_ref(row),
                    trace_id: batch.trace_id(row),
                    span_id: batch.span_id(row),
                    timestamp_ns: batch.timestamp_ns(row),
                    span_kind: None,
                    flags: Some(batch.span_flags(row)),
                    parent_span_id: None,
                    trace_state: None,
                    name: if name_str.is_empty() {
                        None
                    } else {
                        Some(name_str.to_owned())
                    },
                    status_code: None,
                    status_message: None,
                    dropped_attributes_count: 0,
                    dropped_events_count: 0,
                    dropped_links_count: 0,
                    attrs,
                    links: Vec::new(),
                });
            }
        }
        (SignalKind::Logs, CodecId::CompactBinary) => {
            let log = decode_log_event(payload)?;
            let mut attrs = Vec::new();
            for attr in log.attrs() {
                let a = attr?;
                attrs.push(OwnedTlvAttr {
                    key_ref: a.key_ref,
                    value: any_view_to_owned_resolved(&a.value)?,
                });
            }
            let body = match log.body.as_ref() {
                Some(b) => Some(any_view_to_owned_resolved(b)?),
                None => None,
            };
            out.logs.push(DecodedLogEvent {
                codec_id: codec as u8,
                scope_ref: log.scope_ref,
                time_unix_nano: log.time_unix_nano,
                observed_time_unix_nano: log.observed_time_unix_nano,
                severity_number: log.severity_number,
                severity_text: log.severity_text.map(str::to_owned),
                event_name_ref: log.event_name_ref,
                dropped_attributes_count: log.dropped_attributes_count,
                span_context: log.span_context,
                body,
                attrs,
            });
        }
        (SignalKind::Logs, CodecId::ColumnarSoa) => {
            let batch = decode_logs_batch(payload)?;
            for row in 0..batch.row_count() {
                let mut attrs = Vec::new();
                for attr in batch.csr.row_attrs(row) {
                    let a = attr?;
                    attrs.push(OwnedTlvAttr {
                        key_ref: a.key_ref,
                        value: any_view_to_owned_resolved(&a.value)?,
                    });
                }
                let body = Some(any_view_to_owned_resolved(&batch.body(row)?)?);
                let ev_ref = batch.event_name_ref(row);
                out.logs.push(DecodedLogEvent {
                    codec_id: codec as u8,
                    scope_ref: batch.scope_ref(row),
                    time_unix_nano: batch.timestamp_ns(row),
                    observed_time_unix_nano: None,
                    severity_number: batch.severity_number(row),
                    severity_text: None,
                    event_name_ref: if ev_ref != 0 { Some(ev_ref) } else { None },
                    dropped_attributes_count: 0,
                    span_context: None,
                    body,
                    attrs,
                });
            }
        }
        _ => {}
    }
    Ok(())
}

fn build_drained_py_dict<'py>(
    py: Python<'py>,
    drained: &DrainedData,
    dict: &DictionaryReader,
) -> PyResult<Bound<'py, PyDict>> {
    let root = PyDict::new(py);

    // Metrics
    let metrics_list = PyList::empty(py);
    for m in &drained.metrics {
        let d = PyDict::new(py);
        d.set_item("codec_id", m.codec_id)?;
        d.set_item("metric_ref", m.metric_ref)?;
        if let Ok(mr) = dict.get_metric_ref(m.metric_ref)
            && let Ok(name) = dict.get_string(mr.name_ref)
        {
            d.set_item("metric_name", name.as_str())?;
        }
        d.set_item("time_unix_nano", m.time_unix_nano)?;
        match m.value {
            MetricValue::Int(i) => {
                d.set_item("value", i)?;
                d.set_item("is_double", false)?;
            }
            MetricValue::Double(f) => {
                d.set_item("value", f)?;
                d.set_item("is_double", true)?;
            }
        }
        d.set_item("no_recorded_value", m.no_recorded_value)?;
        d.set_item("attr_set_ref", m.attr_set_ref)?;

        // Merge AttributeSet + inline attrs (inline wins per Spec Section 8.1.A)
        let merged = PyDict::new(py);
        if let Some(asr) = m.attr_set_ref
            && let Ok(aset) = dict.get_attribute_set(asr)
        {
            for a in &aset.attributes {
                let kr_u32 = u32::try_from(a.key_ref).map_err(|_| {
                    PyValueError::new_err(format!(
                        "dictionary key_ref exceeds u32::MAX: {}",
                        a.key_ref
                    ))
                })?;
                let k = dict.get_string(kr_u32).map_err(dict_err_to_py)?;
                merged.set_item(k.as_str(), owned_any_to_py(py, &a.value, dict)?)?;
            }
        }
        for a in &m.attrs {
            let kr_u32 = u32::try_from(a.key_ref).map_err(|_| {
                PyValueError::new_err(format!(
                    "dictionary key_ref exceeds u32::MAX: {}",
                    a.key_ref
                ))
            })?;
            let k = dict.get_string(kr_u32).map_err(dict_err_to_py)?;
            merged.set_item(k.as_str(), owned_any_to_py(py, &a.value, dict)?)?;
        }
        d.set_item("attributes", merged)?;
        d.set_item(
            "inline_attributes",
            owned_attrs_to_py_dict(py, &m.attrs, dict)?,
        )?;
        match m.span_context {
            Some(ctx) => d.set_item("span_context", span_ctx_to_py(py, ctx)?)?,
            None => d.set_item("span_context", py.None())?,
        }
        metrics_list.append(d)?;
    }
    root.set_item("metrics", metrics_list)?;

    // Spans
    let spans_list = PyList::empty(py);
    for s in &drained.spans {
        let d = PyDict::new(py);
        d.set_item("codec_id", s.codec_id)?;
        d.set_item("event_kind", s.event_kind)?;
        d.set_item("scope_ref", s.scope_ref)?;
        d.set_item("trace_id", u128::from_be_bytes(s.trace_id))?;
        d.set_item("trace_id_bytes", PyBytes::new(py, &s.trace_id))?;
        d.set_item("span_id", u64::from_be_bytes(s.span_id))?;
        d.set_item("span_id_bytes", PyBytes::new(py, &s.span_id))?;
        d.set_item("timestamp_ns", s.timestamp_ns)?;
        d.set_item("span_kind", s.span_kind)?;
        d.set_item("flags", s.flags)?;
        match s.parent_span_id {
            Some(p) => {
                d.set_item("parent_span_id", u64::from_be_bytes(p))?;
                d.set_item("parent_span_id_bytes", PyBytes::new(py, &p))?;
            }
            None => {
                d.set_item("parent_span_id", py.None())?;
                d.set_item("parent_span_id_bytes", py.None())?;
            }
        }
        d.set_item("trace_state", s.trace_state.as_deref())?;
        d.set_item("name", s.name.as_deref())?;
        d.set_item("status_code", s.status_code)?;
        d.set_item("status_message", s.status_message.as_deref())?;
        d.set_item("dropped_attributes_count", s.dropped_attributes_count)?;
        d.set_item("dropped_events_count", s.dropped_events_count)?;
        d.set_item("dropped_links_count", s.dropped_links_count)?;
        d.set_item("attributes", owned_attrs_to_py_dict(py, &s.attrs, dict)?)?;
        let links_list = PyList::empty(py);
        for l in &s.links {
            let ld = PyDict::new(py);
            ld.set_item("trace_id", u128::from_be_bytes(l.trace_id))?;
            ld.set_item("trace_id_bytes", PyBytes::new(py, &l.trace_id))?;
            ld.set_item("span_id", u64::from_be_bytes(l.span_id))?;
            ld.set_item("span_id_bytes", PyBytes::new(py, &l.span_id))?;
            ld.set_item("flags", l.flags)?;
            ld.set_item("dropped_attributes_count", l.dropped_attributes_count)?;
            ld.set_item("trace_state", l.trace_state.as_str())?;
            ld.set_item("attributes", owned_attrs_to_py_dict(py, &l.attrs, dict)?)?;
            links_list.append(ld)?;
        }
        d.set_item("links", links_list)?;
        spans_list.append(d)?;
    }
    root.set_item("spans", spans_list)?;

    // Logs
    let logs_list = PyList::empty(py);
    for l in &drained.logs {
        let d = PyDict::new(py);
        d.set_item("codec_id", l.codec_id)?;
        d.set_item("scope_ref", l.scope_ref)?;
        d.set_item("time_unix_nano", l.time_unix_nano)?;
        d.set_item("observed_time_unix_nano", l.observed_time_unix_nano)?;
        d.set_item("severity_number", l.severity_number)?;
        d.set_item("severity_text", l.severity_text.as_deref())?;
        let ev_name = match l.event_name_ref {
            Some(r) => Some(
                dict.get_string(r)
                    .map_err(dict_err_to_py)?
                    .as_str()
                    .to_owned(),
            ),
            None => None,
        };
        d.set_item("event_name", ev_name)?;
        d.set_item("dropped_attributes_count", l.dropped_attributes_count)?;
        match l.span_context {
            Some(ctx) => d.set_item("span_context", span_ctx_to_py(py, ctx)?)?,
            None => d.set_item("span_context", py.None())?,
        }
        match l.body.as_ref() {
            Some(b) => d.set_item("body", owned_any_to_py(py, b, dict)?)?,
            None => d.set_item("body", py.None())?,
        }
        d.set_item("attributes", owned_attrs_to_py_dict(py, &l.attrs, dict)?)?;
        logs_list.append(d)?;
    }
    root.set_item("logs", logs_list)?;

    let raw_list = PyList::empty(py);
    for (codec, sig, payload) in &drained.raw_frames {
        let tup = PyTuple::new(
            py,
            [
                (*codec).into_pyobject(py)?.into_any(),
                (*sig).into_pyobject(py)?.into_any(),
                PyBytes::new(py, payload).into_any(),
            ],
        )?;
        raw_list.append(tup)?;
    }
    root.set_item("raw_frames", raw_list)?;

    Ok(root)
}
