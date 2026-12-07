use crate::convert::{
    CanonicalVal, RawValue, core_err_to_py, dict_err_to_py, encoded_attrs_size, intern_attrs,
    py_extract_span_context, py_extract_span_id, py_extract_trace_id, py_to_raw_attrs,
    py_to_raw_value, with_tlv_refs,
};
use ahash::AHashMap;
use otlp_mmap_core::codec01::{
    LinkRecordWrite, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite,
    SpanEventWrite, encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::codec02::MetricsBatchBuilder;
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::error::RingWriteError;
use otlp_mmap_core::file::{MmapWriter as CoreMmapWriter, SpscShardLease};
use otlp_mmap_core::layout::{
    CodecId, FRAME_ENVELOPE_SIZE, FileConfig, SignalKind, SizingPreset, align_up,
};
use otlp_mmap_core::shm::now_unix_nanos;
use otlp_mmap_core::tlv::{OwnedTlvAttr, SpanContext};
use otlp_mmap_sdk::{SpanKind, SpanStatus};
use parking_lot::Mutex;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

// ============================================================================
// Thread-Local SPSC Leases & Fast xorshift64* PRNG (Zero OS Syscalls per Span)
// ============================================================================

struct ThreadLocalState {
    generation: u64,
    metrics: Option<SpscShardLease>,
    traces: Option<SpscShardLease>,
    logs: Option<SpscShardLease>,
    rng_state: u64,
}

impl ThreadLocalState {
    fn new(generation: u64, writer: &CoreMmapWriter) -> Self {
        let seed = mix_seed(generation);
        Self {
            generation,
            metrics: writer.lease_spsc_shard(SignalKind::Metrics),
            traces: writer.lease_spsc_shard(SignalKind::Traces),
            logs: writer.lease_spsc_shard(SignalKind::Logs),
            rng_state: seed,
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[inline]
    fn next_trace_id(&mut self) -> [u8; 16] {
        let mut out = [0u8; 16];
        let a = self.next_u64();
        let b = self.next_u64();
        out[0..8].copy_from_slice(&a.to_le_bytes());
        out[8..16].copy_from_slice(&b.to_le_bytes());
        if out == [0u8; 16] {
            out[15] = 1;
        }
        out
    }

    #[inline]
    fn next_span_id(&mut self) -> [u8; 8] {
        let mut a = self.next_u64();
        if a == 0 {
            a = 1;
        }
        a.to_le_bytes()
    }
}

fn mix_seed(salt: u64) -> u64 {
    let tid_hash = std::thread::current().id();
    let mut h = now_unix_nanos()
        ^ ((std::process::id() as u64) << 32)
        ^ salt.rotate_left(17)
        ^ 0x9E37_79B9_7F4A_7C15;
    let tid_str = format!("{tid_hash:?}");
    for b in tid_str.as_bytes() {
        h = h.wrapping_mul(0x1000_0000_01B3) ^ (*b as u64);
    }
    if h == 0 { 0xCAFE_BABE_DEAD_BEEF } else { h }
}

thread_local! {
    static TL_STATE: RefCell<Option<ThreadLocalState>> = const { RefCell::new(None) };
    static TL_STANDALONE_RNG: RefCell<u64> = RefCell::new(mix_seed(0x517C_C1B7_2722_0A95));
}

fn with_tl<R>(writer: &CoreMmapWriter, f: impl FnOnce(&mut ThreadLocalState) -> R) -> R {
    let generation = writer.header().file_generation;
    TL_STATE.with(|cell| {
        let mut guard = cell.borrow_mut();
        let needs_init = match guard.as_ref() {
            Some(s) => s.generation != generation,
            None => true,
        };
        if needs_init {
            *guard = Some(ThreadLocalState::new(generation, writer));
        }
        f(guard.as_mut().expect("thread-local state initialized"))
    })
}

pub(crate) fn standalone_next_u64() -> u64 {
    TL_STANDALONE_RNG.with(|cell| {
        let mut x = *cell.borrow();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        *cell.borrow_mut() = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

pub(crate) fn standalone_next_trace_id() -> [u8; 16] {
    let mut out = [0u8; 16];
    out[0..8].copy_from_slice(&standalone_next_u64().to_le_bytes());
    out[8..16].copy_from_slice(&standalone_next_u64().to_le_bytes());
    if out == [0u8; 16] {
        out[15] = 1;
    }
    out
}

pub(crate) fn standalone_next_span_id() -> [u8; 8] {
    let mut a = standalone_next_u64();
    if a == 0 {
        a = 1;
    }
    a.to_le_bytes()
}

// ============================================================================
// Bounded Codec 0x02 Metrics Micro-Batcher
// ============================================================================

struct MetricsBatchState {
    builder: MetricsBatchBuilder,
    scratch: Vec<u8>,
    batch_rows: usize,
}

impl MetricsBatchState {
    fn new(max_frame_size: usize, batch_rows: usize) -> Self {
        Self {
            builder: MetricsBatchBuilder::new(max_frame_size),
            scratch: vec![0u8; max_frame_size],
            batch_rows: batch_rows.clamp(1, 256),
        }
    }

    fn flush(&mut self, writer: &CoreMmapWriter) -> Result<(), RingWriteError> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let res = match self.builder.finish(&mut self.scratch) {
            Ok(len) => {
                let r = with_tl(writer, |tl| {
                    writer.write_hybrid(
                        tl.metrics.as_mut(),
                        SignalKind::Metrics,
                        CodecId::ColumnarSoa,
                        &self.scratch[..len],
                    )
                });
                writer.notify_collector();
                r
            }
            Err(_) => {
                writer.record_drop(SignalKind::Metrics, 0);
                Err(RingWriteError::MessageTooLarge {
                    frame_len: self.scratch.len(),
                    max_frame_size: writer.max_frame_size(SignalKind::Metrics),
                })
            }
        };
        self.builder.clear();
        res
    }
}

struct WriterInner {
    writer: Arc<CoreMmapWriter>,
    resource_ref: u32,
    use_columnar_metrics: bool,
    metrics_batch: Arc<Mutex<MetricsBatchState>>,
    attr_set_cache: Mutex<AHashMap<Vec<(String, CanonicalVal)>, u32>>,
    scope_cache: Mutex<AHashMap<(String, String, String), u32>>,
    shutdown: Arc<AtomicBool>,
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for WriterInner {
    fn drop(&mut self) {
        self.shutdown_internal();
    }
}

impl WriterInner {
    fn shutdown_internal(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(handle) = self.flush_thread.lock().take() {
            let _ = handle.join();
        }
        self.writer.mark_draining();
        let _ = self.metrics_batch.lock().flush(&self.writer);
        self.writer.close();
    }

    fn flush_internal(&self) {
        let _ = self.metrics_batch.lock().flush(&self.writer);
        self.writer.notify_collector();
    }

    #[inline]
    fn check_payload_fits(&self, signal: SignalKind, payload_len: usize) -> bool {
        let max_frame = self.writer.max_frame_size(signal) as usize;
        let framed = align_up(FRAME_ENVELOPE_SIZE.saturating_add(payload_len), 8);
        if framed > max_frame {
            self.writer.record_drop(signal, payload_len);
            return false;
        }
        true
    }

    fn write_trace_frame(&self, payload: &[u8]) -> bool {
        with_tl(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.traces.as_mut(),
                SignalKind::Traces,
                CodecId::CompactBinary,
                payload,
            )
        })
        .is_ok()
    }

    fn write_log_frame(&self, payload: &[u8]) -> bool {
        with_tl(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.logs.as_mut(),
                SignalKind::Logs,
                CodecId::CompactBinary,
                payload,
            )
        })
        .is_ok()
    }

    fn intern_attribute_set_raw(
        &self,
        attrs: &[(String, RawValue)],
    ) -> Result<u32, otlp_mmap_core::error::DictError> {
        let mut sorted: Vec<(&str, &RawValue)> =
            attrs.iter().map(|(k, v)| (k.as_str(), v)).collect();
        sorted.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

        let cache_key: Vec<(String, CanonicalVal)> = sorted
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.to_canonical()))
            .collect();

        {
            let cache = self.attr_set_cache.lock();
            if let Some(&r) = cache.get(&cache_key) {
                return Ok(r);
            }
        }

        let d = self.writer.dict();
        let mut owned = Vec::with_capacity(sorted.len());
        for (k, v) in sorted {
            let kr = d.intern_string(k)?;
            owned.push(OwnedTlvAttr {
                key_ref: kr as u64,
                value: v.intern(d)?,
            });
        }
        let r = d.write_attribute_set(&AttributeSetEntry { attributes: owned })?;
        self.attr_set_cache.lock().insert(cache_key, r);
        Ok(r)
    }

    #[allow(clippy::too_many_arguments)]
    fn record_measurement_internal(
        &self,
        metric_ref: u32,
        value: MetricValue,
        time_unix_nano: u64,
        attr_set_ref: Option<u32>,
        attrs: &[(String, RawValue)],
        span_context: Option<SpanContext>,
        no_recorded_value: bool,
    ) -> Result<bool, otlp_mmap_core::error::DictError> {
        // Exact pre-interning size check: ZERO dictionary spilling for oversized frames!
        let est_payload = 24
            + if attr_set_ref.is_some() { 4 } else { 0 }
            + if span_context.is_some() { 28 } else { 0 }
            + encoded_attrs_size(attrs);
        if !self.check_payload_fits(SignalKind::Metrics, est_payload) {
            return Ok(false);
        }

        let owned_attrs = intern_attrs(attrs, self.writer.dict())?;
        let mut written = false;
        let max_len = self.writer.max_frame_size(SignalKind::Metrics) as usize;

        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            if self.use_columnar_metrics {
                let mut batch = self.metrics_batch.lock();
                match batch.builder.try_push(
                    metric_ref,
                    time_unix_nano,
                    value,
                    no_recorded_value,
                    attr_set_ref,
                    span_context,
                    tlv_refs,
                ) {
                    Ok(true) => {
                        if batch.builder.len() >= batch.batch_rows {
                            let _ = batch.flush(&self.writer);
                        }
                        written = true;
                        return;
                    }
                    Ok(false) => {
                        let _ = batch.flush(&self.writer);
                        if batch
                            .builder
                            .try_push(
                                metric_ref,
                                time_unix_nano,
                                value,
                                no_recorded_value,
                                attr_set_ref,
                                span_context,
                                tlv_refs,
                            )
                            .unwrap_or(false)
                        {
                            written = true;
                            return;
                        }
                    }
                    Err(_) => {
                        // Fall through to Codec 0x01
                    }
                }
            }

            let mut buf = vec![0u8; max_len];
            match encode_measurement(
                &mut buf,
                &MeasurementWrite {
                    metric_ref,
                    time_unix_nano,
                    value,
                    no_recorded_value,
                    attr_set_ref,
                    span_context,
                    attrs: tlv_refs,
                },
            ) {
                Ok(len) => {
                    written = with_tl(&self.writer, |tl| {
                        self.writer.write_hybrid(
                            tl.metrics.as_mut(),
                            SignalKind::Metrics,
                            CodecId::CompactBinary,
                            &buf[..len],
                        )
                    })
                    .is_ok();
                }
                Err(_) => {
                    self.writer.record_drop(SignalKind::Metrics, est_payload);
                    written = false;
                }
            }
        });

        Ok(written)
    }
}

struct ExtractedLink {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    flags: u32,
    dropped_attributes_count: u32,
    trace_state: String,
    attrs: Vec<(String, RawValue)>,
}

fn parse_preset(preset: &str) -> PyResult<FileConfig> {
    match preset {
        "edge" | "2mib" => Ok(FileConfig::from_preset(SizingPreset::Edge2MiB)),
        "standard" | "8mib" => Ok(FileConfig::from_preset(SizingPreset::Standard8MiB)),
        "high_throughput" | "32mib" => {
            Ok(FileConfig::from_preset(SizingPreset::HighThroughput32MiB))
        }
        "extreme" | "128mib" => Ok(FileConfig::from_preset(SizingPreset::Extreme128MiB)),
        "minimal" | "conformance" => Ok(FileConfig::minimal_conformance()),
        other => Err(PyValueError::new_err(format!(
            "unknown sizing preset '{other}' (expected edge, standard, high_throughput, extreme, or minimal)"
        ))),
    }
}

fn parse_temporality(s: &str) -> PyResult<Temporality> {
    match s.to_ascii_lowercase().as_str() {
        "unspecified" => Ok(Temporality::Unspecified),
        "delta" => Ok(Temporality::Delta),
        "cumulative" => Ok(Temporality::Cumulative),
        other => Err(PyValueError::new_err(format!(
            "unknown temporality '{other}' (expected unspecified, delta, or cumulative)"
        ))),
    }
}

fn parse_signal_kind(v: u8) -> PyResult<SignalKind> {
    match v {
        1 => Ok(SignalKind::Metrics),
        2 => Ok(SignalKind::Traces),
        3 => Ok(SignalKind::Logs),
        other => Err(PyValueError::new_err(format!(
            "invalid signal_kind {other} (expected 1=Metrics, 2=Traces, 3=Logs)"
        ))),
    }
}

fn validate_span_kind(v: u8) -> u8 {
    match v {
        0 => SpanKind::Unspecified as u8,
        1 => SpanKind::Internal as u8,
        2 => SpanKind::Server as u8,
        3 => SpanKind::Client as u8,
        4 => SpanKind::Producer as u8,
        5 => SpanKind::Consumer as u8,
        _ => SpanKind::Unspecified as u8,
    }
}

fn validate_status_code(v: u8) -> u8 {
    match v {
        1 => SpanStatus::Ok as u8,
        2 => SpanStatus::Error as u8,
        _ => SpanStatus::Unset as u8,
    }
}

fn spawn_flush_thread(
    writer: &Arc<CoreMmapWriter>,
    metrics_batch: &Arc<Mutex<MetricsBatchState>>,
    shutdown: &Arc<AtomicBool>,
    flush_interval_ms: f64,
    use_columnar_metrics: bool,
) -> Option<std::thread::JoinHandle<()>> {
    if !use_columnar_metrics {
        return None;
    }
    let w = Arc::clone(writer);
    let mb = Arc::clone(metrics_batch);
    let sd = Arc::clone(shutdown);
    // Spec Section 2.1 mandates bounded flush interval <= 2 ms.
    let clamped_us = ((flush_interval_ms * 1000.0).round() as u64).clamp(250, 2000);
    let interval = Duration::from_micros(clamped_us);
    let hb_ticks = ((1_000_000 / clamped_us).max(1)) as u32;
    Some(std::thread::spawn(move || {
        let mut ticks = 0u32;
        while !sd.load(Ordering::Acquire) {
            std::thread::sleep(interval);
            if sd.load(Ordering::Acquire) {
                break;
            }
            let _ = mb.lock().flush(&w);
            ticks += 1;
            if ticks >= hb_ticks {
                w.update_heartbeat();
                ticks = 0;
            }
        }
    }))
}

/// High-performance OTLP-MMAP v2 shared-memory producer writer for Python.
///
/// Releases the Python GIL (`py.detach`) on all ring writes, dictionary writes,
/// batch flushes, and shutdown operations.
#[pyclass]
pub struct MmapWriter {
    inner: Arc<WriterInner>,
}

#[pymethods]
impl MmapWriter {
    #[new]
    #[pyo3(signature = (
        path,
        service_name = "unknown_service",
        *,
        preset = "standard",
        resource_attributes = None,
        schema_url = "",
        metrics_batch_rows = 32,
        metrics_flush_interval_ms = 2.0,
        use_columnar_metrics = true,
        max_dict_bytes = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: &str,
        service_name: &str,
        preset: &str,
        resource_attributes: Option<&Bound<'_, PyAny>>,
        schema_url: &str,
        metrics_batch_rows: usize,
        metrics_flush_interval_ms: f64,
        use_columnar_metrics: bool,
        max_dict_bytes: Option<u64>,
    ) -> PyResult<Self> {
        let mut cfg = parse_preset(preset)?;
        if let Some(mdb) = max_dict_bytes {
            cfg.max_dict_bytes = mdb;
            if cfg.initial_dict_capacity > mdb && mdb >= 64 {
                cfg.initial_dict_capacity = mdb;
            }
        }
        let extra_attrs = py_to_raw_attrs(resource_attributes)?;
        let path_owned = path.to_owned();
        let svc_owned = service_name.to_owned();
        let schema_owned = schema_url.to_owned();

        let inner = py
            .detach(
                move || -> Result<Arc<WriterInner>, otlp_mmap_core::error::CoreError> {
                    let writer = Arc::new(CoreMmapWriter::create(&path_owned, cfg)?);
                    let d = writer.dict();

                    let mut res_attrs = Vec::with_capacity(1 + extra_attrs.len());
                    let mut has_service_name = false;
                    for (k, v) in &extra_attrs {
                        if k == "service.name" {
                            has_service_name = true;
                        }
                        let kr = d.intern_string(k)?;
                        res_attrs.push(OwnedTlvAttr {
                            key_ref: kr as u64,
                            value: v.intern(d)?,
                        });
                    }
                    if !has_service_name {
                        let svc_key = d.intern_string("service.name")?;
                        res_attrs.insert(
                            0,
                            OwnedTlvAttr {
                                key_ref: svc_key as u64,
                                value: otlp_mmap_core::tlv::OwnedAnyValue::String(svc_owned),
                            },
                        );
                    }
                    let schema_url_ref = d.intern_string(&schema_owned)?;
                    let resource_ref = d.write_resource(&ResourceEntry {
                        schema_url_ref,
                        dropped_attributes_count: 0,
                        attributes: res_attrs,
                        entity_refs: Vec::new(),
                    })?;

                    let metrics_max_frame = writer.max_frame_size(SignalKind::Metrics) as usize;
                    let metrics_batch = Arc::new(Mutex::new(MetricsBatchState::new(
                        metrics_max_frame,
                        metrics_batch_rows,
                    )));
                    let shutdown = Arc::new(AtomicBool::new(false));
                    let flush_thread = spawn_flush_thread(
                        &writer,
                        &metrics_batch,
                        &shutdown,
                        metrics_flush_interval_ms,
                        use_columnar_metrics,
                    );

                    Ok(Arc::new(WriterInner {
                        writer,
                        resource_ref,
                        use_columnar_metrics,
                        metrics_batch,
                        attr_set_cache: Mutex::new(AHashMap::with_capacity(64)),
                        scope_cache: Mutex::new(AHashMap::with_capacity(16)),
                        shutdown,
                        flush_thread: Mutex::new(flush_thread),
                    }))
                },
            )
            .map_err(core_err_to_py)?;

        Ok(Self { inner })
    }

    /// Creates a minimal pure-MPSC conformance file (`S=0`, `4 KiB` per lane, empty dictionary)
    /// with deterministic header parameters for byte-for-byte conformance testing.
    #[staticmethod]
    #[pyo3(signature = (
        path,
        start_time_unix_nano,
        file_generation,
        producer_pid,
        *,
        use_columnar_metrics = false
    ))]
    fn create_conformance(
        py: Python<'_>,
        path: &str,
        start_time_unix_nano: u64,
        file_generation: u64,
        producer_pid: u32,
        use_columnar_metrics: bool,
    ) -> PyResult<Self> {
        let path_owned = path.to_owned();
        let inner = py
            .detach(
                move || -> Result<Arc<WriterInner>, otlp_mmap_core::error::CoreError> {
                    let cfg = FileConfig::minimal_conformance();
                    let writer = Arc::new(CoreMmapWriter::create_with_params(
                        &path_owned,
                        cfg,
                        start_time_unix_nano,
                        file_generation,
                        producer_pid,
                    )?);
                    let metrics_max_frame = writer.max_frame_size(SignalKind::Metrics) as usize;
                    let metrics_batch =
                        Arc::new(Mutex::new(MetricsBatchState::new(metrics_max_frame, 16)));
                    Ok(Arc::new(WriterInner {
                        writer,
                        resource_ref: 0,
                        use_columnar_metrics,
                        metrics_batch,
                        attr_set_cache: Mutex::new(AHashMap::new()),
                        scope_cache: Mutex::new(AHashMap::new()),
                        shutdown: Arc::new(AtomicBool::new(false)),
                        flush_thread: Mutex::new(None),
                    }))
                },
            )
            .map_err(core_err_to_py)?;

        Ok(Self { inner })
    }

    /// Returns the Dictionary v2 reference of the default `Resource` entry.
    #[getter]
    fn resource_ref(&self) -> u32 {
        self.inner.resource_ref
    }

    /// Returns the configured `max_frame_size` for `signal_kind` (`1=Metrics, 2=Traces, 3=Logs`).
    fn max_frame_size(&self, signal_kind: u8) -> PyResult<u32> {
        let sig = parse_signal_kind(signal_kind)?;
        Ok(self.inner.writer.max_frame_size(sig))
    }

    /// Returns the current Dictionary v2 committed end offset (relative to `dict_offset`).
    fn dict_end(&self) -> u64 {
        self.inner.writer.dict().current_end()
    }

    /// Returns the total committed Dictionary v2 entry count.
    fn dict_num_entries(&self) -> u64 {
        self.inner.writer.dict().num_entries()
    }

    /// Returns a read-only copy of the raw 256-byte File Header.
    fn raw_header_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        let bytes = self.inner.writer.raw_header_bytes();
        PyBytes::new(py, &bytes)
    }

    /// Returns a read-only copy of a raw 64-byte `LaneDescriptor` (`0=Metrics, 1=Traces, 2=Logs`).
    fn raw_lane_descriptor_bytes<'py>(
        &self,
        py: Python<'py>,
        lane_idx: usize,
    ) -> PyResult<Bound<'py, PyBytes>> {
        if lane_idx >= 3 {
            return Err(PyValueError::new_err("lane_idx must be 0, 1, or 2"));
        }
        let bytes = self.inner.writer.raw_lane_descriptor_bytes(lane_idx);
        Ok(PyBytes::new(py, &bytes))
    }

    /// Returns the File Header fields as a Python dictionary.
    fn header<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let h = self.inner.writer.header();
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
        Ok(d)
    }

    /// Returns live drop & lifecycle statistics from the shared memory header.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.inner.writer.stats();
        let d = PyDict::new(py);
        d.set_item("producer_state", s.producer_state)?;
        d.set_item("producer_pid", s.producer_pid)?;
        d.set_item("collector_pid", s.collector_pid)?;
        d.set_item("dropped_frames", s.dropped_frames)?;
        d.set_item("dropped_bytes", s.dropped_bytes)?;
        d.set_item("lane_dropped_frames", s.lane_dropped_frames.to_vec())?;
        Ok(d)
    }

    /// Interns a UTF-8 string (`entry_kind = 1`) into Dictionary v2.
    fn intern_string(&self, py: Python<'_>, value: &str) -> PyResult<u32> {
        let inner = Arc::clone(&self.inner);
        let owned = value.to_owned();
        py.detach(move || inner.writer.dict().intern_string(&owned))
            .map_err(dict_err_to_py)
    }

    /// Writes a custom `Resource` (`entry_kind = 2`) into Dictionary v2.
    #[pyo3(signature = (attributes=None, *, schema_url="", dropped_attributes_count=0))]
    fn write_resource(
        &self,
        py: Python<'_>,
        attributes: Option<&Bound<'_, PyAny>>,
        schema_url: &str,
        dropped_attributes_count: u32,
    ) -> PyResult<u32> {
        let raw_attrs = py_to_raw_attrs(attributes)?;
        let schema_owned = schema_url.to_owned();
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            let d = inner.writer.dict();
            let schema_url_ref = d.intern_string(&schema_owned)?;
            let attrs = intern_attrs(&raw_attrs, d)?;
            d.write_resource(&ResourceEntry {
                schema_url_ref,
                dropped_attributes_count,
                attributes: attrs,
                entity_refs: Vec::new(),
            })
        })
        .map_err(dict_err_to_py)
    }

    /// Registers an `InstrumentationScope` (`entry_kind = 3`) in Dictionary v2 (cached when attribute-free).
    #[pyo3(signature = (name, version="", *, schema_url="", attributes=None, resource_ref=None))]
    fn register_scope(
        &self,
        py: Python<'_>,
        name: &str,
        version: &str,
        schema_url: &str,
        attributes: Option<&Bound<'_, PyAny>>,
        resource_ref: Option<u32>,
    ) -> PyResult<u32> {
        let raw_attrs = py_to_raw_attrs(attributes)?;
        let name_owned = name.to_owned();
        let ver_owned = version.to_owned();
        let schema_owned = schema_url.to_owned();
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let use_cache = raw_attrs.is_empty() && resource_ref.is_none();
            let key = (name_owned.clone(), ver_owned.clone(), schema_owned.clone());
            if use_cache && let Some(&existing) = inner.scope_cache.lock().get(&key) {
                return Ok(existing);
            }
            let d = inner.writer.dict();
            let name_ref = d.intern_string(&name_owned)?;
            let version_ref = d.intern_string(&ver_owned)?;
            let schema_url_ref = d.intern_string(&schema_owned)?;
            let attrs = intern_attrs(&raw_attrs, d)?;
            let r = d.write_scope(&ScopeEntry {
                resource_ref: resource_ref.unwrap_or(inner.resource_ref),
                name_ref,
                version_ref,
                schema_url_ref,
                dropped_attributes_count: 0,
                attributes: attrs,
            })?;
            if use_cache {
                inner.scope_cache.lock().insert(key, r);
            }
            Ok(r)
        })
        .map_err(dict_err_to_py)
    }

    /// Registers a `MetricRef` (`entry_kind = 4`) in Dictionary v2 (supports all 5 aggregation kinds).
    #[pyo3(signature = (
        scope_ref,
        name,
        *,
        description = "",
        unit = "",
        agg_kind = "sum",
        temporality = "cumulative",
        is_monotonic = true,
        no_min_max = false,
        boundaries = None,
        max_buckets = 160,
        max_scale = 20,
        zero_threshold = 0.0,
        quantiles = None,
        start_time_unix_nano = 0,
        allowed_attr_keys = None,
        metadata_attrs = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn register_metric(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        name: &str,
        description: &str,
        unit: &str,
        agg_kind: &str,
        temporality: &str,
        is_monotonic: bool,
        no_min_max: bool,
        boundaries: Option<Vec<f64>>,
        max_buckets: u32,
        max_scale: i32,
        zero_threshold: f64,
        quantiles: Option<Vec<f64>>,
        start_time_unix_nano: u64,
        allowed_attr_keys: Option<Vec<String>>,
        metadata_attrs: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<u32> {
        let temp = parse_temporality(temporality)?;
        let aggregation = match agg_kind.to_ascii_lowercase().as_str() {
            "gauge" => AggregationConfig::Gauge,
            "sum" => AggregationConfig::Sum { is_monotonic },
            "explicit_histogram" | "histogram" => AggregationConfig::ExplicitHistogram {
                no_min_max,
                boundaries: boundaries.unwrap_or_else(|| {
                    vec![
                        0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0,
                        2500.0, 5000.0, 7500.0, 10000.0,
                    ]
                }),
            },
            "exponential_histogram" => AggregationConfig::ExponentialHistogram {
                no_min_max,
                max_buckets,
                max_scale,
                zero_threshold,
            },
            "summary" => AggregationConfig::Summary {
                quantiles: quantiles.unwrap_or_else(|| vec![0.5, 0.9, 0.99]),
            },
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown agg_kind '{other}' (expected gauge, sum, explicit_histogram, exponential_histogram, or summary)"
                )));
            }
        };

        let raw_meta = py_to_raw_attrs(metadata_attrs)?;
        let name_owned = name.to_owned();
        let desc_owned = description.to_owned();
        let unit_owned = unit.to_owned();
        let allowed_keys = allowed_attr_keys.unwrap_or_default();
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let d = inner.writer.dict();
            let name_ref = d.intern_string(&name_owned)?;
            let description_ref = d.intern_string(&desc_owned)?;
            let unit_ref = d.intern_string(&unit_owned)?;
            let mut allowed_attr_key_refs = Vec::with_capacity(allowed_keys.len());
            for k in &allowed_keys {
                allowed_attr_key_refs.push(d.intern_string(k)?);
            }
            let metadata_attrs = intern_attrs(&raw_meta, d)?;
            d.write_metric_ref(&MetricRefEntry {
                scope_ref,
                name_ref,
                description_ref,
                unit_ref,
                start_time_unix_nano,
                temporality: temp,
                aggregation,
                allowed_attr_key_refs,
                metadata_attrs,
            })
        })
        .map_err(dict_err_to_py)
    }

    /// Interns a canonical sorted `AttributeSet` (`entry_kind = 5`) in Dictionary v2,
    /// returning its `attr_set_ref` for O(1) steady-state metric recording.
    fn intern_attribute_set(&self, py: Python<'_>, attributes: &Bound<'_, PyAny>) -> PyResult<u32> {
        let raw_attrs = py_to_raw_attrs(Some(attributes))?;
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.intern_attribute_set_raw(&raw_attrs))
            .map_err(dict_err_to_py)
    }

    /// Records a metric measurement into the Metrics lane (Codec `0x02` micro-batcher by default,
    /// or Codec `0x01` if columnar batching is disabled).
    ///
    /// Note: intentionally accepts NO `start_time_unix_nano` (memoized in File Header / `MetricRef`).
    #[pyo3(signature = (
        metric_ref,
        value,
        *,
        time_unix_nano = None,
        attr_set_ref = None,
        attrs = None,
        span_context = None,
        no_recorded_value = false
    ))]
    #[allow(clippy::too_many_arguments)]
    fn record_measurement(
        &self,
        py: Python<'_>,
        metric_ref: u32,
        value: &Bound<'_, PyAny>,
        time_unix_nano: Option<u64>,
        attr_set_ref: Option<u32>,
        attrs: Option<&Bound<'_, PyAny>>,
        span_context: Option<&Bound<'_, PyAny>>,
        no_recorded_value: bool,
    ) -> PyResult<bool> {
        let metric_val = if value.is_instance_of::<PyBool>() {
            return Err(PyTypeError::new_err(
                "measurement value must be int or float, not bool",
            ));
        } else if value.is_instance_of::<PyInt>() {
            MetricValue::Int(value.extract::<i64>()?)
        } else if value.is_instance_of::<PyFloat>() {
            MetricValue::Double(value.extract::<f64>()?)
        } else {
            return Err(PyTypeError::new_err(
                "measurement value must be int or float",
            ));
        };

        let raw_attrs = py_to_raw_attrs(attrs)?;
        let span_ctx = py_extract_span_context(span_context)?;
        let ts = time_unix_nano.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                metric_val,
                ts,
                attr_set_ref,
                &raw_attrs,
                span_ctx,
                no_recorded_value,
            )
        })
        .map_err(dict_err_to_py)
    }

    /// Ultra-fast steady-state metric recording path for integer values with a pre-interned `attr_set_ref`.
    #[pyo3(signature = (metric_ref, value, attr_set_ref=None, time_unix_nano=None))]
    fn record_int(
        &self,
        py: Python<'_>,
        metric_ref: u32,
        value: i64,
        attr_set_ref: Option<u32>,
        time_unix_nano: Option<u64>,
    ) -> PyResult<bool> {
        let ts = time_unix_nano.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                MetricValue::Int(value),
                ts,
                attr_set_ref,
                &[],
                None,
                false,
            )
        })
        .map_err(dict_err_to_py)
    }

    /// Ultra-fast steady-state metric recording path for float values with a pre-interned `attr_set_ref`.
    #[pyo3(signature = (metric_ref, value, attr_set_ref=None, time_unix_nano=None))]
    fn record_float(
        &self,
        py: Python<'_>,
        metric_ref: u32,
        value: f64,
        attr_set_ref: Option<u32>,
        time_unix_nano: Option<u64>,
    ) -> PyResult<bool> {
        let ts = time_unix_nano.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                MetricValue::Double(value),
                ts,
                attr_set_ref,
                &[],
                None,
                false,
            )
        })
        .map_err(dict_err_to_py)
    }

    /// Starts a span and immediately commits `StartSpan` (Codec `0x01`) to the Traces lane.
    ///
    /// Generates `trace_id` and `span_id` using the fast Rust xorshift64* PRNG when omitted.
    /// Returns `(trace_id_int, span_id_int, written_ok)`.
    #[pyo3(signature = (
        scope_ref,
        name,
        *,
        span_kind = 1,
        trace_id = None,
        span_id = None,
        parent_span_id = None,
        flags = 1,
        trace_state = None,
        timestamp_ns = None,
        attrs = None,
        dropped_attributes_count = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn start_span(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        name: &str,
        span_kind: u8,
        trace_id: Option<&Bound<'_, PyAny>>,
        span_id: Option<&Bound<'_, PyAny>>,
        parent_span_id: Option<&Bound<'_, PyAny>>,
        flags: u32,
        trace_state: Option<&str>,
        timestamp_ns: Option<u64>,
        attrs: Option<&Bound<'_, PyAny>>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<(u128, u64, bool)> {
        let opt_tid = match trace_id {
            Some(o) if !o.is_none() => Some(py_extract_trace_id(o)?),
            _ => None,
        };
        let opt_sid = match span_id {
            Some(o) if !o.is_none() => Some(py_extract_span_id(o)?),
            _ => None,
        };
        let opt_psid = match parent_span_id {
            Some(o) if !o.is_none() => Some(py_extract_span_id(o)?),
            _ => None,
        };
        let raw_attrs = py_to_raw_attrs(attrs)?;
        let name_owned = name.to_owned();
        let ts_owned = trace_state.map(str::to_owned);
        let sk = validate_span_kind(span_kind);
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let (tid, sid) = with_tl(&inner.writer, |tl| {
                let t = opt_tid.unwrap_or_else(|| tl.next_trace_id());
                let s = opt_sid.unwrap_or_else(|| tl.next_span_id());
                (t, s)
            });
            let tid_int = u128::from_be_bytes(tid);
            let sid_int = u64::from_be_bytes(sid);

            // Exact pre-interning size check: ZERO dictionary spilling!
            let est_payload = 48
                + if opt_psid.is_some() { 8 } else { 0 }
                + if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                }
                + 2
                + name_owned.len()
                + ts_owned.as_ref().map(|s| 2 + s.len()).unwrap_or(0)
                + encoded_attrs_size(&raw_attrs);
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return Ok((tid_int, sid_int, false));
            }

            let owned_attrs = intern_attrs(&raw_attrs, inner.writer.dict())?;
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = timestamp_ns.unwrap_or_else(now_unix_nanos);

            let ok = with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
                match encode_span_event(
                    &mut buf,
                    &SpanEventWrite {
                        scope_ref,
                        trace_id: tid,
                        span_id: sid,
                        timestamp_ns: ts,
                        body: SpanEventBodyWrite::StartSpan {
                            span_kind: sk,
                            flags,
                            parent_span_id: opt_psid,
                            dropped_attributes_count,
                            name: &name_owned,
                            trace_state: ts_owned.as_deref(),
                            attrs: tlv_refs,
                        },
                    },
                ) {
                    Ok(len) => inner.write_trace_frame(&buf[..len]),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Traces, est_payload);
                        false
                    }
                }
            });

            Ok((tid_int, sid_int, ok))
        })
        .map_err(dict_err_to_py)
    }

    /// Commits `EndSpan` (Codec `0x01`) immediately to the Traces lane.
    #[pyo3(signature = (
        scope_ref,
        trace_id,
        span_id,
        *,
        status_code = 0,
        status_message = None,
        timestamp_ns = None,
        dropped_counts = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn end_span(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        status_code: u8,
        status_message: Option<&str>,
        timestamp_ns: Option<u64>,
        dropped_counts: Option<(u32, u32, u32)>,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let msg_owned = status_message.map(str::to_owned);
        let sc = validate_status_code(status_code);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            let est_payload = 44
                + if dropped_counts.is_some() { 12 } else { 0 }
                + msg_owned.as_ref().map(|s| 2 + s.len()).unwrap_or(0);
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = timestamp_ns.unwrap_or_else(now_unix_nanos);
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: ts,
                    body: SpanEventBodyWrite::EndSpan {
                        status_code: sc,
                        dropped_counts,
                        status_message: msg_owned.as_deref(),
                    },
                },
            ) {
                Ok(len) => inner.write_trace_frame(&buf[..len]),
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    false
                }
            }
        }))
    }

    /// Commits `ChangeSpanName` (Codec `0x01`) immediately to the Traces lane.
    fn change_span_name(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        name: &str,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let name_owned = name.to_owned();
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            let est_payload = 40 + 2 + name_owned.len();
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: 0,
                    body: SpanEventBodyWrite::ChangeSpanName { name: &name_owned },
                },
            ) {
                Ok(len) => inner.write_trace_frame(&buf[..len]),
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    false
                }
            }
        }))
    }

    /// Commits `UpdateAttributes` (Codec `0x01`) immediately to the Traces lane.
    #[pyo3(signature = (scope_ref, trace_id, span_id, attrs, *, dropped_attributes_count=None))]
    fn update_span_attributes(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        attrs: &Bound<'_, PyAny>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let raw_attrs = py_to_raw_attrs(Some(attrs))?;
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let est_payload =
                40 + if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                } + encoded_attrs_size(&raw_attrs);
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return Ok(false);
            }
            let owned_attrs = intern_attrs(&raw_attrs, inner.writer.dict())?;
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];

            let ok = with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
                match encode_span_event(
                    &mut buf,
                    &SpanEventWrite {
                        scope_ref,
                        trace_id: tid,
                        span_id: sid,
                        timestamp_ns: 0,
                        body: SpanEventBodyWrite::UpdateAttributes {
                            dropped_attributes_count,
                            attrs: tlv_refs,
                        },
                    },
                ) {
                    Ok(len) => inner.write_trace_frame(&buf[..len]),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Traces, est_payload);
                        false
                    }
                }
            });
            Ok(ok)
        })
        .map_err(dict_err_to_py)
    }

    /// Commits `AddLink` (Codec `0x01`) immediately to the Traces lane.
    ///
    /// Each item in `links` is a tuple `(trace_id, span_id, flags, trace_state, attrs, dropped_attrs)`
    /// (last 4 elements optional).
    fn add_span_link(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        links: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;

        let mut extracted = Vec::new();
        for item in links.try_iter()? {
            let item = item?;
            let seq = item.cast::<PyList>().ok();
            let tup = item.cast::<pyo3::types::PyTuple>().ok();
            let (ltid, lsid, flags, ts, attrs, dropped) = if let Some(t) = tup {
                if t.len() < 2 {
                    return Err(PyValueError::new_err(
                        "link tuple must have at least (trace_id, span_id)",
                    ));
                }
                let ltid = py_extract_trace_id(&t.get_item(0)?)?;
                let lsid = py_extract_span_id(&t.get_item(1)?)?;
                let flags = if t.len() > 2 && !t.get_item(2)?.is_none() {
                    t.get_item(2)?.extract::<u32>()?
                } else {
                    1
                };
                let ts = if t.len() > 3 && !t.get_item(3)?.is_none() {
                    t.get_item(3)?.extract::<String>()?
                } else {
                    String::new()
                };
                let attrs = if t.len() > 4 {
                    py_to_raw_attrs(Some(&t.get_item(4)?))?
                } else {
                    Vec::new()
                };
                let dropped = if t.len() > 5 && !t.get_item(5)?.is_none() {
                    t.get_item(5)?.extract::<u32>()?
                } else {
                    0
                };
                (ltid, lsid, flags, ts, attrs, dropped)
            } else if let Some(l) = seq {
                if l.len() < 2 {
                    return Err(PyValueError::new_err(
                        "link list must have at least [trace_id, span_id]",
                    ));
                }
                let ltid = py_extract_trace_id(&l.get_item(0)?)?;
                let lsid = py_extract_span_id(&l.get_item(1)?)?;
                let flags = if l.len() > 2 && !l.get_item(2)?.is_none() {
                    l.get_item(2)?.extract::<u32>()?
                } else {
                    1
                };
                let ts = if l.len() > 3 && !l.get_item(3)?.is_none() {
                    l.get_item(3)?.extract::<String>()?
                } else {
                    String::new()
                };
                let attrs = if l.len() > 4 {
                    py_to_raw_attrs(Some(&l.get_item(4)?))?
                } else {
                    Vec::new()
                };
                let dropped = if l.len() > 5 && !l.get_item(5)?.is_none() {
                    l.get_item(5)?.extract::<u32>()?
                } else {
                    0
                };
                (ltid, lsid, flags, ts, attrs, dropped)
            } else {
                // Support OTel `Link` object directly (has .context and .attributes)
                let ctx_obj = item.getattr("context")?;
                let ctx = py_extract_span_context(Some(&ctx_obj))?
                    .ok_or_else(|| PyValueError::new_err("invalid link context"))?;
                let ts = ctx_obj
                    .getattr("trace_state")
                    .ok()
                    .and_then(|ts_obj| ts_obj.call_method0("to_header").ok())
                    .and_then(|h| h.extract::<String>().ok())
                    .unwrap_or_default();
                let attrs = match item.getattr("attributes") {
                    Ok(a) => py_to_raw_attrs(Some(&a))?,
                    Err(_) => Vec::new(),
                };
                (ctx.trace_id, ctx.span_id, ctx.flags, ts, attrs, 0)
            };
            extracted.push(ExtractedLink {
                trace_id: ltid,
                span_id: lsid,
                flags,
                dropped_attributes_count: dropped,
                trace_state: ts,
                attrs,
            });
        }

        if extracted.is_empty() {
            return Ok(true);
        }

        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut all_ok = true;

            // Emit each link (splitting if needed per Spec Section 2.2) with zero dict spilling
            for link in &extracted {
                let est_payload =
                    40 + 36 + link.trace_state.len() + encoded_attrs_size(&link.attrs);
                if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                    all_ok = false;
                    continue;
                }
                let owned_attrs = intern_attrs(&link.attrs, inner.writer.dict())?;
                let mut buf = vec![0u8; max_len];
                let ok = with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
                    let lr = [LinkRecordWrite {
                        trace_id: link.trace_id,
                        span_id: link.span_id,
                        flags: link.flags,
                        dropped_attributes_count: link.dropped_attributes_count,
                        trace_state: &link.trace_state,
                        attrs: tlv_refs,
                    }];
                    match encode_span_event(
                        &mut buf,
                        &SpanEventWrite {
                            scope_ref,
                            trace_id: tid,
                            span_id: sid,
                            timestamp_ns: 0,
                            body: SpanEventBodyWrite::AddLink { links: &lr },
                        },
                    ) {
                        Ok(len) => inner.write_trace_frame(&buf[..len]),
                        Err(_) => {
                            inner.writer.record_drop(SignalKind::Traces, est_payload);
                            false
                        }
                    }
                });
                if !ok {
                    all_ok = false;
                }
            }
            Ok(all_ok)
        })
        .map_err(dict_err_to_py)
    }

    /// Commits `SetStatus` (Codec `0x01`) immediately to the Traces lane.
    #[pyo3(signature = (scope_ref, trace_id, span_id, status_code, *, status_message=None))]
    fn set_span_status(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        status_code: u8,
        status_message: Option<&str>,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let msg_owned = status_message.map(str::to_owned);
        let sc = validate_status_code(status_code);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            let est_payload = 44 + msg_owned.as_ref().map(|s| 2 + s.len()).unwrap_or(0);
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref,
                    trace_id: tid,
                    span_id: sid,
                    timestamp_ns: 0,
                    body: SpanEventBodyWrite::SetStatus {
                        status_code: sc,
                        status_message: msg_owned.as_deref(),
                    },
                },
            ) {
                Ok(len) => inner.write_trace_frame(&buf[..len]),
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    false
                }
            }
        }))
    }

    /// Commits `AddEvent` (Codec `0x01`) immediately to the Traces lane.
    #[pyo3(signature = (
        scope_ref,
        trace_id,
        span_id,
        name,
        *,
        timestamp_ns = None,
        attrs = None,
        dropped_attributes_count = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn add_span_event(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        trace_id: &Bound<'_, PyAny>,
        span_id: &Bound<'_, PyAny>,
        name: &str,
        timestamp_ns: Option<u64>,
        attrs: Option<&Bound<'_, PyAny>>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<bool> {
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let raw_attrs = py_to_raw_attrs(attrs)?;
        let name_owned = name.to_owned();
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let est_payload =
                40 + if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                } + 2
                    + name_owned.len()
                    + encoded_attrs_size(&raw_attrs);
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return Ok(false);
            }
            let owned_attrs = intern_attrs(&raw_attrs, inner.writer.dict())?;
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = timestamp_ns.unwrap_or_else(now_unix_nanos);

            let ok = with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
                match encode_span_event(
                    &mut buf,
                    &SpanEventWrite {
                        scope_ref,
                        trace_id: tid,
                        span_id: sid,
                        timestamp_ns: ts,
                        body: SpanEventBodyWrite::AddEvent {
                            dropped_attributes_count,
                            name: &name_owned,
                            attrs: tlv_refs,
                        },
                    },
                ) {
                    Ok(len) => inner.write_trace_frame(&buf[..len]),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Traces, est_payload);
                        false
                    }
                }
            });
            Ok(ok)
        })
        .map_err(dict_err_to_py)
    }

    /// Commits a `LogEvent` (Codec `0x01`, crash-immediate) to the Logs lane.
    #[pyo3(signature = (
        scope_ref,
        *,
        severity_number = 0,
        severity_text = None,
        event_name = None,
        body = None,
        time_unix_nano = None,
        observed_time_unix_nano = None,
        span_context = None,
        attrs = None,
        dropped_attributes_count = None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn emit_log(
        &self,
        py: Python<'_>,
        scope_ref: u32,
        severity_number: u8,
        severity_text: Option<&str>,
        event_name: Option<&str>,
        body: Option<&Bound<'_, PyAny>>,
        time_unix_nano: Option<u64>,
        observed_time_unix_nano: Option<u64>,
        span_context: Option<&Bound<'_, PyAny>>,
        attrs: Option<&Bound<'_, PyAny>>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<bool> {
        if severity_number > 24 {
            return Err(PyValueError::new_err(format!(
                "severity_number must be in 0..=24, got {severity_number}"
            )));
        }
        let raw_body = match body {
            Some(b) if !b.is_none() => Some(py_to_raw_value(b, 0)?),
            _ => None,
        };
        let raw_attrs = py_to_raw_attrs(attrs)?;
        let span_ctx = py_extract_span_context(span_context)?;
        let sev_text_owned = severity_text.filter(|s| !s.is_empty()).map(str::to_owned);
        let ev_name_owned = event_name.filter(|s| !s.is_empty()).map(str::to_owned);
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            let now = now_unix_nanos();
            let t_ns = time_unix_nano.unwrap_or(now);
            let obs_ns = observed_time_unix_nano.or(Some(now));

            // Exact pre-interning size check: ZERO dictionary spilling for oversized logs!
            let est_payload = 16
                + if obs_ns.is_some() { 8 } else { 0 }
                + if ev_name_owned.is_some() { 4 } else { 0 }
                + if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                }
                + if span_ctx.is_some() { 28 } else { 0 }
                + sev_text_owned.as_ref().map(|s| 2 + s.len()).unwrap_or(0)
                + raw_body
                    .as_ref()
                    .map(RawValue::encoded_any_size)
                    .unwrap_or(0)
                + encoded_attrs_size(&raw_attrs);
            if !inner.check_payload_fits(SignalKind::Logs, est_payload) {
                return Ok(false);
            }

            let d = inner.writer.dict();
            let event_name_ref = match ev_name_owned.as_deref() {
                Some(name) => Some(d.intern_string(name)?),
                None => None,
            };
            let owned_body = match raw_body.as_ref() {
                Some(b) => Some(b.intern(d)?),
                None => None,
            };
            let owned_attrs = intern_attrs(&raw_attrs, d)?;

            let max_len = inner.writer.max_frame_size(SignalKind::Logs) as usize;
            let mut buf = vec![0u8; max_len];

            let ok = with_tlv_refs(&owned_attrs, owned_body.as_ref(), |tlv_refs, body_ref| {
                match encode_log_event(
                    &mut buf,
                    &LogEventWrite {
                        scope_ref,
                        time_unix_nano: t_ns,
                        observed_time_unix_nano: obs_ns,
                        severity_number,
                        severity_text: sev_text_owned.as_deref(),
                        event_name_ref,
                        dropped_attributes_count,
                        span_context: span_ctx,
                        body: body_ref,
                        attrs: tlv_refs,
                    },
                ) {
                    Ok(len) => inner.write_log_frame(&buf[..len]),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Logs, est_payload);
                        false
                    }
                }
            });
            Ok(ok)
        })
        .map_err(dict_err_to_py)
    }

    /// Generates a fast non-zero 128-bit Trace ID using the thread-local Rust xorshift64* PRNG.
    fn next_trace_id(&self) -> u128 {
        with_tl(&self.inner.writer, |tl| {
            u128::from_be_bytes(tl.next_trace_id())
        })
    }

    /// Generates a fast non-zero 64-bit Span ID using the thread-local Rust xorshift64* PRNG.
    fn next_span_id(&self) -> u64 {
        with_tl(&self.inner.writer, |tl| {
            u64::from_be_bytes(tl.next_span_id())
        })
    }

    /// Flushes any staged Codec `0x02` metrics immediately to mmap and wakes the collector.
    fn flush(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.flush_internal());
    }

    /// Gracefully flushes all pending data and transitions `producer_state` to `CLOSED (3)`.
    fn shutdown(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.shutdown_internal());
    }
}
