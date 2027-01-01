use crate::convert::{
    CanonicalVal, ExtractError, ExtractionBudget, RawValue, core_err_to_py, dict_err_to_py,
    encoded_attrs_size, intern_attrs, py_extract_i64_clamped, py_extract_span_context,
    py_extract_span_id, py_extract_trace_id, py_extract_u64_clamped, py_to_raw_attrs,
    py_to_raw_attrs_dict, py_to_raw_value, with_tlv_refs,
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
use otlp_mmap_core::file::{
    MmapWriter as CoreMmapWriter, OverflowConfig, OverflowMode, OverflowProfile, SpscShardLease,
};
use otlp_mmap_core::layout::{
    CodecId, FRAME_ENVELOPE_SIZE, FileConfig, SignalKind, SizingPreset, align_up,
};
use otlp_mmap_core::shm::now_unix_nanos;
use otlp_mmap_core::tlv::{OwnedTlvAttr, SpanContext};
use otlp_mmap_sdk::{SpanKind, SpanStatus};
use parking_lot::Mutex;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

// Bounded in-process cache limits (P-02)
const MAX_ATTR_SET_CACHE_ENTRIES: usize = 16_384;
const MAX_SCOPE_CACHE_ENTRIES: usize = 4_096;
const MAX_TL_WRITERS: usize = 16;
const MAX_TL_SLOTS_PER_WRITER: usize = 1_024;
const MAX_LINKS_PER_CALL: usize = 256;
const MAX_HISTOGRAM_BOUNDARIES: usize = 1_024;
const MAX_SUMMARY_QUANTILES: usize = 256;

/// Monotonic per-writer instance ID so `TL_STATE` never collides across writers
/// even when two writers share an identical `file_generation` (e.g. `create_conformance`).
static NEXT_WRITER_ID: AtomicU64 = AtomicU64::new(1);

type ScopeCacheKey = (String, String, String, u32, Vec<(String, CanonicalVal)>);
type LeaseSlot = Arc<Mutex<Option<WriterLeases>>>;
type WeakLeaseSlot = Weak<Mutex<Option<WriterLeases>>>;

// ============================================================================
// Thread-Local SPSC Leases & Fast xorshift64* PRNG (Zero OS Syscalls per Span)
// ============================================================================

struct WriterLeases {
    metrics: Option<SpscShardLease>,
    traces: Option<SpscShardLease>,
    logs: Option<SpscShardLease>,
}

impl WriterLeases {
    fn new(writer: &CoreMmapWriter) -> Self {
        Self {
            metrics: writer.lease_spsc_shard(SignalKind::Metrics),
            traces: writer.lease_spsc_shard(SignalKind::Traces),
            logs: writer.lease_spsc_shard(SignalKind::Logs),
        }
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
    /// Bounded per-thread map of `(writer_instance_id, Weak<LeaseSlot>)`.
    /// Because the strong `Arc` lives in `WriterInner::tl_leases`, closing or dropping
    /// a writer immediately releases all `SpscShardLease`s across every worker thread
    /// without pinning `Arc<ShmMapping>` forever.
    static TL_STATE: RefCell<Vec<(u64, WeakLeaseSlot)>> =
        const { RefCell::new(Vec::new()) };
    static TL_STANDALONE_RNG: RefCell<u64> = RefCell::new(mix_seed(0x517C_C1B7_2722_0A95));
}

fn with_tl<R>(inner: &WriterInner, f: impl FnOnce(Option<&mut WriterLeases>) -> R) -> R {
    if !inner.is_usable() {
        return f(None);
    }
    let instance_id = inner.instance_id;
    let slot_opt: Option<LeaseSlot> = TL_STATE.with(|cell| {
        let mut entries = cell.borrow_mut();
        // Fast path: look up existing live slot for this writer instance.
        if let Some(pos) = entries.iter().position(|(id, _)| *id == instance_id) {
            if let Some(arc) = entries[pos].1.upgrade() {
                return Some(arc);
            }
            entries.swap_remove(pos);
        }

        // Reclaim dead entries from previously closed/dropped writers.
        entries.retain(|(_, w)| w.strong_count() > 0);
        if entries.len() >= MAX_TL_WRITERS {
            // Bounded table full: fall back cleanly to MPSC overflow without thrashing leases.
            return None;
        }

        let mut writer_slots = inner.tl_leases.lock();
        if !inner.is_usable() {
            return None;
        }
        // Reclaim leases belonging to threads that have exited (Weak dropped).
        writer_slots.retain(|s| Arc::weak_count(s) > 0);
        if writer_slots.len() >= MAX_TL_SLOTS_PER_WRITER {
            return None;
        }

        let slot = Arc::new(Mutex::new(Some(WriterLeases::new(&inner.writer))));
        let weak = Arc::downgrade(&slot);
        writer_slots.push(Arc::clone(&slot));
        entries.push((instance_id, weak));
        Some(slot)
    });

    if let Some(slot) = slot_opt {
        let mut guard = slot.lock();
        f(guard.as_mut())
    } else {
        f(None)
    }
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
    metrics_lease: Option<SpscShardLease>,
}

impl MetricsBatchState {
    fn new(
        max_frame_size: usize,
        batch_rows: usize,
        metrics_lease: Option<SpscShardLease>,
    ) -> Self {
        Self {
            builder: MetricsBatchBuilder::new(max_frame_size),
            scratch: vec![0u8; max_frame_size],
            batch_rows: batch_rows.clamp(1, 256),
            metrics_lease,
        }
    }

    fn release_lease(&mut self) {
        self.metrics_lease = None;
    }

    fn flush(&mut self, writer: &CoreMmapWriter) -> Result<(), RingWriteError> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let res = match self.builder.finish(&mut self.scratch) {
            Ok(len) => {
                let r = writer.write_hybrid(
                    self.metrics_lease.as_mut(),
                    SignalKind::Metrics,
                    CodecId::ColumnarSoa,
                    &self.scratch[..len],
                );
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

static FORK_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Called by Python's `os.register_at_fork(after_in_child=...)` so hot-path fork
/// checks need only a single atomic load (zero `getpid()` syscalls).
///
/// Also clears inherited thread-local writer lease references and re-seeds the
/// thread-local trace/span ID PRNG with the child's PID so forked workers never
/// emit colliding trace or span IDs.
pub fn bump_fork_epoch() {
    let epoch = FORK_EPOCH.fetch_add(1, Ordering::Release).wrapping_add(1);
    TL_STATE.with(|cell| {
        if let Ok(mut entries) = cell.try_borrow_mut() {
            entries.clear();
        }
    });
    TL_STANDALONE_RNG.with(|cell| {
        if let Ok(mut rng) = cell.try_borrow_mut() {
            *rng = mix_seed(0x517C_C1B7_2722_0A95 ^ epoch.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        }
    });
}

#[inline]
pub fn fork_epoch() -> u64 {
    FORK_EPOCH.load(Ordering::Acquire)
}

struct WriterInner {
    instance_id: u64,
    creator_pid: u32,
    creator_fork_epoch: u64,
    writer: Arc<CoreMmapWriter>,
    resource_ref: u32,
    use_columnar_metrics: bool,
    metrics_batch: Arc<Mutex<MetricsBatchState>>,
    attr_set_cache: Mutex<AHashMap<Vec<(String, CanonicalVal)>, u32>>,
    scope_cache: Mutex<AHashMap<ScopeCacheKey, u32>>,
    tl_leases: Mutex<Vec<LeaseSlot>>,
    shutdown: Arc<AtomicBool>,
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for WriterInner {
    fn drop(&mut self) {
        // Never block on `handle.join()` in Drop because Drop may execute while
        // holding the Python GIL during garbage collection!
        self.shutdown_internal(false);
    }
}

impl WriterInner {
    #[inline]
    fn is_usable(&self) -> bool {
        !self.shutdown.load(Ordering::Acquire)
            && FORK_EPOCH.load(Ordering::Acquire) == self.creator_fork_epoch
    }

    fn shutdown_internal(&self, join_thread: bool) {
        // Fork safety (P-04): a forked child process must NEVER acquire inherited mutexes
        // or mutate the parent's shared-memory producer_state.
        if std::process::id() != self.creator_pid {
            self.shutdown.store(true, Ordering::Release);
            return;
        }
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }

        if join_thread {
            if let Some(handle) = self.flush_thread.lock().take() {
                let _ = handle.join();
            }
            self.writer.mark_draining();
            {
                let mut mb = self.metrics_batch.lock();
                let _ = mb.flush(&self.writer);
                mb.release_lease();
            }
            self.writer.close();
            let slots = std::mem::take(&mut *self.tl_leases.lock());
            for slot in slots {
                *slot.lock() = None;
            }
            self.attr_set_cache.lock().clear();
            self.scope_cache.lock().clear();
        } else {
            // Non-blocking teardown path for Drop (may hold GIL):
            // Signal is already set, so flush thread will exit within <= 2 ms.
            if let Some(mut ft) = self.flush_thread.try_lock() {
                let _ = ft.take();
            }
            self.writer.mark_draining();
            if let Some(mut mb) = self.metrics_batch.try_lock() {
                let _ = mb.flush(&self.writer);
                mb.release_lease();
            }
            self.writer.close();
            if let Some(mut tl) = self.tl_leases.try_lock() {
                let slots = std::mem::take(&mut *tl);
                for slot in slots {
                    if let Some(mut g) = slot.try_lock() {
                        *g = None;
                    }
                }
            }
            if let Some(mut c) = self.attr_set_cache.try_lock() {
                c.clear();
            }
            if let Some(mut c) = self.scope_cache.try_lock() {
                c.clear();
            }
        }
    }

    fn flush_internal(&self) {
        if !self.is_usable() {
            return;
        }
        let _ = self.metrics_batch.lock().flush(&self.writer);
        self.writer.notify_collector();
    }

    #[inline]
    fn check_payload_fits(&self, signal: SignalKind, payload_len: usize) -> bool {
        let max_frame = self.writer.max_frame_size(signal) as usize;
        if payload_len > max_frame {
            self.writer.record_drop(signal, payload_len);
            return false;
        }
        let framed = align_up(FRAME_ENVELOPE_SIZE.saturating_add(payload_len), 8);
        if framed > max_frame {
            self.writer.record_drop(signal, payload_len);
            return false;
        }
        true
    }

    fn write_trace_frame(&self, payload: &[u8]) -> bool {
        if !self.is_usable() {
            return false;
        }
        with_tl(self, |tl| {
            let lease = tl.and_then(|l| l.traces.as_mut());
            self.writer
                .write_hybrid(lease, SignalKind::Traces, CodecId::CompactBinary, payload)
        })
        .is_ok()
    }

    fn write_log_frame(&self, payload: &[u8]) -> bool {
        if !self.is_usable() {
            return false;
        }
        with_tl(self, |tl| {
            let lease = tl.and_then(|l| l.logs.as_mut());
            self.writer
                .write_hybrid(lease, SignalKind::Logs, CodecId::CompactBinary, payload)
        })
        .is_ok()
    }

    fn intern_attribute_set_raw(
        &self,
        attrs: &[(String, RawValue)],
    ) -> Result<u32, otlp_mmap_core::error::DictError> {
        if !self.is_usable() {
            return Ok(0);
        }
        let mut sorted: Vec<(&str, &RawValue)> = attrs
            .iter()
            .filter(|(k, _)| !k.is_empty())
            .map(|(k, v)| (k.as_str(), v))
            .collect();
        if sorted.is_empty() {
            return Ok(0);
        }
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
        let mut cache = self.attr_set_cache.lock();
        if cache.len() < MAX_ATTR_SET_CACHE_ENTRIES {
            cache.insert(cache_key, r);
        }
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
    ) -> bool {
        if !self.is_usable() {
            return false;
        }
        // Exact pre-interning size check: ZERO dictionary spilling for oversized frames!
        let est_payload = 24usize
            .saturating_add(if attr_set_ref.is_some() { 4 } else { 0 })
            .saturating_add(if span_context.is_some() { 28 } else { 0 })
            .saturating_add(encoded_attrs_size(attrs));
        if !self.check_payload_fits(SignalKind::Metrics, est_payload) {
            return false;
        }

        let owned_attrs = match intern_attrs(attrs, self.writer.dict()) {
            Ok(a) => a,
            Err(_) => {
                // DictionaryFull or dict error: record drop and never throw (P-01).
                self.writer.record_drop(SignalKind::Metrics, est_payload);
                return false;
            }
        };
        let mut written = false;
        let max_len = self.writer.max_frame_size(SignalKind::Metrics) as usize;

        with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
            if self.use_columnar_metrics {
                let mut batch = self.metrics_batch.lock();
                if !self.is_usable() {
                    return;
                }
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
                    written = with_tl(self, |tl| {
                        let lease = tl.and_then(|l| l.metrics.as_mut());
                        self.writer.write_hybrid(
                            lease,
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

        written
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
    creator_pid: u32,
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
        while !sd.load(Ordering::Acquire) && std::process::id() == creator_pid {
            std::thread::sleep(interval);
            if sd.load(Ordering::Acquire) || std::process::id() != creator_pid {
                break;
            }
            {
                let mut batch = mb.lock();
                if sd.load(Ordering::Acquire) {
                    break;
                }
                let _ = batch.flush(&w);
            }
            ticks += 1;
            if ticks >= hb_ticks {
                w.update_heartbeat();
                ticks = 0;
            }
        }
    }))
}

fn extract_opt_u64_clamped(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<u64>> {
    match obj {
        Some(o) if !o.is_none() => Ok(Some(py_extract_u64_clamped(o)?)),
        _ => Ok(None),
    }
}

/// High-performance OTLP-MMAP v2 shared-memory producer writer for Python.
///
/// Releases the Python GIL (`py.detach`) on all ring writes, dictionary writes,
/// batch flushes, and shutdown operations.
#[pyclass]
pub struct MmapWriter {
    inner: Arc<WriterInner>,
}

fn parse_overflow_mode(raw: &str) -> PyResult<OverflowMode> {
    OverflowMode::parse_policy(raw).ok_or_else(|| {
        PyValueError::new_err(format!(
            "unknown overflow policy '{raw}' (expected drop, block_timeout, or block)"
        ))
    })
}

fn build_overflow_config(
    overflow_profile: Option<&str>,
    overflow_policy: Option<&str>,
    metrics_overflow_policy: Option<&str>,
    traces_overflow_policy: Option<&str>,
    logs_overflow_policy: Option<&str>,
    overflow_timeout_ms: Option<u64>,
    overflow_dead_collector_ms: Option<u64>,
) -> PyResult<OverflowConfig> {
    let any_explicit = overflow_profile.is_some()
        || overflow_policy.is_some()
        || metrics_overflow_policy.is_some()
        || traces_overflow_policy.is_some()
        || logs_overflow_policy.is_some()
        || overflow_timeout_ms.is_some()
        || overflow_dead_collector_ms.is_some();

    let mut cfg = if !any_explicit {
        OverflowConfig::from_env()
    } else if let Some(prof) = overflow_profile {
        match prof.trim().to_ascii_lowercase().as_str() {
            "production" | "prod" => OverflowConfig::production(),
            "critical" => OverflowConfig::critical(),
            "drop_all" | "drop-all" | "all_drop" | "all-drop" => OverflowConfig::drop_all(),
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown overflow_profile '{other}' (expected production, critical, or drop_all)"
                )));
            }
        }
    } else {
        OverflowConfig::from_profile(OverflowProfile::Production)
    };

    if let Some(pol) = overflow_policy {
        cfg.lane_modes = [parse_overflow_mode(pol)?; 3];
    }
    if let Some(pol) = metrics_overflow_policy {
        cfg.lane_modes[0] = parse_overflow_mode(pol)?;
    }
    if let Some(pol) = traces_overflow_policy {
        cfg.lane_modes[1] = parse_overflow_mode(pol)?;
    }
    if let Some(pol) = logs_overflow_policy {
        cfg.lane_modes[2] = parse_overflow_mode(pol)?;
    }
    if let Some(ms) = overflow_timeout_ms {
        cfg.timeout_ms = ms.clamp(1, 60_000);
    }
    if let Some(ms) = overflow_dead_collector_ms {
        cfg.dead_collector_ms = if ms == 0 { 0 } else { ms.clamp(100, 300_000) };
    }
    Ok(cfg)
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
        max_dict_bytes = None,
        overflow_profile = None,
        overflow_policy = None,
        metrics_overflow_policy = None,
        traces_overflow_policy = None,
        logs_overflow_policy = None,
        overflow_timeout_ms = None,
        overflow_dead_collector_ms = None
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
        overflow_profile: Option<&str>,
        overflow_policy: Option<&str>,
        metrics_overflow_policy: Option<&str>,
        traces_overflow_policy: Option<&str>,
        logs_overflow_policy: Option<&str>,
        overflow_timeout_ms: Option<u64>,
        overflow_dead_collector_ms: Option<u64>,
    ) -> PyResult<Self> {
        let mut cfg = parse_preset(preset)?;
        let overflow_cfg = build_overflow_config(
            overflow_profile,
            overflow_policy,
            metrics_overflow_policy,
            traces_overflow_policy,
            logs_overflow_policy,
            overflow_timeout_ms,
            overflow_dead_collector_ms,
        )?;
        if let Some(mdb) = max_dict_bytes {
            // P-05: reject invalid max_dict_bytes in 1..64 (0 means spec default 64 MiB).
            if (1..64).contains(&mdb) {
                return Err(PyValueError::new_err(format!(
                    "max_dict_bytes must be 0 (default 64 MiB) or >= 64, got {mdb}"
                )));
            }
            cfg.max_dict_bytes = mdb;
            if mdb >= 64 && cfg.initial_dict_capacity > mdb {
                cfg.initial_dict_capacity = mdb;
            }
        }
        let extra_attrs = py_to_raw_attrs_dict(resource_attributes)?;
        let path_owned = path.to_owned();
        let svc_owned = service_name.to_owned();
        let schema_owned = schema_url.to_owned();
        let instance_id = NEXT_WRITER_ID.fetch_add(1, Ordering::Relaxed);
        let creator_pid = std::process::id();

        let inner = py
            .detach(
                move || -> Result<Arc<WriterInner>, otlp_mmap_core::error::CoreError> {
                    let writer = Arc::new(CoreMmapWriter::create_with_overflow(
                        &path_owned,
                        cfg,
                        overflow_cfg,
                    )?);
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
                    let metrics_lease = if use_columnar_metrics {
                        writer.lease_spsc_shard(SignalKind::Metrics)
                    } else {
                        None
                    };
                    let metrics_batch = Arc::new(Mutex::new(MetricsBatchState::new(
                        metrics_max_frame,
                        metrics_batch_rows,
                        metrics_lease,
                    )));
                    let shutdown = Arc::new(AtomicBool::new(false));
                    let flush_thread = spawn_flush_thread(
                        &writer,
                        &metrics_batch,
                        &shutdown,
                        creator_pid,
                        metrics_flush_interval_ms,
                        use_columnar_metrics,
                    );

                    Ok(Arc::new(WriterInner {
                        instance_id,
                        creator_pid,
                        creator_fork_epoch: fork_epoch(),
                        writer,
                        resource_ref,
                        use_columnar_metrics,
                        metrics_batch,
                        attr_set_cache: Mutex::new(AHashMap::with_capacity(64)),
                        scope_cache: Mutex::new(AHashMap::with_capacity(16)),
                        tl_leases: Mutex::new(Vec::new()),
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
        let instance_id = NEXT_WRITER_ID.fetch_add(1, Ordering::Relaxed);
        let creator_pid = std::process::id();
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
                    let metrics_batch = Arc::new(Mutex::new(MetricsBatchState::new(
                        metrics_max_frame,
                        16,
                        None,
                    )));
                    Ok(Arc::new(WriterInner {
                        instance_id,
                        creator_pid,
                        creator_fork_epoch: fork_epoch(),
                        writer,
                        resource_ref: 0,
                        use_columnar_metrics,
                        metrics_batch,
                        attr_set_cache: Mutex::new(AHashMap::new()),
                        scope_cache: Mutex::new(AHashMap::new()),
                        tl_leases: Mutex::new(Vec::new()),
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

    /// Records an SDK-side dropped telemetry event in the shared-memory header counters.
    #[pyo3(signature = (signal_kind, dropped_bytes=0))]
    fn record_drop(&self, signal_kind: u8, dropped_bytes: usize) -> PyResult<()> {
        let sig = parse_signal_kind(signal_kind)?;
        if self.inner.is_usable() {
            self.inner.writer.record_drop(sig, dropped_bytes);
        }
        Ok(())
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
        d.set_item("backpressure_waits", s.backpressure_waits)?;
        d.set_item("shed_frames", s.shed_frames)?;
        d.set_item("lane_dropped_frames", s.lane_dropped_frames.to_vec())?;
        Ok(d)
    }

    /// Returns the effective producer overflow configuration as a Python dictionary.
    fn overflow_config<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let ov = self.inner.writer.overflow_config();
        let d = PyDict::new(py);
        d.set_item("metrics", ov.lane_modes[0].as_str())?;
        d.set_item("traces", ov.lane_modes[1].as_str())?;
        d.set_item("logs", ov.lane_modes[2].as_str())?;
        d.set_item("timeout_ms", ov.timeout_ms)?;
        d.set_item("dead_collector_ms", ov.dead_collector_ms)?;
        Ok(d)
    }

    /// Interns a UTF-8 string (`entry_kind = 1`) into Dictionary v2.
    fn intern_string(&self, py: Python<'_>, value: &str) -> PyResult<u32> {
        if !self.inner.is_usable() {
            return Ok(0);
        }
        let inner = Arc::clone(&self.inner);
        let owned = value.to_owned();
        py.detach(move || {
            if !inner.is_usable() {
                return Ok(0);
            }
            inner.writer.dict().intern_string(&owned)
        })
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
        if !self.inner.is_usable() {
            return Ok(0);
        }
        let raw_attrs = py_to_raw_attrs_dict(attributes)?;
        let schema_owned = schema_url.to_owned();
        let inner = Arc::clone(&self.inner);
        py.detach(move || {
            if !inner.is_usable() {
                return Ok(0);
            }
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

    /// Registers an `InstrumentationScope` (`entry_kind = 3`) in Dictionary v2
    /// with a bounded in-process cache deduplicating identical scopes (including attributes).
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
        if !self.inner.is_usable() {
            return Ok(0);
        }
        let raw_attrs = py_to_raw_attrs_dict(attributes)?;
        let name_owned = name.to_owned();
        let ver_owned = version.to_owned();
        let schema_owned = schema_url.to_owned();
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            if !inner.is_usable() {
                return Ok(0);
            }
            let effective_res_ref = resource_ref.unwrap_or(inner.resource_ref);
            let mut canonical_attrs: Vec<(String, CanonicalVal)> = raw_attrs
                .iter()
                .map(|(k, v)| (k.clone(), v.to_canonical()))
                .collect();
            canonical_attrs.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            let key: ScopeCacheKey = (
                name_owned.clone(),
                ver_owned.clone(),
                schema_owned.clone(),
                effective_res_ref,
                canonical_attrs,
            );
            if let Some(&existing) = inner.scope_cache.lock().get(&key) {
                return Ok(existing);
            }
            let d = inner.writer.dict();
            let name_ref = d.intern_string(&name_owned)?;
            let version_ref = d.intern_string(&ver_owned)?;
            let schema_url_ref = d.intern_string(&schema_owned)?;
            let attrs = intern_attrs(&raw_attrs, d)?;
            let r = d.write_scope(&ScopeEntry {
                resource_ref: effective_res_ref,
                name_ref,
                version_ref,
                schema_url_ref,
                dropped_attributes_count: 0,
                attributes: attrs,
            })?;
            let mut cache = inner.scope_cache.lock();
            if cache.len() < MAX_SCOPE_CACHE_ENTRIES {
                cache.insert(key, r);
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
        is_async = false,
        boundaries = None,
        max_buckets = 160,
        max_scale = 20,
        zero_threshold = 0.0,
        quantiles = None,
        start_time_unix_nano = None,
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
        is_async: bool,
        boundaries: Option<Vec<f64>>,
        max_buckets: u32,
        max_scale: i32,
        zero_threshold: f64,
        quantiles: Option<Vec<f64>>,
        start_time_unix_nano: Option<&Bound<'_, PyAny>>,
        allowed_attr_keys: Option<Vec<String>>,
        metadata_attrs: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<u32> {
        let temp = parse_temporality(temporality)?;
        let aggregation = match agg_kind.to_ascii_lowercase().as_str() {
            "gauge" => AggregationConfig::Gauge,
            "sum" => AggregationConfig::Sum { is_monotonic },
            "explicit_histogram" | "histogram" => {
                let bounds = boundaries.unwrap_or_else(|| {
                    vec![
                        0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0,
                        2500.0, 5000.0, 7500.0, 10000.0,
                    ]
                });
                if bounds.len() > MAX_HISTOGRAM_BOUNDARIES {
                    return Err(PyValueError::new_err(format!(
                        "histogram boundaries count {} exceeds maximum ({MAX_HISTOGRAM_BOUNDARIES})",
                        bounds.len()
                    )));
                }
                for &b in &bounds {
                    if !b.is_finite() {
                        return Err(PyValueError::new_err(
                            "histogram boundaries must all be finite numbers (no NaN/Inf)",
                        ));
                    }
                }
                for pair in bounds.windows(2) {
                    if pair[1] <= pair[0] {
                        return Err(PyValueError::new_err(
                            "histogram boundaries must be strictly ascending",
                        ));
                    }
                }
                AggregationConfig::ExplicitHistogram {
                    no_min_max,
                    boundaries: bounds,
                }
            }
            "exponential_histogram" => {
                if !zero_threshold.is_finite() || zero_threshold < 0.0 {
                    return Err(PyValueError::new_err(
                        "zero_threshold must be a finite non-negative number",
                    ));
                }
                AggregationConfig::ExponentialHistogram {
                    no_min_max,
                    max_buckets,
                    max_scale,
                    zero_threshold,
                }
            }
            "summary" => {
                let qs = quantiles.unwrap_or_else(|| vec![0.5, 0.9, 0.99]);
                if qs.len() > MAX_SUMMARY_QUANTILES {
                    return Err(PyValueError::new_err(format!(
                        "summary quantiles count {} exceeds maximum ({MAX_SUMMARY_QUANTILES})",
                        qs.len()
                    )));
                }
                for &q in &qs {
                    if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                        return Err(PyValueError::new_err(
                            "summary quantiles must be finite numbers in [0.0, 1.0]",
                        ));
                    }
                }
                for pair in qs.windows(2) {
                    if pair[1] < pair[0] {
                        return Err(PyValueError::new_err(
                            "summary quantiles must be sorted in non-decreasing order",
                        ));
                    }
                }
                AggregationConfig::Summary { quantiles: qs }
            }
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown agg_kind '{other}' (expected gauge, sum, explicit_histogram, exponential_histogram, or summary)"
                )));
            }
        };

        let start_ts = extract_opt_u64_clamped(start_time_unix_nano)?.unwrap_or(0);
        if !self.inner.is_usable() {
            return Ok(0);
        }
        let raw_meta = py_to_raw_attrs_dict(metadata_attrs)?;
        let name_owned = name.to_owned();
        let desc_owned = description.to_owned();
        let unit_owned = unit.to_owned();
        let allowed_keys = allowed_attr_keys.unwrap_or_default();
        let inner = Arc::clone(&self.inner);

        py.detach(move || {
            if !inner.is_usable() {
                return Ok(0);
            }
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
                start_time_unix_nano: start_ts,
                temporality: temp,
                aggregation,
                is_async,
                allowed_attr_key_refs,
                metadata_attrs,
            })
        })
        .map_err(dict_err_to_py)
    }

    /// Interns a canonical sorted `AttributeSet` (`entry_kind = 5`) in Dictionary v2,
    /// returning its `attr_set_ref` for O(1) steady-state metric recording.
    fn intern_attribute_set(&self, py: Python<'_>, attributes: &Bound<'_, PyAny>) -> PyResult<u32> {
        if !self.inner.is_usable() {
            return Ok(0);
        }
        let raw_attrs = py_to_raw_attrs_dict(Some(attributes))?;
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
        time_unix_nano: Option<&Bound<'_, PyAny>>,
        attr_set_ref: Option<u32>,
        attrs: Option<&Bound<'_, PyAny>>,
        span_context: Option<&Bound<'_, PyAny>>,
        no_recorded_value: bool,
    ) -> PyResult<bool> {
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let metric_val = if value.is_instance_of::<PyBool>() {
            // P-01: handle bool metric values cleanly (drop without raising TypeError).
            self.inner.writer.record_drop(SignalKind::Metrics, 0);
            return Ok(false);
        } else if value.is_instance_of::<PyInt>() {
            MetricValue::Int(py_extract_i64_clamped(value)?)
        } else if value.is_instance_of::<PyFloat>() {
            MetricValue::Double(value.extract::<f64>()?)
        } else {
            self.inner.writer.record_drop(SignalKind::Metrics, 0);
            return Ok(false);
        };

        let max_frame = self.inner.writer.max_frame_size(SignalKind::Metrics) as usize;
        let mut budget = ExtractionBudget::for_frame(max_frame);
        let raw_attrs = match py_to_raw_attrs(attrs, &mut budget) {
            Ok(a) => a,
            Err(ExtractError::BudgetExceeded(est)) => {
                self.inner.writer.record_drop(SignalKind::Metrics, est);
                return Ok(false);
            }
            Err(ExtractError::Py(e)) => return Err(e),
        };
        let span_ctx = py_extract_span_context(span_context)?;
        let ts = extract_opt_u64_clamped(time_unix_nano)?.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                metric_val,
                ts,
                attr_set_ref,
                &raw_attrs,
                span_ctx,
                no_recorded_value,
            )
        }))
    }

    /// Ultra-fast steady-state metric recording path for integer values with a pre-interned `attr_set_ref`.
    #[pyo3(signature = (metric_ref, value, attr_set_ref=None, time_unix_nano=None))]
    fn record_int(
        &self,
        py: Python<'_>,
        metric_ref: u32,
        value: &Bound<'_, PyAny>,
        attr_set_ref: Option<u32>,
        time_unix_nano: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if !self.inner.is_usable() {
            return Ok(false);
        }
        if value.is_instance_of::<PyBool>() {
            self.inner.writer.record_drop(SignalKind::Metrics, 0);
            return Ok(false);
        }
        let iv = py_extract_i64_clamped(value)?;
        let ts = extract_opt_u64_clamped(time_unix_nano)?.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);
        Ok(py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                MetricValue::Int(iv),
                ts,
                attr_set_ref,
                &[],
                None,
                false,
            )
        }))
    }

    /// Ultra-fast steady-state metric recording path for float values with a pre-interned `attr_set_ref`.
    #[pyo3(signature = (metric_ref, value, attr_set_ref=None, time_unix_nano=None))]
    fn record_float(
        &self,
        py: Python<'_>,
        metric_ref: u32,
        value: f64,
        attr_set_ref: Option<u32>,
        time_unix_nano: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let ts = extract_opt_u64_clamped(time_unix_nano)?.unwrap_or_else(now_unix_nanos);
        let inner = Arc::clone(&self.inner);
        Ok(py.detach(move || {
            inner.record_measurement_internal(
                metric_ref,
                MetricValue::Double(value),
                ts,
                attr_set_ref,
                &[],
                None,
                false,
            )
        }))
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
        timestamp_ns: Option<&Bound<'_, PyAny>>,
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
        let tid = opt_tid.unwrap_or_else(standalone_next_trace_id);
        let sid = opt_sid.unwrap_or_else(standalone_next_span_id);
        let tid_int = u128::from_be_bytes(tid);
        let sid_int = u64::from_be_bytes(sid);

        if !self.inner.is_usable() {
            return Ok((tid_int, sid_int, false));
        }

        let opt_psid = match parent_span_id {
            Some(o) if !o.is_none() => Some(py_extract_span_id(o)?),
            _ => None,
        };
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let base_est = 48usize
            .saturating_add(if opt_psid.is_some() { 8 } else { 0 })
            .saturating_add(if dropped_attributes_count.is_some() {
                4
            } else {
                0
            })
            .saturating_add(2)
            .saturating_add(name.len())
            .saturating_add(
                trace_state
                    .map(|s| 2usize.saturating_add(s.len()))
                    .unwrap_or(0),
            );
        if base_est > max_frame {
            self.inner.writer.record_drop(SignalKind::Traces, base_est);
            return Ok((tid_int, sid_int, false));
        }

        let mut budget = ExtractionBudget::for_frame(max_frame);
        let raw_attrs = match py_to_raw_attrs(attrs, &mut budget) {
            Ok(a) => a,
            Err(ExtractError::BudgetExceeded(est)) => {
                self.inner
                    .writer
                    .record_drop(SignalKind::Traces, base_est.saturating_add(est));
                return Ok((tid_int, sid_int, false));
            }
            Err(ExtractError::Py(e)) => return Err(e),
        };
        let ts_opt = extract_opt_u64_clamped(timestamp_ns)?;
        let name_owned = name.to_owned();
        let ts_owned = trace_state.map(str::to_owned);
        let sk = validate_span_kind(span_kind);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return (tid_int, sid_int, false);
            }

            // Exact pre-interning size check: ZERO dictionary spilling!
            let est_payload = base_est.saturating_add(encoded_attrs_size(&raw_attrs));
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return (tid_int, sid_int, false);
            }

            let owned_attrs = match intern_attrs(&raw_attrs, inner.writer.dict()) {
                Ok(a) => a,
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    return (tid_int, sid_int, false);
                }
            };
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = ts_opt.unwrap_or_else(now_unix_nanos);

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

            (tid_int, sid_int, ok)
        }))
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
        timestamp_ns: Option<&Bound<'_, PyAny>>,
        dropped_counts: Option<(u32, u32, u32)>,
    ) -> PyResult<bool> {
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let est_payload = 44usize
            .saturating_add(if dropped_counts.is_some() { 12 } else { 0 })
            .saturating_add(
                status_message
                    .map(|s| 2usize.saturating_add(s.len()))
                    .unwrap_or(0),
            );
        if est_payload > max_frame {
            self.inner
                .writer
                .record_drop(SignalKind::Traces, est_payload);
            return Ok(false);
        }
        let ts_opt = extract_opt_u64_clamped(timestamp_ns)?;
        let msg_owned = status_message.map(str::to_owned);
        let sc = validate_status_code(status_code);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = ts_opt.unwrap_or_else(now_unix_nanos);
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
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let est_payload = 42usize.saturating_add(name.len());
        if est_payload > max_frame {
            self.inner
                .writer
                .record_drop(SignalKind::Traces, est_payload);
            return Ok(false);
        }
        let name_owned = name.to_owned();
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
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
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut budget = ExtractionBudget::for_frame(max_frame);
        let raw_attrs = match py_to_raw_attrs(Some(attrs), &mut budget) {
            Ok(a) => a,
            Err(ExtractError::BudgetExceeded(est)) => {
                self.inner.writer.record_drop(SignalKind::Traces, est);
                return Ok(false);
            }
            Err(ExtractError::Py(e)) => return Err(e),
        };
        if raw_attrs.is_empty() && dropped_attributes_count.is_none() {
            return Ok(true);
        }
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
            let est_payload = 40usize
                .saturating_add(if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                })
                .saturating_add(encoded_attrs_size(&raw_attrs));
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let owned_attrs = match intern_attrs(&raw_attrs, inner.writer.dict()) {
                Ok(a) => a,
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    return false;
                }
            };
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];

            with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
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
            })
        }))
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
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;

        let mut extracted = Vec::new();
        let mut all_extracted_ok = true;
        for (idx, item) in links.try_iter()?.enumerate() {
            if idx >= MAX_LINKS_PER_CALL {
                self.inner.writer.record_drop(SignalKind::Traces, 0);
                all_extracted_ok = false;
                break;
            }
            let item = item?;
            let seq = item.cast::<PyList>().ok();
            let tup = item.cast::<pyo3::types::PyTuple>().ok();
            let mut link_budget = ExtractionBudget::for_frame(max_frame);
            let parsed = if let Some(t) = tup {
                if t.len() < 2 {
                    return Err(PyValueError::new_err(
                        "link tuple must have at least (trace_id, span_id)",
                    ));
                }
                let ltid = py_extract_trace_id(&t.get_item(0)?)?;
                let lsid = py_extract_span_id(&t.get_item(1)?)?;
                let flags = if t.len() > 2 && !t.get_item(2)?.is_none() {
                    t.get_item(2)?.extract::<u32>().unwrap_or(1)
                } else {
                    1
                };
                let ts = if t.len() > 3 && !t.get_item(3)?.is_none() {
                    let s = t.get_item(3)?.extract::<String>()?;
                    if s.len() > max_frame {
                        self.inner.writer.record_drop(SignalKind::Traces, s.len());
                        all_extracted_ok = false;
                        continue;
                    }
                    s
                } else {
                    String::new()
                };
                let attrs = if t.len() > 4 {
                    match py_to_raw_attrs(Some(&t.get_item(4)?), &mut link_budget) {
                        Ok(a) => a,
                        Err(ExtractError::BudgetExceeded(est)) => {
                            self.inner.writer.record_drop(SignalKind::Traces, est);
                            all_extracted_ok = false;
                            continue;
                        }
                        Err(ExtractError::Py(e)) => return Err(e),
                    }
                } else {
                    Vec::new()
                };
                let dropped = if t.len() > 5 && !t.get_item(5)?.is_none() {
                    t.get_item(5)?.extract::<u32>().unwrap_or(0)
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
                    l.get_item(2)?.extract::<u32>().unwrap_or(1)
                } else {
                    1
                };
                let ts = if l.len() > 3 && !l.get_item(3)?.is_none() {
                    let s = l.get_item(3)?.extract::<String>()?;
                    if s.len() > max_frame {
                        self.inner.writer.record_drop(SignalKind::Traces, s.len());
                        all_extracted_ok = false;
                        continue;
                    }
                    s
                } else {
                    String::new()
                };
                let attrs = if l.len() > 4 {
                    match py_to_raw_attrs(Some(&l.get_item(4)?), &mut link_budget) {
                        Ok(a) => a,
                        Err(ExtractError::BudgetExceeded(est)) => {
                            self.inner.writer.record_drop(SignalKind::Traces, est);
                            all_extracted_ok = false;
                            continue;
                        }
                        Err(ExtractError::Py(e)) => return Err(e),
                    }
                } else {
                    Vec::new()
                };
                let dropped = if l.len() > 5 && !l.get_item(5)?.is_none() {
                    l.get_item(5)?.extract::<u32>().unwrap_or(0)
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
                if ts.len() > max_frame {
                    self.inner.writer.record_drop(SignalKind::Traces, ts.len());
                    all_extracted_ok = false;
                    continue;
                }
                let attrs = match item.getattr("attributes") {
                    Ok(a) => match py_to_raw_attrs(Some(&a), &mut link_budget) {
                        Ok(v) => v,
                        Err(ExtractError::BudgetExceeded(est)) => {
                            self.inner.writer.record_drop(SignalKind::Traces, est);
                            all_extracted_ok = false;
                            continue;
                        }
                        Err(ExtractError::Py(e)) => return Err(e),
                    },
                    Err(_) => Vec::new(),
                };
                (ctx.trace_id, ctx.span_id, ctx.flags, ts, attrs, 0)
            };
            extracted.push(ExtractedLink {
                trace_id: parsed.0,
                span_id: parsed.1,
                flags: parsed.2,
                dropped_attributes_count: parsed.5,
                trace_state: parsed.3,
                attrs: parsed.4,
            });
        }

        if extracted.is_empty() {
            return Ok(all_extracted_ok);
        }

        let inner = Arc::clone(&self.inner);
        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut all_ok = all_extracted_ok;

            // Emit each link (splitting if needed per Spec Section 2.2) with zero dict spilling
            for link in &extracted {
                if !inner.is_usable() {
                    return false;
                }
                let est_payload = 76usize
                    .saturating_add(link.trace_state.len())
                    .saturating_add(encoded_attrs_size(&link.attrs));
                if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                    all_ok = false;
                    continue;
                }
                let owned_attrs = match intern_attrs(&link.attrs, inner.writer.dict()) {
                    Ok(a) => a,
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Traces, est_payload);
                        all_ok = false;
                        continue;
                    }
                };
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
            all_ok
        }))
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
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let est_payload = 44usize.saturating_add(
            status_message
                .map(|s| 2usize.saturating_add(s.len()))
                .unwrap_or(0),
        );
        if est_payload > max_frame {
            self.inner
                .writer
                .record_drop(SignalKind::Traces, est_payload);
            return Ok(false);
        }
        let msg_owned = status_message.map(str::to_owned);
        let sc = validate_status_code(status_code);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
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
        timestamp_ns: Option<&Bound<'_, PyAny>>,
        attrs: Option<&Bound<'_, PyAny>>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<bool> {
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let tid = py_extract_trace_id(trace_id)?;
        let sid = py_extract_span_id(span_id)?;
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let base_est = 40usize
            .saturating_add(if dropped_attributes_count.is_some() {
                4
            } else {
                0
            })
            .saturating_add(2)
            .saturating_add(name.len());
        if base_est > max_frame {
            self.inner.writer.record_drop(SignalKind::Traces, base_est);
            return Ok(false);
        }
        let mut budget = ExtractionBudget::for_frame(max_frame);
        let raw_attrs = match py_to_raw_attrs(attrs, &mut budget) {
            Ok(a) => a,
            Err(ExtractError::BudgetExceeded(est)) => {
                self.inner
                    .writer
                    .record_drop(SignalKind::Traces, base_est.saturating_add(est));
                return Ok(false);
            }
            Err(ExtractError::Py(e)) => return Err(e),
        };
        let ts_opt = extract_opt_u64_clamped(timestamp_ns)?;
        let name_owned = name.to_owned();
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
            let est_payload = base_est.saturating_add(encoded_attrs_size(&raw_attrs));
            if !inner.check_payload_fits(SignalKind::Traces, est_payload) {
                return false;
            }
            let owned_attrs = match intern_attrs(&raw_attrs, inner.writer.dict()) {
                Ok(a) => a,
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Traces, est_payload);
                    return false;
                }
            };
            let max_len = inner.writer.max_frame_size(SignalKind::Traces) as usize;
            let mut buf = vec![0u8; max_len];
            let ts = ts_opt.unwrap_or_else(now_unix_nanos);

            with_tlv_refs(&owned_attrs, None, |tlv_refs, _| {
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
            })
        }))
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
        time_unix_nano: Option<&Bound<'_, PyAny>>,
        observed_time_unix_nano: Option<&Bound<'_, PyAny>>,
        span_context: Option<&Bound<'_, PyAny>>,
        attrs: Option<&Bound<'_, PyAny>>,
        dropped_attributes_count: Option<u32>,
    ) -> PyResult<bool> {
        if severity_number > 24 {
            return Err(PyValueError::new_err(format!(
                "severity_number must be in 0..=24, got {severity_number}"
            )));
        }
        if !self.inner.is_usable() {
            return Ok(false);
        }
        let max_frame = self.inner.writer.max_frame_size(SignalKind::Logs) as usize;
        let sev_text_ref = severity_text.filter(|s| !s.is_empty());
        let ev_name_ref = event_name.filter(|s| !s.is_empty());
        let sev_len = sev_text_ref
            .map(|s| 2usize.saturating_add(s.len()))
            .unwrap_or(0);
        if sev_len > max_frame || ev_name_ref.map(|s| s.len()).unwrap_or(0) > 65_536 {
            self.inner.writer.record_drop(
                SignalKind::Logs,
                sev_len.max(ev_name_ref.map(|s| s.len()).unwrap_or(0)),
            );
            return Ok(false);
        }

        let mut budget = ExtractionBudget::for_frame(max_frame);
        let raw_body = match body {
            Some(b) if !b.is_none() => match py_to_raw_value(b, 0, &mut budget) {
                Ok(v) => Some(v),
                Err(ExtractError::BudgetExceeded(est)) => {
                    self.inner.writer.record_drop(SignalKind::Logs, est);
                    return Ok(false);
                }
                Err(ExtractError::Py(e)) => return Err(e),
            },
            _ => None,
        };
        let raw_attrs = match py_to_raw_attrs(attrs, &mut budget) {
            Ok(a) => a,
            Err(ExtractError::BudgetExceeded(est)) => {
                self.inner.writer.record_drop(SignalKind::Logs, est);
                return Ok(false);
            }
            Err(ExtractError::Py(e)) => return Err(e),
        };
        let t_ns_opt = extract_opt_u64_clamped(time_unix_nano)?;
        let obs_ns_opt = extract_opt_u64_clamped(observed_time_unix_nano)?;
        let span_ctx = py_extract_span_context(span_context)?;
        let sev_text_owned = sev_text_ref.map(str::to_owned);
        let ev_name_owned = ev_name_ref.map(str::to_owned);
        let inner = Arc::clone(&self.inner);

        Ok(py.detach(move || {
            if !inner.is_usable() {
                return false;
            }
            let now = now_unix_nanos();
            let t_ns = t_ns_opt.unwrap_or(now);
            let obs_ns = obs_ns_opt.or(Some(now));

            // Exact pre-interning size check: ZERO dictionary spilling for oversized logs!
            let est_payload = 16usize
                .saturating_add(if obs_ns.is_some() { 8 } else { 0 })
                .saturating_add(if ev_name_owned.is_some() { 4 } else { 0 })
                .saturating_add(if dropped_attributes_count.is_some() {
                    4
                } else {
                    0
                })
                .saturating_add(if span_ctx.is_some() { 28 } else { 0 })
                .saturating_add(
                    sev_text_owned
                        .as_ref()
                        .map(|s| 2usize.saturating_add(s.len()))
                        .unwrap_or(0),
                )
                .saturating_add(
                    raw_body
                        .as_ref()
                        .map(RawValue::encoded_any_size)
                        .unwrap_or(0),
                )
                .saturating_add(encoded_attrs_size(&raw_attrs));
            if !inner.check_payload_fits(SignalKind::Logs, est_payload) {
                return false;
            }

            let d = inner.writer.dict();
            let event_name_ref = match ev_name_owned.as_deref() {
                Some(name) => match d.intern_string(name) {
                    Ok(r) => Some(r),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Logs, est_payload);
                        return false;
                    }
                },
                None => None,
            };
            let owned_body = match raw_body.as_ref() {
                Some(b) => match b.intern(d) {
                    Ok(v) => Some(v),
                    Err(_) => {
                        inner.writer.record_drop(SignalKind::Logs, est_payload);
                        return false;
                    }
                },
                None => None,
            };
            let owned_attrs = match intern_attrs(&raw_attrs, d) {
                Ok(a) => a,
                Err(_) => {
                    inner.writer.record_drop(SignalKind::Logs, est_payload);
                    return false;
                }
            };

            let max_len = inner.writer.max_frame_size(SignalKind::Logs) as usize;
            let mut buf = vec![0u8; max_len];

            with_tlv_refs(&owned_attrs, owned_body.as_ref(), |tlv_refs, body_ref| {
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
            })
        }))
    }

    /// Generates a fast non-zero 128-bit Trace ID using the thread-local Rust xorshift64* PRNG.
    fn next_trace_id(&self) -> u128 {
        u128::from_be_bytes(standalone_next_trace_id())
    }

    /// Generates a fast non-zero 64-bit Span ID using the thread-local Rust xorshift64* PRNG.
    fn next_span_id(&self) -> u64 {
        u64::from_be_bytes(standalone_next_span_id())
    }

    /// Flushes any staged Codec `0x02` metrics immediately to mmap and wakes the collector.
    fn flush(&self, py: Python<'_>) {
        if !self.inner.is_usable() {
            return;
        }
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.flush_internal());
    }

    /// Gracefully flushes all pending data and transitions `producer_state` to `CLOSED (3)`.
    fn shutdown(&self, py: Python<'_>) {
        let inner = Arc::clone(&self.inner);
        py.detach(move || inner.shutdown_internal(true));
    }
}
