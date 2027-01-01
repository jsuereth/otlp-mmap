#![deny(unsafe_code)]

//! `otlp-mmap-sdk`: Ergonomic, zero-protobuf Rust OpenTelemetry producer SDK
//! built directly over `otlp-mmap-core`.
//!
//! Features:
//! - 4 normative sizing presets (`2/8/32/128 MiB`, default `Standard8MiB`)
//! - Thread-local SPSC shard leasing with automatic Aeron MPSC overflow spill
//! - `AttributeSet` interning cache for O(1) collector lookups and ~18–22 B/row metrics
//! - Crash-immediate Codec `0x01` Traces & Logs (0 committed events lost on `SIGKILL`)
//! - Bounded Codec `0x02` Metrics micro-batcher (`<= 2 ms` flush + `Drop`/shutdown flush)

use ahash::AHashMap;
use opentelemetry::{otel_error, otel_warn};
use otlp_mmap_core::codec01::{
    LinkRecordWrite, LogEventWrite, MeasurementWrite, MetricValue, SpanEventBodyWrite,
    SpanEventWrite, encode_log_event, encode_measurement, encode_span_event,
};
use otlp_mmap_core::codec02::MetricsBatchBuilder;
use otlp_mmap_core::dict_codec::{
    AggregationConfig, AttributeSetEntry, MetricRefEntry, ResourceEntry, ScopeEntry, Temporality,
};
use otlp_mmap_core::error::{CoreError, RingWriteError};
use otlp_mmap_core::file::{MmapWriter, SpscShardLease};
use otlp_mmap_core::layout::{CodecId, SignalKind};
use otlp_mmap_core::shm::now_unix_nanos;
use otlp_mmap_core::tlv::{AnyValueRef, OwnedAnyValue, OwnedTlvAttr, TlvAttrRef};

pub use otlp_mmap_core::file::{OverflowConfig, OverflowMode, OverflowProfile};
pub use otlp_mmap_core::layout::{FileConfig, FilePriority, SizingPreset};
pub use otlp_mmap_core::tlv::SpanContext;

pub mod otel;
mod ratelimit;
mod resource;

use parking_lot::Mutex;
use ratelimit::ErrorRateLimiter;
pub use resource::{TELEMETRY_SDK_LANGUAGE, TELEMETRY_SDK_NAME, TELEMETRY_SDK_VERSION};
use std::cell::RefCell;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Attribute value accepted by SDK builders.
#[derive(Debug, Clone, PartialEq)]
pub enum AttrValue {
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
}

impl From<&str> for AttrValue {
    fn from(s: &str) -> Self {
        Self::String(s.to_owned())
    }
}

impl From<String> for AttrValue {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<bool> for AttrValue {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<i64> for AttrValue {
    fn from(i: i64) -> Self {
        Self::Int(i)
    }
}

impl From<i32> for AttrValue {
    fn from(i: i32) -> Self {
        Self::Int(i as i64)
    }
}

impl From<f64> for AttrValue {
    fn from(d: f64) -> Self {
        Self::Double(d)
    }
}

impl AttrValue {
    fn to_owned_any(&self) -> OwnedAnyValue {
        match self {
            Self::String(s) => OwnedAnyValue::String(s.clone()),
            Self::Bool(b) => OwnedAnyValue::Bool(*b),
            Self::Int(i) => OwnedAnyValue::Int(*i),
            Self::Double(d) => OwnedAnyValue::Double(*d),
            Self::Bytes(b) => OwnedAnyValue::Bytes(b.clone()),
        }
    }

    fn as_any_ref(&self) -> AnyValueRef<'_> {
        match self {
            Self::String(s) => AnyValueRef::String(s.as_str()),
            Self::Bool(b) => AnyValueRef::Bool(*b),
            Self::Int(i) => AnyValueRef::Int(*i),
            Self::Double(d) => AnyValueRef::Double(*d),
            Self::Bytes(b) => AnyValueRef::Bytes(b.as_slice()),
        }
    }
}

/// Configuration for initializing an [`OtlpMmapSdk`] instance.
#[derive(Debug, Clone)]
pub struct SdkConfig {
    pub file_config: FileConfig,
    pub service_name: String,
    pub resource_attributes: Vec<(String, AttrValue)>,
    /// Maximum rows accumulated in the Codec `0x02` metrics micro-batcher before immediate flush.
    pub metrics_batch_rows: usize,
    /// Maximum time (default `2 ms`) before flushing pending Codec `0x02` metric rows.
    pub metrics_flush_interval: Duration,
    /// Whether to use Codec `0x02` micro-batching for metrics (default `true`).
    pub use_columnar_metrics: bool,
    /// Configurable per-lane overflow and backpressure policy (ADR-010).
    pub overflow_config: OverflowConfig,
}

impl SdkConfig {
    pub fn with_preset(preset: SizingPreset, service_name: impl Into<String>) -> Self {
        Self {
            file_config: FileConfig::from_preset(preset),
            service_name: service_name.into(),
            resource_attributes: Vec::new(),
            metrics_batch_rows: 16,
            metrics_flush_interval: Duration::from_millis(2),
            use_columnar_metrics: true,
            overflow_config: OverflowConfig::from_env(),
        }
    }
}

impl Default for SdkConfig {
    fn default() -> Self {
        Self::with_preset(SizingPreset::Standard8MiB, "")
    }
}

/// Thread-local SPSC shard leases keyed by `file_generation` so multiple SDK instances
/// or rotations never alias shards and threads release leases automatically on exit.
pub(crate) struct ThreadLocalLeases {
    generation: u64,
    pub(crate) metrics: Option<SpscShardLease>,
    pub(crate) traces: Option<SpscShardLease>,
    pub(crate) logs: Option<SpscShardLease>,
    rng_state: u64,
}

impl ThreadLocalLeases {
    fn new(generation: u64, writer: &MmapWriter) -> Self {
        let seed = now_unix_nanos()
            ^ ((std::process::id() as u64) << 32)
            ^ (generation.rotate_left(17))
            ^ 0x9E37_79B9_7F4A_7C15;
        Self {
            generation,
            metrics: writer.lease_spsc_shard(SignalKind::Metrics),
            traces: writer.lease_spsc_shard(SignalKind::Traces),
            logs: writer.lease_spsc_shard(SignalKind::Logs),
            rng_state: if seed == 0 {
                0xCAFE_BABE_DEAD_BEEF
            } else {
                seed
            },
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        // Fast xorshift64* PRNG (zero OS syscalls per span — ADR-006)
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[inline]
    pub(crate) fn next_trace_id(&mut self) -> [u8; 16] {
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
    pub(crate) fn next_span_id(&mut self) -> [u8; 8] {
        let mut a = self.next_u64();
        if a == 0 {
            a = 1;
        }
        a.to_le_bytes()
    }
}

thread_local! {
    static TL_LEASES: RefCell<Option<ThreadLocalLeases>> = const { RefCell::new(None) };
}

pub(crate) fn with_tl_leases<R>(
    writer: &MmapWriter,
    f: impl FnOnce(&mut ThreadLocalLeases) -> R,
) -> R {
    let generation = writer.header().file_generation;
    TL_LEASES.with(|cell| {
        let mut guard = cell.borrow_mut();
        let needs_init = match guard.as_ref() {
            Some(l) => l.generation != generation,
            None => true,
        };
        if needs_init {
            *guard = Some(ThreadLocalLeases::new(generation, writer));
        }
        f(guard.as_mut().expect("initialized"))
    })
}

pub(crate) struct MetricsBatchState {
    pub(crate) builder: MetricsBatchBuilder,
    scratch: Vec<u8>,
    pub(crate) batch_rows: usize,
}

impl MetricsBatchState {
    pub(crate) fn new(max_frame_size: usize, batch_rows: usize) -> Self {
        Self {
            builder: MetricsBatchBuilder::new(max_frame_size),
            scratch: vec![0u8; max_frame_size],
            batch_rows: batch_rows.clamp(1, 256),
        }
    }

    pub(crate) fn flush(
        &mut self,
        writer: &MmapWriter,
        err_limiter: &ErrorRateLimiter,
    ) -> Result<(), RingWriteError> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let res = match self.builder.finish(&mut self.scratch) {
            Ok(len) => {
                let r = with_tl_leases(writer, |tl| {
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
            Err(err) => {
                if let Some(suppressed) = err_limiter.try_acquire() {
                    otel_warn!(
                        name: "OtlpMmap.Metrics.BatchEncodeFailed",
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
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

struct SdkInner {
    writer: Arc<MmapWriter>,
    resource_ref: u32,
    use_columnar_metrics: bool,
    metrics_batch: Arc<Mutex<MetricsBatchState>>,
    attr_set_cache: Mutex<AHashMap<Vec<(u32, String)>, u32>>,
    write_err_limiter: Arc<ErrorRateLimiter>,
    shutdown: Arc<AtomicBool>,
    flush_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for SdkInner {
    fn drop(&mut self) {
        self.shutdown_internal();
    }
}

impl SdkInner {
    fn shutdown_internal(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(handle) = self.flush_thread.lock().take()
            && handle.join().is_err()
        {
            otel_error!(
                name: "OtlpMmap.Shutdown.FlushThreadPanicked",
                message = "OTLP-MMAP background metrics flush thread panicked"
            );
        }
        self.writer.mark_draining();
        if let Err(err) = self
            .metrics_batch
            .lock()
            .flush(&self.writer, &self.write_err_limiter)
        {
            otel::log_ring_write_error("metrics", err, &self.write_err_limiter);
        }
        self.writer.close();
    }

    fn flush_metrics(&self) {
        if let Err(err) = self
            .metrics_batch
            .lock()
            .flush(&self.writer, &self.write_err_limiter)
        {
            otel::log_ring_write_error("metrics", err, &self.write_err_limiter);
        }
    }

    fn intern_key(&self, key: &str) -> Result<u32, CoreError> {
        Ok(self.writer.dict().intern_string(key)?)
    }

    fn write_trace_frame(&self, payload: &[u8]) -> Result<(), RingWriteError> {
        with_tl_leases(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.traces.as_mut(),
                SignalKind::Traces,
                CodecId::CompactBinary,
                payload,
            )
        })
    }

    fn write_log_frame(&self, payload: &[u8]) -> Result<(), RingWriteError> {
        with_tl_leases(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.logs.as_mut(),
                SignalKind::Logs,
                CodecId::CompactBinary,
                payload,
            )
        })
    }

    fn write_metric_measurement(
        &self,
        metric_ref: u32,
        time_unix_nano: u64,
        value: MetricValue,
        attr_set_ref: Option<u32>,
        attrs: &[(u32, &AttrValue)],
    ) -> Result<(), RingWriteError> {
        let tlv_refs: Vec<TlvAttrRef<'_>> = attrs
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();

        if self.use_columnar_metrics {
            let mut batch = self.metrics_batch.lock();
            match batch.builder.try_push(
                metric_ref,
                time_unix_nano,
                value,
                false,
                attr_set_ref,
                None,
                &tlv_refs,
            ) {
                Ok(true) => {
                    if batch.builder.len() >= batch.batch_rows {
                        batch.flush(&self.writer, &self.write_err_limiter)?;
                    }
                    return Ok(());
                }
                Ok(false) => {
                    batch.flush(&self.writer, &self.write_err_limiter)?;
                    if batch
                        .builder
                        .try_push(
                            metric_ref,
                            time_unix_nano,
                            value,
                            false,
                            attr_set_ref,
                            None,
                            &tlv_refs,
                        )
                        .unwrap_or(false)
                    {
                        return Ok(());
                    }
                }
                Err(_) => {
                    // Fall through to Codec 0x01 single-record encoding
                }
            }
        }

        let max_len = self.writer.max_frame_size(SignalKind::Metrics) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_measurement(
            &mut buf,
            &MeasurementWrite {
                metric_ref,
                time_unix_nano,
                value,
                no_recorded_value: false,
                attr_set_ref,
                span_context: None,
                attrs: &tlv_refs,
            },
        )
        .map_err(|_| RingWriteError::MessageTooLarge {
            frame_len: max_len + 1,
            max_frame_size: max_len as u32,
        })?;
        with_tl_leases(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.metrics.as_mut(),
                SignalKind::Metrics,
                CodecId::CompactBinary,
                &buf[..len],
            )
        })
    }
}

/// Top-level Rust OpenTelemetry producer SDK backed by an OTLP-MMAP v2 file.
#[derive(Clone)]
pub struct OtlpMmapSdk {
    inner: Arc<SdkInner>,
}

impl OtlpMmapSdk {
    /// Creates a new OTLP-MMAP v2 file and initializes the SDK with background metric batch flushing.
    pub fn create(path: impl AsRef<Path>, config: SdkConfig) -> Result<Self, CoreError> {
        let writer = Arc::new(MmapWriter::create_with_overflow(
            path,
            config.file_config.clone(),
            config.overflow_config.clone(),
        )?);
        let d = writer.dict();

        let resolved_attrs = resource::resolve_native_resource_attributes(
            &config.service_name,
            config.resource_attributes,
        );
        let mut res_attrs = Vec::with_capacity(resolved_attrs.len());
        for (k, v) in resolved_attrs {
            if k.is_empty() {
                continue;
            }
            let kr = d.intern_string(&k)?;
            res_attrs.push(OwnedTlvAttr {
                key_ref: kr as u64,
                value: v.to_owned_any(),
            });
        }
        let resource_ref = d.write_resource(&ResourceEntry {
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: res_attrs,
            entity_refs: vec![],
        })?;

        let metrics_max_frame = writer.max_frame_size(SignalKind::Metrics) as usize;
        let metrics_batch = Arc::new(Mutex::new(MetricsBatchState::new(
            metrics_max_frame,
            config.metrics_batch_rows,
        )));
        let write_err_limiter = Arc::new(ErrorRateLimiter::with_defaults());
        let shutdown = Arc::new(AtomicBool::new(false));

        let flush_thread = if config.use_columnar_metrics {
            let w = Arc::clone(&writer);
            let mb = Arc::clone(&metrics_batch);
            let wl = Arc::clone(&write_err_limiter);
            let sd = Arc::clone(&shutdown);
            let interval = config
                .metrics_flush_interval
                .max(Duration::from_micros(250));
            Some(std::thread::spawn(move || {
                let mut heartbeat_ticks = 0u32;
                while !sd.load(Ordering::Acquire) {
                    std::thread::sleep(interval);
                    if sd.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(err) = mb.lock().flush(&w, &wl) {
                        otel::log_ring_write_error("metrics", err, &wl);
                    }
                    heartbeat_ticks += 1;
                    if heartbeat_ticks >= 500 {
                        w.update_heartbeat();
                        heartbeat_ticks = 0;
                    }
                }
            }))
        } else {
            None
        };

        Ok(Self {
            inner: Arc::new(SdkInner {
                writer,
                resource_ref,
                use_columnar_metrics: config.use_columnar_metrics,
                metrics_batch,
                attr_set_cache: Mutex::new(AHashMap::with_capacity(64)),
                write_err_limiter,
                shutdown,
                flush_thread: Mutex::new(flush_thread),
            }),
        })
    }

    pub fn writer(&self) -> &Arc<MmapWriter> {
        &self.inner.writer
    }

    /// Registers an `InstrumentationScope` and returns its Dictionary v2 `scope_ref`.
    pub fn register_scope(&self, name: &str, version: &str) -> Result<u32, CoreError> {
        let d = self.inner.writer.dict();
        let name_ref = d.intern_string(name)?;
        let version_ref = d.intern_string(version)?;
        Ok(d.write_scope(&ScopeEntry {
            resource_ref: self.inner.resource_ref,
            name_ref,
            version_ref,
            schema_url_ref: 0,
            dropped_attributes_count: 0,
            attributes: vec![],
        })?)
    }

    /// Interns a canonical sorted `AttributeSet` (`entry_kind = 5`) into Dictionary v2,
    /// returning its `attr_set_ref: u32` for O(1) steady-state metric recording (`0` if empty
    /// after dropping invalid empty keys).
    pub fn intern_attribute_set(&self, attrs: &[(&str, AttrValue)]) -> Result<u32, CoreError> {
        let mut sorted: Vec<(&str, &AttrValue)> = attrs
            .iter()
            .filter(|(k, _)| !k.is_empty())
            .map(|(k, v)| (*k, v))
            .collect();
        if sorted.is_empty() {
            return Ok(0);
        }
        sorted.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

        let mut cache_key = Vec::with_capacity(sorted.len());
        let mut owned_attrs = Vec::with_capacity(sorted.len());
        for (k, v) in sorted {
            let kr = self.inner.intern_key(k)?;
            cache_key.push((kr, format!("{v:?}")));
            owned_attrs.push(OwnedTlvAttr {
                key_ref: kr as u64,
                value: v.to_owned_any(),
            });
        }

        {
            let cache = self.inner.attr_set_cache.lock();
            if let Some(&r) = cache.get(&cache_key) {
                return Ok(r);
            }
        }
        let r = self
            .inner
            .writer
            .dict()
            .write_attribute_set(&AttributeSetEntry {
                attributes: owned_attrs,
            })?;
        self.inner.attr_set_cache.lock().insert(cache_key, r);
        Ok(r)
    }

    pub fn tracer(&self, name: &str, version: &str) -> Result<Tracer, CoreError> {
        let scope_ref = self.register_scope(name, version)?;
        Ok(Tracer {
            inner: Arc::clone(&self.inner),
            scope_ref,
        })
    }

    pub fn meter(&self, name: &str, version: &str) -> Result<Meter, CoreError> {
        let scope_ref = self.register_scope(name, version)?;
        Ok(Meter {
            inner: Arc::clone(&self.inner),
            scope_ref,
        })
    }

    pub fn logger(&self, name: &str, version: &str) -> Result<Logger, CoreError> {
        let scope_ref = self.register_scope(name, version)?;
        Ok(Logger {
            inner: Arc::clone(&self.inner),
            scope_ref,
        })
    }

    /// Flushes any staged Codec `0x02` metrics immediately to mmap.
    pub fn flush(&self) {
        self.inner.flush_metrics();
        self.inner.writer.notify_collector();
    }

    /// Gracefully flushes all pending data and transitions `producer_state` to `CLOSED`.
    pub fn shutdown(&self) {
        self.inner.shutdown_internal();
    }
}

// ============================================================================
// Traces API (Crash-Immediate Codec 0x01)
// ============================================================================

/// Span status codes matching OTLP `StatusCode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SpanStatus {
    Unset = 0,
    Ok = 1,
    Error = 2,
}

/// Span kind matching OTLP `SpanKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SpanKind {
    Unspecified = 0,
    Internal = 1,
    Server = 2,
    Client = 3,
    Producer = 4,
    Consumer = 5,
}

#[derive(Clone)]
pub struct Tracer {
    inner: Arc<SdkInner>,
    scope_ref: u32,
}

impl Tracer {
    /// Starts a new root or child span and commits `StartSpan` immediately to mmap (Codec `0x01`).
    pub fn start_span(
        &self,
        name: &str,
        kind: SpanKind,
        parent: Option<SpanContext>,
        attrs: &[(&str, AttrValue)],
    ) -> Result<Span, CoreError> {
        let (trace_id, span_id, parent_span_id) = with_tl_leases(&self.inner.writer, |tl| {
            let sid = tl.next_span_id();
            let (tid, psid) = match parent {
                Some(p) => (p.trace_id, Some(p.span_id)),
                None => (tl.next_trace_id(), None),
            };
            (tid, sid, psid)
        });
        let raw_flags = match parent {
            Some(p) => p.flags & 0x03,
            None => 0x03,
        };
        let start_ns = now_unix_nanos();
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            let kr = self.inner.intern_key(k)?;
            resolved.push((kr, v));
        }
        let tlv_refs: Vec<TlvAttrRef<'_>> = resolved
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();

        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id,
                span_id,
                timestamp_ns: start_ns,
                body: SpanEventBodyWrite::StartSpan {
                    span_kind: kind as u8,
                    flags: raw_flags,
                    parent_span_id,
                    dropped_attributes_count: None,
                    name,
                    trace_state: None,
                    attrs: &tlv_refs,
                },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;

        Ok(Span {
            inner: Arc::clone(&self.inner),
            scope_ref: self.scope_ref,
            trace_id,
            span_id,
            flags: raw_flags,
            ended: false,
        })
    }
}

/// Active span handle emitting crash-immediate Codec `0x01` events.
pub struct Span {
    inner: Arc<SdkInner>,
    scope_ref: u32,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    flags: u32,
    ended: bool,
}

impl Span {
    pub fn context(&self) -> SpanContext {
        SpanContext {
            trace_id: self.trace_id,
            span_id: self.span_id,
            flags: self.flags,
        }
    }

    pub fn set_name(&self, name: &str) -> Result<(), CoreError> {
        let mut buf = [0u8; 1024];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: 0,
                body: SpanEventBodyWrite::ChangeSpanName { name },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn set_attributes(&self, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        if resolved.is_empty() {
            return Ok(());
        }
        let tlv_refs: Vec<TlvAttrRef<'_>> = resolved
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: 0,
                body: SpanEventBodyWrite::UpdateAttributes {
                    dropped_attributes_count: None,
                    attrs: &tlv_refs,
                },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn add_event(&self, name: &str, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        let tlv_refs: Vec<TlvAttrRef<'_>> = resolved
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: now_unix_nanos(),
                body: SpanEventBodyWrite::AddEvent {
                    dropped_attributes_count: None,
                    name,
                    attrs: &tlv_refs,
                },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn add_link(&self, ctx: SpanContext, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        let tlv_refs: Vec<TlvAttrRef<'_>> = resolved
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();
        let links = [LinkRecordWrite {
            trace_id: ctx.trace_id,
            span_id: ctx.span_id,
            flags: ctx.flags,
            dropped_attributes_count: 0,
            trace_state: "",
            attrs: &tlv_refs,
        }];
        let max_len = self.inner.writer.max_frame_size(SignalKind::Traces) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: 0,
                body: SpanEventBodyWrite::AddLink { links: &links },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn set_status(&self, status: SpanStatus, message: Option<&str>) -> Result<(), CoreError> {
        let mut buf = [0u8; 1024];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: 0,
                body: SpanEventBodyWrite::SetStatus {
                    status_code: status as u8,
                    status_message: message,
                },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn end_with_status(
        mut self,
        status: SpanStatus,
        message: Option<&str>,
    ) -> Result<(), CoreError> {
        self.ended = true;
        let mut buf = [0u8; 1024];
        let len = encode_span_event(
            &mut buf,
            &SpanEventWrite {
                scope_ref: self.scope_ref,
                trace_id: self.trace_id,
                span_id: self.span_id,
                timestamp_ns: now_unix_nanos(),
                body: SpanEventBodyWrite::EndSpan {
                    status_code: status as u8,
                    dropped_counts: None,
                    status_message: message,
                },
            },
        )?;
        self.inner.write_trace_frame(&buf[..len])?;
        Ok(())
    }

    pub fn end(self) -> Result<(), CoreError> {
        self.end_with_status(SpanStatus::Unset, None)
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        if !self.ended {
            self.ended = true;
            let mut buf = [0u8; 128];
            match encode_span_event(
                &mut buf,
                &SpanEventWrite {
                    scope_ref: self.scope_ref,
                    trace_id: self.trace_id,
                    span_id: self.span_id,
                    timestamp_ns: now_unix_nanos(),
                    body: SpanEventBodyWrite::EndSpan {
                        status_code: SpanStatus::Unset as u8,
                        dropped_counts: None,
                        status_message: None,
                    },
                },
            ) {
                Ok(len) => {
                    if let Err(err) = self.inner.write_trace_frame(&buf[..len]) {
                        otel::log_ring_write_error("traces", err, &self.inner.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Traces.EncodeFailed",
                            event = "drop_end_span",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        }
    }
}

// ============================================================================
// Metrics API (Bounded Codec 0x02 Micro-Batcher + AttributeSet Support)
// ============================================================================

#[derive(Clone)]
pub struct Meter {
    inner: Arc<SdkInner>,
    scope_ref: u32,
}

impl Meter {
    pub fn u64_counter(
        &self,
        name: &str,
        description: &str,
        unit: &str,
    ) -> Result<Counter, CoreError> {
        let metric_ref = self.register_metric(
            name,
            description,
            unit,
            Temporality::Cumulative,
            AggregationConfig::Sum { is_monotonic: true },
        )?;
        Ok(Counter {
            inner: Arc::clone(&self.inner),
            metric_ref,
        })
    }

    pub fn f64_gauge(&self, name: &str, description: &str, unit: &str) -> Result<Gauge, CoreError> {
        let metric_ref = self.register_metric(
            name,
            description,
            unit,
            Temporality::Cumulative,
            AggregationConfig::Gauge,
        )?;
        Ok(Gauge {
            inner: Arc::clone(&self.inner),
            metric_ref,
        })
    }

    pub fn f64_histogram(
        &self,
        name: &str,
        description: &str,
        unit: &str,
        boundaries: Vec<f64>,
    ) -> Result<Histogram, CoreError> {
        let metric_ref = self.register_metric(
            name,
            description,
            unit,
            Temporality::Cumulative,
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries,
            },
        )?;
        Ok(Histogram {
            inner: Arc::clone(&self.inner),
            metric_ref,
        })
    }

    fn register_metric(
        &self,
        name: &str,
        description: &str,
        unit: &str,
        temporality: Temporality,
        aggregation: AggregationConfig,
    ) -> Result<u32, CoreError> {
        let d = self.inner.writer.dict();
        let name_ref = d.intern_string(name)?;
        let description_ref = d.intern_string(description)?;
        let unit_ref = d.intern_string(unit)?;
        Ok(d.write_metric_ref(&MetricRefEntry {
            scope_ref: self.scope_ref,
            name_ref,
            description_ref,
            unit_ref,
            start_time_unix_nano: 0,
            temporality,
            aggregation,
            is_async: false,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        })?)
    }
}

#[derive(Clone)]
pub struct Counter {
    inner: Arc<SdkInner>,
    metric_ref: u32,
}

impl Counter {
    pub fn add(&self, value: i64, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Int(value),
            None,
            &resolved,
        )?;
        Ok(())
    }

    /// Steady-state fast path using a pre-interned `AttributeSet` ref (`0` attribute encoding!).
    pub fn add_with_attr_set(&self, value: i64, attr_set_ref: u32) -> Result<(), CoreError> {
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Int(value),
            (attr_set_ref != 0).then_some(attr_set_ref),
            &[],
        )?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct Gauge {
    inner: Arc<SdkInner>,
    metric_ref: u32,
}

impl Gauge {
    pub fn record(&self, value: f64, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Double(value),
            None,
            &resolved,
        )?;
        Ok(())
    }

    pub fn record_with_attr_set(&self, value: f64, attr_set_ref: u32) -> Result<(), CoreError> {
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Double(value),
            (attr_set_ref != 0).then_some(attr_set_ref),
            &[],
        )?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct Histogram {
    inner: Arc<SdkInner>,
    metric_ref: u32,
}

impl Histogram {
    pub fn record(&self, value: f64, attrs: &[(&str, AttrValue)]) -> Result<(), CoreError> {
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Double(value),
            None,
            &resolved,
        )?;
        Ok(())
    }

    pub fn record_with_attr_set(&self, value: f64, attr_set_ref: u32) -> Result<(), CoreError> {
        self.inner.write_metric_measurement(
            self.metric_ref,
            now_unix_nanos(),
            MetricValue::Double(value),
            (attr_set_ref != 0).then_some(attr_set_ref),
            &[],
        )?;
        Ok(())
    }
}

// ============================================================================
// Logs API (Crash-Immediate Codec 0x01)
// ============================================================================

#[derive(Clone)]
pub struct Logger {
    inner: Arc<SdkInner>,
    scope_ref: u32,
}

impl Logger {
    #[allow(clippy::too_many_arguments)]
    pub fn emit(
        &self,
        event_name: Option<&str>,
        severity_number: u8,
        severity_text: Option<&str>,
        body: Option<&AttrValue>,
        span_context: Option<SpanContext>,
        attrs: &[(&str, AttrValue)],
    ) -> Result<(), CoreError> {
        let now = now_unix_nanos();
        let event_name_ref = match event_name {
            Some(s) if !s.is_empty() => Some(self.inner.intern_key(s)?),
            _ => None,
        };
        let mut resolved = Vec::with_capacity(attrs.len());
        for (k, v) in attrs {
            if k.is_empty() {
                continue;
            }
            resolved.push((self.inner.intern_key(k)?, v));
        }
        let tlv_refs: Vec<TlvAttrRef<'_>> = resolved
            .iter()
            .map(|(k, v)| TlvAttrRef::new(*k as u64, v.as_any_ref()))
            .collect();

        let max_len = self.inner.writer.max_frame_size(SignalKind::Logs) as usize;
        let mut buf = vec![0u8; max_len];
        let len = encode_log_event(
            &mut buf,
            &LogEventWrite {
                scope_ref: self.scope_ref,
                time_unix_nano: now,
                observed_time_unix_nano: Some(now),
                severity_number,
                severity_text,
                event_name_ref,
                dropped_attributes_count: None,
                span_context,
                body: body.map(AttrValue::as_any_ref),
                attrs: &tlv_refs,
            },
        )?;
        self.inner.write_log_frame(&buf[..len])?;
        Ok(())
    }
}
