//! Official OpenTelemetry Rust API trait implementations backed by OTLP-MMAP v2.
//!
//! Implements:
//! - [`opentelemetry::trace::TracerProvider`], [`opentelemetry::trace::Tracer`], and [`opentelemetry::trace::Span`]
//! - [`opentelemetry::metrics::MeterProvider`] and [`opentelemetry::metrics::InstrumentProvider`] (all sync & async instruments)
//! - [`opentelemetry::logs::LoggerProvider`], [`opentelemetry::logs::Logger`], and [`opentelemetry::logs::LogRecord`]
//!
//! Applications programmed strictly against `opentelemetry::*` traits can drop in
//! [`OtlpMmapProvider`] without changing any instrumentation code.

mod convert;
mod logger;
mod meter;
mod tracer;

pub use logger::{OtlpMmapLogRecord, OtlpMmapLogger, OtlpMmapLoggerProvider};
pub use meter::OtlpMmapMeterProvider;
pub use tracer::{OtlpMmapSpan, OtlpMmapTracer, OtlpMmapTracerProvider};

use crate::ratelimit::ErrorRateLimiter;
use crate::{MetricsBatchState, with_tl_leases};
use ahash::AHashMap;
use convert::{convert_kvs_with_drops, with_tlv_refs};
use opentelemetry::logs::LoggerProvider as OtelLoggerProvider;
use opentelemetry::metrics::MeterProvider as OtelMeterProvider;
use opentelemetry::trace::TracerProvider as OtelTracerProvider;
use opentelemetry::{InstrumentationScope, KeyValue, otel_debug, otel_error, otel_warn};
use otlp_mmap_core::codec01::{MeasurementWrite, MetricValue, encode_measurement};
use otlp_mmap_core::dict_codec::{AttributeSetEntry, EntityRefEntry, ResourceEntry, ScopeEntry};
use otlp_mmap_core::error::{CoreError, RingWriteError};
use otlp_mmap_core::file::{MmapWriter, OverflowConfig, OverflowProfile};
use otlp_mmap_core::layout::{CodecId, FileConfig, SignalKind, SizingPreset};
use otlp_mmap_core::tlv::{OwnedTlvAttr, SpanContext};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const MAX_SCOPE_CACHE: usize = 4096;
const MAX_ATTR_SET_CACHE: usize = 4096;

/// OTel Resource entity reference configuration written into Dictionary v2 `Resource.entity_refs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRefConfig {
    pub schema_url: String,
    pub entity_type: String,
    pub id_keys: Vec<String>,
    pub description_keys: Vec<String>,
}

/// Builder for [`OtlpMmapProvider`].
#[derive(Debug, Clone)]
pub struct OtlpMmapProviderBuilder {
    file_config: FileConfig,
    overflow_config: OverflowConfig,
    service_name: Option<String>,
    resource_schema_url: String,
    resource_attributes: Vec<KeyValue>,
    entity_refs: Vec<EntityRefConfig>,
    metrics_batch_rows: usize,
    metrics_flush_interval: Duration,
    use_columnar_metrics: bool,
    observable_interval: Duration,
}

impl Default for OtlpMmapProviderBuilder {
    fn default() -> Self {
        Self {
            file_config: FileConfig::from_preset(SizingPreset::Standard8MiB),
            overflow_config: OverflowConfig::from_env(),
            service_name: None,
            resource_schema_url: String::new(),
            resource_attributes: Vec::new(),
            entity_refs: Vec::new(),
            metrics_batch_rows: 16,
            metrics_flush_interval: Duration::from_millis(2),
            use_columnar_metrics: true,
            observable_interval: Duration::from_secs(1),
        }
    }
}

impl OtlpMmapProviderBuilder {
    /// Selects one of the 4 normative OTLP-MMAP sizing presets (default: `Standard8MiB`).
    pub fn with_preset(mut self, preset: SizingPreset) -> Self {
        self.file_config = FileConfig::from_preset(preset);
        self
    }

    /// Sets an explicit [`FileConfig`] for the underlying mmap file.
    pub fn with_file_config(mut self, config: FileConfig) -> Self {
        self.file_config = config;
        self
    }

    /// Sets the overflow / backpressure policy.
    pub fn with_overflow_config(mut self, config: OverflowConfig) -> Self {
        self.overflow_config = config;
        self
    }

    /// Selects a named overflow profile ([`OverflowProfile::Production`] or [`OverflowProfile::Critical`]).
    pub fn with_overflow_profile(mut self, profile: OverflowProfile) -> Self {
        self.overflow_config = OverflowConfig::from_profile(profile);
        self
    }

    /// Sets `service.name` on the SDK Resource (unless already provided in `resource_attributes`).
    pub fn with_service_name(mut self, service_name: impl Into<String>) -> Self {
        self.service_name = Some(service_name.into());
        self
    }

    /// Sets the Resource schema URL.
    pub fn with_resource_schema_url(mut self, schema_url: impl Into<String>) -> Self {
        self.resource_schema_url = schema_url.into();
        self
    }

    /// Appends a single Resource attribute.
    pub fn with_resource_attribute(mut self, attr: KeyValue) -> Self {
        self.resource_attributes.push(attr);
        self
    }

    /// Appends multiple Resource attributes.
    pub fn with_resource_attributes<I>(mut self, attrs: I) -> Self
    where
        I: IntoIterator<Item = KeyValue>,
    {
        self.resource_attributes.extend(attrs);
        self
    }

    /// Appends an OpenTelemetry Resource [`EntityRefConfig`].
    pub fn with_entity_ref(mut self, entity_ref: EntityRefConfig) -> Self {
        self.entity_refs.push(entity_ref);
        self
    }

    /// Sets the maximum rows accumulated in Codec `0x02` metric micro-batches before flush.
    pub fn with_metrics_batch_rows(mut self, rows: usize) -> Self {
        self.metrics_batch_rows = rows;
        self
    }

    /// Sets the background Codec `0x02` flush interval (default `2 ms`).
    pub fn with_metrics_flush_interval(mut self, interval: Duration) -> Self {
        self.metrics_flush_interval = interval;
        self
    }

    /// Enables or disables Codec `0x02` columnar micro-batching for metrics (default `true`).
    pub fn with_columnar_metrics(mut self, enabled: bool) -> Self {
        self.use_columnar_metrics = enabled;
        self
    }

    /// Sets the periodic collection interval for async observable metric callbacks.
    ///
    /// Default is `1s`. Set to `Duration::ZERO` to disable background polling and collect
    /// strictly on [`OtlpMmapProvider::flush`] and [`OtlpMmapProvider::shutdown`].
    pub fn with_observable_interval(mut self, interval: Duration) -> Self {
        self.observable_interval = interval;
        self
    }

    /// Creates the OTLP-MMAP v2 shared-memory file at `path` and returns a unified [`OtlpMmapProvider`].
    pub fn build(self, path: impl AsRef<Path>) -> Result<OtlpMmapProvider, CoreError> {
        let writer = Arc::new(MmapWriter::create_with_overflow(
            path,
            self.file_config,
            self.overflow_config,
        )?);
        let d = writer.dict();

        let schema_url_ref = if self.resource_schema_url.is_empty() {
            0
        } else {
            d.intern_string(&self.resource_schema_url)?
        };

        let raw_res_attrs = crate::resource::resolve_otel_resource_attributes(
            self.service_name.as_deref(),
            self.resource_attributes,
        );

        let (res_attrs, dropped_res_attrs) = convert_kvs_with_drops(d, raw_res_attrs.iter());

        let mut entity_refs = Vec::with_capacity(self.entity_refs.len());
        for ent in self.entity_refs {
            let ent_schema_ref = if ent.schema_url.is_empty() {
                0
            } else {
                d.intern_string(&ent.schema_url)?
            };
            let type_ref = d.intern_string(&ent.entity_type)?;
            let mut id_key_refs = Vec::with_capacity(ent.id_keys.len());
            for k in &ent.id_keys {
                id_key_refs.push(d.intern_string(k)?);
            }
            let mut desc_key_refs = Vec::with_capacity(ent.description_keys.len());
            for k in &ent.description_keys {
                desc_key_refs.push(d.intern_string(k)?);
            }
            entity_refs.push(EntityRefEntry {
                schema_url_ref: ent_schema_ref,
                type_ref,
                id_key_refs,
                desc_key_refs,
            });
        }

        let resource_ref = d.write_resource(&ResourceEntry {
            schema_url_ref,
            dropped_attributes_count: dropped_res_attrs,
            attributes: res_attrs,
            entity_refs,
        })?;

        let metrics_max_frame = writer.max_frame_size(SignalKind::Metrics) as usize;
        let metrics_batch = Arc::new(Mutex::new(MetricsBatchState::new(
            metrics_max_frame,
            self.metrics_batch_rows,
        )));
        let callbacks: Arc<Mutex<Vec<AsyncCallback>>> = Arc::new(Mutex::new(Vec::new()));
        let write_err_limiter = Arc::new(ErrorRateLimiter::with_defaults());
        let callback_err_limiter = Arc::new(ErrorRateLimiter::with_defaults());
        let shutdown = Arc::new(AtomicBool::new(false));

        let spawn_bg = self.use_columnar_metrics || !self.observable_interval.is_zero();
        let bg_thread = if spawn_bg {
            let w = Arc::clone(&writer);
            let mb = Arc::clone(&metrics_batch);
            let cbs = Arc::clone(&callbacks);
            let wl = Arc::clone(&write_err_limiter);
            let cl = Arc::clone(&callback_err_limiter);
            let sd = Arc::clone(&shutdown);
            let use_col = self.use_columnar_metrics;
            let obs_interval = self.observable_interval;
            let tick = if use_col {
                self.metrics_flush_interval.max(Duration::from_micros(250))
            } else {
                obs_interval.min(Duration::from_millis(50))
            };
            Some(std::thread::spawn(move || {
                let mut heartbeat_ticks = 0u32;
                let mut last_obs = Instant::now();
                while !sd.load(Ordering::Acquire) {
                    std::thread::sleep(tick);
                    if sd.load(Ordering::Acquire) {
                        break;
                    }
                    if !obs_interval.is_zero() && last_obs.elapsed() >= obs_interval {
                        run_callbacks_snapshot(&cbs, &cl);
                        last_obs = Instant::now();
                    }
                    if use_col && let Err(err) = mb.lock().flush(&w, &wl) {
                        log_ring_write_error("metrics", err, &wl);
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

        let inner = Arc::new(ProviderInner {
            writer,
            resource_ref,
            use_columnar_metrics: self.use_columnar_metrics,
            metrics_batch,
            attr_set_cache: Mutex::new(AHashMap::with_capacity(64)),
            scope_cache: Mutex::new(AHashMap::with_capacity(16)),
            callbacks,
            write_err_limiter,
            callback_err_limiter,
            shutdown,
            bg_thread: Mutex::new(bg_thread),
        });

        Ok(OtlpMmapProvider { inner })
    }
}

pub(crate) type AsyncCallback = Arc<dyn Fn() + Send + Sync>;

/// Routes non-saturation ring write errors to OpenTelemetry's internal diagnostic hook
/// with lock-free rate limiting, avoiding spam on normal ring saturation (`RingWriteError::Full`)
/// or sustained hot-path error bursts.
#[inline]
pub(crate) fn log_ring_write_error(
    signal: &'static str,
    err: RingWriteError,
    limiter: &ErrorRateLimiter,
) {
    match err {
        RingWriteError::Full => {}
        RingWriteError::MessageTooLarge {
            frame_len,
            max_frame_size,
        } => {
            if let Some(suppressed) = limiter.try_acquire() {
                otel_warn!(
                    name: "OtlpMmap.RingWrite.MessageTooLarge",
                    signal = signal,
                    frame_len = frame_len,
                    max_frame_size = max_frame_size,
                    suppressed_similar = suppressed
                );
            }
        }
    }
}

fn run_callbacks_snapshot(callbacks: &Mutex<Vec<AsyncCallback>>, limiter: &ErrorRateLimiter) {
    let snapshot: Vec<AsyncCallback> = {
        let guard = callbacks.lock();
        if guard.is_empty() {
            return;
        }
        guard.clone()
    };
    for cb in snapshot {
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cb();
        })) && let Some(suppressed) = limiter.try_acquire()
        {
            let reason = if let Some(s) = payload.downcast_ref::<&str>() {
                *s
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.as_str()
            } else {
                "non-string panic payload"
            };
            otel_error!(
                name: "OtlpMmap.Meter.CallbackPanic",
                message = "Async metric callback panicked during collection",
                reason = reason,
                suppressed_similar = suppressed
            );
        }
    }
}

pub(crate) struct ProviderInner {
    pub(crate) writer: Arc<MmapWriter>,
    resource_ref: u32,
    use_columnar_metrics: bool,
    metrics_batch: Arc<Mutex<MetricsBatchState>>,
    attr_set_cache: Mutex<AHashMap<Vec<KeyValue>, u32>>,
    scope_cache: Mutex<AHashMap<InstrumentationScope, u32>>,
    callbacks: Arc<Mutex<Vec<AsyncCallback>>>,
    pub(crate) write_err_limiter: Arc<ErrorRateLimiter>,
    callback_err_limiter: Arc<ErrorRateLimiter>,
    shutdown: Arc<AtomicBool>,
    bg_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for ProviderInner {
    fn drop(&mut self) {
        self.shutdown_internal();
    }
}

impl ProviderInner {
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    pub(crate) fn register_callback(&self, cb: AsyncCallback) {
        if self.is_closed() {
            return;
        }
        self.callbacks.lock().push(cb);
    }

    pub(crate) fn collect_callbacks(&self) {
        if self.is_closed() {
            return;
        }
        run_callbacks_snapshot(&self.callbacks, &self.callback_err_limiter);
    }

    pub(crate) fn flush_internal(&self) {
        if self.is_closed() {
            return;
        }
        self.collect_callbacks();
        if let Err(err) = self
            .metrics_batch
            .lock()
            .flush(&self.writer, &self.write_err_limiter)
        {
            log_ring_write_error("metrics", err, &self.write_err_limiter);
        }
        self.writer.notify_collector();
    }

    pub(crate) fn shutdown_internal(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(handle) = self.bg_thread.lock().take()
            && handle.join().is_err()
        {
            otel_error!(
                name: "OtlpMmap.Shutdown.BackgroundThreadPanicked",
                message = "OTLP-MMAP background flush/observable thread panicked"
            );
        }
        // Final async callback collection before draining (matches OTel SDK & Go SDK behavior).
        run_callbacks_snapshot(&self.callbacks, &self.callback_err_limiter);
        self.writer.mark_draining();
        if let Err(err) = self
            .metrics_batch
            .lock()
            .flush(&self.writer, &self.write_err_limiter)
        {
            log_ring_write_error("metrics", err, &self.write_err_limiter);
        }
        self.writer.close();
    }

    pub(crate) fn intern_scope(&self, scope: &InstrumentationScope) -> u32 {
        if self.is_closed() {
            return 0;
        }
        {
            let cache = self.scope_cache.lock();
            if let Some(&r) = cache.get(scope) {
                return r;
            }
        }
        let d = self.writer.dict();
        let name_ref = match d.intern_string(scope.name()) {
            Ok(r) => r,
            Err(err) => {
                if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                    otel_error!(
                        name: "OtlpMmap.Scope.InternFailed",
                        scope = scope.name(),
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
                0
            }
        };
        let version_ref = match scope.version() {
            Some(v) if !v.is_empty() => match d.intern_string(v) {
                Ok(r) => r,
                Err(err) => {
                    if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                        otel_error!(
                            name: "OtlpMmap.Scope.InternFailed",
                            scope = scope.name(),
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    0
                }
            },
            _ => 0,
        };
        let schema_url_ref = match scope.schema_url() {
            Some(u) if !u.is_empty() => match d.intern_string(u) {
                Ok(r) => r,
                Err(err) => {
                    if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                        otel_error!(
                            name: "OtlpMmap.Scope.InternFailed",
                            scope = scope.name(),
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    0
                }
            },
            _ => 0,
        };
        let (attributes, dropped_attributes_count) = convert_kvs_with_drops(d, scope.attributes());
        let scope_ref = match d.write_scope(&ScopeEntry {
            resource_ref: self.resource_ref,
            name_ref,
            version_ref,
            schema_url_ref,
            dropped_attributes_count,
            attributes,
        }) {
            Ok(r) => r,
            Err(err) => {
                if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                    otel_error!(
                        name: "OtlpMmap.Scope.WriteFailed",
                        scope = scope.name(),
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
                return 0;
            }
        };
        let mut cache = self.scope_cache.lock();
        if let Some(&existing) = cache.get(scope) {
            return existing;
        }
        if cache.len() < MAX_SCOPE_CACHE {
            cache.insert(scope.clone(), scope_ref);
        }
        scope_ref
    }

    pub(crate) fn intern_canonical_attr_set(&self, canonical: &[KeyValue]) -> Option<u32> {
        if canonical.is_empty() || self.is_closed() {
            return None;
        }
        {
            let cache = self.attr_set_cache.lock();
            if let Some(&r) = cache.get(canonical) {
                return Some(r);
            }
        }
        let d = self.writer.dict();
        let (owned_attrs, dropped) = convert_kvs_with_drops(d, canonical.iter());
        if dropped > 0 || owned_attrs.is_empty() {
            return None;
        }
        let r = match d.write_attribute_set(&AttributeSetEntry {
            attributes: owned_attrs,
        }) {
            Ok(r) => r,
            Err(err) => {
                if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                    otel_debug!(
                        name: "OtlpMmap.Metrics.AttrSetInternFailed",
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
                return None;
            }
        };
        let mut cache = self.attr_set_cache.lock();
        if let Some(&existing) = cache.get(canonical) {
            return Some(existing);
        }
        if cache.len() < MAX_ATTR_SET_CACHE {
            cache.insert(canonical.to_vec(), r);
        }
        Some(r)
    }

    pub(crate) fn write_trace_frame(&self, payload: &[u8]) -> Result<(), RingWriteError> {
        with_tl_leases(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.traces.as_mut(),
                SignalKind::Traces,
                CodecId::CompactBinary,
                payload,
            )
        })
    }

    pub(crate) fn write_log_frame(&self, payload: &[u8]) -> Result<(), RingWriteError> {
        with_tl_leases(&self.writer, |tl| {
            self.writer.write_hybrid(
                tl.logs.as_mut(),
                SignalKind::Logs,
                CodecId::CompactBinary,
                payload,
            )
        })
    }

    pub(crate) fn write_metric_measurement(
        &self,
        metric_ref: u32,
        time_unix_nano: u64,
        value: MetricValue,
        attr_set_ref: Option<u32>,
        span_context: Option<SpanContext>,
        inline_attrs: &[OwnedTlvAttr],
    ) {
        with_tlv_refs(inline_attrs, None, |tlv_refs, _| {
            if self.use_columnar_metrics {
                let mut batch = self.metrics_batch.lock();
                match batch.builder.try_push(
                    metric_ref,
                    time_unix_nano,
                    value,
                    false,
                    attr_set_ref,
                    span_context,
                    tlv_refs,
                ) {
                    Ok(true) => {
                        if batch.builder.len() >= batch.batch_rows
                            && let Err(err) = batch.flush(&self.writer, &self.write_err_limiter)
                        {
                            log_ring_write_error("metrics", err, &self.write_err_limiter);
                        }
                        return;
                    }
                    Ok(false) => {
                        if let Err(err) = batch.flush(&self.writer, &self.write_err_limiter) {
                            log_ring_write_error("metrics", err, &self.write_err_limiter);
                        }
                        if batch
                            .builder
                            .try_push(
                                metric_ref,
                                time_unix_nano,
                                value,
                                false,
                                attr_set_ref,
                                span_context,
                                tlv_refs,
                            )
                            .unwrap_or(false)
                        {
                            return;
                        }
                    }
                    Err(_) => {
                        // Fall through to Codec 0x01 single-record encoding
                    }
                }
            }

            let max_len = self.writer.max_frame_size(SignalKind::Metrics) as usize;
            let mut buf = vec![0u8; max_len];
            match encode_measurement(
                &mut buf,
                &MeasurementWrite {
                    metric_ref,
                    time_unix_nano,
                    value,
                    no_recorded_value: false,
                    attr_set_ref,
                    span_context,
                    attrs: tlv_refs,
                },
            ) {
                Ok(len) => {
                    if let Err(err) = with_tl_leases(&self.writer, |tl| {
                        self.writer.write_hybrid(
                            tl.metrics.as_mut(),
                            SignalKind::Metrics,
                            CodecId::CompactBinary,
                            &buf[..len],
                        )
                    }) {
                        log_ring_write_error("metrics", err, &self.write_err_limiter);
                    }
                }
                Err(err) => {
                    if let Some(suppressed) = self.write_err_limiter.try_acquire() {
                        otel_warn!(
                            name: "OtlpMmap.Metrics.EncodeFailed",
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                }
            }
        });
    }
}

/// Unified OpenTelemetry provider backed by a single OTLP-MMAP v2 shared-memory file.
///
/// Implements [`opentelemetry::trace::TracerProvider`],
/// [`opentelemetry::metrics::MeterProvider`], and
/// [`opentelemetry::logs::LoggerProvider`] directly, and also exposes scoped
/// per-signal handles via [`tracer_provider`](Self::tracer_provider),
/// [`meter_provider`](Self::meter_provider), and [`logger_provider`](Self::logger_provider).
#[derive(Clone)]
pub struct OtlpMmapProvider {
    inner: Arc<ProviderInner>,
}

impl OtlpMmapProvider {
    /// Returns a new [`OtlpMmapProviderBuilder`].
    pub fn builder() -> OtlpMmapProviderBuilder {
        OtlpMmapProviderBuilder::default()
    }

    /// Returns a handle implementing [`opentelemetry::trace::TracerProvider`].
    pub fn tracer_provider(&self) -> OtlpMmapTracerProvider {
        OtlpMmapTracerProvider::new(Arc::clone(&self.inner))
    }

    /// Returns a handle implementing [`opentelemetry::metrics::MeterProvider`].
    pub fn meter_provider(&self) -> OtlpMmapMeterProvider {
        OtlpMmapMeterProvider::new(Arc::clone(&self.inner))
    }

    /// Returns a handle implementing [`opentelemetry::logs::LoggerProvider`].
    pub fn logger_provider(&self) -> OtlpMmapLoggerProvider {
        OtlpMmapLoggerProvider::new(Arc::clone(&self.inner))
    }

    /// Returns a reference to the underlying [`MmapWriter`].
    pub fn writer(&self) -> &Arc<MmapWriter> {
        &self.inner.writer
    }

    /// Collects all registered async metric callbacks and flushes staged metrics to shared memory.
    pub fn flush(&self) {
        self.inner.flush_internal();
    }

    /// Gracefully collects final async observations, flushes staged telemetry, and closes the file.
    pub fn shutdown(&self) {
        self.inner.shutdown_internal();
    }
}

impl OtelTracerProvider for OtlpMmapProvider {
    type Tracer = OtlpMmapTracer;

    fn tracer_with_scope(&self, scope: InstrumentationScope) -> Self::Tracer {
        self.tracer_provider().tracer_with_scope(scope)
    }
}

impl OtelMeterProvider for OtlpMmapProvider {
    fn meter_with_scope(&self, scope: InstrumentationScope) -> opentelemetry::metrics::Meter {
        self.meter_provider().meter_with_scope(scope)
    }
}

impl OtelLoggerProvider for OtlpMmapProvider {
    type Logger = OtlpMmapLogger;

    fn logger_with_scope(&self, scope: InstrumentationScope) -> Self::Logger {
        self.logger_provider().logger_with_scope(scope)
    }
}
