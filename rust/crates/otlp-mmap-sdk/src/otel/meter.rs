use super::ProviderInner;
use super::convert::{canonicalize_metric_attrs, convert_kvs_with_drops, otel_sc_to_wire_8bit};
use ahash::AHashMap;
use opentelemetry::metrics::{
    AsyncInstrument, AsyncInstrumentBuilder, Counter, Gauge, Histogram, HistogramBuilder,
    InstrumentBuilder, InstrumentProvider, Meter, MeterProvider as OtelMeterProvider,
    ObservableCounter, ObservableGauge, ObservableUpDownCounter, SyncInstrument, UpDownCounter,
};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{Context, InstrumentationScope, KeyValue, otel_error, otel_warn};
use otlp_mmap_core::codec01::MetricValue;
use otlp_mmap_core::dict_codec::{AggregationConfig, MetricRefEntry, Temporality};
use otlp_mmap_core::layout::SignalKind;
use otlp_mmap_core::shm::now_unix_nanos;
use otlp_mmap_core::tlv::SpanContext;
use parking_lot::Mutex;
use std::sync::Arc;

const MAX_TRACKED_ASYNC_SERIES: usize = 4096;

/// OTel default explicit histogram bucket boundaries.
const DEFAULT_HISTOGRAM_BOUNDARIES: &[f64] = &[
    0.0, 5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0,
    10000.0,
];

/// OpenTelemetry [`MeterProvider`](OtelMeterProvider) backed by OTLP-MMAP v2.
#[derive(Clone)]
pub struct OtlpMmapMeterProvider {
    inner: Arc<ProviderInner>,
}

impl OtlpMmapMeterProvider {
    pub(crate) fn new(inner: Arc<ProviderInner>) -> Self {
        Self { inner }
    }
}

impl OtelMeterProvider for OtlpMmapMeterProvider {
    fn meter_with_scope(&self, scope: InstrumentationScope) -> Meter {
        let scope_ref = self.inner.intern_scope(&scope);
        Meter::new(Arc::new(OtlpMmapInstrumentProvider {
            inner: Arc::clone(&self.inner),
            scope_ref,
        }))
    }
}

struct OtlpMmapInstrumentProvider {
    inner: Arc<ProviderInner>,
    scope_ref: u32,
}

impl OtlpMmapInstrumentProvider {
    fn register_metric(
        &self,
        name: &str,
        description: Option<&str>,
        unit: Option<&str>,
        aggregation: AggregationConfig,
        is_async: bool,
    ) -> Option<u32> {
        if self.inner.is_closed() || name.is_empty() {
            return None;
        }
        let d = self.inner.writer.dict();
        let name_ref = match d.intern_string(name) {
            Ok(r) => r,
            Err(err) => {
                if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                    otel_error!(
                        name: "OtlpMmap.Metrics.RegisterFailed",
                        metric_name = name,
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
                return None;
            }
        };
        let description_ref = match description {
            Some(s) if !s.is_empty() => match d.intern_string(s) {
                Ok(r) => r,
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_error!(
                            name: "OtlpMmap.Metrics.RegisterFailed",
                            metric_name = name,
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    return None;
                }
            },
            _ => 0,
        };
        let unit_ref = match unit {
            Some(s) if !s.is_empty() => match d.intern_string(s) {
                Ok(r) => r,
                Err(err) => {
                    if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                        otel_error!(
                            name: "OtlpMmap.Metrics.RegisterFailed",
                            metric_name = name,
                            error = err.to_string().as_str(),
                            suppressed_similar = suppressed
                        );
                    }
                    return None;
                }
            },
            _ => 0,
        };
        match d.write_metric_ref(&MetricRefEntry {
            scope_ref: self.scope_ref,
            name_ref,
            description_ref,
            unit_ref,
            start_time_unix_nano: 0,
            temporality: Temporality::Cumulative,
            aggregation,
            is_async,
            allowed_attr_key_refs: vec![],
            metadata_attrs: vec![],
        }) {
            Ok(r) => Some(r),
            Err(err) => {
                if let Some(suppressed) = self.inner.write_err_limiter.try_acquire() {
                    otel_error!(
                        name: "OtlpMmap.Metrics.RegisterFailed",
                        metric_name = name,
                        error = err.to_string().as_str(),
                        suppressed_similar = suppressed
                    );
                }
                None
            }
        }
    }
}

fn validate_boundaries(boundaries: &[f64]) -> bool {
    let mut prev: Option<f64> = None;
    for &b in boundaries {
        if !b.is_finite() {
            return false;
        }
        if let Some(p) = prev
            && b <= p
        {
            return false;
        }
        prev = Some(b);
    }
    true
}

#[inline]
fn current_span_context() -> Option<SpanContext> {
    Context::map_current(|cx| {
        if cx.has_active_span() {
            let span = cx.span();
            let sc = span.span_context();
            if sc.is_valid() {
                return Some(otel_sc_to_wire_8bit(sc));
            }
        }
        None
    })
}

fn record_measurement(
    inner: &ProviderInner,
    metric_ref: u32,
    value: MetricValue,
    attributes: &[KeyValue],
    capture_context: bool,
) {
    if inner.is_closed() || Context::is_current_telemetry_suppressed() {
        return;
    }
    let span_context = if capture_context {
        current_span_context()
    } else {
        None
    };
    let time_unix_nano = now_unix_nanos();
    if attributes.is_empty() {
        inner.write_metric_measurement(metric_ref, time_unix_nano, value, None, span_context, &[]);
        return;
    }

    let canonical = canonicalize_metric_attrs(attributes);
    if canonical.is_empty() {
        inner.write_metric_measurement(metric_ref, time_unix_nano, value, None, span_context, &[]);
        return;
    }
    if let Some(attr_set_ref) = inner.intern_canonical_attr_set(&canonical) {
        inner.write_metric_measurement(
            metric_ref,
            time_unix_nano,
            value,
            Some(attr_set_ref),
            span_context,
            &[],
        );
    } else {
        let (inline_attrs, _) = convert_kvs_with_drops(inner.writer.dict(), canonical.iter());
        inner.write_metric_measurement(
            metric_ref,
            time_unix_nano,
            value,
            None,
            span_context,
            &inline_attrs,
        );
    }
}

#[inline]
fn u64_to_i64_clamped(v: u64) -> i64 {
    v.min(i64::MAX as u64) as i64
}

// ============================================================================
// Synchronous Instruments
// ============================================================================

struct NoopSyncInstrument;

impl<T> SyncInstrument<T> for NoopSyncInstrument {
    fn measure(&self, _measurement: T, _attributes: &[KeyValue]) {}
}

struct SyncU64Instrument {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
}

impl SyncInstrument<u64> for SyncU64Instrument {
    fn measure(&self, measurement: u64, attributes: &[KeyValue]) {
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(u64_to_i64_clamped(measurement)),
            attributes,
            true,
        );
    }
}

struct SyncI64Instrument {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
}

impl SyncInstrument<i64> for SyncI64Instrument {
    fn measure(&self, measurement: i64, attributes: &[KeyValue]) {
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(measurement),
            attributes,
            true,
        );
    }
}

#[derive(Clone, Copy)]
enum F64Filter {
    /// Monotonic counter: ignore NaN and negative values.
    MonotonicCounter,
    /// UpDownCounter / Gauge: ignore NaN.
    IgnoreNaN,
    /// Histogram: ignore NaN and ±Inf.
    FiniteOnly,
}

struct SyncF64Instrument {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
    filter: F64Filter,
}

impl SyncInstrument<f64> for SyncF64Instrument {
    fn measure(&self, measurement: f64, attributes: &[KeyValue]) {
        match self.filter {
            F64Filter::MonotonicCounter => {
                if measurement.is_nan() || measurement < 0.0 {
                    return;
                }
            }
            F64Filter::IgnoreNaN => {
                if measurement.is_nan() {
                    return;
                }
            }
            F64Filter::FiniteOnly => {
                if !measurement.is_finite() {
                    return;
                }
            }
        }
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Double(measurement),
            attributes,
            true,
        );
    }
}

// ============================================================================
// Asynchronous (Observable) Instruments + Cumulative-to-Delta Tracking
// ============================================================================

struct U64DeltaObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
    last: Mutex<AHashMap<Vec<KeyValue>, u64>>,
}

impl AsyncInstrument<u64> for U64DeltaObserver {
    fn observe(&self, measurement: u64, attributes: &[KeyValue]) {
        let canonical = canonicalize_metric_attrs(attributes);
        let delta = {
            let mut map = self.last.lock();
            if let Some(prev) = map.get_mut(&canonical) {
                if measurement < *prev {
                    return;
                }
                let d = measurement - *prev;
                *prev = measurement;
                d
            } else {
                if map.len() >= MAX_TRACKED_ASYNC_SERIES {
                    self.inner.writer.record_drop(SignalKind::Metrics, 0);
                    return;
                }
                map.insert(canonical.clone(), measurement);
                measurement
            }
        };
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(u64_to_i64_clamped(delta)),
            &canonical,
            false,
        );
    }
}

struct I64DeltaObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
    last: Mutex<AHashMap<Vec<KeyValue>, i64>>,
}

impl AsyncInstrument<i64> for I64DeltaObserver {
    fn observe(&self, measurement: i64, attributes: &[KeyValue]) {
        let canonical = canonicalize_metric_attrs(attributes);
        let delta = {
            let mut map = self.last.lock();
            if let Some(prev) = map.get_mut(&canonical) {
                let d = measurement.wrapping_sub(*prev);
                *prev = measurement;
                d
            } else {
                if map.len() >= MAX_TRACKED_ASYNC_SERIES {
                    self.inner.writer.record_drop(SignalKind::Metrics, 0);
                    return;
                }
                map.insert(canonical.clone(), measurement);
                measurement
            }
        };
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(delta),
            &canonical,
            false,
        );
    }
}

struct F64DeltaObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
    monotonic: bool,
    last: Mutex<AHashMap<Vec<KeyValue>, f64>>,
}

impl AsyncInstrument<f64> for F64DeltaObserver {
    fn observe(&self, measurement: f64, attributes: &[KeyValue]) {
        if !measurement.is_finite() {
            return;
        }
        if self.monotonic && measurement < 0.0 {
            return;
        }
        let canonical = canonicalize_metric_attrs(attributes);
        let delta = {
            let mut map = self.last.lock();
            if let Some(prev) = map.get_mut(&canonical) {
                if self.monotonic && measurement < *prev {
                    return;
                }
                let d = measurement - *prev;
                if !d.is_finite() {
                    return;
                }
                *prev = measurement;
                d
            } else {
                if map.len() >= MAX_TRACKED_ASYNC_SERIES {
                    self.inner.writer.record_drop(SignalKind::Metrics, 0);
                    return;
                }
                map.insert(canonical.clone(), measurement);
                measurement
            }
        };
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Double(delta),
            &canonical,
            false,
        );
    }
}

struct AsyncU64GaugeObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
}

impl AsyncInstrument<u64> for AsyncU64GaugeObserver {
    fn observe(&self, measurement: u64, attributes: &[KeyValue]) {
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(u64_to_i64_clamped(measurement)),
            attributes,
            false,
        );
    }
}

struct AsyncI64GaugeObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
}

impl AsyncInstrument<i64> for AsyncI64GaugeObserver {
    fn observe(&self, measurement: i64, attributes: &[KeyValue]) {
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Int(measurement),
            attributes,
            false,
        );
    }
}

struct AsyncF64GaugeObserver {
    inner: Arc<ProviderInner>,
    metric_ref: u32,
}

impl AsyncInstrument<f64> for AsyncF64GaugeObserver {
    fn observe(&self, measurement: f64, attributes: &[KeyValue]) {
        if !measurement.is_finite() {
            return;
        }
        record_measurement(
            &self.inner,
            self.metric_ref,
            MetricValue::Double(measurement),
            attributes,
            false,
        );
    }
}

// ============================================================================
// InstrumentProvider implementation
// ============================================================================

impl InstrumentProvider for OtlpMmapInstrumentProvider {
    fn u64_counter(&self, builder: InstrumentBuilder<'_, Counter<u64>>) -> Counter<u64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum { is_monotonic: true },
            false,
        ) else {
            return Counter::new(Arc::new(NoopSyncInstrument));
        };
        Counter::new(Arc::new(SyncU64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
        }))
    }

    fn f64_counter(&self, builder: InstrumentBuilder<'_, Counter<f64>>) -> Counter<f64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum { is_monotonic: true },
            false,
        ) else {
            return Counter::new(Arc::new(NoopSyncInstrument));
        };
        Counter::new(Arc::new(SyncF64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
            filter: F64Filter::MonotonicCounter,
        }))
    }

    fn u64_observable_counter(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableCounter<u64>, u64>,
    ) -> ObservableCounter<u64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum { is_monotonic: true },
            true,
        ) {
            let observer = Arc::new(U64DeltaObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
                last: Mutex::new(AHashMap::with_capacity(8)),
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableCounter::new()
    }

    fn f64_observable_counter(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableCounter<f64>, f64>,
    ) -> ObservableCounter<f64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum { is_monotonic: true },
            true,
        ) {
            let observer = Arc::new(F64DeltaObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
                monotonic: true,
                last: Mutex::new(AHashMap::with_capacity(8)),
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableCounter::new()
    }

    fn i64_up_down_counter(
        &self,
        builder: InstrumentBuilder<'_, UpDownCounter<i64>>,
    ) -> UpDownCounter<i64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum {
                is_monotonic: false,
            },
            false,
        ) else {
            return UpDownCounter::new(Arc::new(NoopSyncInstrument));
        };
        UpDownCounter::new(Arc::new(SyncI64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
        }))
    }

    fn f64_up_down_counter(
        &self,
        builder: InstrumentBuilder<'_, UpDownCounter<f64>>,
    ) -> UpDownCounter<f64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum {
                is_monotonic: false,
            },
            false,
        ) else {
            return UpDownCounter::new(Arc::new(NoopSyncInstrument));
        };
        UpDownCounter::new(Arc::new(SyncF64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
            filter: F64Filter::IgnoreNaN,
        }))
    }

    fn i64_observable_up_down_counter(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableUpDownCounter<i64>, i64>,
    ) -> ObservableUpDownCounter<i64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum {
                is_monotonic: false,
            },
            true,
        ) {
            let observer = Arc::new(I64DeltaObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
                last: Mutex::new(AHashMap::with_capacity(8)),
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableUpDownCounter::new()
    }

    fn f64_observable_up_down_counter(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableUpDownCounter<f64>, f64>,
    ) -> ObservableUpDownCounter<f64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Sum {
                is_monotonic: false,
            },
            true,
        ) {
            let observer = Arc::new(F64DeltaObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
                monotonic: false,
                last: Mutex::new(AHashMap::with_capacity(8)),
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableUpDownCounter::new()
    }

    fn u64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<u64>>) -> Gauge<u64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            false,
        ) else {
            return Gauge::new(Arc::new(NoopSyncInstrument));
        };
        Gauge::new(Arc::new(SyncU64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
        }))
    }

    fn i64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<i64>>) -> Gauge<i64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            false,
        ) else {
            return Gauge::new(Arc::new(NoopSyncInstrument));
        };
        Gauge::new(Arc::new(SyncI64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
        }))
    }

    fn f64_gauge(&self, builder: InstrumentBuilder<'_, Gauge<f64>>) -> Gauge<f64> {
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            false,
        ) else {
            return Gauge::new(Arc::new(NoopSyncInstrument));
        };
        Gauge::new(Arc::new(SyncF64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
            filter: F64Filter::IgnoreNaN,
        }))
    }

    fn u64_observable_gauge(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableGauge<u64>, u64>,
    ) -> ObservableGauge<u64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            true,
        ) {
            let observer = Arc::new(AsyncU64GaugeObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableGauge::new()
    }

    fn i64_observable_gauge(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableGauge<i64>, i64>,
    ) -> ObservableGauge<i64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            true,
        ) {
            let observer = Arc::new(AsyncI64GaugeObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableGauge::new()
    }

    fn f64_observable_gauge(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableGauge<f64>, f64>,
    ) -> ObservableGauge<f64> {
        if let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::Gauge,
            true,
        ) {
            let observer = Arc::new(AsyncF64GaugeObserver {
                inner: Arc::clone(&self.inner),
                metric_ref,
            });
            for cb in builder.callbacks {
                let obs = Arc::clone(&observer);
                self.inner
                    .register_callback(Arc::new(move || cb(obs.as_ref())));
            }
        }
        ObservableGauge::new()
    }

    fn f64_histogram(&self, builder: HistogramBuilder<'_, Histogram<f64>>) -> Histogram<f64> {
        let boundaries = match builder.boundaries {
            Some(b) => {
                if !validate_boundaries(&b) {
                    otel_warn!(
                        name: "OtlpMmap.Metrics.InvalidHistogramBoundaries",
                        metric_name = builder.name.as_ref()
                    );
                    return Histogram::new(Arc::new(NoopSyncInstrument));
                }
                b
            }
            None => DEFAULT_HISTOGRAM_BOUNDARIES.to_vec(),
        };
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries,
            },
            false,
        ) else {
            return Histogram::new(Arc::new(NoopSyncInstrument));
        };
        Histogram::new(Arc::new(SyncF64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
            filter: F64Filter::FiniteOnly,
        }))
    }

    fn u64_histogram(&self, builder: HistogramBuilder<'_, Histogram<u64>>) -> Histogram<u64> {
        let boundaries = match builder.boundaries {
            Some(b) => {
                if !validate_boundaries(&b) {
                    otel_warn!(
                        name: "OtlpMmap.Metrics.InvalidHistogramBoundaries",
                        metric_name = builder.name.as_ref()
                    );
                    return Histogram::new(Arc::new(NoopSyncInstrument));
                }
                b
            }
            None => DEFAULT_HISTOGRAM_BOUNDARIES.to_vec(),
        };
        let Some(metric_ref) = self.register_metric(
            builder.name.as_ref(),
            builder.description.as_deref(),
            builder.unit.as_deref(),
            AggregationConfig::ExplicitHistogram {
                no_min_max: false,
                boundaries,
            },
            false,
        ) else {
            return Histogram::new(Arc::new(NoopSyncInstrument));
        };
        Histogram::new(Arc::new(SyncU64Instrument {
            inner: Arc::clone(&self.inner),
            metric_ref,
        }))
    }
}
