from typing import Optional, Sequence, Dict, Any, Union, Mapping
from opentelemetry import trace
from opentelemetry.trace import TraceFlags
from opentelemetry.metrics import (
    MeterProvider,
    Meter,
    Counter,
    Histogram,
    ObservableCounter,
    ObservableGauge,
    UpDownCounter,
    ObservableUpDownCounter,
    CallbackT,
    CallbackOptions,
)
try:
    from opentelemetry.metrics import _Gauge as GaugeBase
except ImportError:
    from opentelemetry.metrics import Gauge as GaugeBase

from .common import get_exporter, now_ns
from .collector import Collector

# Standard OpenTelemetry default explicit histogram bucket boundaries.
DEFAULT_HISTOGRAM_BUCKET_BOUNDARIES = [
    0.0,
    5.0,
    10.0,
    25.0,
    50.0,
    75.0,
    100.0,
    250.0,
    500.0,
    750.0,
    1000.0,
    2500.0,
    5000.0,
    7500.0,
    10000.0,
]


class MmapMeterProvider(MeterProvider):
    def __init__(
        self,
        file_path: str,
        resource_attributes: Optional[Dict[str, Any]] = None,
        resource_schema_url: Optional[str] = None,
        collect_interval: float = 30.0,
        *,
        measurements_buffer_size: Optional[int] = None,
        events_buffer_size: Optional[int] = None,
        spans_buffer_size: Optional[int] = None,
        num_buffers: Optional[int] = None,
        max_attribute_value_length: Optional[int] = None,
    ):
        self._exporter = get_exporter(
            file_path,
            events_buffer_size=events_buffer_size,
            spans_buffer_size=spans_buffer_size,
            measurements_buffer_size=measurements_buffer_size,
            num_buffers=num_buffers,
            max_attribute_value_length=max_attribute_value_length,
        )
        self._resource_ref = self._exporter.create_resource(
            dict(resource_attributes) if resource_attributes else {},
            resource_schema_url,
        )
        self._collector = Collector(interval=collect_interval)
        self._collector.start()
        self._shutdown = False

    def get_meter(
        self,
        name: str,
        version: Optional[str] = None,
        schema_url: Optional[str] = None,
        attributes: Optional[Dict[str, Any]] = None,
    ) -> Meter:
        return MmapMeter(
            self._exporter,
            self._resource_ref,
            name,
            version,
            schema_url,
            attributes,
            self._collector,
        )

    def shutdown(self, timeout_millis: float = 30_000) -> None:
        if not self._shutdown:
            self._shutdown = True
            self._collector.stop()

    def force_flush(self, timeout_millis: float = 30_000) -> bool:
        self._collector._collect()
        return True


class MmapMeter(Meter):
    def __init__(
        self,
        exporter,
        resource_ref: int,
        name: str,
        version: Optional[str],
        schema_url: Optional[str],
        attributes: Optional[Dict[str, Any]] = None,
        collector: Optional[Collector] = None,
    ):
        self._exporter = exporter
        self._collector = collector
        self._scope_ref = exporter.create_instrumentation_scope(
            resource_ref,
            name,
            version,
            dict(attributes) if attributes else {},
            schema_url,
        )

    def create_counter(
        self, name: str, unit: str = "", description: str = ""
    ) -> Counter:
        return MmapCounter(self._exporter, self._scope_ref, name, unit, description)

    def create_up_down_counter(
        self, name: str, unit: str = "", description: str = ""
    ) -> UpDownCounter:
        return MmapUpDownCounter(
            self._exporter, self._scope_ref, name, unit, description
        )

    def create_gauge(
        self, name: str, unit: str = "", description: str = ""
    ) -> GaugeBase:
        return MmapGauge(self._exporter, self._scope_ref, name, unit, description)

    def create_histogram(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        explicit_bucket_boundaries_advisory: Optional[Sequence[float]] = None,
    ) -> Histogram:
        return MmapHistogram(
            self._exporter,
            self._scope_ref,
            name,
            unit,
            description,
            explicit_bucket_boundaries_advisory=explicit_bucket_boundaries_advisory,
        )

    def create_observable_counter(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> ObservableCounter:
        return MmapObservableCounter(
            self._exporter,
            self._scope_ref,
            name,
            unit,
            description,
            callbacks,
            self._collector,
        )

    def create_observable_gauge(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> ObservableGauge:
        return MmapObservableGauge(
            self._exporter,
            self._scope_ref,
            name,
            unit,
            description,
            callbacks,
            self._collector,
        )

    def create_observable_up_down_counter(
        self,
        name: str,
        callbacks: Optional[Sequence[CallbackT]] = None,
        unit: str = "",
        description: str = "",
    ) -> ObservableUpDownCounter:
        return MmapObservableUpDownCounter(
            self._exporter,
            self._scope_ref,
            name,
            unit,
            description,
            callbacks,
            self._collector,
        )


class MmapInstrument:
    def __init__(self, exporter, scope_ref, name, unit, description, aggregation):
        self._exporter = exporter
        self._metric_ref = exporter.create_metric_stream(
            scope_ref, name, description, unit, aggregation
        )

    def _record(
        self,
        value: Union[int, float],
        attributes: Optional[Mapping[str, Any]] = None,
        context: Optional[Any] = None,
    ):
        span = (
            trace.get_current_span(context)
            if context is not None
            else trace.get_current_span()
        )
        sc = span.get_span_context() if span else None
        sc_dict = None
        if sc and sc.is_valid and (sc.trace_flags & TraceFlags.SAMPLED):
            sc_dict = {
                "trace_id": sc.trace_id.to_bytes(16, "big"),
                "span_id": sc.span_id.to_bytes(8, "big"),
                "flags": int(sc.trace_flags) & 0xFF,
            }
        self._exporter.record_measurement(
            self._metric_ref,
            dict(attributes) if attributes else {},
            now_ns(),
            value,
            sc_dict,
        )


class MmapCounter(MmapInstrument, Counter):
    def __init__(self, exporter, scope_ref, name, unit, description):
        # Delta Sum, Monotonic
        agg = {"sum": {"aggregation_temporality": 1, "is_monotonic": True}}
        super().__init__(exporter, scope_ref, name, unit, description, agg)

    def add(
        self,
        amount: Union[int, float],
        attributes: Optional[Mapping[str, Any]] = None,
        context: Optional[Any] = None,
    ) -> None:
        if amount < 0:
            return
        self._record(amount, attributes, context)


class MmapUpDownCounter(MmapInstrument, UpDownCounter):
    def __init__(self, exporter, scope_ref, name, unit, description):
        # Delta Sum, Non-Monotonic
        agg = {"sum": {"aggregation_temporality": 1, "is_monotonic": False}}
        super().__init__(exporter, scope_ref, name, unit, description, agg)

    def add(
        self,
        amount: Union[int, float],
        attributes: Optional[Mapping[str, Any]] = None,
        context: Optional[Any] = None,
    ) -> None:
        self._record(amount, attributes, context)


class MmapGauge(MmapInstrument, GaugeBase):
    def __init__(self, exporter, scope_ref, name, unit, description):
        agg = {"gauge": {}}
        super().__init__(exporter, scope_ref, name, unit, description, agg)

    def set(
        self,
        amount: Union[int, float],
        attributes: Optional[Mapping[str, Any]] = None,
        context: Optional[Any] = None,
    ) -> None:
        self._record(amount, attributes, context)


class MmapHistogram(MmapInstrument, Histogram):
    def __init__(
        self,
        exporter,
        scope_ref,
        name,
        unit,
        description,
        explicit_bucket_boundaries_advisory: Optional[Sequence[float]] = None,
    ):
        boundaries = (
            [float(b) for b in explicit_bucket_boundaries_advisory]
            if explicit_bucket_boundaries_advisory is not None
            else list(DEFAULT_HISTOGRAM_BUCKET_BOUNDARIES)
        )
        # Histogram, Delta
        agg = {
            "histogram": {
                "aggregation_temporality": 1,
                "bucket_boundaries": boundaries,
            }
        }
        super().__init__(exporter, scope_ref, name, unit, description, agg)

    def record(
        self,
        amount: Union[int, float],
        attributes: Optional[Mapping[str, Any]] = None,
        context: Optional[Any] = None,
    ) -> None:
        self._record(amount, attributes, context)


class MmapObservableInstrument(MmapInstrument):
    def __init__(
        self, exporter, scope_ref, name, unit, description, aggregation, callbacks, collector
    ):
        super().__init__(exporter, scope_ref, name, unit, description, aggregation)
        self._callbacks = callbacks or []
        if collector and self._callbacks:
            collector.register_callback(self._collect)

    def _collect(self):
        options = CallbackOptions()
        for callback in self._callbacks:
            try:
                try:
                    result = callback(options)
                except TypeError:
                    result = callback()

                if result is None:
                    continue

                for obs in result:
                    self._record(obs.value, obs.attributes)
            except Exception:
                pass


class MmapObservableCounter(MmapObservableInstrument, ObservableCounter):
    def __init__(self, exporter, scope_ref, name, unit, description, callbacks, collector):
        # Cumulative Sum for Observable Counter
        agg = {"sum": {"aggregation_temporality": 2, "is_monotonic": True}}
        super().__init__(
            exporter, scope_ref, name, unit, description, agg, callbacks, collector
        )


class MmapObservableGauge(MmapObservableInstrument, ObservableGauge):
    def __init__(self, exporter, scope_ref, name, unit, description, callbacks, collector):
        agg = {"gauge": {}}
        super().__init__(
            exporter, scope_ref, name, unit, description, agg, callbacks, collector
        )


class MmapObservableUpDownCounter(MmapObservableInstrument, ObservableUpDownCounter):
    def __init__(self, exporter, scope_ref, name, unit, description, callbacks, collector):
        agg = {"sum": {"aggregation_temporality": 2, "is_monotonic": False}}
        super().__init__(
            exporter, scope_ref, name, unit, description, agg, callbacks, collector
        )
