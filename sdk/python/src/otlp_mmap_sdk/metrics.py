"""OpenTelemetry Metrics API implementation backed by OTLP-MMAP v2 (Codec 0x02 micro-batcher)."""

from __future__ import annotations

import threading
from typing import Any, Callable, Iterable, Mapping, Sequence

from opentelemetry import metrics, trace
from opentelemetry.context import Context
from opentelemetry.metrics import (
    CallbackOptions,
    CallbackT,
    Counter,
    Histogram,
    Meter,
    MeterProvider,
    ObservableCounter,
    ObservableGauge,
    ObservableUpDownCounter,
    Observation,
    UpDownCounter,
    _Gauge,
)
from opentelemetry.util import types as otel_types

from otlp_mmap_sdk.client import OtlpMmapClient

DEFAULT_HISTOGRAM_BOUNDARIES: tuple[float, ...] = (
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
)


def _normalize_callbacks(
    callbacks: Sequence[CallbackT] | CallbackT | None,
) -> list[CallbackT]:
    if callbacks is None:
        return []
    if callable(callbacks):
        return [callbacks]
    return list(callbacks)


def _active_exemplar_ctx(context: Context | None) -> Any:
    if context is None:
        return None
    span_ctx = trace.get_current_span(context).get_span_context()
    if span_ctx is not None and span_ctx.is_valid:
        return span_ctx
    return None


class _BoundMetricBase:
    """Base mixin providing AttributeSet-accelerated and bound recording paths."""

    __slots__ = ("_client", "_metric_ref")

    def __init__(self, client: OtlpMmapClient, metric_ref: int) -> None:
        self._client = client
        self._metric_ref = metric_ref

    @property
    def metric_ref(self) -> int:
        return self._metric_ref

    def _record_value(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
        *,
        force_float: bool = False,
    ) -> None:
        span_ctx = _active_exemplar_ctx(context)
        attr_set_ref, inline_attrs = self._client.resolve_metric_attributes(attributes)
        if span_ctx is None and inline_attrs is None:
            if force_float or isinstance(amount, float):
                self._client.writer.record_float(
                    self._metric_ref, float(amount), attr_set_ref
                )
            else:
                self._client.writer.record_int(
                    self._metric_ref, int(amount), attr_set_ref
                )
            return

        val: int | float = float(amount) if force_float else amount
        self._client.writer.record_measurement(
            self._metric_ref,
            val,
            attr_set_ref=attr_set_ref,
            attrs=inline_attrs,
            span_context=span_ctx,
        )

    def bind(self, attributes: Mapping[str, Any]) -> int:
        """Pre-interns ``attributes`` as a Dictionary v2 ``AttributeSet`` ref for O(1) recording."""
        return self._client.intern_attribute_set(attributes)


class MmapCounter(_BoundMetricBase, Counter):
    """Monotonic synchronous Counter (Sum, cumulative, monotonic)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> None:
        _BoundMetricBase.__init__(self, client, metric_ref)
        Counter.__init__(self, name=name, unit=unit, description=description)

    def add(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if amount < 0:
            return
        self._record_value(amount, attributes, context)

    def add_bound(self, amount: int | float, attr_set_ref: int) -> None:
        """Fast path using a pre-interned ``attr_set_ref``."""
        if amount < 0:
            return
        if isinstance(amount, float):
            self._client.writer.record_float(self._metric_ref, amount, attr_set_ref)
        else:
            self._client.writer.record_int(self._metric_ref, int(amount), attr_set_ref)


class MmapUpDownCounter(_BoundMetricBase, UpDownCounter):
    """Non-monotonic synchronous UpDownCounter (Sum, cumulative, non-monotonic)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> None:
        _BoundMetricBase.__init__(self, client, metric_ref)
        UpDownCounter.__init__(self, name=name, unit=unit, description=description)

    def add(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        self._record_value(amount, attributes, context)

    def add_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if isinstance(amount, float):
            self._client.writer.record_float(self._metric_ref, amount, attr_set_ref)
        else:
            self._client.writer.record_int(self._metric_ref, int(amount), attr_set_ref)


class MmapHistogram(_BoundMetricBase, Histogram):
    """Synchronous Histogram (ExplicitHistogram, cumulative)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> None:
        _BoundMetricBase.__init__(self, client, metric_ref)
        Histogram.__init__(self, name=name, unit=unit, description=description)

    def record(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if amount < 0:
            return
        self._record_value(amount, attributes, context, force_float=True)

    def record_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if amount < 0:
            return
        self._client.writer.record_float(self._metric_ref, float(amount), attr_set_ref)


class MmapGauge(_BoundMetricBase, _Gauge):
    """Synchronous Gauge (Gauge, cumulative)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
    ) -> None:
        _BoundMetricBase.__init__(self, client, metric_ref)
        _Gauge.__init__(self, name=name, unit=unit, description=description)

    def set(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        self._record_value(amount, attributes, context)

    def set_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if isinstance(amount, float):
            self._client.writer.record_float(self._metric_ref, amount, attr_set_ref)
        else:
            self._client.writer.record_int(self._metric_ref, int(amount), attr_set_ref)


class _AsyncInstrumentMixin(_BoundMetricBase):
    __slots__ = ("_callbacks",)

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        callbacks: Sequence[CallbackT] | CallbackT | None,
    ) -> None:
        _BoundMetricBase.__init__(self, client, metric_ref)
        self._callbacks = _normalize_callbacks(callbacks)

    def collect(self, options: CallbackOptions) -> None:
        for cb in self._callbacks:
            observations: Iterable[Observation] = cb(options)
            if observations is None:
                continue
            for obs in observations:
                self._record_value(obs.value, obs.attributes, obs.context)


class MmapObservableCounter(_AsyncInstrumentMixin, ObservableCounter):
    """Asynchronous ObservableCounter."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        callbacks: Sequence[CallbackT] | CallbackT | None = None,
        unit: str = "",
        description: str = "",
    ) -> None:
        _AsyncInstrumentMixin.__init__(self, client, metric_ref, callbacks)
        ObservableCounter.__init__(
            self, name=name, callbacks=callbacks, unit=unit, description=description
        )


class MmapObservableUpDownCounter(_AsyncInstrumentMixin, ObservableUpDownCounter):
    """Asynchronous ObservableUpDownCounter."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        callbacks: Sequence[CallbackT] | CallbackT | None = None,
        unit: str = "",
        description: str = "",
    ) -> None:
        _AsyncInstrumentMixin.__init__(self, client, metric_ref, callbacks)
        ObservableUpDownCounter.__init__(
            self, name=name, callbacks=callbacks, unit=unit, description=description
        )


class MmapObservableGauge(_AsyncInstrumentMixin, ObservableGauge):
    """Asynchronous ObservableGauge."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        callbacks: Sequence[CallbackT] | CallbackT | None = None,
        unit: str = "",
        description: str = "",
    ) -> None:
        _AsyncInstrumentMixin.__init__(self, client, metric_ref, callbacks)
        ObservableGauge.__init__(
            self, name=name, callbacks=callbacks, unit=unit, description=description
        )


class MmapMeter(Meter):
    """OpenTelemetry Meter creating synchronous and asynchronous OTLP-MMAP v2 instruments."""

    def __init__(
        self,
        provider: MmapMeterProvider,
        client: OtlpMmapClient,
        scope_ref: int,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
    ) -> None:
        super().__init__(name=name, version=version, schema_url=schema_url)
        self._provider = provider
        self._client = client
        self._scope_ref = scope_ref

    def create_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapCounter:
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="sum",
            temporality="cumulative",
            is_monotonic=True,
        )
        return MmapCounter(self._client, metric_ref, name, unit=unit, description=description)

    def create_up_down_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapUpDownCounter:
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="sum",
            temporality="cumulative",
            is_monotonic=False,
        )
        return MmapUpDownCounter(
            self._client, metric_ref, name, unit=unit, description=description
        )

    def create_histogram(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        explicit_bucket_boundaries_advisory: Sequence[float] | None = None,
        _attributes_advisory: Sequence[str] | None = None,
        **_kwargs: Any,
    ) -> MmapHistogram:
        boundaries = (
            list(explicit_bucket_boundaries_advisory)
            if explicit_bucket_boundaries_advisory is not None
            else list(DEFAULT_HISTOGRAM_BOUNDARIES)
        )
        allowed = list(_attributes_advisory) if _attributes_advisory is not None else None
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="explicit_histogram",
            temporality="cumulative",
            boundaries=boundaries,
            allowed_attr_keys=allowed,
        )
        return MmapHistogram(
            self._client, metric_ref, name, unit=unit, description=description
        )

    def create_gauge(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        _attributes_advisory: Sequence[str] | None = None,
        **_kwargs: Any,
    ) -> MmapGauge:
        allowed = list(_attributes_advisory) if _attributes_advisory is not None else None
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="gauge",
            temporality="cumulative",
            allowed_attr_keys=allowed,
        )
        return MmapGauge(self._client, metric_ref, name, unit=unit, description=description)

    def create_observable_counter(
        self,
        name: str,
        callbacks: Sequence[CallbackT] | None = None,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapObservableCounter:
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="sum",
            temporality="cumulative",
            is_monotonic=True,
        )
        inst = MmapObservableCounter(
            self._client,
            metric_ref,
            name,
            callbacks=callbacks,
            unit=unit,
            description=description,
        )
        self._provider._register_async(inst)
        return inst

    def create_observable_up_down_counter(
        self,
        name: str,
        callbacks: Sequence[CallbackT] | None = None,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapObservableUpDownCounter:
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="sum",
            temporality="cumulative",
            is_monotonic=False,
        )
        inst = MmapObservableUpDownCounter(
            self._client,
            metric_ref,
            name,
            callbacks=callbacks,
            unit=unit,
            description=description,
        )
        self._provider._register_async(inst)
        return inst

    def create_observable_gauge(
        self,
        name: str,
        callbacks: Sequence[CallbackT] | None = None,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapObservableGauge:
        metric_ref = self._client.writer.register_metric(
            self._scope_ref,
            name,
            description=description,
            unit=unit,
            agg_kind="gauge",
            temporality="cumulative",
        )
        inst = MmapObservableGauge(
            self._client,
            metric_ref,
            name,
            callbacks=callbacks,
            unit=unit,
            description=description,
        )
        self._provider._register_async(inst)
        return inst


class MmapMeterProvider(MeterProvider):
    """OpenTelemetry MeterProvider backed by an :class:`OtlpMmapClient`."""

    def __init__(
        self,
        client: OtlpMmapClient,
        *,
        owns_client: bool = False,
        async_collect_interval_secs: float | None = None,
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._meters: dict[tuple[str, str, str], MmapMeter] = {}
        self._async_instruments: list[_AsyncInstrumentMixin] = []
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._collect_thread: threading.Thread | None = None
        if async_collect_interval_secs is not None and async_collect_interval_secs > 0:
            self._collect_thread = threading.Thread(
                target=self._periodic_collect,
                args=(async_collect_interval_secs,),
                daemon=True,
                name="otlp-mmap-async-metrics",
            )
            self._collect_thread.start()

    def _periodic_collect(self, interval_secs: float) -> None:
        while not self._stop_event.wait(interval_secs):
            self.collect()

    def _register_async(self, instrument: _AsyncInstrumentMixin) -> None:
        with self._lock:
            self._async_instruments.append(instrument)

    def get_meter(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
    ) -> MmapMeter:
        n = name or ""
        v = version or ""
        s = schema_url or ""
        if not attributes:
            key = (n, v, s)
            cached = self._meters.get(key)
            if cached is not None:
                return cached
            with self._lock:
                cached = self._meters.get(key)
                if cached is not None:
                    return cached
                scope_ref = self._client.register_scope(n, v, s)
                meter = MmapMeter(self, self._client, scope_ref, n, version=version, schema_url=schema_url)
                self._meters[key] = meter
                return meter
        scope_ref = self._client.register_scope(n, v, s, attributes)
        return MmapMeter(self, self._client, scope_ref, n, version=version, schema_url=schema_url)

    def collect(self, timeout_millis: float = 10000) -> None:
        """Invokes all registered asynchronous instrument callbacks and records observations."""
        with self._lock:
            instruments = list(self._async_instruments)
        if not instruments:
            return
        options = CallbackOptions(timeout_millis=timeout_millis)
        for inst in instruments:
            inst.collect(options)

    def force_flush(self, timeout_millis: float = 30000) -> bool:
        self.collect(timeout_millis=timeout_millis)
        self._client.flush()
        return True

    def shutdown(self, timeout_millis: float = 30000) -> None:
        self._stop_event.set()
        if self._collect_thread is not None:
            self._collect_thread.join(timeout=max(0.1, timeout_millis / 1000.0))
            self._collect_thread = None
        self.collect(timeout_millis=timeout_millis)
        if self._owns_client:
            self._client.shutdown()
        else:
            self._client.flush()
