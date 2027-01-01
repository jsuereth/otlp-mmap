"""OpenTelemetry Metrics API implementation backed by OTLP-MMAP v2 (Codec 0x02 micro-batcher)."""

from __future__ import annotations

import logging
import math
import os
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

from otlp_mmap_sdk._ratelimit import RateLimitedLogger
from otlp_mmap_sdk.client import OtlpMmapClient, _canonical_attr_key

_MAX_CACHED_METERS = 4096
_MAX_CACHED_INSTRUMENTS = 4096
_MAX_ASYNC_INSTRUMENTS = 4096
_MAX_CALLBACKS_PER_INSTRUMENT = 64
_MAX_TRACKED_ASYNC_SERIES = 4096

logger = logging.getLogger(__name__)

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


def _is_valid_non_negative_number(amount: Any) -> bool:
    """Returns True only for finite non-negative ints/floats (rejects bool, NaN, Inf, < 0)."""
    if isinstance(amount, bool):
        return False
    if isinstance(amount, int):
        return amount >= 0
    if isinstance(amount, float):
        return not (math.isnan(amount) or math.isinf(amount) or amount < 0.0)
    return False


def _is_valid_finite_number(amount: Any) -> bool:
    """Returns True only for finite ints/floats (rejects bool, NaN, Inf)."""
    if isinstance(amount, bool):
        return False
    if isinstance(amount, int):
        return True
    if isinstance(amount, float):
        return not (math.isnan(amount) or math.isinf(amount))
    return False


def _normalize_callbacks(
    callbacks: Sequence[CallbackT] | CallbackT | None,
) -> list[CallbackT]:
    if callbacks is None:
        return []
    if callable(callbacks):
        return [callbacks]
    try:
        return list(callbacks)
    except Exception:
        logger.warning("Ignoring invalid observable callbacks argument", exc_info=True)
        return []


def _active_exemplar_ctx(context: Context | None) -> Any:
    try:
        span_ctx = trace.get_current_span(context).get_span_context()
        if span_ctx is not None and span_ctx.is_valid:
            return span_ctx
    except Exception:
        return None
    return None


class _BoundMetricBase:
    """Base mixin providing AttributeSet-accelerated and bound recording paths."""

    __slots__ = (
        "_client",
        "_metric_ref",
        "_meter",
        "_register_kwargs",
        "_writer_epoch",
        "_ref_lock",
        "_err_log",
    )

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        self._client = client
        self._metric_ref = metric_ref
        self._meter = meter
        self._register_kwargs = (
            dict(register_kwargs) if register_kwargs is not None else None
        )
        self._writer_epoch = client.writer_epoch
        self._ref_lock = threading.Lock()
        self._err_log = (
            meter._write_err_log if meter is not None else RateLimitedLogger(logger)
        )
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._ref_lock = threading.Lock()
        if self._meter is None:
            self._err_log.reset_lock_after_fork()

    def _resolve_metric_ref(self) -> int:
        client = self._client
        if not client.ensure_active():
            return 0
        epoch = client.writer_epoch
        if self._writer_epoch == epoch and self._metric_ref > 0:
            return self._metric_ref
        if self._meter is None or self._register_kwargs is None:
            return self._metric_ref if self._writer_epoch == epoch else 0
        with self._ref_lock:
            epoch = client.writer_epoch
            if self._writer_epoch == epoch and self._metric_ref > 0:
                return self._metric_ref
            new_ref = self._meter._safe_register_metric(**self._register_kwargs)
            self._metric_ref = new_ref
            self._writer_epoch = epoch
            return new_ref

    @property
    def metric_ref(self) -> int:
        if self._client.is_unreopened_fork_child:
            if (
                self._client.fork_strategy == "reopen_per_pid"
                and not self._client.is_shutdown
            ):
                return self._resolve_metric_ref()
            return 0
        if self._client.is_shutdown:
            return (
                self._metric_ref
                if self._writer_epoch == self._client.writer_epoch
                else 0
            )
        return self._resolve_metric_ref()

    def _record_value(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
        *,
        force_float: bool = False,
        capture_ambient_context: bool = True,
    ) -> None:
        metric_ref = self._resolve_metric_ref()
        if metric_ref <= 0:
            return
        if isinstance(amount, bool) or not isinstance(amount, (int, float)):
            self._client.record_sdk_drop(1)
            return
        try:
            span_ctx = (
                _active_exemplar_ctx(context)
                if (capture_ambient_context or context is not None)
                else None
            )
            attr_set_ref, inline_attrs = self._client.resolve_metric_attributes(
                attributes
            )
            if span_ctx is None and inline_attrs is None:
                if force_float or isinstance(amount, float):
                    self._client.writer.record_float(
                        metric_ref, float(amount), attr_set_ref
                    )
                else:
                    self._client.writer.record_int(
                        metric_ref, int(amount), attr_set_ref
                    )
                return

            val: int | float = float(amount) if force_float else amount
            self._client.writer.record_measurement(
                metric_ref,
                val,
                attr_set_ref=attr_set_ref,
                attrs=inline_attrs,
                span_context=span_ctx,
            )
        except Exception:
            self._err_log.exception("Failed to record metric measurement")
            self._client.record_sdk_drop(1)

    def bind(self, attributes: Mapping[str, Any]) -> int:
        """Pre-interns ``attributes`` as a Dictionary v2 ``AttributeSet`` ref for O(1) recording."""
        try:
            return self._client.intern_attribute_set(attributes)
        except Exception:
            self._err_log.exception("Failed to bind metric attribute set")
            self._client.record_sdk_drop(1)
            return 0


class MmapCounter(_BoundMetricBase, Counter):
    """Monotonic synchronous Counter (Sum, cumulative, monotonic)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _BoundMetricBase.__init__(
            self, client, metric_ref, meter=meter, register_kwargs=register_kwargs
        )
        Counter.__init__(self, name=name, unit=unit, description=description)

    def add(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if not _is_valid_non_negative_number(amount):
            return
        self._record_value(amount, attributes, context)

    def add_bound(self, amount: int | float, attr_set_ref: int) -> None:
        """Fast path using a pre-interned ``attr_set_ref``."""
        if not _is_valid_non_negative_number(amount):
            return
        metric_ref = self._resolve_metric_ref()
        if metric_ref <= 0:
            return
        try:
            ref = self._client.resolve_bound_attr_set_ref(attr_set_ref)
            if isinstance(amount, float):
                self._client.writer.record_float(metric_ref, amount, ref)
            else:
                self._client.writer.record_int(metric_ref, int(amount), ref)
        except Exception:
            self._err_log.exception("Failed to record bound metric measurement")
            self._client.record_sdk_drop(1)


class MmapUpDownCounter(_BoundMetricBase, UpDownCounter):
    """Non-monotonic synchronous UpDownCounter (Sum, cumulative, non-monotonic)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _BoundMetricBase.__init__(
            self, client, metric_ref, meter=meter, register_kwargs=register_kwargs
        )
        UpDownCounter.__init__(self, name=name, unit=unit, description=description)

    def add(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if not _is_valid_finite_number(amount):
            return
        self._record_value(amount, attributes, context)

    def add_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if not _is_valid_finite_number(amount):
            return
        metric_ref = self._resolve_metric_ref()
        if metric_ref <= 0:
            return
        try:
            ref = self._client.resolve_bound_attr_set_ref(attr_set_ref)
            if isinstance(amount, float):
                self._client.writer.record_float(metric_ref, amount, ref)
            else:
                self._client.writer.record_int(metric_ref, int(amount), ref)
        except Exception:
            self._err_log.exception("Failed to record bound metric measurement")
            self._client.record_sdk_drop(1)


class MmapHistogram(_BoundMetricBase, Histogram):
    """Synchronous Histogram (ExplicitHistogram, cumulative)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _BoundMetricBase.__init__(
            self, client, metric_ref, meter=meter, register_kwargs=register_kwargs
        )
        Histogram.__init__(self, name=name, unit=unit, description=description)

    def record(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if not _is_valid_non_negative_number(amount):
            return
        self._record_value(amount, attributes, context, force_float=True)

    def record_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if not _is_valid_non_negative_number(amount):
            return
        metric_ref = self._resolve_metric_ref()
        if metric_ref <= 0:
            return
        try:
            ref = self._client.resolve_bound_attr_set_ref(attr_set_ref)
            self._client.writer.record_float(metric_ref, float(amount), ref)
        except Exception:
            self._err_log.exception("Failed to record bound histogram measurement")
            self._client.record_sdk_drop(1)


class MmapGauge(_BoundMetricBase, _Gauge):
    """Synchronous Gauge (Gauge, cumulative)."""

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _BoundMetricBase.__init__(
            self, client, metric_ref, meter=meter, register_kwargs=register_kwargs
        )
        _Gauge.__init__(self, name=name, unit=unit, description=description)

    def set(
        self,
        amount: int | float,
        attributes: otel_types.Attributes = None,
        context: Context | None = None,
    ) -> None:
        if not _is_valid_finite_number(amount):
            return
        self._record_value(amount, attributes, context)

    def set_bound(self, amount: int | float, attr_set_ref: int) -> None:
        if not _is_valid_finite_number(amount):
            return
        metric_ref = self._resolve_metric_ref()
        if metric_ref <= 0:
            return
        try:
            ref = self._client.resolve_bound_attr_set_ref(attr_set_ref)
            if isinstance(amount, float):
                self._client.writer.record_float(metric_ref, amount, ref)
            else:
                self._client.writer.record_int(metric_ref, int(amount), ref)
        except Exception:
            self._err_log.exception("Failed to record bound metric measurement")
            self._client.record_sdk_drop(1)


class _AsyncInstrumentMixin(_BoundMetricBase):
    __slots__ = (
        "_callbacks",
        "_cb_lock",
        "_cb_err_log",
        "_is_sum",
        "_monotonic",
        "_last_values",
    )

    def __init__(
        self,
        client: OtlpMmapClient,
        metric_ref: int,
        callbacks: Sequence[CallbackT] | CallbackT | None,
        *,
        is_sum: bool = False,
        monotonic: bool = False,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _BoundMetricBase.__init__(
            self, client, metric_ref, meter=meter, register_kwargs=register_kwargs
        )
        self._callbacks = _normalize_callbacks(callbacks)[:_MAX_CALLBACKS_PER_INSTRUMENT]
        self._cb_lock = threading.Lock()
        self._cb_err_log = (
            meter._provider._callback_err_log
            if meter is not None
            else RateLimitedLogger(logger)
        )
        self._is_sum = is_sum
        self._monotonic = monotonic
        self._last_values: dict[Any, int | float] = {}

    def _on_after_fork_in_child(self) -> None:
        super()._on_after_fork_in_child()
        self._cb_lock = threading.Lock()
        if self._meter is None:
            self._cb_err_log.reset_lock_after_fork()
        self._last_values.clear()

    def add_callbacks(self, callbacks: Sequence[CallbackT] | CallbackT | None) -> None:
        extra = _normalize_callbacks(callbacks)
        if not extra:
            return
        with self._cb_lock:
            for cb in extra:
                if len(self._callbacks) >= _MAX_CALLBACKS_PER_INSTRUMENT:
                    break
                if cb not in self._callbacks:
                    self._callbacks.append(cb)

    def remove_callback(self, callback: CallbackT) -> None:
        with self._cb_lock:
            try:
                self._callbacks.remove(callback)
            except ValueError:
                pass

    def _compute_sum_delta(
        self, val: int | float, attributes: otel_types.Attributes
    ) -> int | float | None:
        """Converts cumulative async Sum observation into an exact delta for collector aggregation."""
        key: Any = _canonical_attr_key(attributes)
        if key is None:
            if isinstance(attributes, Mapping):
                try:
                    key = tuple(
                        sorted(
                            (str(k), type(v).__name__, repr(v))
                            for k, v in attributes.items()
                            if v is not None and str(k) != ""
                        )
                    )
                except Exception:
                    self._client.record_sdk_drop(1)
                    return None
            else:
                key = ()
        with self._cb_lock:
            prev = self._last_values.get(key)
            if prev is None:
                if len(self._last_values) >= _MAX_TRACKED_ASYNC_SERIES:
                    self._client.record_sdk_drop(1)
                    return None
                self._last_values[key] = val
                return val
            if self._monotonic and val < prev:
                return None
            delta = val - prev
            if isinstance(delta, float) and not math.isfinite(delta):
                return None
            self._last_values[key] = val
            return delta

    def collect(self, options: CallbackOptions) -> None:
        if self._resolve_metric_ref() <= 0:
            return
        with self._cb_lock:
            callbacks = list(self._callbacks)
        for cb in callbacks:
            try:
                observations: Iterable[Observation] = cb(options)
                if observations is None:
                    continue
                for obs in observations:
                    try:
                        val = obs.value
                        if self._monotonic:
                            if not _is_valid_non_negative_number(val):
                                continue
                        else:
                            if not _is_valid_finite_number(val):
                                continue
                        if self._is_sum:
                            emit_val = self._compute_sum_delta(val, obs.attributes)
                            if emit_val is None:
                                continue
                        else:
                            emit_val = val
                        self._record_value(
                            emit_val,
                            obs.attributes,
                            obs.context,
                            capture_ambient_context=False,
                        )
                    except Exception:
                        self._cb_err_log.exception(
                            "Failed to process observation from async metric callback %r",
                            cb,
                        )
                        self._client.record_sdk_drop(1)
            except Exception:
                self._cb_err_log.exception(
                    "Exception in asynchronous metric callback %r", cb
                )
                self._client.record_sdk_drop(1)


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
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _AsyncInstrumentMixin.__init__(
            self,
            client,
            metric_ref,
            callbacks,
            is_sum=True,
            monotonic=True,
            meter=meter,
            register_kwargs=register_kwargs,
        )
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
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _AsyncInstrumentMixin.__init__(
            self,
            client,
            metric_ref,
            callbacks,
            is_sum=True,
            monotonic=False,
            meter=meter,
            register_kwargs=register_kwargs,
        )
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
        *,
        meter: MmapMeter | None = None,
        register_kwargs: dict[str, Any] | None = None,
    ) -> None:
        _AsyncInstrumentMixin.__init__(
            self,
            client,
            metric_ref,
            callbacks,
            is_sum=False,
            monotonic=False,
            meter=meter,
            register_kwargs=register_kwargs,
        )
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
        *,
        scope_attributes: otel_types.Attributes = None,
        can_reregister: bool = True,
        max_cached_instruments: int = _MAX_CACHED_INSTRUMENTS,
    ) -> None:
        super().__init__(name=name, version=version, schema_url=schema_url)
        self._provider = provider
        self._client = client
        self._scope_ref = scope_ref
        self._scope_name = name
        self._scope_version = version or ""
        self._scope_schema_url = schema_url or ""
        self._scope_attributes = (
            dict(scope_attributes) if scope_attributes is not None else None
        )
        self._can_reregister = can_reregister and scope_ref > 0
        self._writer_epoch = client.writer_epoch
        self._scope_lock = threading.Lock()
        self._max_cached_instruments = max(0, max_cached_instruments)
        self._instruments: dict[tuple[str, str, str, str], Any] = {}
        self._instruments_lock = threading.Lock()
        self._write_err_log = provider._write_err_log
        client._register_fork_listener(self)

    def _on_after_fork_in_child(self) -> None:
        self._scope_lock = threading.Lock()
        self._instruments_lock = threading.Lock()

    def _resolve_scope_ref(self) -> int:
        client = self._client
        if not client.ensure_active():
            return 0
        epoch = client.writer_epoch
        if self._writer_epoch == epoch and self._scope_ref > 0:
            return self._scope_ref
        if not self._can_reregister:
            return self._scope_ref if self._writer_epoch == epoch else 0
        with self._scope_lock:
            epoch = client.writer_epoch
            if self._writer_epoch == epoch and self._scope_ref > 0:
                return self._scope_ref
            new_ref = client.register_scope(
                self._scope_name,
                self._scope_version,
                self._scope_schema_url,
                self._scope_attributes,
            )
            self._scope_ref = new_ref
            self._writer_epoch = epoch
            return new_ref

    def _safe_register_metric(self, **kwargs: Any) -> int:
        scope_ref = self._resolve_scope_ref()
        if scope_ref <= 0:
            return 0
        try:
            return self._client.writer.register_metric(scope_ref, **kwargs)
        except Exception:
            self._write_err_log.exception(
                "Failed to register metric %r", kwargs.get("name")
            )
            self._client.record_sdk_drop(1)
            return 0

    def create_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapCounter:
        key = (name, unit, description, "counter")
        cached = self._instruments.get(key)
        if cached is not None:
            return cached
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                return cached
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "sum",
                "temporality": "cumulative",
                "is_monotonic": True,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapCounter(
                self._client,
                metric_ref,
                name,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0 and len(self._instruments) < self._max_cached_instruments:
                self._instruments[key] = inst
            return inst

    def create_up_down_counter(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapUpDownCounter:
        key = (name, unit, description, "up_down_counter")
        cached = self._instruments.get(key)
        if cached is not None:
            return cached
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                return cached
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "sum",
                "temporality": "cumulative",
                "is_monotonic": False,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapUpDownCounter(
                self._client,
                metric_ref,
                name,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0 and len(self._instruments) < self._max_cached_instruments:
                self._instruments[key] = inst
            return inst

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
        key = (name, unit, description, "histogram")
        cached = self._instruments.get(key)
        if cached is not None:
            return cached
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                return cached
            try:
                boundaries = (
                    list(explicit_bucket_boundaries_advisory)
                    if explicit_bucket_boundaries_advisory is not None
                    else list(DEFAULT_HISTOGRAM_BOUNDARIES)
                )
                allowed = (
                    list(_attributes_advisory)
                    if _attributes_advisory is not None
                    else None
                )
            except Exception:
                self._client.record_sdk_drop(1)
                return MmapHistogram(
                    self._client, 0, name, unit=unit, description=description
                )
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "explicit_histogram",
                "temporality": "cumulative",
                "boundaries": boundaries,
                "allowed_attr_keys": allowed,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapHistogram(
                self._client,
                metric_ref,
                name,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0 and len(self._instruments) < self._max_cached_instruments:
                self._instruments[key] = inst
            return inst

    def create_gauge(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        _attributes_advisory: Sequence[str] | None = None,
        **_kwargs: Any,
    ) -> MmapGauge:
        key = (name, unit, description, "gauge")
        cached = self._instruments.get(key)
        if cached is not None:
            return cached
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                return cached
            try:
                allowed = (
                    list(_attributes_advisory)
                    if _attributes_advisory is not None
                    else None
                )
            except Exception:
                self._client.record_sdk_drop(1)
                return MmapGauge(
                    self._client, 0, name, unit=unit, description=description
                )
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "gauge",
                "temporality": "cumulative",
                "allowed_attr_keys": allowed,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapGauge(
                self._client,
                metric_ref,
                name,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0 and len(self._instruments) < self._max_cached_instruments:
                self._instruments[key] = inst
            return inst

    def create_observable_counter(
        self,
        name: str,
        callbacks: Sequence[CallbackT] | None = None,
        unit: str = "",
        description: str = "",
        **_kwargs: Any,
    ) -> MmapObservableCounter:
        key = (name, unit, description, "observable_counter")
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                cached.add_callbacks(callbacks)
                return cached
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "sum",
                "temporality": "cumulative",
                "is_monotonic": True,
                "is_async": True,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapObservableCounter(
                self._client,
                metric_ref,
                name,
                callbacks=callbacks,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0:
                if len(self._instruments) < self._max_cached_instruments:
                    self._instruments[key] = inst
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
        key = (name, unit, description, "observable_up_down_counter")
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                cached.add_callbacks(callbacks)
                return cached
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "sum",
                "temporality": "cumulative",
                "is_monotonic": False,
                "is_async": True,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapObservableUpDownCounter(
                self._client,
                metric_ref,
                name,
                callbacks=callbacks,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0:
                if len(self._instruments) < self._max_cached_instruments:
                    self._instruments[key] = inst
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
        key = (name, unit, description, "observable_gauge")
        with self._instruments_lock:
            cached = self._instruments.get(key)
            if cached is not None:
                cached.add_callbacks(callbacks)
                return cached
            reg_kwargs: dict[str, Any] = {
                "name": name,
                "description": description,
                "unit": unit,
                "agg_kind": "gauge",
                "temporality": "cumulative",
                "is_async": True,
            }
            metric_ref = self._safe_register_metric(**reg_kwargs)
            inst = MmapObservableGauge(
                self._client,
                metric_ref,
                name,
                callbacks=callbacks,
                unit=unit,
                description=description,
                meter=self if metric_ref > 0 else None,
                register_kwargs=reg_kwargs if metric_ref > 0 else None,
            )
            if metric_ref > 0:
                if len(self._instruments) < self._max_cached_instruments:
                    self._instruments[key] = inst
                self._provider._register_async(inst)
            return inst


class MmapMeterProvider(MeterProvider):
    """OpenTelemetry MeterProvider backed by an :class:`OtlpMmapClient`."""

    def __init__(
        self,
        client: OtlpMmapClient,
        *,
        owns_client: bool = False,
        async_collect_interval_secs: float | None = 5.0,
        max_cached_meters: int = _MAX_CACHED_METERS,
    ) -> None:
        self._client = client
        self._owns_client = owns_client
        self._creator_pid = os.getpid()
        if (
            async_collect_interval_secs is not None
            and math.isfinite(async_collect_interval_secs)
            and async_collect_interval_secs > 0
        ):
            self._async_collect_interval_secs: float | None = float(
                async_collect_interval_secs
            )
        else:
            self._async_collect_interval_secs = None
        self._max_cached_meters = max(0, max_cached_meters)
        self._meters: dict[tuple[str, str, str, Any], MmapMeter] = {}
        self._async_instruments: list[_AsyncInstrumentMixin] = []
        self._lock = threading.Lock()
        self._write_err_log = RateLimitedLogger(logger)
        self._callback_err_log = RateLimitedLogger(logger)
        self._stop_event = threading.Event()
        self._collect_thread: threading.Thread | None = None
        client._register_fork_listener(self)

    def _ensure_collect_thread_locked(self) -> None:
        interval = self._async_collect_interval_secs
        if (
            self._collect_thread is None
            and interval is not None
            and self._async_instruments
            and not self._stop_event.is_set()
            and os.getpid() == self._creator_pid
        ):
            stop_ev = self._stop_event
            self._collect_thread = threading.Thread(
                target=self._periodic_collect,
                args=(interval, stop_ev),
                daemon=True,
                name="otlp-mmap-async-metrics",
            )
            self._collect_thread.start()

    def _on_after_fork_in_child(self) -> None:
        self._lock = threading.Lock()
        self._write_err_log.reset_lock_after_fork()
        self._callback_err_log.reset_lock_after_fork()
        self._stop_event = threading.Event()
        self._collect_thread = None

    def _on_client_reopened(self, _new_epoch: int) -> None:
        with self._lock:
            self._creator_pid = os.getpid()
            self._stop_event = threading.Event()
            self._collect_thread = None
            self._ensure_collect_thread_locked()

    def _periodic_collect(
        self, interval_secs: float, stop_event: threading.Event
    ) -> None:
        while not stop_event.wait(interval_secs):
            if os.getpid() != self._creator_pid or self._client.is_shutdown:
                break
            try:
                self.collect()
                self._client.flush()
            except Exception:
                self._callback_err_log.exception(
                    "Periodic async metric collection failed"
                )
                self._client.record_sdk_drop(1)

    def _register_async(self, instrument: _AsyncInstrumentMixin) -> None:
        if self._client.is_shutdown:
            return
        with self._lock:
            if len(self._async_instruments) < _MAX_ASYNC_INSTRUMENTS:
                self._async_instruments.append(instrument)
            self._ensure_collect_thread_locked()

    def get_meter(
        self,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: otel_types.Attributes = None,
    ) -> MmapMeter:
        if not self._client.ensure_active():
            return MmapMeter(
                self,
                self._client,
                0,
                name or "",
                version=version,
                schema_url=schema_url,
                can_reregister=False,
            )
        try:
            n = name or ""
            v = version or ""
            s = schema_url or ""
            attr_key = _canonical_attr_key(attributes)
            if attr_key is not None:
                key = (n, v, s, attr_key)
                cached = self._meters.get(key)
                if cached is not None:
                    return cached
                with self._lock:
                    cached = self._meters.get(key)
                    if cached is not None:
                        return cached
                    effective_attrs = attributes if attr_key else None
                    scope_ref = self._client.register_scope(
                        n, v, s, effective_attrs
                    )
                    meter = MmapMeter(
                        self,
                        self._client,
                        scope_ref,
                        n,
                        version=version,
                        schema_url=schema_url,
                        scope_attributes=effective_attrs,
                    )
                    if (
                        scope_ref > 0
                        and len(self._meters) < self._max_cached_meters
                    ):
                        self._meters[key] = meter
                    return meter
            scope_ref = self._client.register_scope(n, v, s, attributes)
            return MmapMeter(
                self,
                self._client,
                scope_ref,
                n,
                version=version,
                schema_url=schema_url,
                scope_attributes=attributes,
            )
        except Exception:
            self._client.record_sdk_drop(1)
            return MmapMeter(
                self,
                self._client,
                0,
                name or "",
                version=version,
                schema_url=schema_url,
                can_reregister=False,
            )

    def collect(self, timeout_millis: float = 10000) -> None:
        """Invokes all registered asynchronous instrument callbacks and records observations."""
        if not self._client.ensure_active():
            return
        try:
            with self._lock:
                instruments = list(self._async_instruments)
            if not instruments:
                return
            options = CallbackOptions(timeout_millis=timeout_millis)
            for inst in instruments:
                try:
                    inst.collect(options)
                except Exception:
                    self._callback_err_log.exception(
                        "Failed to collect asynchronous metric instrument"
                    )
                    self._client.record_sdk_drop(1)
        except Exception:
            self._callback_err_log.exception(
                "Failed to run asynchronous metric collection pass"
            )
            self._client.record_sdk_drop(1)

    def force_flush(self, timeout_millis: float = 30000) -> bool:
        if self._client.is_unreopened_fork_child or self._client.is_shutdown:
            return False
        try:
            self.collect(timeout_millis=timeout_millis)
            self._client.flush()
            return True
        except Exception:
            self._write_err_log.exception("Failed to force-flush MmapMeterProvider")
            return False

    def shutdown(self, timeout_millis: float = 30000) -> None:
        self._stop_event.set()
        if self._client.is_unreopened_fork_child:
            if self._owns_client:
                self._client.shutdown()
            return
        try:
            if (
                self._collect_thread is not None
                and os.getpid() == self._creator_pid
            ):
                self._collect_thread.join(
                    timeout=max(0.1, timeout_millis / 1000.0)
                )
                self._collect_thread = None
        except Exception:
            logger.exception("Failed to join async metric collector thread during shutdown")
        try:
            if not self._client.is_shutdown:
                self.collect(timeout_millis=timeout_millis)
        except Exception:
            logger.exception("Final async metric collection failed during shutdown")
            self._client.record_sdk_drop(1)
        finally:
            try:
                if self._owns_client:
                    self._client.shutdown()
                else:
                    self._client.flush()
            except Exception:
                logger.exception("Failed to flush/close client during MeterProvider shutdown")
