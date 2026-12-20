"""Reference OpenTelemetry Python SDK harness (--mode reference).

Parses OpenTelemetry Declarative Configuration ("1.0") YAML files and configures
the official ``opentelemetry-sdk`` + ``opentelemetry-exporter-otlp-proto-grpc``
providers to export over OTLP/gRPC to the capture server endpoint.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.metrics import NoOpMeterProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import SpanLimits, TracerProvider, sampling
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.trace import NoOpTracerProvider

try:
    from opentelemetry import logs as otel_logs
except ImportError:  # pragma: no cover
    from opentelemetry import _logs as otel_logs  # type: ignore[no-redef]

from opentelemetry.sdk.logs import LoggerProvider, LogRecordLimits, LogRecordProcessor
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor, SimpleLogRecordProcessor
from opentelemetry.sdk.metrics import (
    AlwaysOffExemplarFilter,
    AlwaysOnExemplarFilter,
    Counter,
    Histogram,
    MeterProvider,
    ObservableCounter,
    ObservableGauge,
    ObservableUpDownCounter,
    TraceBasedExemplarFilter,
    UpDownCounter,
    _Gauge,
)
from opentelemetry.sdk.metrics.export import (
    AggregationTemporality,
    PeriodicExportingMetricReader,
)
from opentelemetry.sdk.metrics.view import (
    DefaultAggregation,
    DropAggregation,
    ExplicitBucketHistogramAggregation,
    ExponentialBucketHistogramAggregation,
    LastValueAggregation,
    SumAggregation,
    View,
)

from config import (
    AttributeLimits,
    BatchProcessorCfg,
    CardinalityLimitCfg,
    Document,
    ExplicitHistogramCfg,
    ExponentialHistCfg,
    ExporterUnionCfg,
    IncludeExcludeCfg,
    LoggerConfiguratorCfg,
    LoggerProviderCfg,
    LoggerRuleCfg,
    LogLimitsCfg,
    MeterProviderCfg,
    MetricReaderCfg,
    OTLPGRPCExporterCfg,
    PeriodicReaderCfg,
    ProcessorUnion,
    SamplerUnionCfg,
    SpanLimitsCfg,
    TracerProviderCfg,
    ViewAggregationCfg,
    ViewCfg,
    ViewSelectorCfg,
    ViewStreamCfg,
    load_file,
    match_glob,
    parse,
    parse_severity,
)
from scenarios import Descriptor

from .resource import DEFAULT_SCHEMA_URL, sdk_resource

_ALL_SDK_INSTRUMENTS: tuple[type, ...] = (
    Counter,
    UpDownCounter,
    Histogram,
    _Gauge,
    ObservableCounter,
    ObservableUpDownCounter,
    ObservableGauge,
)

_INSTRUMENT_TYPE_MAP: dict[str, type] = {
    "counter": Counter,
    "up_down_counter": UpDownCounter,
    "histogram": Histogram,
    "gauge": _Gauge,
    "observable_counter": ObservableCounter,
    "observable_up_down_counter": ObservableUpDownCounter,
    "observable_gauge": ObservableGauge,
}


@dataclass
class Options:
    mode: str = ""
    scenario_id: str = ""
    endpoint: str = ""
    mmap_file: str = ""
    mmap_dir: str = ""
    config_path: str = ""
    # Override post-flush sleep in seconds (None uses mode default: 0.05s reference, 0.35s mmap)
    flush_sleep_secs: float | None = None


def strip_scheme(endpoint: str) -> str:
    """Removes http:// or https:// and trailing slashes from an OTLP/gRPC endpoint URL."""
    ep = endpoint.strip()
    if ep.startswith("http://"):
        ep = ep[len("http://") :]
    elif ep.startswith("https://"):
        ep = ep[len("https://") :]
    return ep.rstrip("/")


def build_reference_resource(scenario_id: str, doc: Document | None) -> Resource:
    """Builds the Reference SDK Resource merging base SDK resource with YAML config."""
    sdk_schema, sdk_attrs = sdk_resource(scenario_id)
    if doc is None or doc.resource is None:
        return Resource(attributes=sdk_attrs, schema_url=sdk_schema or None)

    mode = "fill_missing"
    if (
        doc.distribution is not None
        and doc.distribution.otlp_mmap is not None
        and doc.distribution.otlp_mmap.resource_merge_mode
    ):
        mode = doc.distribution.otlp_mmap.resource_merge_mode.strip().lower()

    if mode == "sdk_only":
        return Resource(attributes=sdk_attrs, schema_url=sdk_schema or None)

    cfg_attrs = doc.resource.parse_resource_attributes()
    merged: dict[str, Any] = dict(sdk_attrs)
    for k, v in cfg_attrs.items():
        if mode == "override" or k not in merged:
            merged[k] = v

    # OTel Resource Merge schema_url rules:
    # - one empty -> non-empty
    # - equal -> shared
    # - both non-empty and unequal -> empty
    cfg_schema = (doc.resource.schema_url or "").strip()
    merged_schema = sdk_schema
    if cfg_schema:
        if not merged_schema:
            merged_schema = cfg_schema
        elif merged_schema != cfg_schema:
            merged_schema = ""

    return Resource(attributes=merged, schema_url=merged_schema or None)


def _build_sampler(cfg: SamplerUnionCfg | None) -> sampling.Sampler | None:
    if cfg is None:
        return None
    if cfg.always_on:
        return sampling.ALWAYS_ON
    if cfg.always_off:
        return sampling.ALWAYS_OFF
    if cfg.trace_id_ratio_based is not None:
        ratio = 1.0 if cfg.trace_id_ratio_based.ratio is None else cfg.trace_id_ratio_based.ratio
        return sampling.TraceIdRatioBased(ratio)
    if cfg.parent_based is not None:
        root = _build_sampler(cfg.parent_based.root) or sampling.ALWAYS_ON
        kwargs: dict[str, Any] = {}
        if (s := _build_sampler(cfg.parent_based.remote_parent_sampled)) is not None:
            kwargs["remote_parent_sampled"] = s
        if (s := _build_sampler(cfg.parent_based.remote_parent_not_sampled)) is not None:
            kwargs["remote_parent_not_sampled"] = s
        if (s := _build_sampler(cfg.parent_based.local_parent_sampled)) is not None:
            kwargs["local_parent_sampled"] = s
        if (s := _build_sampler(cfg.parent_based.local_parent_not_sampled)) is not None:
            kwargs["local_parent_not_sampled"] = s
        return sampling.ParentBased(root=root, **kwargs)
    return None


def build_reference_tracer_provider(
    resource: Resource,
    doc: Document | None,
    exporter: Any,
) -> TracerProvider:
    """Configures a Reference Python SDK TracerProvider from a declarative Document."""
    max_attr_len: int | None = None
    max_span_attrs: int | None = None
    max_events: int | None = None
    max_links: int | None = None
    max_event_attrs: int | None = None
    max_link_attrs: int | None = None

    if doc is not None and doc.attribute_limits is not None:
        if doc.attribute_limits.attribute_value_length_limit is not None:
            max_attr_len = doc.attribute_limits.attribute_value_length_limit
        if doc.attribute_limits.attribute_count_limit is not None:
            max_span_attrs = doc.attribute_limits.attribute_count_limit
            max_event_attrs = doc.attribute_limits.attribute_count_limit
            max_link_attrs = doc.attribute_limits.attribute_count_limit

    if doc is not None and doc.tracer_provider is not None and doc.tracer_provider.limits is not None:
        tl = doc.tracer_provider.limits
        if tl.attribute_value_length_limit is not None:
            max_attr_len = tl.attribute_value_length_limit
        if tl.attribute_count_limit is not None:
            max_span_attrs = tl.attribute_count_limit
        if tl.event_count_limit is not None:
            max_events = tl.event_count_limit
        if tl.link_count_limit is not None:
            max_links = tl.link_count_limit
        if tl.event_attribute_count_limit is not None:
            max_event_attrs = tl.event_attribute_count_limit
        if tl.link_attribute_count_limit is not None:
            max_link_attrs = tl.link_attribute_count_limit

    span_limits = SpanLimits(
        max_span_attributes=max_span_attrs,
        max_events=max_events,
        max_links=max_links,
        max_event_attributes=max_event_attrs,
        max_link_attributes=max_link_attrs,
        max_attribute_length=max_attr_len,
    )

    sampler: sampling.Sampler = sampling.ALWAYS_ON
    if doc is not None and doc.tracer_provider is not None and doc.tracer_provider.sampler is not None:
        built = _build_sampler(doc.tracer_provider.sampler)
        if built is not None:
            sampler = built

    tp = TracerProvider(
        sampler=sampler,
        resource=resource,
        span_limits=span_limits,
        shutdown_on_exit=False,
    )

    use_simple = False
    bsp_kwargs: dict[str, Any] = {"schedule_delay_millis": 100}
    if (
        doc is not None
        and doc.tracer_provider is not None
        and doc.tracer_provider.processors
    ):
        p = doc.tracer_provider.processors[0]
        if p.simple is not None:
            use_simple = True
        elif p.batch is not None:
            if p.batch.schedule_delay is not None and p.batch.schedule_delay > 0:
                bsp_kwargs["schedule_delay_millis"] = p.batch.schedule_delay
            if p.batch.export_timeout is not None and p.batch.export_timeout > 0:
                bsp_kwargs["export_timeout_millis"] = p.batch.export_timeout
            if p.batch.max_queue_size is not None and p.batch.max_queue_size > 0:
                bsp_kwargs["max_queue_size"] = p.batch.max_queue_size
            if p.batch.max_export_batch_size is not None and p.batch.max_export_batch_size > 0:
                bsp_kwargs["max_export_batch_size"] = p.batch.max_export_batch_size

    if use_simple:
        tp.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        tp.add_span_processor(BatchSpanProcessor(exporter, **bsp_kwargs))
    return tp


def select_preferred_temporality(doc: Document | None) -> dict[type, AggregationTemporality]:
    """Builds the OTLPMetricExporter preferred_temporality mapping from YAML config."""
    pref = "cumulative"
    if doc is not None and doc.meter_provider is not None:
        for r in doc.meter_provider.readers:
            if r.periodic is not None and r.periodic.exporter is not None:
                raw = ""
                if r.periodic.exporter.otlp_grpc is not None:
                    raw = r.periodic.exporter.otlp_grpc.temporality_preference
                elif r.periodic.exporter.otap_grpc is not None:
                    raw = r.periodic.exporter.otap_grpc.temporality_preference
                if raw and raw.strip():
                    pref = raw.strip().lower()
                    break

    if pref == "delta":
        return {
            Counter: AggregationTemporality.DELTA,
            UpDownCounter: AggregationTemporality.CUMULATIVE,
            Histogram: AggregationTemporality.DELTA,
            _Gauge: AggregationTemporality.DELTA,
            ObservableCounter: AggregationTemporality.DELTA,
            ObservableUpDownCounter: AggregationTemporality.CUMULATIVE,
            ObservableGauge: AggregationTemporality.DELTA,
        }
    if pref in ("low_memory", "lowmemory"):
        return {
            Counter: AggregationTemporality.DELTA,
            UpDownCounter: AggregationTemporality.CUMULATIVE,
            Histogram: AggregationTemporality.DELTA,
            _Gauge: AggregationTemporality.CUMULATIVE,
            ObservableCounter: AggregationTemporality.CUMULATIVE,
            ObservableUpDownCounter: AggregationTemporality.CUMULATIVE,
            ObservableGauge: AggregationTemporality.CUMULATIVE,
        }
    return {inst: AggregationTemporality.CUMULATIVE for inst in _ALL_SDK_INSTRUMENTS}


def _build_cardinality_limits(cl: CardinalityLimitCfg | None) -> dict[type, int] | None:
    if cl is None:
        return None
    limits: dict[type, int] = {}
    if cl.default is not None:
        for inst in _ALL_SDK_INSTRUMENTS:
            limits[inst] = cl.default
    overrides: list[tuple[type, int | None]] = [
        (Counter, cl.counter),
        (UpDownCounter, cl.up_down_counter),
        (Histogram, cl.histogram),
        (_Gauge, cl.gauge),
        (ObservableCounter, cl.observable_counter),
        (ObservableUpDownCounter, cl.observable_up_down_counter),
        (ObservableGauge, cl.observable_gauge),
    ]
    for inst_cls, val in overrides:
        if val is not None:
            limits[inst_cls] = val
    return limits or None


def _compile_aggregation(agg: ViewAggregationCfg | None) -> Any:
    if agg is None:
        return None
    if agg.drop:
        return DropAggregation()
    if agg.sum:
        return SumAggregation()
    if agg.last_value:
        return LastValueAggregation()
    if agg.explicit_bucket_histogram is not None:
        eh = agg.explicit_bucket_histogram
        kwargs: dict[str, Any] = {}
        if eh.boundaries is not None:
            kwargs["boundaries"] = list(eh.boundaries)
        if eh.record_min_max is not None:
            kwargs["record_min_max"] = eh.record_min_max
        return ExplicitBucketHistogramAggregation(**kwargs)
    if agg.base2_exponential_bucket_histogram is not None:
        xh = agg.base2_exponential_bucket_histogram
        kwargs = {}
        if xh.max_size is not None:
            kwargs["max_size"] = xh.max_size
        if xh.max_scale is not None:
            kwargs["max_scale"] = xh.max_scale
        if xh.record_min_max is not None:
            kwargs["record_min_max"] = xh.record_min_max
        return ExponentialBucketHistogramAggregation(**kwargs)
    return DefaultAggregation()


def _compile_view(vc: ViewCfg) -> View:
    sel = vc.selector
    st = vc.stream

    inst_type: type | None = None
    if sel.instrument_type:
        inst_type = _INSTRUMENT_TYPE_MAP.get(sel.instrument_type.strip().lower())

    attr_keys: set[str] | None = None
    if st.attribute_keys is not None:
        inc = st.attribute_keys.included
        exc = st.attribute_keys.excluded
        if inc:
            attr_keys = {
                k for k in inc if not any(match_glob(pat, k, False) for pat in exc)
            }
        else:
            attr_keys = set()

    aggregation = _compile_aggregation(st.aggregation)

    # OTel Python View.__init__ forbids specifying `name` when `instrument_name` has
    # wildcards (*, ?) or is omitted (even if matched by meter_name / instrument_type).
    # OTel 1.0 Declarative Config (e.g., E1) allows renaming via selector match; construct
    # View with name=None and assign _name afterwards so _ViewInstrumentMatch applies it.
    view = View(
        instrument_type=inst_type,
        instrument_name=sel.instrument_name or None,
        instrument_unit=sel.unit or None,
        meter_name=sel.meter_name or None,
        meter_version=sel.meter_version or None,
        meter_schema_url=sel.meter_schema_url or None,
        name=None,
        description=st.description or None,
        attribute_keys=attr_keys,
        aggregation=aggregation,
        aggregation_cardinality_limit=st.aggregation_cardinality_limit,
    )
    if st.name:
        view._name = st.name  # noqa: SLF001
    return view


def build_reference_meter_provider(
    resource: Resource,
    doc: Document | None,
    exporter: Any,
    multi_cycle: bool,
) -> MeterProvider:
    """Configures a Reference Python SDK MeterProvider from a declarative Document."""
    # In multi-cycle tests disable background timer drift by using a long interval so
    # exports happen strictly on deterministic flush() / shutdown() calls.
    interval_ms: float = 600_000.0
    card_limits: dict[type, int] | None = None
    if doc is not None and doc.meter_provider is not None and doc.meter_provider.readers:
        periodic = doc.meter_provider.readers[0].periodic
        if periodic is not None:
            if not multi_cycle and periodic.interval is not None and periodic.interval > 0:
                interval_ms = float(periodic.interval)
            card_limits = _build_cardinality_limits(periodic.cardinality_limits)

    reader = PeriodicExportingMetricReader(
        exporter=exporter,
        export_interval_millis=interval_ms,
        cardinality_limits=card_limits,
    )

    exemplar_filter: Any = None
    if doc is not None and doc.meter_provider is not None and doc.meter_provider.exemplar_filter:
        ef = doc.meter_provider.exemplar_filter.strip().lower()
        if ef == "always_off":
            exemplar_filter = AlwaysOffExemplarFilter()
        elif ef == "always_on":
            exemplar_filter = AlwaysOnExemplarFilter()
        elif ef == "trace_based":
            exemplar_filter = TraceBasedExemplarFilter()

    views: list[View] = []
    if doc is not None and doc.meter_provider is not None and doc.meter_provider.views:
        views = [_compile_view(v) for v in doc.meter_provider.views]

    return MeterProvider(
        metric_readers=[reader],
        resource=resource,
        exemplar_filter=exemplar_filter,
        shutdown_on_exit=False,
        views=views,
    )


@dataclass(frozen=True)
class _ResolvedLoggerRule:
    enabled: bool = True
    min_severity: int = 0
    trace_based: bool = False


def _resolve_logger_rule(cfg: LoggerRuleCfg | None) -> _ResolvedLoggerRule:
    if cfg is None:
        return _ResolvedLoggerRule()
    enabled = True if cfg.enabled is None else cfg.enabled
    min_sev = parse_severity(cfg.minimum_severity) or 0
    trace_based = False if cfg.trace_based is None else cfg.trace_based
    return _ResolvedLoggerRule(enabled=enabled, min_severity=min_sev, trace_based=trace_based)


class _LoggerConfiguratorProcessor(LogRecordProcessor):
    """Implements OTel 1.0 LoggerConfigurator filtering semantics over a LogRecordProcessor."""

    def __init__(self, next_proc: LogRecordProcessor, cfg: LoggerConfiguratorCfg) -> None:
        self._next = next_proc
        self._default_rule = _resolve_logger_rule(cfg.default_config)
        self._rules: list[tuple[str, _ResolvedLoggerRule]] = [
            (lr.name, _resolve_logger_rule(lr.config)) for lr in cfg.loggers
        ]

    def _rule_for(self, scope_name: str) -> _ResolvedLoggerRule:
        for pattern, rule in self._rules:
            if match_glob(pattern, scope_name, False):
                return rule
        return self._default_rule

    def _should_keep(
        self,
        scope_name: str,
        sev_num: int,
        trace_id: int | None,
        span_id: int | None,
        trace_flags: int | None,
    ) -> bool:
        rule = self._rule_for(scope_name)
        if not rule.enabled:
            return False
        # Per OTel Logs spec: UNSPECIFIED (0) bypasses minimum_severity filtering.
        if rule.min_severity > 0 and sev_num > 0 and sev_num < rule.min_severity:
            return False
        if rule.trace_based and trace_id and span_id:
            if not (int(trace_flags or 0) & int(trace.TraceFlags.SAMPLED)):
                return False
        return True

    def enabled(
        self,
        *,
        context: Context | None = None,
        instrumentation_scope: Any = None,
        severity_number: Any = None,
        event_name: str | None = None,
    ) -> bool:
        scope_name = getattr(instrumentation_scope, "name", "") or ""
        sev_int = int(getattr(severity_number, "value", severity_number) or 0)
        sc = trace.get_current_span(context).get_span_context() if context is not None else None
        tid = sc.trace_id if (sc is not None and sc.is_valid) else None
        sid = sc.span_id if (sc is not None and sc.is_valid) else None
        flags = int(sc.trace_flags) if (sc is not None and sc.is_valid) else None
        if not self._should_keep(scope_name, sev_int, tid, sid, flags):
            return False
        return self._next.enabled(
            context=context,
            instrumentation_scope=instrumentation_scope,
            severity_number=severity_number,
            event_name=event_name,
        )

    def on_emit(self, log_record: Any) -> None:
        scope = getattr(log_record, "instrumentation_scope", None)
        scope_name = getattr(scope, "name", "") or ""
        inner = getattr(log_record, "log_record", log_record)
        sev = getattr(inner, "severity_number", None)
        sev_int = int(getattr(sev, "value", sev) or 0)

        tid = getattr(inner, "trace_id", None)
        sid = getattr(inner, "span_id", None)
        flags = getattr(inner, "trace_flags", None)
        if not (tid and sid):
            ctx = getattr(inner, "context", None)
            if ctx is not None:
                sc = trace.get_current_span(ctx).get_span_context()
                if sc is not None and sc.is_valid:
                    tid = sc.trace_id
                    sid = sc.span_id
                    flags = int(sc.trace_flags)

        if not self._should_keep(scope_name, sev_int, tid, sid, flags):
            return
        self._next.on_emit(log_record)

    def shutdown(self, timeout_millis: float = 30_000, **kwargs: Any) -> None:
        self._next.shutdown(timeout_millis=timeout_millis, **kwargs)

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self._next.force_flush(timeout_millis=timeout_millis)


def build_reference_logger_provider(
    resource: Resource,
    doc: Document | None,
    exporter: Any,
) -> LoggerProvider:
    """Configures a Reference Python SDK LoggerProvider from a declarative Document."""
    max_attrs: int | None = None
    max_attr_len: int | None = None

    if doc is not None and doc.attribute_limits is not None:
        if doc.attribute_limits.attribute_count_limit is not None:
            max_attrs = doc.attribute_limits.attribute_count_limit
        if doc.attribute_limits.attribute_value_length_limit is not None:
            max_attr_len = doc.attribute_limits.attribute_value_length_limit

    if doc is not None and doc.logger_provider is not None and doc.logger_provider.limits is not None:
        ll = doc.logger_provider.limits
        if ll.attribute_count_limit is not None:
            max_attrs = ll.attribute_count_limit
        if ll.attribute_value_length_limit is not None:
            max_attr_len = ll.attribute_value_length_limit

    limits = LogRecordLimits(
        max_attributes=max_attrs,
        max_attribute_length=max_attr_len,
    )

    lp = LoggerProvider(
        resource=resource,
        shutdown_on_exit=False,
        log_record_limits=limits,
    )

    use_simple = False
    blrp_kwargs: dict[str, Any] = {"schedule_delay_millis": 100}
    if (
        doc is not None
        and doc.logger_provider is not None
        and doc.logger_provider.processors
    ):
        p = doc.logger_provider.processors[0]
        if p.simple is not None:
            use_simple = True
        elif p.batch is not None:
            if p.batch.schedule_delay is not None and p.batch.schedule_delay > 0:
                blrp_kwargs["schedule_delay_millis"] = p.batch.schedule_delay
            if p.batch.export_timeout is not None and p.batch.export_timeout > 0:
                blrp_kwargs["export_timeout_millis"] = p.batch.export_timeout
            if p.batch.max_queue_size is not None and p.batch.max_queue_size > 0:
                blrp_kwargs["max_queue_size"] = p.batch.max_queue_size
            if p.batch.max_export_batch_size is not None and p.batch.max_export_batch_size > 0:
                blrp_kwargs["max_export_batch_size"] = p.batch.max_export_batch_size

    proc: LogRecordProcessor = (
        SimpleLogRecordProcessor(exporter)
        if use_simple
        else BatchLogRecordProcessor(exporter, **blrp_kwargs)
    )

    if doc is not None and doc.logger_provider is not None:
        cfg = (
            doc.logger_provider.logger_configurator_dev
            or doc.logger_provider.logger_configurator
        )
        if cfg is not None:
            proc = _LoggerConfiguratorProcessor(proc, cfg)

    lp.add_log_record_processor(proc)
    return lp


def run_reference(desc: Descriptor, opts: Options) -> None:
    """Executes ``desc`` against the official OpenTelemetry Python SDK over OTLP/gRPC."""
    if not opts.endpoint:
        raise ValueError("--endpoint is required in reference mode")

    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    try:
        from opentelemetry.exporter.otlp.proto.grpc.log_exporter import OTLPLogExporter
    except ImportError:  # pragma: no cover
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (  # type: ignore[no-redef]
            OTLPLogExporter,
        )

    doc: Document | None
    if opts.config_path:
        doc = load_file(opts.config_path)
    else:
        doc = default_config_for_scenario(desc.id)

    # H1_disabled: disabled: true exports zero telemetry.
    if doc is not None and doc.disabled:
        desc.run(
            NoOpTracerProvider(),
            NoOpMeterProvider(),
            otel_logs.NoOpLoggerProvider(),
            lambda: None,
        )
        return

    res = build_reference_resource(desc.id, doc)
    ep = strip_scheme(opts.endpoint)

    span_exp = OTLPSpanExporter(endpoint=ep, insecure=True)
    tp = build_reference_tracer_provider(res, doc, span_exp)

    metric_exp = OTLPMetricExporter(
        endpoint=ep,
        insecure=True,
        preferred_temporality=select_preferred_temporality(doc),
    )
    mp = build_reference_meter_provider(res, doc, metric_exp, desc.multi_cycle)

    log_exp = OTLPLogExporter(endpoint=ep, insecure=True)
    lp = build_reference_logger_provider(res, doc, log_exp)

    flush_sleep = 0.05 if opts.flush_sleep_secs is None else opts.flush_sleep_secs

    def flush_fn() -> None:
        mp.force_flush(timeout_millis=10000)
        if flush_sleep > 0:
            time.sleep(flush_sleep)

    run_err: Exception | None = None
    try:
        desc.run(tp, mp, lp, flush_fn)
    except Exception as exc:
        run_err = exc
    finally:
        # Flush and shut down all three providers cleanly.
        try:
            tp.shutdown()
        finally:
            try:
                mp.shutdown()
            finally:
                lp.shutdown()

    if run_err is not None:
        raise run_err


def default_config_for_scenario(scenario_id: str) -> Document | None:
    """Programmatic fallback defaults if --config is omitted."""
    if scenario_id == "B5":
        return Document(
            attribute_limits=AttributeLimits(attribute_value_length_limit=8),
            tracer_provider=TracerProviderCfg(
                limits=SpanLimitsCfg(
                    attribute_count_limit=3,
                    event_count_limit=2,
                    link_count_limit=2,
                    event_attribute_count_limit=2,
                    link_attribute_count_limit=2,
                )
            ),
        )
    if scenario_id == "B6_post_sample_off":
        return Document(
            tracer_provider=TracerProviderCfg(sampler=SamplerUnionCfg(always_off=True))
        )
    if scenario_id == "B7":
        return Document(
            tracer_provider=TracerProviderCfg(
                processors=[
                    ProcessorUnion(
                        batch=BatchProcessorCfg(
                            schedule_delay=5000,
                            max_export_batch_size=16,
                        )
                    )
                ]
            )
        )
    if scenario_id == "C5":
        return Document(
            meter_provider=MeterProviderCfg(
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="exp.latency*"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                base2_exponential_bucket_histogram=ExponentialHistCfg(
                                    max_size=20,
                                    max_scale=20,
                                    record_min_max=True,
                                )
                            )
                        ),
                    )
                ]
            )
        )
    if scenario_id == "D2":
        return Document(
            meter_provider=MeterProviderCfg(
                readers=[
                    MetricReaderCfg(
                        periodic=PeriodicReaderCfg(
                            exporter=ExporterUnionCfg(
                                otlp_grpc=OTLPGRPCExporterCfg(temporality_preference="delta")
                            )
                        )
                    )
                ],
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="d2.exp_hist"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                base2_exponential_bucket_histogram=ExponentialHistCfg(
                                    max_size=20,
                                    max_scale=20,
                                    record_min_max=True,
                                )
                            )
                        ),
                    )
                ],
            )
        )
    if scenario_id == "D3":
        return Document(
            meter_provider=MeterProviderCfg(
                readers=[
                    MetricReaderCfg(
                        periodic=PeriodicReaderCfg(
                            exporter=ExporterUnionCfg(
                                otlp_grpc=OTLPGRPCExporterCfg(temporality_preference="low_memory")
                            )
                        )
                    )
                ]
            )
        )
    if scenario_id == "E1":
        return Document(
            meter_provider=MeterProviderCfg(
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="http.server.*"),
                        stream=ViewStreamCfg(
                            name="http.server.renamed",
                            description="Renamed via wildcard view",
                        ),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="db.?.time", unit="ms"),
                        stream=ViewStreamCfg(
                            name="db.query.time_ms",
                            description="Matched single-char glob and unit",
                        ),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(
                            instrument_type="counter",
                            meter_name="e1.special.meter",
                            meter_version="2.0.0",
                            meter_schema_url=DEFAULT_SCHEMA_URL,
                        ),
                        stream=ViewStreamCfg(
                            name="e1.meter.matched",
                            description="Matched by full meter identity",
                        ),
                    ),
                ]
            )
        )
    if scenario_id == "E2":
        return Document(
            meter_provider=MeterProviderCfg(
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="internal.debug.*"),
                        stream=ViewStreamCfg(aggregation=ViewAggregationCfg(drop=True)),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="rpc.duration"),
                        stream=ViewStreamCfg(
                            name="rpc.duration.explicit",
                            aggregation=ViewAggregationCfg(
                                explicit_bucket_histogram=ExplicitHistogramCfg(
                                    boundaries=[10.0, 50.0, 100.0],
                                    record_min_max=True,
                                )
                            ),
                        ),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="rpc.duration"),
                        stream=ViewStreamCfg(
                            name="rpc.duration.exp",
                            aggregation=ViewAggregationCfg(
                                base2_exponential_bucket_histogram=ExponentialHistCfg(
                                    max_size=20,
                                    max_scale=20,
                                    record_min_max=True,
                                )
                            ),
                        ),
                    ),
                ]
            )
        )
    if scenario_id == "E3":
        return Document(
            meter_provider=MeterProviderCfg(
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="http.requests"),
                        stream=ViewStreamCfg(
                            attribute_keys=IncludeExcludeCfg(
                                included=["http.method", "http.status_code", "tenant"],
                                excluded=["tenant"],
                            )
                        ),
                    )
                ]
            )
        )
    if scenario_id == "E4":
        return Document(
            meter_provider=MeterProviderCfg(
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="e4.hist.custom"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                explicit_bucket_histogram=ExplicitHistogramCfg(
                                    boundaries=[1.0, 10.0, 100.0],
                                    record_min_max=False,
                                )
                            )
                        ),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="e4.hist.as_sum"),
                        stream=ViewStreamCfg(aggregation=ViewAggregationCfg(sum=True)),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="e4.hist.empty_bounds"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                explicit_bucket_histogram=ExplicitHistogramCfg(
                                    boundaries=[],
                                    record_min_max=True,
                                )
                            )
                        ),
                    ),
                ]
            )
        )
    if scenario_id == "E5":
        return Document(
            meter_provider=MeterProviderCfg(
                readers=[
                    MetricReaderCfg(
                        periodic=PeriodicReaderCfg(
                            cardinality_limits=CardinalityLimitCfg(default=5)
                        )
                    )
                ],
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="e5.view_limited"),
                        stream=ViewStreamCfg(aggregation_cardinality_limit=3),
                    )
                ],
            )
        )
    if scenario_id == "F1_always_off":
        return Document(meter_provider=MeterProviderCfg(exemplar_filter="always_off"))
    if scenario_id == "F1_always_on":
        return Document(meter_provider=MeterProviderCfg(exemplar_filter="always_on"))
    if scenario_id == "F1_trace_based":
        return Document(meter_provider=MeterProviderCfg(exemplar_filter="trace_based"))
    if scenario_id == "F2":
        return Document(
            meter_provider=MeterProviderCfg(
                exemplar_filter="trace_based",
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="f2.http.requests"),
                        stream=ViewStreamCfg(
                            attribute_keys=IncludeExcludeCfg(included=["http.method"])
                        ),
                    )
                ],
            )
        )
    if scenario_id == "F3":
        return Document(
            meter_provider=MeterProviderCfg(
                exemplar_filter="trace_based",
                views=[
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="f3.explicit_hist"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                explicit_bucket_histogram=ExplicitHistogramCfg(
                                    boundaries=[10.0, 50.0, 100.0],
                                    record_min_max=True,
                                )
                            )
                        ),
                    ),
                    ViewCfg(
                        selector=ViewSelectorCfg(instrument_name="f3.exp_hist"),
                        stream=ViewStreamCfg(
                            aggregation=ViewAggregationCfg(
                                base2_exponential_bucket_histogram=ExponentialHistCfg(
                                    max_size=20,
                                    max_scale=20,
                                    record_min_max=True,
                                )
                            )
                        ),
                    ),
                ],
            )
        )
    if scenario_id == "G3":
        return parse(
            """
file_format: "1.0"
logger_provider:
  logger_configurator:
    default_config:
      minimum_severity: info
    loggers:
      - name: "noisy.*"
        config: { enabled: false }
      - name: "audit.*"
        config: { minimum_severity: debug }
      - name: "sampled.*"
        config: { trace_based: true }
""",
            lambda _k: None,
        )
    if scenario_id == "G4":
        return Document(
            logger_provider=LoggerProviderCfg(
                limits=LogLimitsCfg(
                    attribute_count_limit=2,
                    attribute_value_length_limit=8,
                )
            )
        )
    if scenario_id == "H1_disabled":
        return Document(disabled=True)
    return None
