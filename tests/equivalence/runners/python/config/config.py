"""Parses OpenTelemetry Declarative Configuration ("1.0") YAML files.

Implements OTel 1.0 AST-level single-pass environment variable substitution
(``${VAR}``, ``${VAR:-default}``, ``$$``), typed and untyped attribute coercion,
percent-decoded ``attributes_list`` parsing, severity parsing, and glob matching.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Callable
from urllib.parse import unquote

import yaml

LookupEnvFn = Callable[[str], str | None]

_YAML_STR_TAG = "tag:yaml.org,2002:str"
_YAML_BOOL_TAG = "tag:yaml.org,2002:bool"
_YAML_INT_TAG = "tag:yaml.org,2002:int"
_YAML_FLOAT_TAG = "tag:yaml.org,2002:float"
_YAML_NULL_TAG = "tag:yaml.org,2002:null"


@dataclass
class AttributeEntry:
    name: str
    raw_value: Any
    raw_tag: str = ""
    raw_seq_tags: list[str] = field(default_factory=list)
    attr_type: str = ""
    is_null: bool = False


@dataclass
class ResourceConfig:
    attributes: list[AttributeEntry] = field(default_factory=list)
    attributes_list: str = ""
    schema_url: str = ""

    def parse_resource_attributes(self) -> dict[str, Any]:
        """Parses ``attributes_list`` and ``attributes`` with ``attributes`` winning."""
        out: dict[str, Any] = {}

        # 1. attributes_list (comma-separated key=value with percent-decoding)
        if self.attributes_list and self.attributes_list.strip():
            for pair in self.attributes_list.split(","):
                pair = pair.strip()
                if not pair or "=" not in pair:
                    continue
                k, v = pair.split("=", 1)
                k = k.strip()
                v = unquote(v.strip())
                if k:
                    out[k] = v

        # 2. structured attributes (higher precedence than attributes_list)
        for entry in self.attributes:
            if not entry.name or entry.is_null:
                continue
            ok, val = _entry_to_attr_value(entry)
            if ok:
                out[entry.name] = val

        return out


@dataclass
class AttributeLimits:
    attribute_value_length_limit: int | None = None
    attribute_count_limit: int | None = None


@dataclass
class SpanLimitsCfg:
    attribute_value_length_limit: int | None = None
    attribute_count_limit: int | None = None
    event_count_limit: int | None = None
    link_count_limit: int | None = None
    event_attribute_count_limit: int | None = None
    link_attribute_count_limit: int | None = None


@dataclass
class TraceIDRatioCfg:
    ratio: float | None = None


@dataclass
class ParentBasedCfg:
    root: SamplerUnionCfg | None = None
    remote_parent_sampled: SamplerUnionCfg | None = None
    remote_parent_not_sampled: SamplerUnionCfg | None = None
    local_parent_sampled: SamplerUnionCfg | None = None
    local_parent_not_sampled: SamplerUnionCfg | None = None


@dataclass
class SamplerUnionCfg:
    always_on: bool = False
    always_off: bool = False
    trace_id_ratio_based: TraceIDRatioCfg | None = None
    parent_based: ParentBasedCfg | None = None


@dataclass
class BatchProcessorCfg:
    schedule_delay: int | None = None
    export_timeout: int | None = None
    max_queue_size: int | None = None
    max_export_batch_size: int | None = None


@dataclass
class SimpleProcessorCfg:
    pass


@dataclass
class ProcessorUnion:
    batch: BatchProcessorCfg | None = None
    simple: SimpleProcessorCfg | None = None


@dataclass
class TracerProviderCfg:
    limits: SpanLimitsCfg | None = None
    sampler: SamplerUnionCfg | None = None
    processors: list[ProcessorUnion] = field(default_factory=list)


@dataclass
class OTLPGRPCExporterCfg:
    endpoint: str = ""
    temporality_preference: str = ""
    default_histogram_aggregation: str = ""


@dataclass
class ExporterUnionCfg:
    otlp_grpc: OTLPGRPCExporterCfg | None = None
    otap_grpc: OTLPGRPCExporterCfg | None = None


@dataclass
class CardinalityLimitCfg:
    default: int | None = None
    counter: int | None = None
    up_down_counter: int | None = None
    histogram: int | None = None
    gauge: int | None = None
    observable_counter: int | None = None
    observable_up_down_counter: int | None = None
    observable_gauge: int | None = None


@dataclass
class PeriodicReaderCfg:
    interval: int | None = None
    timeout: int | None = None
    exporter: ExporterUnionCfg | None = None
    cardinality_limits: CardinalityLimitCfg | None = None


@dataclass
class MetricReaderCfg:
    periodic: PeriodicReaderCfg | None = None


@dataclass
class ViewSelectorCfg:
    instrument_name: str = ""
    instrument_type: str = ""
    unit: str = ""
    meter_name: str = ""
    meter_version: str = ""
    meter_schema_url: str = ""


@dataclass
class IncludeExcludeCfg:
    included: list[str] = field(default_factory=list)
    excluded: list[str] = field(default_factory=list)


@dataclass
class ExplicitHistogramCfg:
    boundaries: list[float] | None = None
    record_min_max: bool | None = None


@dataclass
class ExponentialHistCfg:
    max_size: int | None = None
    max_scale: int | None = None
    record_min_max: bool | None = None


@dataclass
class ViewAggregationCfg:
    default: bool = False
    drop: bool = False
    sum: bool = False
    last_value: bool = False
    explicit_bucket_histogram: ExplicitHistogramCfg | None = None
    base2_exponential_bucket_histogram: ExponentialHistCfg | None = None


@dataclass
class ViewStreamCfg:
    name: str = ""
    description: str = ""
    aggregation: ViewAggregationCfg | None = None
    aggregation_cardinality_limit: int | None = None
    attribute_keys: IncludeExcludeCfg | None = None


@dataclass
class ViewCfg:
    selector: ViewSelectorCfg = field(default_factory=ViewSelectorCfg)
    stream: ViewStreamCfg = field(default_factory=ViewStreamCfg)


@dataclass
class MeterProviderCfg:
    exemplar_filter: str = ""
    readers: list[MetricReaderCfg] = field(default_factory=list)
    views: list[ViewCfg] = field(default_factory=list)


@dataclass
class LogLimitsCfg:
    attribute_value_length_limit: int | None = None
    attribute_count_limit: int | None = None


@dataclass
class LoggerRuleCfg:
    enabled: bool | None = None
    minimum_severity: str | int | None = None
    trace_based: bool | None = None


@dataclass
class NamedLoggerRule:
    name: str = ""
    config: LoggerRuleCfg = field(default_factory=LoggerRuleCfg)


@dataclass
class LoggerConfiguratorCfg:
    default_config: LoggerRuleCfg | None = None
    loggers: list[NamedLoggerRule] = field(default_factory=list)


@dataclass
class LoggerProviderCfg:
    limits: LogLimitsCfg | None = None
    processors: list[ProcessorUnion] = field(default_factory=list)
    logger_configurator_dev: LoggerConfiguratorCfg | None = None
    logger_configurator: LoggerConfiguratorCfg | None = None


@dataclass
class OTLPMmapDistConfig:
    shared_sdk_config: bool | None = None
    resource_merge_mode: str = ""
    allow_collector_post_sampling: bool | None = None
    shutdown_drain_grace_ms: int | None = None


@dataclass
class DistributionConfig:
    otlp_mmap: OTLPMmapDistConfig | None = None


@dataclass
class Document:
    file_format: str = ""
    disabled: bool | None = None
    resource: ResourceConfig | None = None
    attribute_limits: AttributeLimits | None = None
    tracer_provider: TracerProviderCfg | None = None
    meter_provider: MeterProviderCfg | None = None
    logger_provider: LoggerProviderCfg | None = None
    distribution: DistributionConfig | None = None


def load_file(path: str) -> Document:
    """Reads and parses a declarative YAML config file using process env vars."""
    with open(path, "r", encoding="utf-8") as fh:
        raw = fh.read()
    return parse(raw, os.environ.get)


def parse(raw: str | bytes, lookup: LookupEnvFn | None = None) -> Document:
    """Parses YAML content with OTel 1.0 AST-level single-pass env substitution."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    env_lookup: LookupEnvFn = lookup if lookup is not None else os.environ.get

    root = yaml.compose(raw, Loader=yaml.SafeLoader)
    if root is None:
        return Document()

    _substitute_node(root, env_lookup)
    return _decode_document(root)


def _substitute_node(node: yaml.Node | None, lookup: LookupEnvFn) -> None:
    if node is None:
        return
    if isinstance(node, yaml.SequenceNode):
        for child in node.value:
            _substitute_node(child, lookup)
    elif isinstance(node, yaml.MappingNode):
        # Only substitute values; mapping keys remain literal.
        for _key_node, val_node in node.value:
            _substitute_node(val_node, lookup)
    elif isinstance(node, yaml.ScalarNode):
        if "$" not in node.value:
            return
        was_quoted = node.style in ('"', "'")
        out, resolved_null = _substitute_string(node.value, lookup)
        if resolved_null and not was_quoted:
            node.tag = _YAML_NULL_TAG
            node.value = ""
            node.style = None
            return
        node.value = out
        if not was_quoted:
            node.tag = _infer_scalar_tag(out)
        else:
            node.tag = _YAML_STR_TAG


def _infer_scalar_tag(s: str) -> str:
    if s in ("true", "false"):
        return _YAML_BOOL_TAG
    if s in ("null", "~", ""):
        return _YAML_NULL_TAG
    try:
        int(s, 10)
        return _YAML_INT_TAG
    except ValueError:
        pass
    try:
        float(s)
        return _YAML_FLOAT_TAG
    except ValueError:
        pass
    return _YAML_STR_TAG


def _substitute_string(text: str, lookup: LookupEnvFn) -> tuple[str, bool]:
    """Single-pass OTel 1.0 env substitution: ``$$``, ``${VAR}``, ``${VAR:-default}``."""
    out: list[str] = []
    i = 0
    n = len(text)
    all_null = True
    saw_expr = False

    while i < n:
        ch = text[i]
        if ch != "$":
            all_null = False
            out.append(ch)
            i += 1
            continue
        if i + 1 < n and text[i + 1] == "$":
            all_null = False
            out.append("$")
            i += 2
            continue
        if i + 1 < n and text[i + 1] == "{":
            end = text.find("}", i + 2)
            if end >= 0:
                expr = text[i + 2 : end]
                if ":-" in expr:
                    name, def_val = expr.split(":-", 1)
                    has_def = True
                else:
                    name = expr
                    def_val = ""
                    has_def = False
                if _is_valid_env_name(name):
                    saw_expr = True
                    val = lookup(name)
                    if val is not None and val != "":
                        all_null = False
                        out.append(val)
                    elif has_def:
                        all_null = False
                        out.append(def_val)
                    elif val is not None:
                        # Explicitly set to empty string: keep empty, not null if part of larger scalar
                        if n > (end - i) + 1:
                            all_null = False
                    i = end + 1
                    continue
        all_null = False
        out.append(ch)
        i += 1

    joined = "".join(out)
    return joined, (saw_expr and all_null and len(joined) == 0)


def _is_valid_env_name(name: str) -> bool:
    if not name:
        return False
    first = name[0]
    if not (first == "_" or ("a" <= first <= "z") or ("A" <= first <= "Z")):
        return False
    for ch in name[1:]:
        if not (
            ch == "_"
            or ("a" <= ch <= "z")
            or ("A" <= ch <= "Z")
            or ("0" <= ch <= "9")
        ):
            return False
    return True


def _node_to_python(node: yaml.Node | None) -> Any:
    if node is None:
        return None
    loader = yaml.SafeLoader("")
    return loader.construct_object(node, deep=True)


def _mapping_dict(node: yaml.Node | None) -> dict[str, yaml.Node]:
    if not isinstance(node, yaml.MappingNode):
        return {}
    result: dict[str, yaml.Node] = {}
    for k_node, v_node in node.value:
        if isinstance(k_node, yaml.ScalarNode):
            result[k_node.value] = v_node
    return result


def _as_str(node: yaml.Node | None) -> str:
    if node is None or (isinstance(node, yaml.ScalarNode) and node.tag == _YAML_NULL_TAG):
        return ""
    val = _node_to_python(node)
    return "" if val is None else str(val)


def _as_opt_int(node: yaml.Node | None) -> int | None:
    if node is None:
        return None
    val = _node_to_python(node)
    if val is None or isinstance(val, bool):
        return None
    return int(val)


def _as_opt_float(node: yaml.Node | None) -> float | None:
    if node is None:
        return None
    val = _node_to_python(node)
    if val is None or isinstance(val, bool):
        return None
    return float(val)


def _as_opt_bool(node: yaml.Node | None) -> bool | None:
    if node is None:
        return None
    val = _node_to_python(node)
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        low = val.strip().lower()
        if low == "true":
            return True
        if low == "false":
            return False
    return bool(val)


def _as_str_list(node: yaml.Node | None) -> list[str]:
    if not isinstance(node, yaml.SequenceNode):
        return []
    return [_as_str(c) for c in node.value]


def _as_opt_float_list(node: yaml.Node | None) -> list[float] | None:
    if node is None or (isinstance(node, yaml.ScalarNode) and node.tag == _YAML_NULL_TAG):
        return None
    if not isinstance(node, yaml.SequenceNode):
        return None
    out: list[float] = []
    for c in node.value:
        v = _as_opt_float(c)
        if v is not None:
            out.append(v)
    return out


def _decode_document(root: yaml.Node) -> Document:
    m = _mapping_dict(root)
    return Document(
        file_format=_as_str(m.get("file_format")),
        disabled=_as_opt_bool(m.get("disabled")),
        resource=_decode_resource(m.get("resource")),
        attribute_limits=_decode_attribute_limits(m.get("attribute_limits")),
        tracer_provider=_decode_tracer_provider(m.get("tracer_provider")),
        meter_provider=_decode_meter_provider(m.get("meter_provider")),
        logger_provider=_decode_logger_provider(m.get("logger_provider")),
        distribution=_decode_distribution(m.get("distribution")),
    )


def _decode_resource(node: yaml.Node | None) -> ResourceConfig | None:
    if node is None or not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    entries: list[AttributeEntry] = []
    attrs_node = m.get("attributes")
    if isinstance(attrs_node, yaml.SequenceNode):
        for item in attrs_node.value:
            im = _mapping_dict(item)
            name = _as_str(im.get("name"))
            attr_type = _as_str(im.get("type"))
            val_node = im.get("value")
            if val_node is None or (
                isinstance(val_node, yaml.ScalarNode) and val_node.tag == _YAML_NULL_TAG
            ):
                entries.append(
                    AttributeEntry(
                        name=name,
                        raw_value=None,
                        attr_type=attr_type,
                        is_null=True,
                    )
                )
            elif isinstance(val_node, yaml.SequenceNode):
                raw_vals = [
                    c.value if isinstance(c, yaml.ScalarNode) else _node_to_python(c)
                    for c in val_node.value
                ]
                raw_tags = [
                    c.tag if isinstance(c, yaml.ScalarNode) else ""
                    for c in val_node.value
                ]
                entries.append(
                    AttributeEntry(
                        name=name,
                        raw_value=raw_vals,
                        raw_tag="seq",
                        raw_seq_tags=raw_tags,
                        attr_type=attr_type,
                        is_null=False,
                    )
                )
            elif isinstance(val_node, yaml.ScalarNode):
                entries.append(
                    AttributeEntry(
                        name=name,
                        raw_value=val_node.value,
                        raw_tag=val_node.tag,
                        attr_type=attr_type,
                        is_null=False,
                    )
                )
    return ResourceConfig(
        attributes=entries,
        attributes_list=_as_str(m.get("attributes_list")),
        schema_url=_as_str(m.get("schema_url")),
    )


def _parse_bool_str(raw: str) -> tuple[bool, bool]:
    low = raw.strip().lower()
    if low in ("true", "1", "t"):
        return True, True
    if low in ("false", "0", "f"):
        return True, False
    return False, False


def _entry_to_attr_value(entry: AttributeEntry) -> tuple[bool, Any]:
    t = entry.attr_type.strip().lower()
    raw = entry.raw_value
    tag = entry.raw_tag

    if t == "string":
        return True, str(raw)
    if t == "bool":
        return _parse_bool_str(str(raw))
    if t == "int":
        try:
            return True, int(str(raw).strip(), 10)
        except ValueError:
            return False, None
    if t == "double":
        try:
            return True, float(str(raw).strip())
        except ValueError:
            return False, None
    if t == "string_array":
        if not isinstance(raw, list):
            return False, None
        return True, [str(x) for x in raw]
    if t == "bool_array":
        if not isinstance(raw, list):
            return False, None
        vals: list[bool] = []
        for x in raw:
            ok, b = _parse_bool_str(str(x))
            if ok:
                vals.append(b)
        return True, vals
    if t == "int_array":
        if not isinstance(raw, list):
            return False, None
        ivals: list[int] = []
        for x in raw:
            try:
                ivals.append(int(str(x).strip(), 10))
            except ValueError:
                pass
        return True, ivals
    if t == "double_array":
        if not isinstance(raw, list):
            return False, None
        fvals: list[float] = []
        for x in raw:
            try:
                fvals.append(float(str(x).strip()))
            except ValueError:
                pass
        return True, fvals

    # Untyped: infer from YAML AST tag
    if tag == "seq" and isinstance(raw, list):
        if not raw:
            return True, []
        first_tag = entry.raw_seq_tags[0] if entry.raw_seq_tags else ""
        if first_tag == _YAML_BOOL_TAG:
            return True, [_parse_bool_str(str(x))[1] for x in raw]
        if first_tag == _YAML_INT_TAG:
            return True, [int(str(x).strip(), 10) for x in raw]
        if first_tag == _YAML_FLOAT_TAG:
            return True, [float(str(x).strip()) for x in raw]
        return True, [str(x) for x in raw]

    if tag == _YAML_BOOL_TAG:
        ok, b = _parse_bool_str(str(raw))
        if ok:
            return True, b
    if tag == _YAML_INT_TAG:
        try:
            return True, int(str(raw).strip(), 10)
        except ValueError:
            pass
    if tag == _YAML_FLOAT_TAG:
        try:
            return True, float(str(raw).strip())
        except ValueError:
            pass
    return True, str(raw)


def _decode_attribute_limits(node: yaml.Node | None) -> AttributeLimits | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    return AttributeLimits(
        attribute_value_length_limit=_as_opt_int(m.get("attribute_value_length_limit")),
        attribute_count_limit=_as_opt_int(m.get("attribute_count_limit")),
    )


def _decode_sampler(node: yaml.Node | None) -> SamplerUnionCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    cfg = SamplerUnionCfg()
    if "always_on" in m:
        cfg.always_on = True
    if "always_off" in m:
        cfg.always_off = True
    if "trace_id_ratio_based" in m:
        rm = _mapping_dict(m.get("trace_id_ratio_based"))
        cfg.trace_id_ratio_based = TraceIDRatioCfg(ratio=_as_opt_float(rm.get("ratio")))
    if "parent_based" in m:
        pm = _mapping_dict(m.get("parent_based"))
        cfg.parent_based = ParentBasedCfg(
            root=_decode_sampler(pm.get("root")),
            remote_parent_sampled=_decode_sampler(pm.get("remote_parent_sampled")),
            remote_parent_not_sampled=_decode_sampler(pm.get("remote_parent_not_sampled")),
            local_parent_sampled=_decode_sampler(pm.get("local_parent_sampled")),
            local_parent_not_sampled=_decode_sampler(pm.get("local_parent_not_sampled")),
        )
    return cfg


def _decode_processors(node: yaml.Node | None) -> list[ProcessorUnion]:
    if not isinstance(node, yaml.SequenceNode):
        return []
    out: list[ProcessorUnion] = []
    for item in node.value:
        m = _mapping_dict(item)
        pu = ProcessorUnion()
        if "batch" in m:
            bm = _mapping_dict(m.get("batch"))
            pu.batch = BatchProcessorCfg(
                schedule_delay=_as_opt_int(bm.get("schedule_delay")),
                export_timeout=_as_opt_int(bm.get("export_timeout")),
                max_queue_size=_as_opt_int(bm.get("max_queue_size")),
                max_export_batch_size=_as_opt_int(bm.get("max_export_batch_size")),
            )
        if "simple" in m:
            pu.simple = SimpleProcessorCfg()
        out.append(pu)
    return out


def _decode_tracer_provider(node: yaml.Node | None) -> TracerProviderCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    limits: SpanLimitsCfg | None = None
    if isinstance(m.get("limits"), yaml.MappingNode):
        lm = _mapping_dict(m.get("limits"))
        limits = SpanLimitsCfg(
            attribute_value_length_limit=_as_opt_int(lm.get("attribute_value_length_limit")),
            attribute_count_limit=_as_opt_int(lm.get("attribute_count_limit")),
            event_count_limit=_as_opt_int(lm.get("event_count_limit")),
            link_count_limit=_as_opt_int(lm.get("link_count_limit")),
            event_attribute_count_limit=_as_opt_int(lm.get("event_attribute_count_limit")),
            link_attribute_count_limit=_as_opt_int(lm.get("link_attribute_count_limit")),
        )
    return TracerProviderCfg(
        limits=limits,
        sampler=_decode_sampler(m.get("sampler")),
        processors=_decode_processors(m.get("processors")),
    )


def _decode_otlp_exporter(node: yaml.Node | None) -> OTLPGRPCExporterCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    return OTLPGRPCExporterCfg(
        endpoint=_as_str(m.get("endpoint")),
        temporality_preference=_as_str(m.get("temporality_preference")),
        default_histogram_aggregation=_as_str(m.get("default_histogram_aggregation")),
    )


def _decode_exporter_union(node: yaml.Node | None) -> ExporterUnionCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    return ExporterUnionCfg(
        otlp_grpc=_decode_otlp_exporter(m.get("otlp_grpc")),
        otap_grpc=_decode_otlp_exporter(m.get("otap_grpc")),
    )


def _decode_cardinality_limits(node: yaml.Node | None) -> CardinalityLimitCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    return CardinalityLimitCfg(
        default=_as_opt_int(m.get("default")),
        counter=_as_opt_int(m.get("counter")),
        up_down_counter=_as_opt_int(m.get("up_down_counter")),
        histogram=_as_opt_int(m.get("histogram")),
        gauge=_as_opt_int(m.get("gauge")),
        observable_counter=_as_opt_int(m.get("observable_counter")),
        observable_up_down_counter=_as_opt_int(m.get("observable_up_down_counter")),
        observable_gauge=_as_opt_int(m.get("observable_gauge")),
    )


def _decode_view(node: yaml.Node | None) -> ViewCfg:
    m = _mapping_dict(node)
    sm = _mapping_dict(m.get("selector"))
    selector = ViewSelectorCfg(
        instrument_name=_as_str(sm.get("instrument_name")),
        instrument_type=_as_str(sm.get("instrument_type")),
        unit=_as_str(sm.get("unit")),
        meter_name=_as_str(sm.get("meter_name")),
        meter_version=_as_str(sm.get("meter_version")),
        meter_schema_url=_as_str(sm.get("meter_schema_url")),
    )

    stm = _mapping_dict(m.get("stream"))
    attr_keys: IncludeExcludeCfg | None = None
    if isinstance(stm.get("attribute_keys"), yaml.MappingNode):
        akm = _mapping_dict(stm.get("attribute_keys"))
        attr_keys = IncludeExcludeCfg(
            included=_as_str_list(akm.get("included")),
            excluded=_as_str_list(akm.get("excluded")),
        )

    agg: ViewAggregationCfg | None = None
    if isinstance(stm.get("aggregation"), yaml.MappingNode):
        am = _mapping_dict(stm.get("aggregation"))
        agg = ViewAggregationCfg(
            default="default" in am,
            drop="drop" in am,
            sum="sum" in am,
            last_value="last_value" in am,
        )
        if "explicit_bucket_histogram" in am:
            em = _mapping_dict(am.get("explicit_bucket_histogram"))
            agg.explicit_bucket_histogram = ExplicitHistogramCfg(
                boundaries=_as_opt_float_list(em.get("boundaries")),
                record_min_max=_as_opt_bool(em.get("record_min_max")),
            )
        if "base2_exponential_bucket_histogram" in am:
            xm = _mapping_dict(am.get("base2_exponential_bucket_histogram"))
            agg.base2_exponential_bucket_histogram = ExponentialHistCfg(
                max_size=_as_opt_int(xm.get("max_size")),
                max_scale=_as_opt_int(xm.get("max_scale")),
                record_min_max=_as_opt_bool(xm.get("record_min_max")),
            )

    stream = ViewStreamCfg(
        name=_as_str(stm.get("name")),
        description=_as_str(stm.get("description")),
        aggregation=agg,
        aggregation_cardinality_limit=_as_opt_int(stm.get("aggregation_cardinality_limit")),
        attribute_keys=attr_keys,
    )
    return ViewCfg(selector=selector, stream=stream)


def _decode_meter_provider(node: yaml.Node | None) -> MeterProviderCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    readers: list[MetricReaderCfg] = []
    if isinstance(m.get("readers"), yaml.SequenceNode):
        for r_node in m["readers"].value:
            rm = _mapping_dict(r_node)
            periodic: PeriodicReaderCfg | None = None
            if "periodic" in rm:
                pm = _mapping_dict(rm.get("periodic"))
                periodic = PeriodicReaderCfg(
                    interval=_as_opt_int(pm.get("interval")),
                    timeout=_as_opt_int(pm.get("timeout")),
                    exporter=_decode_exporter_union(pm.get("exporter")),
                    cardinality_limits=_decode_cardinality_limits(pm.get("cardinality_limits")),
                )
            readers.append(MetricReaderCfg(periodic=periodic))
    views: list[ViewCfg] = []
    if isinstance(m.get("views"), yaml.SequenceNode):
        for v_node in m["views"].value:
            views.append(_decode_view(v_node))
    return MeterProviderCfg(
        exemplar_filter=_as_str(m.get("exemplar_filter")),
        readers=readers,
        views=views,
    )


def _decode_logger_rule(node: yaml.Node | None) -> LoggerRuleCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    min_sev_node = m.get("minimum_severity")
    min_sev: str | int | None = None
    if min_sev_node is not None and not (
        isinstance(min_sev_node, yaml.ScalarNode) and min_sev_node.tag == _YAML_NULL_TAG
    ):
        min_sev = _node_to_python(min_sev_node)
    return LoggerRuleCfg(
        enabled=_as_opt_bool(m.get("enabled")),
        minimum_severity=min_sev,
        trace_based=_as_opt_bool(m.get("trace_based")),
    )


def _decode_logger_configurator(node: yaml.Node | None) -> LoggerConfiguratorCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    loggers: list[NamedLoggerRule] = []
    if isinstance(m.get("loggers"), yaml.SequenceNode):
        for l_node in m["loggers"].value:
            lm = _mapping_dict(l_node)
            rule = _decode_logger_rule(lm.get("config")) or LoggerRuleCfg()
            loggers.append(NamedLoggerRule(name=_as_str(lm.get("name")), config=rule))
    return LoggerConfiguratorCfg(
        default_config=_decode_logger_rule(m.get("default_config")),
        loggers=loggers,
    )


def _decode_logger_provider(node: yaml.Node | None) -> LoggerProviderCfg | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    limits: LogLimitsCfg | None = None
    if isinstance(m.get("limits"), yaml.MappingNode):
        lm = _mapping_dict(m.get("limits"))
        limits = LogLimitsCfg(
            attribute_value_length_limit=_as_opt_int(lm.get("attribute_value_length_limit")),
            attribute_count_limit=_as_opt_int(lm.get("attribute_count_limit")),
        )
    return LoggerProviderCfg(
        limits=limits,
        processors=_decode_processors(m.get("processors")),
        logger_configurator_dev=_decode_logger_configurator(
            m.get("logger_configurator/development")
        ),
        logger_configurator=_decode_logger_configurator(m.get("logger_configurator")),
    )


def _decode_distribution(node: yaml.Node | None) -> DistributionConfig | None:
    if not isinstance(node, yaml.MappingNode):
        return None
    m = _mapping_dict(node)
    otlp_mmap: OTLPMmapDistConfig | None = None
    if isinstance(m.get("otlp_mmap"), yaml.MappingNode):
        om = _mapping_dict(m.get("otlp_mmap"))
        otlp_mmap = OTLPMmapDistConfig(
            shared_sdk_config=_as_opt_bool(om.get("shared_sdk_config")),
            resource_merge_mode=_as_str(om.get("resource_merge_mode")),
            allow_collector_post_sampling=_as_opt_bool(om.get("allow_collector_post_sampling")),
            shutdown_drain_grace_ms=_as_opt_int(om.get("shutdown_drain_grace_ms")),
        )
    return DistributionConfig(otlp_mmap=otlp_mmap)


_SEVERITY_MAP: dict[str, int] = {
    "trace": 1,
    "trace1": 1,
    "trace2": 2,
    "trace3": 3,
    "trace4": 4,
    "debug": 5,
    "debug1": 5,
    "debug2": 6,
    "debug3": 7,
    "debug4": 8,
    "info": 9,
    "info1": 9,
    "info2": 10,
    "info3": 11,
    "info4": 12,
    "warn": 13,
    "warn1": 13,
    "warn2": 14,
    "warn3": 15,
    "warn4": 16,
    "error": 17,
    "error1": 17,
    "error2": 18,
    "error3": 19,
    "error4": 20,
    "fatal": 21,
    "fatal1": 21,
    "fatal2": 22,
    "fatal3": 23,
    "fatal4": 24,
}


def parse_severity(raw: str | int | None) -> int | None:
    """Converts an OTel YAML severity value (name or int 0..24) to its integer number."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if 0 <= raw <= 24 else None
    s = str(raw).strip()
    if not s:
        return None
    try:
        num = int(s, 10)
        if 0 <= num <= 24:
            return num
    except ValueError:
        pass
    return _SEVERITY_MAP.get(s.lower())


def _lower_ascii(s: str) -> str:
    return "".join(ch.lower() if ord(ch) <= 127 else ch for ch in s)


def match_glob(pattern: str, text: str, case_insensitive_ascii: bool = False) -> bool:
    """Evaluates OpenTelemetry glob wildcards (``*`` and ``?``)."""
    if case_insensitive_ascii:
        pattern = _lower_ascii(pattern)
        text = _lower_ascii(text)

    pi = 0
    ti = 0
    star_idx = -1
    match_idx = 0
    plen = len(pattern)
    tlen = len(text)

    while ti < tlen:
        if pi < plen and (pattern[pi] == "?" or pattern[pi] == text[ti]):
            pi += 1
            ti += 1
        elif pi < plen and pattern[pi] == "*":
            star_idx = pi
            match_idx = ti
            pi += 1
        elif star_idx != -1:
            pi = star_idx + 1
            match_idx += 1
            ti = match_idx
        else:
            return False

    while pi < plen and pattern[pi] == "*":
        pi += 1
    return pi == plen
