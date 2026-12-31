"""Tests verifying OpenTelemetry spec compliance for dropping empty attribute keys ("").

Per OpenTelemetry specification/common/README.md#attribute:
- Empty attribute keys ("") MUST be dropped across Span, Event, Link, Metric, Log,
  Resource, and Instrumentation Scope attributes without incrementing dropped_attributes_count.
- Empty attribute values ("") MUST be preserved.
- Nested KvList maps (e.g., Log body dicts) MAY contain empty string keys.
"""

from __future__ import annotations

from pathlib import Path

import otlp_mmap_pybindings as native
from opentelemetry.metrics import CallbackOptions, Observation
from opentelemetry.trace import Link, SpanContext, TraceFlags

from otlp_mmap_sdk import OtlpMmapSdk, SeverityNumber


def test_drop_empty_attribute_keys_and_preserve_empty_values_all_signals(
    tmp_path: Path,
) -> None:
    mmap_file = str(tmp_path / "empty_keys.otlp")
    sdk = OtlpMmapSdk(
        mmap_file,
        service_name="py-empty-keys",
        preset="edge",
        resource_attributes={"": "drop-res", "res.empty_val": ""},
        async_collect_interval_secs=None,
    )

    # 1. Traces: Scope, StartSpan, set_attribute, set_attributes, add_event, add_link
    tracer = sdk.tracer_provider.get_tracer(
        "scope.empty",
        "1.0.0",
        attributes={"": "drop-scope", "scope.empty_val": ""},
    )
    link_ctx = SpanContext(
        trace_id=0x0102030405060708090A0B0C0D0E0F10,
        span_id=0x1112131415161718,
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    with tracer.start_as_current_span(
        "op.empty_keys",
        attributes={"": "drop-start", "start.empty_val": ""},
        links=[Link(link_ctx, attributes={"": "drop-link", "link.empty_val": ""})],
    ) as span:
        span.set_attribute("", "drop-single")
        span.set_attribute("single.empty_val", "")
        span.set_attributes({"": "drop-only"})
        span.set_attributes({"": "drop-batch", "batch.empty_val": ""})
        span.add_event("ev", attributes={"": "drop-event", "ev.empty_val": ""})

    # 2. Metrics: sync counter, bound attr set, async observable counter
    meter = sdk.meter_provider.get_meter("meter.empty", "1.0.0")
    counter = meter.create_counter("py.empty.counter")
    assert counter.bind({"": "drop-only"}) == 0
    counter.add(3, {"": "drop-only"})
    counter.add(5, {"": "drop-metric", "metric.empty_val": ""})

    def _obs_cb(_opts: CallbackOptions):
        return [
            Observation(7, {"": "drop-async", "async.empty_val": ""}),
        ]

    meter.create_observable_counter("py.empty.async", callbacks=[_obs_cb])

    # 3. Logs: top-level empty key dropped, empty value preserved, nested dict body keeps ""
    logger = sdk.logger_provider.get_logger(
        "logger.empty",
        "1.0.0",
        attributes={"": "drop-log-scope", "lscope.empty_val": ""},
    )
    logger.emit(
        severity_number=SeverityNumber.INFO,
        severity_text="INFO",
        body={"": "nested-empty-key-ok", "inner": ""},
        attributes={"": "drop-log", "log.empty_val": ""},
    )

    res_ref = sdk.client.resource_ref
    sdk.shutdown()

    reader = native.TestReader(mmap_file)
    drained = reader.drain_all()

    # Resource check
    res = reader.dict_get_resource(res_ref)
    assert "" not in res["attributes"]
    assert res["attributes"]["res.empty_val"] == ""
    assert res["dropped_attributes_count"] == 0

    # Traces & Scope check
    trace_events = drained["spans"]
    assert len(trace_events) >= 5
    scope = reader.dict_get_scope(trace_events[0]["scope_ref"])
    assert scope["attributes"] == {"scope.empty_val": ""}
    assert scope.get("dropped_attributes_count", 0) == 0

    start_ev = next(e for e in trace_events if e["event_kind"] == 1)
    assert start_ev["attributes"] == {"start.empty_val": ""}
    assert start_ev.get("dropped_attributes_count", 0) == 0

    update_evs = [e for e in trace_events if e["event_kind"] == 4]
    # set_attribute("") and set_attributes({"": "drop-only"}) must not emit empty-key attrs
    merged_updates: dict[str, object] = {}
    for ue in update_evs:
        assert "" not in ue["attributes"]
        assert ue.get("dropped_attributes_count", 0) == 0
        merged_updates.update(ue["attributes"])
    assert merged_updates == {"single.empty_val": "", "batch.empty_val": ""}

    add_ev = next(e for e in trace_events if e["event_kind"] == 7)
    assert add_ev["attributes"] == {"ev.empty_val": ""}
    assert add_ev.get("dropped_attributes_count", 0) == 0

    link_ev = next(e for e in trace_events if e["event_kind"] == 5)
    assert len(link_ev["links"]) == 1
    assert link_ev["links"][0]["attributes"] == {"link.empty_val": ""}
    assert link_ev["links"][0].get("dropped_attributes_count", 0) == 0

    # Metrics check
    metric_rows = drained["metrics"]
    assert len(metric_rows) == 3
    # Row 0: empty-key-only -> no attr_set_ref and no inline attrs
    assert metric_rows[0]["attr_set_ref"] in (None, 0)
    assert metric_rows[0]["attributes"] == {}
    # Row 1: mixed sync counter
    assert metric_rows[1]["attr_set_ref"] > 0
    assert reader.dict_get_attribute_set(metric_rows[1]["attr_set_ref"]) == {
        "metric.empty_val": ""
    }
    # Row 2: async observable counter
    assert metric_rows[2]["attr_set_ref"] > 0
    assert reader.dict_get_attribute_set(metric_rows[2]["attr_set_ref"]) == {
        "async.empty_val": ""
    }

    # Logs check
    log_events = drained["logs"]
    assert len(log_events) == 1
    le = log_events[0]
    assert le["attributes"] == {"log.empty_val": ""}
    assert le.get("dropped_attributes_count", 0) == 0
    assert le["body"] == {"": "nested-empty-key-ok", "inner": ""}
    log_scope = reader.dict_get_scope(le["scope_ref"])
    assert log_scope["attributes"] == {"lscope.empty_val": ""}
