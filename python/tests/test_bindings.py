import otlp_mmap_internal as otlp_mmap
import pytest
import os
import tempfile


@pytest.fixture
def mmap_path():
    f = tempfile.NamedTemporaryFile(delete=False)
    path = f.name
    f.close()
    try:
        yield path
    finally:
        try:
            os.remove(path)
        except OSError:
            pass


@pytest.fixture
def exporter(mmap_path):
    return otlp_mmap.create_otlp_mmap_exporter(mmap_path)


def test_record_string(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)
    ref = exporter.record_string("test_string")
    assert isinstance(ref, int)
    assert ref > 0
    assert reader.read_string(ref) == "test_string"


def test_create_resource_and_any_values(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)

    attrs = {
        "service.name": "my-service",
        "flag_true": True,
        "flag_false": False,
        "count": 42,
        "zero": 0,
        "ratio": 3.14,
        "raw": b"\x01\x02\x03",
        "list_val": [1, "two", True, 4.5, [6, 7]],
        "tuple_val": ("a", "b"),
        "nested_map": {"k1": "v1", "k2": [True, 99]},
    }
    entity_refs = [
        {
            "schema_url": "https://opentelemetry.io/schemas/1.26.0",
            "type": "service",
            "id_keys": ["service.name"],
            "description_keys": ["count"],
        }
    ]
    ref = exporter.create_resource(
        attrs,
        "https://opentelemetry.io/schemas/1.26.0",
        entity_refs=entity_refs,
    )
    assert isinstance(ref, int)

    res = reader.read_resource(ref)
    assert res["schema_url"] == "https://opentelemetry.io/schemas/1.26.0"
    assert res["dropped_attributes_count"] == 0
    read_attrs = res["attributes"]
    assert read_attrs["service.name"] == "my-service"
    assert read_attrs["flag_true"] is True
    assert read_attrs["flag_false"] is False
    assert type(read_attrs["flag_true"]) is bool
    assert read_attrs["count"] == 42 and type(read_attrs["count"]) is int
    assert read_attrs["zero"] == 0 and type(read_attrs["zero"]) is int
    assert read_attrs["ratio"] == pytest.approx(3.14) and type(read_attrs["ratio"]) is float
    assert read_attrs["raw"] == b"\x01\x02\x03"
    assert read_attrs["list_val"] == [1, "two", True, 4.5, [6, 7]]
    assert read_attrs["tuple_val"] == ["a", "b"]
    assert read_attrs["nested_map"] == {"k1": "v1", "k2": [True, 99]}
    assert res["entity_refs"] == [
        {
            "schema_url": "https://opentelemetry.io/schemas/1.26.0",
            "type": "service",
            "id_keys": ["service.name"],
            "description_keys": ["count"],
        }
    ]


def test_instrumentation_scope(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)

    res = exporter.create_resource({}, None)
    scope = exporter.create_instrumentation_scope(
        res,
        "my.scope",
        "1.0",
        {"attr": "val", "ok": True},
        schema_url="https://opentelemetry.io/schemas/1.27.0",
    )
    assert isinstance(scope, int)

    s = reader.read_scope(scope)
    assert s["resource_ref"] == res
    assert s["name"] == "my.scope"
    assert s["version"] == "1.0"
    assert s["schema_url"] == "https://opentelemetry.io/schemas/1.27.0"
    assert s["attributes"] == {"attr": "val", "ok": True}
    assert s["attributes"]["ok"] is True


def test_metrics_full(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)

    res = exporter.create_resource({}, None)
    scope = exporter.create_instrumentation_scope(res, "my.scope", None, None)

    # Histogram with no_min_max, metadata, allowed_attribute_keys
    hist_agg = {
        "histogram": {
            "aggregation_temporality": 1,
            "bucket_boundaries": [1.0, 5.0, 10.0],
            "no_min_max": True,
        }
    }
    hist_ref = exporter.create_metric_stream(
        scope,
        "my.hist",
        "histogram description",
        "ms",
        hist_agg,
        metadata={"meta.key": "meta.val"},
        allowed_attribute_keys=["tag", "env"],
    )
    m_def = reader.read_metric(hist_ref)
    assert m_def["name"] == "my.hist"
    assert m_def["description"] == "histogram description"
    assert m_def["unit"] == "ms"
    assert m_def["aggregation"] == hist_agg
    assert m_def["metadata"] == {"meta.key": "meta.val"}
    assert m_def["allowed_attribute_keys"] == ["tag", "env"]

    # ExponentialHistogram with zero_threshold & no_min_max
    exp_agg = {
        "exp_histogram": {
            "aggregation_temporality": 1,
            "max_buckets": 160,
            "max_scale": 20,
            "zero_threshold": 0.001,
            "no_min_max": True,
        }
    }
    exp_ref = exporter.create_metric_stream(scope, "my.exp", "exp desc", "s", exp_agg)
    assert reader.read_metric(exp_ref)["aggregation"] == exp_agg

    # Summary aggregation
    sum_agg = {"summary": {"quantiles": [0.5, 0.95, 0.99]}}
    sum_ref = exporter.create_metric_stream(scope, "my.summary", "sum desc", "1", sum_agg)
    assert reader.read_metric(sum_ref)["aggregation"] == sum_agg

    # Int and float measurements + flags + start_time_unix_nano + span_context
    sc = {"trace_id": b"1234567890123456", "span_id": b"12345678", "flags": 1}
    exporter.record_measurement(
        hist_ref, {"tag": "int_val"}, 123456789, 42, sc, flags=1, start_time_unix_nano=100000
    )
    exporter.record_measurement(hist_ref, {"tag": "float_val"}, 123456790, 42.5, None)

    m1 = reader.read_measurement()
    assert m1["metric_ref"] == hist_ref
    assert m1["value"] == 42 and type(m1["value"]) is int
    assert m1["flags"] == 1
    assert m1["start_time_unix_nano"] == 100000
    assert m1["attributes"] == {"tag": "int_val"}
    assert m1["span_context"] == sc

    m2 = reader.read_measurement()
    assert m2["value"] == 42.5 and type(m2["value"]) is float
    assert m2["flags"] == 0
    assert m2["start_time_unix_nano"] == 0
    assert m2["span_context"] is None


def test_events_full(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)

    res = exporter.create_resource({}, None)
    scope = exporter.create_instrumentation_scope(res, "my.scope", None, None)

    sc = {"trace_id": b"abcdef0123456789", "span_id": b"87654321", "flags": 1}
    exporter.record_event(
        scope,
        sc,
        "user.login",
        123456789,
        9,
        "INFO",
        {"user.id": 7, "ok": True},
        body={"message": "logged in", "roles": ["admin", "ops"]},
        observed_time_unix_nano=123456999,
        dropped_attributes_count=2,
    )
    exporter.record_event(
        scope,
        None,
        "",
        200000000,
        17,
        "ERROR",
        {},
        body="plain log message",
    )

    e1 = reader.read_event()
    assert e1["scope_ref"] == scope
    assert e1["event_name"] == "user.login"
    assert e1["time_unix_nano"] == 123456789
    assert e1["observed_time_unix_nano"] == 123456999
    assert e1["severity_number"] == 9
    assert e1["severity_text"] == "INFO"
    assert e1["attributes"] == {"user.id": 7, "ok": True}
    assert e1["body"] == {"message": "logged in", "roles": ["admin", "ops"]}
    assert e1["dropped_attributes_count"] == 2
    assert e1["span_context"] == sc

    e2 = reader.read_event()
    assert e2["event_name"] == ""
    assert e2["body"] == "plain log message"
    assert e2["observed_time_unix_nano"] == 0
    assert e2["span_context"] is None


def test_spans_full_lifecycle(mmap_path):
    exporter = otlp_mmap.create_otlp_mmap_exporter(mmap_path)
    reader = otlp_mmap.create_test_otlp_mmap_reader(mmap_path)

    res = exporter.create_resource({}, None)
    scope = exporter.create_instrumentation_scope(res, "my.scope", None, None)

    trace_id = b"1234567890123456"
    span_id = b"12345678"
    link_trace_id = b"abcdefghijklmnop"
    link_span_id = b"abcdefgh"

    exporter.record_span_start(
        scope,
        trace_id,
        span_id,
        None,
        1,
        "initial-name",
        2,
        1000,
        {"span.attr": 1, "flag": True},
        trace_state="vendor=abc",
        dropped_attributes_count=1,
    )
    exporter.record_span_update_name(scope, trace_id, span_id, "renamed-span")
    exporter.record_span_set_attributes(
        scope, trace_id, span_id, {"added": [1, 2, 3]}, dropped_attributes_count=2
    )
    exporter.record_span_add_links(
        scope,
        trace_id,
        span_id,
        [
            {
                "trace_id": link_trace_id,
                "span_id": link_span_id,
                "trace_state": "k=v",
                "attributes": {"link.k": "link.v"},
                "dropped_attributes_count": 1,
                "flags": 0x301,
            }
        ],
    )
    exporter.record_span_add_event(
        scope,
        trace_id,
        span_id,
        "checkpoint",
        1500,
        {"step": 3},
        dropped_attributes_count=1,
    )
    exporter.record_span_set_status(scope, trace_id, span_id, 2, "something failed")
    exporter.record_span_end(
        scope,
        trace_id,
        span_id,
        2000,
        status_code=2,
        status_message="something failed",
        dropped_attributes_count=3,
        dropped_events_count=4,
        dropped_links_count=5,
    )

    ev_start = reader.read_span_event()
    assert ev_start["event_type"] == "start"
    assert ev_start["trace_id"] == trace_id
    assert ev_start["span_id"] == span_id
    assert ev_start["start"]["name"] == "initial-name"
    assert ev_start["start"]["trace_state"] == "vendor=abc"
    assert ev_start["start"]["dropped_attributes_count"] == 1
    assert ev_start["start"]["attributes"] == {"span.attr": 1, "flag": True}

    ev_name = reader.read_span_event()
    assert ev_name["event_type"] == "name"
    assert ev_name["name"]["name"] == "renamed-span"

    ev_attrs = reader.read_span_event()
    assert ev_attrs["event_type"] == "attributes"
    assert ev_attrs["attributes"]["attributes"] == {"added": [1, 2, 3]}
    assert ev_attrs["attributes"]["dropped_attributes_count"] == 2

    ev_link = reader.read_span_event()
    assert ev_link["event_type"] == "link"
    assert len(ev_link["link"]["links"]) == 1
    link = ev_link["link"]["links"][0]
    assert link["trace_id"] == link_trace_id
    assert link["span_id"] == link_span_id
    assert link["trace_state"] == "k=v"
    assert link["attributes"] == {"link.k": "link.v"}
    assert link["dropped_attributes_count"] == 1
    assert link["flags"] == 0x301

    ev_add = reader.read_span_event()
    assert ev_add["event_type"] == "add_event"
    assert ev_add["add_event"]["name"] == "checkpoint"
    assert ev_add["add_event"]["time_unix_nano"] == 1500
    assert ev_add["add_event"]["attributes"] == {"step": 3}
    assert ev_add["add_event"]["dropped_attributes_count"] == 1

    ev_status = reader.read_span_event()
    assert ev_status["event_type"] == "set_status"
    assert ev_status["set_status"]["status"] == {"code": 2, "message": "something failed"}

    ev_end = reader.read_span_event()
    assert ev_end["event_type"] == "end"
    assert ev_end["end"]["end_time_unix_nano"] == 2000
    assert ev_end["end"]["status"] == {"code": 2, "message": "something failed"}
    assert ev_end["end"]["dropped_attributes_count"] == 3
    assert ev_end["end"]["dropped_events_count"] == 4
    assert ev_end["end"]["dropped_links_count"] == 5


def test_caching(exporter):
    # Resource caching (order-independent attributes, schema_url sensitive)
    res1 = exporter.create_resource({"a": 1, "b": [1, 2], "c": {"k": True}}, None)
    res2 = exporter.create_resource({"c": {"k": True}, "b": [1, 2], "a": 1}, None)
    res3 = exporter.create_resource(
        {"a": 1, "b": [1, 2], "c": {"k": True}},
        "https://opentelemetry.io/schemas/1.26.0",
    )
    assert res1 == res2, "Resource caching failed"
    assert res1 != res3, "Resource caching should distinguish schema_url"

    # Scope caching (schema_url sensitive)
    scope1 = exporter.create_instrumentation_scope(res1, "scope", "1.0", {"x": "y"})
    scope2 = exporter.create_instrumentation_scope(res1, "scope", "1.0", {"x": "y"})
    scope3 = exporter.create_instrumentation_scope(
        res1, "scope", "1.0", {"x": "y"}, schema_url="https://opentelemetry.io/schemas/1.26.0"
    )
    assert scope1 == scope2, "Scope caching failed"
    assert scope1 != scope3, "Scope caching should distinguish schema_url"

    # Metric caching
    agg = {"sum": {"aggregation_temporality": 1, "is_monotonic": True}}
    m1 = exporter.create_metric_stream(
        scope1, "metric", "desc", "unit", agg, metadata={"m": "1"}, allowed_attribute_keys=["k"]
    )
    m2 = exporter.create_metric_stream(
        scope1, "metric", "desc", "unit", agg, metadata={"m": "1"}, allowed_attribute_keys=["k"]
    )
    m3 = exporter.create_metric_stream(
        scope1, "metric", "desc", "unit", agg, metadata={"m": "2"}, allowed_attribute_keys=["k"]
    )
    assert m1 == m2, "Metric caching failed"
    assert m1 != m3, "Metric caching should distinguish metadata"
