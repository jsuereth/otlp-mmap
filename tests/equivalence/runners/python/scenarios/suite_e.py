"""Suite E: Metric Views & Cardinality Protection (E1-E5).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any

from .registry import Descriptor, FlushFunc, register

DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0"


def scenario_e1(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """E1: Selectors, case-insensitive globs, ?, unit, meter identity, rename & description."""
    meter = mp.get_meter("conformance.e1")

    # (1) Case-insensitive glob "http.server.*" -> "http.server.renamed" / "Renamed via wildcard view"
    http_dur = meter.create_histogram(
        "HTTP.Server.Duration",
        description="original http desc",
    )
    http_dur.record(12.5, attributes={"route": "/home"})

    # (2) Single-char glob "db.?.time" + unit "ms" -> "db.query.time_ms"
    db_time = meter.create_histogram(
        "db.q.time",
        unit="ms",
        description="original db desc",
    )
    db_time.record(4.5, attributes={"db.system": "postgres"})

    # (3) Full meter identity + instrument_type: counter -> "e1.meter.matched"
    special_meter = mp.get_meter(
        "e1.special.meter",
        version="2.0.0",
        schema_url=DEFAULT_SCHEMA_URL,
    )
    special_ctr = special_meter.create_counter(
        "e1.special.counter",
        description="original special desc",
    )
    special_ctr.add(7, attributes={"kind": "special"})

    # (4) Unmatched instrument keeps original name & description.
    unmatched = meter.create_counter(
        "e1.unmatched.counter",
        description="unmatched original",
    )
    unmatched.add(3)


def scenario_e2(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """E2: Drop View (internal.debug.*) & Multi-View Fan-Out (rpc.duration -> explicit + exp)."""
    meter = mp.get_meter("conformance.e2")

    debug_noise = meter.create_counter("internal.debug.noise")
    debug_noise.add(999, attributes={"drop": "yes"})

    rpc_dur = meter.create_histogram("rpc.duration")
    for v in (5.0, 25.0, 75.0, 150.0):
        rpc_dur.record(v, attributes={"rpc.service": "orders"})


def scenario_e3(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """E3: attribute_keys Filtering (excluded wins over included) & Series Merging."""
    meter = mp.get_meter("conformance.e3")

    reqs = meter.create_counter("http.requests")
    # 3 recordings differing only in tenant (excluded) and request.id (not included) -> 1 merged series (sum=6)
    reqs.add(
        1,
        attributes={
            "http.method": "GET",
            "http.status_code": 200,
            "tenant": "acme",
            "request.id": "req-1",
        },
    )
    reqs.add(
        2,
        attributes={
            "http.method": "GET",
            "http.status_code": 200,
            "tenant": "beta",
            "request.id": "req-2",
        },
    )
    reqs.add(
        3,
        attributes={
            "http.method": "GET",
            "http.status_code": 200,
            "tenant": "gamma",
            "request.id": "req-3",
        },
    )


def scenario_e4(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """E4: View Aggregation Overrides (custom boundaries + no min/max, hist -> sum, empty boundaries)."""
    meter = mp.get_meter("conformance.e4")

    custom_hist = meter.create_histogram("e4.hist.custom")
    for v in (0.5, 5.0, 50.0, 200.0):
        custom_hist.record(v)

    hist_as_sum = meter.create_histogram("e4.hist.as_sum")
    hist_as_sum.record(5.0, attributes={"slot": "a"})
    hist_as_sum.record(12.0, attributes={"slot": "a"})

    empty_bounds_hist = meter.create_histogram("e4.hist.empty_bounds")
    empty_bounds_hist.record(3.0)
    empty_bounds_hist.record(7.0)


def scenario_e5(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """E5: Cardinality Limits & Overflow Bucket (reader default=5, view limit=3, 8 distinct series each)."""
    meter = mp.get_meter("conformance.e5")

    def_limited = meter.create_counter("e5.default_limited")
    view_limited = meter.create_counter("e5.view_limited")

    for i in range(8):
        uid = f"u{i}"
        def_limited.add(1, attributes={"user_id": uid})
        view_limited.add(1, attributes={"user_id": uid})


register(Descriptor(id="E1", suite="E", title="Selectors, Globs, Rename & Description", run=scenario_e1))
register(Descriptor(id="E2", suite="E", title="Drop View & Multi-View Fan-Out", run=scenario_e2))
register(Descriptor(id="E3", suite="E", title="attribute_keys Filtering & Series Merging", run=scenario_e3))
register(Descriptor(id="E4", suite="E", title="View Aggregation Overrides", run=scenario_e4))
register(
    Descriptor(
        id="E5",
        suite="E",
        title="Cardinality Limits & Overflow Bucket",
        pending_reason=(
            "PENDING(P1-cardinality-limit): collector allows limit non-overflow series "
            "plus 1 overflow point vs OTel limit total"
        ),
        run=scenario_e5,
    )
)
