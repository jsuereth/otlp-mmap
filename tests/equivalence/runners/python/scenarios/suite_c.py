"""Suite C: Metrics Instruments & Aggregations (C1-C8).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

import math
from typing import Any, Iterable

from opentelemetry.metrics import CallbackOptions, Observation

from .registry import Descriptor, FlushFunc, register


def scenario_c1(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C1: Sync Counter (Int64 & Float64) across multiple attribute sets + NaN ignored."""
    meter = mp.get_meter("conformance.c1")

    ic = meter.create_counter("c1.int.counter", unit="1", description="int counter")
    ic.add(5, attributes={"method": "GET"})
    ic.add(7, attributes={"method": "GET"})
    ic.add(3, attributes={"method": "POST"})

    fc = meter.create_counter("c1.float.counter", unit="s", description="float counter")
    fc.add(1.5, attributes={"method": "GET"})
    fc.add(math.nan, attributes={"method": "GET"})
    fc.add(2.25, attributes={"method": "GET"})
    fc.add(0.5, attributes={"method": "POST"})


def scenario_c2(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C2: Sync UpDownCounter (Int64 & Float64) with positive & negative deltas + NaN ignored."""
    meter = mp.get_meter("conformance.c2")

    iud = meter.create_up_down_counter("c2.int.updown")
    iud.add(10, attributes={"pool": "db"})
    iud.add(-4, attributes={"pool": "db"})
    iud.add(-9, attributes={"pool": "db"})  # net -3

    fud = meter.create_up_down_counter("c2.float.updown")
    fud.add(10.5, attributes={"pool": "cache"})
    fud.add(math.nan, attributes={"pool": "cache"})
    fud.add(-4.0, attributes={"pool": "cache"})
    fud.add(-9.25, attributes={"pool": "cache"})  # net -2.75


def scenario_c3(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C3: Sync Gauge (Int64 & Float64) updated repeatedly within one window + NaN ignored."""
    meter = mp.get_meter("conformance.c3")

    ig = meter.create_gauge("c3.int.gauge")
    ig.set(42, attributes={"sensor": "temp"})
    ig.set(99, attributes={"sensor": "temp"})
    ig.set(17, attributes={"sensor": "temp"})

    fg = meter.create_gauge("c3.float.gauge")
    fg.set(42.5, attributes={"sensor": "load"})
    fg.set(99.0, attributes={"sensor": "load"})
    fg.set(math.nan, attributes={"sensor": "load"})
    fg.set(17.25, attributes={"sensor": "load"})


def scenario_c4(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C4: Sync Histogram (ExplicitBucketHistogram) with default & advisory boundaries, NaN/Inf, negative."""
    meter = mp.get_meter("conformance.c4")

    ih = meter.create_histogram("c4.int.hist.default")
    for v in (0, 5, 10, 50, 100, 10000, 10001):
        ih.record(v, attributes={"kind": "default"})

    fh = meter.create_histogram(
        "c4.float.hist.advisory",
        explicit_bucket_boundaries_advisory=[10.0, 50.0, 100.0],
    )
    for v in (0.0, 5.0, 10.0, 50.0, 100.0, 10000.0, 10001.0, math.nan, math.inf, -math.inf):
        fh.record(v, attributes={"kind": "positive"})

    fh_neg = meter.create_histogram(
        "c4.float.hist.negative",
        explicit_bucket_boundaries_advisory=[10.0, 50.0, 100.0],
    )
    fh_neg.record(-5.0, attributes={"kind": "negative"})
    fh_neg.record(10.0, attributes={"kind": "negative"})


def scenario_c5(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C5: Base2ExponentialBucketHistogram via view matching 'exp.latency*'."""
    meter = mp.get_meter("conformance.c5")

    exp_pos = meter.create_histogram("exp.latency")
    for v in (0.0, 0.005, 1.0, 2.0, 4.0, 100.0, 100000.0, math.nan, math.inf, -math.inf):
        exp_pos.record(v, attributes={"series": "pos"})

    exp_neg = meter.create_histogram("exp.latency.negative")
    for v in (-2.0, -8.0, 4.0):
        exp_neg.record(v, attributes={"series": "neg"})


def scenario_c6(_tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """C6: Async ObservableCounter & ObservableUpDownCounter with proc + ephemeral series."""
    meter = mp.get_meter("conformance.c6")
    state = {"cycle": 1}

    def counter_cb(_options: CallbackOptions) -> Iterable[Observation]:
        c = state["cycle"]
        if c == 1:
            return [
                Observation(100, attributes={"src": "proc"}),
                Observation(10, attributes={"src": "ephemeral"}),
            ]
        if c == 2:
            # ephemeral intentionally omitted in Cycle 2
            return [Observation(130, attributes={"src": "proc"})]
        if c == 3:
            return [
                Observation(130, attributes={"src": "proc"}),
                Observation(25, attributes={"src": "ephemeral"}),
            ]
        return []

    def updown_cb(_options: CallbackOptions) -> Iterable[Observation]:
        c = state["cycle"]
        if c == 1:
            return [
                Observation(50, attributes={"src": "proc"}),
                Observation(5, attributes={"src": "ephemeral"}),
            ]
        if c == 2:
            # ephemeral intentionally omitted in Cycle 2
            return [Observation(35, attributes={"src": "proc"})]
        if c == 3:
            return [
                Observation(45, attributes={"src": "proc"}),
                Observation(2, attributes={"src": "ephemeral"}),
            ]
        return []

    meter.create_observable_counter("c6.async.counter", callbacks=[counter_cb])
    meter.create_observable_up_down_counter("c6.async.updown", callbacks=[updown_cb])

    # Cycle 1: proc=(100, 50), ephemeral=(10, 5)
    state["cycle"] = 1
    flush()

    # Cycle 2: proc=(130, 35), ephemeral omitted
    state["cycle"] = 2
    flush()

    # Cycle 3: proc=(130, 45), ephemeral=(25, 2) reappears
    state["cycle"] = 3
    flush()


def scenario_c7(_tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """C7: Async ObservableGauge with dynamic series across 2 cycles."""
    meter = mp.get_meter("conformance.c7")
    state = {"cycle": 1}

    def gauge_cb(_options: CallbackOptions) -> Iterable[Observation]:
        if state["cycle"] == 1:
            return [
                Observation(10, attributes={"host": "a"}),
                Observation(20, attributes={"host": "b"}),
            ]
        if state["cycle"] == 2:
            return [
                Observation(15, attributes={"host": "a"}),
                Observation(30, attributes={"host": "c"}),
            ]
        return []

    meter.create_observable_gauge("c7.async.gauge", callbacks=[gauge_cb])

    state["cycle"] = 1
    flush()

    state["cycle"] = 2
    flush()


def scenario_c8(_tp: Any, mp: Any, _lp: Any, _flush: FlushFunc) -> None:
    """C8: Metric Attributes Edge Cases (empty {}, duplicate key last-wins, slice attributes)."""
    meter = mp.get_meter("conformance.c8")

    ctr = meter.create_counter("c8.attrs.counter")
    # Empty attribute set {}
    ctr.add(1)
    # Duplicate keys in one recording: last wins (k="second")
    dup_attrs = dict([("k", "first"), ("k", "second")])
    ctr.add(2, attributes=dup_attrs)
    # Confirm deduplication merges with canonical k="second"
    ctr.add(3, attributes={"k": "second"})
    # Slice attributes
    ctr.add(4, attributes={"tags": ["a", "b"], "nums": [1, 2, 3]})


register(Descriptor(id="C1", suite="C", title="Sync Counter (Int64 & Float64)", run=scenario_c1))
register(Descriptor(id="C2", suite="C", title="Sync UpDownCounter (Int64 & Float64)", run=scenario_c2))
register(Descriptor(id="C3", suite="C", title="Sync Gauge (Int64 & Float64)", run=scenario_c3))
register(Descriptor(id="C4", suite="C", title="Sync Histogram (ExplicitBucketHistogram)", run=scenario_c4))
register(Descriptor(id="C5", suite="C", title="Base2ExponentialBucketHistogram", run=scenario_c5))
register(
    Descriptor(
        id="C6",
        suite="C",
        title="Async ObservableCounter & ObservableUpDownCounter",
        multi_cycle=True,
        run=scenario_c6,
    )
)
register(
    Descriptor(
        id="C7",
        suite="C",
        title="Async ObservableGauge",
        multi_cycle=True,
        run=scenario_c7,
    )
)
register(Descriptor(id="C8", suite="C", title="Metric Attributes Edge Cases", run=scenario_c8))
