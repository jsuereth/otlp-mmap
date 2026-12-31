"""Suite D: Metric Temporalities & Multi-Cycle Lifecycle (D1-D3).

Strictly uses standard OpenTelemetry Python APIs (zero otlp_mmap imports).
"""

from __future__ import annotations

from typing import Any, Iterable

from opentelemetry.metrics import CallbackOptions, Observation

from .registry import Descriptor, FlushFunc, register


def scenario_d1(_tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """D1: Cumulative Multi-Cycle (Cycle 1: +5, Cycle 2: idle, Cycle 3: +7 => 5 -> 5 -> 12)."""
    meter = mp.get_meter("conformance.d1")
    ctr = meter.create_counter("d1.cumulative.counter")
    attrs = {"env": "test"}

    # Cycle 1: +5
    ctr.add(5, attributes=attrs)
    flush()

    # Cycle 2: idle (0 new recordings)
    flush()

    # Cycle 3: +7
    ctr.add(7, attributes=attrs)
    flush()


def scenario_d2(_tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """D2: Delta Multi-Cycle + Idle Gap + UpDownCounter + ExpHistogram (d2.exp_hist)."""
    meter = mp.get_meter("conformance.d2")

    ctr = meter.create_counter("d2.delta.counter")
    ud = meter.create_up_down_counter("d2.delta.updown")
    exp_hist = meter.create_histogram("d2.exp_hist")
    attrs = {"op": "work"}

    # Cycle 1: Counter +5, UpDownCounter +10, ExpHistogram [1.0, 1000.0]
    ctr.add(5, attributes=attrs)
    ud.add(10, attributes=attrs)
    exp_hist.record(1.0, attributes=attrs)
    exp_hist.record(1000.0, attributes=attrs)
    flush()

    # Cycle 2: idle (no recordings)
    flush()

    # Cycle 3: Counter +3, UpDownCounter -4, ExpHistogram [2.0]
    ctr.add(3, attributes=attrs)
    ud.add(-4, attributes=attrs)
    exp_hist.record(2.0, attributes=attrs)
    flush()


def scenario_d3(_tp: Any, mp: Any, _lp: Any, flush: FlushFunc) -> None:
    """D3: LowMemory Temporality across all 6 sync & async metric instruments."""
    meter = mp.get_meter("conformance.d3")

    ctr = meter.create_counter("d3.lowmem.counter")
    hist = meter.create_histogram("d3.lowmem.hist")
    ud = meter.create_up_down_counter("d3.lowmem.updown")
    attrs = {"tier": "lowmem"}
    state = {"cycle": 1}

    def obs_ctr_cb(_options: CallbackOptions) -> Iterable[Observation]:
        if state["cycle"] == 1:
            return [Observation(100, attributes=attrs)]
        if state["cycle"] == 2:
            return [Observation(130, attributes=attrs)]
        return []

    def obs_ud_cb(_options: CallbackOptions) -> Iterable[Observation]:
        if state["cycle"] == 1:
            return [Observation(50, attributes=attrs)]
        if state["cycle"] == 2:
            return [Observation(35, attributes=attrs)]
        return []

    def obs_gauge_cb(_options: CallbackOptions) -> Iterable[Observation]:
        if state["cycle"] == 1:
            return [Observation(10, attributes=attrs)]
        if state["cycle"] == 2:
            return [Observation(20, attributes=attrs)]
        return []

    meter.create_observable_counter("d3.lowmem.obs_counter", callbacks=[obs_ctr_cb])
    meter.create_observable_up_down_counter("d3.lowmem.obs_updown", callbacks=[obs_ud_cb])
    meter.create_observable_gauge("d3.lowmem.obs_gauge", callbacks=[obs_gauge_cb])

    # Cycle 1
    state["cycle"] = 1
    ctr.add(4, attributes=attrs)
    hist.record(25.0, attributes=attrs)
    ud.add(10, attributes=attrs)
    flush()

    # Cycle 2
    state["cycle"] = 2
    ctr.add(6, attributes=attrs)
    hist.record(75.0, attributes=attrs)
    ud.add(-3, attributes=attrs)
    flush()


register(
    Descriptor(
        id="D1",
        suite="D",
        title="Cumulative Multi-Cycle",
        multi_cycle=True,
        run=scenario_d1,
    )
)
register(
    Descriptor(
        id="D2",
        suite="D",
        title="Delta Multi-Cycle + Idle Gap + UpDownCounter",
        multi_cycle=True,
        run=scenario_d2,
    )
)
register(
    Descriptor(
        id="D3",
        suite="D",
        title="LowMemory Temporality",
        multi_cycle=True,
        run=scenario_d3,
    )
)
