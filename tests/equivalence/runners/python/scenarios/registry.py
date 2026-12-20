"""Scenario registry for all 45 OpenTelemetry SDK Equivalence Test Specification workloads.

ARCHITECTURAL INVARIANT: Modules inside ``scenarios/`` MUST NEVER import
``otlp_mmap_sdk`` or ``otlp_mmap_pybindings`` so identical application code runs
verbatim against both the Reference Python OTel SDK and the OTLP-MMAP Python SDK.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

FlushFunc = Callable[[], None]
ScenarioFunc = Callable[[Any, Any, Any, FlushFunc], None]


@dataclass(frozen=True)
class Descriptor:
    id: str
    suite: str
    title: str
    run: ScenarioFunc
    multi_cycle: bool = False
    pending_reason: str = ""


_REGISTRY: dict[str, Descriptor] = {}

_ALIASES: dict[str, str] = {
    "A3": "A3_fill_missing",
    "B6": "B6_shared_sdk",
    "F1": "F1_trace_based",
    "H1": "H1_otap",
}


def register(desc: Descriptor) -> None:
    if desc.id in _REGISTRY:
        raise ValueError(f"duplicate scenario ID: {desc.id}")
    _REGISTRY[desc.id] = desc


def resolve(scenario_id: str) -> Descriptor:
    canonical = _ALIASES.get(scenario_id, scenario_id)
    if canonical not in _REGISTRY:
        # Case-insensitive fallback to match Rust harness find_scenario
        lowered = canonical.lower()
        for key, desc in _REGISTRY.items():
            if key.lower() == lowered:
                return desc
        raise KeyError(f"unknown scenario {scenario_id!r} (available: {ids()})")
    return _REGISTRY[canonical]


def all_scenarios() -> list[Descriptor]:
    return [_REGISTRY[k] for k in ids()]


def ids() -> list[str]:
    return sorted(_REGISTRY.keys())
