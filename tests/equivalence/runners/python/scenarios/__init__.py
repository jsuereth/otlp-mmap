"""All 45 OpenTelemetry SDK Equivalence Test Specification scenarios (Suites A-H).

Importing this package registers every canonical scenario ID (`A1`-`H2`).
"""

from . import (  # noqa: F401
    suite_a,
    suite_b,
    suite_c,
    suite_d,
    suite_e,
    suite_f,
    suite_g,
    suite_h,
)
from .registry import Descriptor, FlushFunc, ScenarioFunc, all_scenarios, ids, register, resolve

__all__ = [
    "Descriptor",
    "FlushFunc",
    "ScenarioFunc",
    "all_scenarios",
    "ids",
    "register",
    "resolve",
]
