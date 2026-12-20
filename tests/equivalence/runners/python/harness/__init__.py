"""Reference OpenTelemetry Python SDK and OTLP-MMAP Python SDK harnesses."""

from .mmap_harness import run_mmap
from .reference import Options, build_reference_resource, run_reference, strip_scheme
from .resource import DEFAULT_SCHEMA_URL, DEFAULT_SERVICE_NAME, sdk_resource

__all__ = [
    "DEFAULT_SCHEMA_URL",
    "DEFAULT_SERVICE_NAME",
    "Options",
    "build_reference_resource",
    "run_mmap",
    "run_reference",
    "sdk_resource",
    "strip_scheme",
]
