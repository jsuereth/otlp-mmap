"""Shared SDK resource definitions for both Reference and OTLP-MMAP runners."""

from __future__ import annotations

from typing import Any

DEFAULT_SERVICE_NAME = "conformance-svc"
DEFAULT_SCHEMA_URL = "https://opentelemetry.io/schemas/1.28.0"


def sdk_resource(scenario_id: str) -> tuple[str, dict[str, Any]]:
    """Returns ``(schema_url, attributes)`` for the given canonical scenario ID.

    Both Reference and OTLP-MMAP modes use this identical base SDK resource.
    """
    base: dict[str, Any] = {"service.name": DEFAULT_SERVICE_NAME}

    if scenario_id == "A1":
        base.update(
            {
                "res.str": "hello-resource",
                "res.bool": True,
                "res.int64": 42,
                "res.float64": 3.14159,
                "res.str_arr": ["alpha", "beta", ""],
                "res.bool_arr": [True, False, True],
                "res.int64_arr": [-1, 0, 9007199254740991],
                "res.float64_arr": [-0.5, 0.0, 2.5],
                "res.empty_str": "",
                "res.utf8": "日本語🚀",
            }
        )
        return "", base

    if scenario_id in ("A3_fill_missing", "A3_override", "A3_sdk_only"):
        base["sdk.only.attr"] = "from-sdk"
        return DEFAULT_SCHEMA_URL, base

    if scenario_id == "A4":
        base["service.version"] = "1.0.0"
        return DEFAULT_SCHEMA_URL, base

    return "", base
