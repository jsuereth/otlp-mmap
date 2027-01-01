"""OpenTelemetry Resource SDK defaults and environment variable resolution.

Implements normative OpenTelemetry Resource SDK precedence:
1. SDK-provided defaults (``service.name``, ``telemetry.sdk.name``,
   ``telemetry.sdk.language``, ``telemetry.sdk.version``)
2. ``OTEL_RESOURCE_ATTRIBUTES`` (comma-separated, whitespace-trimmed, RFC 3986
   percent-decoded ``key=value`` pairs; malformed pairs ignored)
3. ``OTEL_SERVICE_NAME`` (overrides ``service.name`` in ``OTEL_RESOURCE_ATTRIBUTES``)
4. Explicit programmatic ``service_name``
5. Explicit programmatic ``resource_attributes`` (highest precedence)
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any, Mapping

from otlp_mmap_sdk._version import __version__

TELEMETRY_SDK_NAME = "otlp-mmap"
TELEMETRY_SDK_LANGUAGE = "python"

logger = logging.getLogger(__name__)


def sdk_version() -> str:
    """Returns the ``otlp-mmap-sdk`` package version from the hermetic ``_version`` module."""
    return __version__


def default_service_name(executable: str | None = None) -> str:
    """Computes ``unknown_service:<executable>`` or ``unknown_service`` per OTel semconv."""
    exe = sys.executable if executable is None else executable
    if exe:
        base = os.path.basename(exe.strip())
        if base:
            return f"unknown_service:{base}"
    return "unknown_service"


def _hex_nibble(ch: str) -> int:
    o = ord(ch)
    if 48 <= o <= 57:  # '0'-'9'
        return o - 48
    if 65 <= o <= 70:  # 'A'-'F'
        return o - 55
    if 97 <= o <= 102:  # 'a'-'f'
        return o - 87
    return -1


def percent_decode(value: str) -> str | None:
    """Strictly decodes RFC 3986 percent-encoded UTF-8 strings (``%XX``).

    Preserves ``+`` literally. Returns ``None`` on malformed ``%`` escapes or
    invalid UTF-8 byte sequences.
    """
    if "%" not in value:
        return value
    buf = bytearray()
    i = 0
    n = len(value)
    while i < n:
        ch = value[i]
        if ch == "%":
            if i + 2 >= n:
                return None
            hi = _hex_nibble(value[i + 1])
            lo = _hex_nibble(value[i + 2])
            if hi < 0 or lo < 0:
                return None
            buf.append((hi << 4) | lo)
            i += 3
        else:
            buf.extend(ch.encode("utf-8"))
            i += 1
    try:
        return buf.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return None


def parse_otel_resource_attributes(raw: str) -> dict[str, str]:
    """Parses ``OTEL_RESOURCE_ATTRIBUTES`` into a key-value dict.

    Trims unencoded whitespace around pairs, keys, and values before percent-decoding
    so encoded boundary spaces (e.g. ``%20``) are preserved. Malformed pairs are ignored.
    """
    out: dict[str, str] = {}
    if not raw or not raw.strip():
        return out
    for entry in raw.split(","):
        trimmed = entry.strip()
        if not trimmed:
            continue
        if "=" not in trimmed:
            logger.warning(
                "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry: %r", trimmed
            )
            continue
        raw_key, raw_val = trimmed.split("=", 1)
        raw_key = raw_key.strip()
        if not raw_key:
            logger.warning(
                "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (empty key): %r",
                trimmed,
            )
            continue
        raw_val = raw_val.strip()
        key = percent_decode(raw_key)
        if not key:
            logger.warning(
                "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid key encoding): %r",
                trimmed,
            )
            continue
        val = percent_decode(raw_val)
        if val is None:
            logger.warning(
                "Ignoring malformed OTEL_RESOURCE_ATTRIBUTES entry (invalid value encoding): %r",
                trimmed,
            )
            continue
        out[key] = val
    return out


def resolve_resource_attributes(
    *,
    service_name: str | None = None,
    resource_attributes: Mapping[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
    executable: str | None = None,
) -> dict[str, Any]:
    """Merges resource attributes in strict OpenTelemetry precedence order."""
    env_map = os.environ if env is None else env

    # 1. SDK defaults
    merged: dict[str, Any] = {
        "service.name": default_service_name(executable),
        "telemetry.sdk.name": TELEMETRY_SDK_NAME,
        "telemetry.sdk.language": TELEMETRY_SDK_LANGUAGE,
        "telemetry.sdk.version": sdk_version(),
    }

    # 2. OTEL_RESOURCE_ATTRIBUTES
    raw_res_attrs = env_map.get("OTEL_RESOURCE_ATTRIBUTES")
    if raw_res_attrs and raw_res_attrs.strip():
        merged.update(parse_otel_resource_attributes(raw_res_attrs))

    # 3. OTEL_SERVICE_NAME (overrides OTEL_RESOURCE_ATTRIBUTES service.name)
    env_svc = env_map.get("OTEL_SERVICE_NAME")
    if env_svc and env_svc.strip():
        merged["service.name"] = env_svc.strip()

    # 4. Explicit programmatic service_name
    if service_name is not None and service_name != "":
        merged["service.name"] = service_name

    # 5. Explicit programmatic resource_attributes (highest precedence)
    if resource_attributes is not None:
        for k, v in resource_attributes.items():
            if k and v is not None:
                merged[k] = v

    return merged
