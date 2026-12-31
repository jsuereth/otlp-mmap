"""Named producer overflow profiles and per-lane backpressure configuration."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Literal, Mapping

logger = logging.getLogger(__name__)

OverflowMode = Literal["drop", "block_timeout", "block"]
OverflowProfile = Literal["production", "critical"]

_VALID_MODES: dict[str, OverflowMode] = {
    "drop": "drop",
    "block_timeout": "block_timeout",
    "block-timeout": "block_timeout",
    "timeout": "block_timeout",
    "block": "block",
}


def _parse_mode(raw: str | None) -> OverflowMode | None:
    if raw is None:
        return None
    return _VALID_MODES.get(raw.strip().lower())


def _validate_mode(mode: str) -> OverflowMode:
    parsed = _parse_mode(mode)
    if parsed is None:
        raise ValueError(
            f"unknown overflow policy {mode!r} (expected 'drop', 'block_timeout', or 'block')"
        )
    return parsed


@dataclass(frozen=True)
class OverflowConfig:
    """Per-lane producer ringbuffer overflow configuration.

    Default profile is :meth:`production` (``block_timeout`` ``2 ms`` on metrics
    and traces; ``drop`` on logs).
    """

    metrics: OverflowMode = "block_timeout"
    traces: OverflowMode = "block_timeout"
    logs: OverflowMode = "drop"
    timeout_ms: int = 2
    dead_collector_ms: int = 5000

    def __post_init__(self) -> None:
        object.__setattr__(self, "metrics", _validate_mode(self.metrics))
        object.__setattr__(self, "traces", _validate_mode(self.traces))
        object.__setattr__(self, "logs", _validate_mode(self.logs))
        object.__setattr__(
            self, "timeout_ms", max(1, min(60_000, int(self.timeout_ms)))
        )
        dead_ms = int(self.dead_collector_ms)
        object.__setattr__(
            self,
            "dead_collector_ms",
            0 if dead_ms <= 0 else max(100, min(300_000, dead_ms)),
        )

    @classmethod
    def production(
        cls, *, timeout_ms: int = 2, dead_collector_ms: int = 5000
    ) -> OverflowConfig:
        """Default production profile: ``block_timeout`` on metrics/traces, ``drop`` on logs."""
        return cls(
            metrics="block_timeout",
            traces="block_timeout",
            logs="drop",
            timeout_ms=timeout_ms,
            dead_collector_ms=dead_collector_ms,
        )

    @classmethod
    def critical(cls, *, dead_collector_ms: int = 5000) -> OverflowConfig:
        """Lossless profile: ``block`` on all 3 lanes, guarded by ``dead_collector_ms`` unless 0."""
        return cls(
            metrics="block",
            traces="block",
            logs="block",
            timeout_ms=2,
            dead_collector_ms=dead_collector_ms,
        )

    @classmethod
    def drop_all(cls) -> OverflowConfig:
        """Explicit ultra-low-latency opt-in: non-blocking ``drop`` on all 3 lanes."""
        return cls(
            metrics="drop",
            traces="drop",
            logs="drop",
            timeout_ms=2,
            dead_collector_ms=5000,
        )

    @classmethod
    def from_profile(cls, profile: str) -> OverflowConfig:
        norm = profile.strip().lower()
        if norm in ("production", "prod"):
            return cls.production()
        if norm == "critical":
            return cls.critical()
        if norm in ("drop_all", "drop-all", "all_drop", "all-drop"):
            return cls.drop_all()
        raise ValueError(
            f"unknown overflow profile {profile!r} "
            "(expected 'production', 'critical', or 'drop_all')"
        )

    @classmethod
    def from_env(
        cls, env: Mapping[str, str] | None = None
    ) -> OverflowConfig:
        """Resolves overflow configuration from ``OTLP_MMAP_OVERFLOW_*`` environment variables."""
        source = os.environ if env is None else env
        cfg = cls.production()
        metrics, traces, logs = cfg.metrics, cfg.traces, cfg.logs
        timeout_ms = cfg.timeout_ms
        dead_collector_ms = cfg.dead_collector_ms

        raw_profile = source.get("OTLP_MMAP_OVERFLOW_PROFILE")
        if raw_profile and raw_profile.strip():
            norm = raw_profile.strip().lower()
            if norm in ("production", "prod"):
                p = cls.production()
                metrics, traces, logs = p.metrics, p.traces, p.logs
            elif norm == "critical":
                p = cls.critical()
                metrics, traces, logs = p.metrics, p.traces, p.logs
            else:
                logger.warning(
                    "Ignoring unknown OTLP_MMAP_OVERFLOW_PROFILE value: %r",
                    raw_profile,
                )

        raw_global_str = source.get("OTLP_MMAP_OVERFLOW_POLICY")
        if raw_global_str and raw_global_str.strip():
            raw_global = _parse_mode(raw_global_str)
            if raw_global is not None:
                metrics = traces = logs = raw_global
            else:
                logger.warning(
                    "Ignoring unknown OTLP_MMAP_OVERFLOW_POLICY value: %r",
                    raw_global_str,
                )

        raw_m = source.get("OTLP_MMAP_METRICS_OVERFLOW_POLICY")
        if raw_m and raw_m.strip():
            m_pol = _parse_mode(raw_m)
            if m_pol is not None:
                metrics = m_pol
            else:
                logger.warning(
                    "Ignoring unknown OTLP_MMAP_METRICS_OVERFLOW_POLICY value: %r",
                    raw_m,
                )
        raw_t = source.get("OTLP_MMAP_TRACES_OVERFLOW_POLICY")
        if raw_t and raw_t.strip():
            t_pol = _parse_mode(raw_t)
            if t_pol is not None:
                traces = t_pol
            else:
                logger.warning(
                    "Ignoring unknown OTLP_MMAP_TRACES_OVERFLOW_POLICY value: %r",
                    raw_t,
                )
        raw_l = source.get("OTLP_MMAP_LOGS_OVERFLOW_POLICY")
        if raw_l and raw_l.strip():
            l_pol = _parse_mode(raw_l)
            if l_pol is not None:
                logs = l_pol
            else:
                logger.warning(
                    "Ignoring unknown OTLP_MMAP_LOGS_OVERFLOW_POLICY value: %r",
                    raw_l,
                )

        raw_timeout = source.get("OTLP_MMAP_OVERFLOW_TIMEOUT_MS")
        if raw_timeout and raw_timeout.strip():
            try:
                timeout_ms = int(raw_timeout.strip())
            except ValueError:
                logger.warning(
                    "Ignoring invalid OTLP_MMAP_OVERFLOW_TIMEOUT_MS value: %r",
                    raw_timeout,
                )

        raw_dead = source.get("OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS")
        if raw_dead and raw_dead.strip():
            try:
                dead_collector_ms = int(raw_dead.strip())
            except ValueError:
                logger.warning(
                    "Ignoring invalid OTLP_MMAP_OVERFLOW_DEAD_COLLECTOR_MS value: %r",
                    raw_dead,
                )

        return cls(
            metrics=metrics,
            traces=traces,
            logs=logs,
            timeout_ms=timeout_ms,
            dead_collector_ms=dead_collector_ms,
        )

    def _to_native_kwargs(self) -> dict[str, Any]:
        return {
            "metrics_overflow_policy": self.metrics,
            "traces_overflow_policy": self.traces,
            "logs_overflow_policy": self.logs,
            "overflow_timeout_ms": self.timeout_ms,
            "overflow_dead_collector_ms": self.dead_collector_ms,
        }


from typing import Any  # noqa: E402
