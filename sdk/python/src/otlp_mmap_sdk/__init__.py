"""OTLP-MMAP v2 Python SDK implementing OpenTelemetry Traces, Metrics, and Logs APIs."""

from __future__ import annotations

import logging
from typing import Any, Mapping

from otlp_mmap_sdk import gunicorn
from otlp_mmap_sdk.client import (
    BoundAttributeSet,
    OtlpMmapClient,
    VALID_FORK_STRATEGIES,
    derive_worker_path,
)
from otlp_mmap_sdk.gunicorn import register_sdk as _register_sdk
from otlp_mmap_sdk.logs import (
    HAS_PUBLIC_LOGS_API,
    LogRecord,
    MmapLogger,
    MmapLoggerProvider,
    SeverityNumber,
    otel_logs,
)
from otlp_mmap_sdk.metrics import (
    DEFAULT_HISTOGRAM_BOUNDARIES,
    MmapCounter,
    MmapGauge,
    MmapHistogram,
    MmapMeter,
    MmapMeterProvider,
    MmapObservableCounter,
    MmapObservableGauge,
    MmapObservableUpDownCounter,
    MmapUpDownCounter,
)
from otlp_mmap_sdk._version import __version__
from otlp_mmap_sdk.overflow import OverflowConfig, OverflowMode, OverflowProfile
from otlp_mmap_sdk.resource import (
    TELEMETRY_SDK_LANGUAGE,
    TELEMETRY_SDK_NAME,
    default_service_name,
    parse_otel_resource_attributes,
    resolve_resource_attributes,
    sdk_version,
)
from otlp_mmap_sdk.trace import MmapSpan, MmapTracer, MmapTracerProvider

logger = logging.getLogger(__name__)


class OtlpMmapSdk:
    """Unified OTLP-MMAP v2 SDK bundling TracerProvider, MeterProvider, and LoggerProvider."""

    def __init__(
        self,
        path: str,
        service_name: str | None = None,
        *,
        preset: str = "standard",
        resource_attributes: Mapping[str, Any] | None = None,
        schema_url: str = "",
        metrics_batch_rows: int = 32,
        metrics_flush_interval_ms: float = 2.0,
        use_columnar_metrics: bool = True,
        max_dict_bytes: int | None = None,
        max_cached_attr_sets: int = 4096,
        async_collect_interval_secs: float | None = 5.0,
        min_log_severity: SeverityNumber | int = 0,
        fork_strategy: str | None = None,
        per_pid_path: bool | None = None,
        overflow: OverflowConfig | str | None = None,
    ) -> None:
        self.client = OtlpMmapClient(
            path,
            service_name=service_name,
            preset=preset,
            resource_attributes=resource_attributes,
            schema_url=schema_url,
            metrics_batch_rows=metrics_batch_rows,
            metrics_flush_interval_ms=metrics_flush_interval_ms,
            use_columnar_metrics=use_columnar_metrics,
            max_dict_bytes=max_dict_bytes,
            max_cached_attr_sets=max_cached_attr_sets,
            fork_strategy=fork_strategy,
            per_pid_path=per_pid_path,
            overflow=overflow,
        )
        self.tracer_provider = MmapTracerProvider(self.client, owns_client=False)
        self.meter_provider = MmapMeterProvider(
            self.client,
            owns_client=False,
            async_collect_interval_secs=async_collect_interval_secs,
        )
        self.logger_provider = MmapLoggerProvider(
            self.client,
            owns_client=False,
            min_severity=min_log_severity,
        )
        _register_sdk(self)

    def reopen_after_fork(
        self,
        path: str | None = None,
        *,
        resource_attributes: Mapping[str, Any] | None = None,
        worker_id: int | str | None = None,
    ) -> str:
        """Reopens this SDK on an isolated per-worker ``.otlp`` file after ``os.fork()``.

        Pre-existing tracers, meters, instruments, loggers, and bound attribute sets
        automatically re-register into the worker's fresh Dictionary v2 on next use,
        and periodic async metric collection restarts if configured.
        """
        return self.client.reopen_after_fork(
            path=path,
            resource_attributes=resource_attributes,
            worker_id=worker_id,
        )

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        if self.client.is_unreopened_fork_child or self.client.is_shutdown:
            return False
        try:
            self.meter_provider.force_flush(timeout_millis=timeout_millis)
            self.client.flush()
            return True
        except Exception:
            logger.exception("Failed to force-flush OtlpMmapSdk")
            return False

    def shutdown(self) -> None:
        try:
            self.meter_provider.shutdown()
        except Exception:
            logger.exception("Failed to shut down MmapMeterProvider during SDK shutdown")
        finally:
            try:
                self.client.shutdown()
            except Exception:
                logger.exception("Failed to shut down OtlpMmapClient during SDK shutdown")

    def __enter__(self) -> OtlpMmapSdk:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.shutdown()


__all__ = [
    "__version__",
    "BoundAttributeSet",
    "DEFAULT_HISTOGRAM_BOUNDARIES",
    "HAS_PUBLIC_LOGS_API",
    "LogRecord",
    "MmapCounter",
    "MmapGauge",
    "MmapHistogram",
    "MmapLogger",
    "MmapLoggerProvider",
    "MmapMeter",
    "MmapMeterProvider",
    "MmapObservableCounter",
    "MmapObservableGauge",
    "MmapObservableUpDownCounter",
    "MmapSpan",
    "MmapTracer",
    "MmapTracerProvider",
    "MmapUpDownCounter",
    "OtlpMmapClient",
    "OtlpMmapSdk",
    "OverflowConfig",
    "OverflowMode",
    "OverflowProfile",
    "SeverityNumber",
    "TELEMETRY_SDK_LANGUAGE",
    "TELEMETRY_SDK_NAME",
    "VALID_FORK_STRATEGIES",
    "default_service_name",
    "derive_worker_path",
    "gunicorn",
    "otel_logs",
    "parse_otel_resource_attributes",
    "resolve_resource_attributes",
    "sdk_version",
]
