"""OTLP-MMAP v2 Python SDK implementing OpenTelemetry Traces, Metrics, and Logs APIs."""

from __future__ import annotations

from typing import Any, Mapping

from otlp_mmap_sdk.client import OtlpMmapClient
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
from otlp_mmap_sdk.trace import MmapSpan, MmapTracer, MmapTracerProvider


class OtlpMmapSdk:
    """Unified OTLP-MMAP v2 SDK bundling TracerProvider, MeterProvider, and LoggerProvider."""

    def __init__(
        self,
        path: str,
        service_name: str = "unknown_service",
        *,
        preset: str = "standard",
        resource_attributes: Mapping[str, Any] | None = None,
        schema_url: str = "",
        metrics_batch_rows: int = 32,
        metrics_flush_interval_ms: float = 2.0,
        use_columnar_metrics: bool = True,
        max_dict_bytes: int | None = None,
        max_cached_attr_sets: int = 4096,
        async_collect_interval_secs: float | None = None,
        min_log_severity: SeverityNumber | int = 0,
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

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        try:
            self.meter_provider.force_flush(timeout_millis=timeout_millis)
            self.client.flush()
            return True
        except Exception:
            return False

    def shutdown(self) -> None:
        try:
            self.meter_provider.shutdown()
        except Exception:
            pass
        finally:
            try:
                self.client.shutdown()
            except Exception:
                pass

    def __enter__(self) -> OtlpMmapSdk:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.shutdown()


__all__ = [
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
    "SeverityNumber",
    "otel_logs",
]
