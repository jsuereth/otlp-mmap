"""Unit tests verifying Python SDK routes runtime errors and config warnings to standard logging."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from opentelemetry.metrics import Observation

from otlp_mmap_sdk import (
    OtlpMmapSdk,
    OverflowConfig,
    parse_otel_resource_attributes,
)


def test_async_callback_exception_logged_via_standard_logging(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    mmap_path = str(tmp_path / "py-err-hooks.otlp")
    healthy_ran = False

    def failing_cb(_options):
        raise RuntimeError("boom-python-async-callback")

    def healthy_cb(_options):
        nonlocal healthy_ran
        healthy_ran = True
        return [Observation(42)]

    with caplog.at_level(logging.WARNING, logger="otlp_mmap_sdk"):
        with OtlpMmapSdk(
            mmap_path,
            preset="edge",
            async_collect_interval_secs=None,
        ) as sdk:
            meter = sdk.meter_provider.get_meter("py-err-test")
            meter.create_observable_gauge("failing.gauge", callbacks=[failing_cb])
            meter.create_observable_gauge("healthy.gauge", callbacks=[healthy_cb])

            assert sdk.force_flush() is True

    assert healthy_ran is True
    matching = [
        rec
        for rec in caplog.records
        if rec.levelno >= logging.ERROR
        and rec.exc_info is not None
        and isinstance(rec.exc_info[1], RuntimeError)
        and "boom-python-async-callback" in str(rec.exc_info[1])
    ]
    assert matching, f"Expected ERROR log record with exc_info, got: {caplog.records}"


def test_malformed_env_config_logs_warnings(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="otlp_mmap_sdk"):
        parsed = parse_otel_resource_attributes("good=1,bad_no_eq,bad.pct=%ZZ")
        assert parsed == {"good": "1"}

        cfg = OverflowConfig.from_env(
            {
                "OTLP_MMAP_OVERFLOW_PROFILE": "bogus_profile",
                "OTLP_MMAP_OVERFLOW_TIMEOUT_MS": "not-an-int",
            }
        )
        assert cfg.metrics == "block_timeout"

    res_warns = [
        rec
        for rec in caplog.records
        if rec.name == "otlp_mmap_sdk.resource" and rec.levelno == logging.WARNING
    ]
    assert len(res_warns) == 2, f"Expected 2 resource warnings, got {res_warns}"

    ovf_warns = [
        rec
        for rec in caplog.records
        if rec.name == "otlp_mmap_sdk.overflow" and rec.levelno == logging.WARNING
    ]
    assert len(ovf_warns) == 2, f"Expected 2 overflow warnings, got {ovf_warns}"


def test_span_and_log_write_exceptions_logged_via_standard_logging(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    mmap_path = str(tmp_path / "py-write-err.otlp")

    with caplog.at_level(logging.WARNING, logger="otlp_mmap_sdk"):
        with OtlpMmapSdk(
            mmap_path,
            preset="edge",
            async_collect_interval_secs=None,
        ) as sdk:
            tracer = sdk.tracer_provider.get_tracer("err-tracer")
            span = tracer.start_span("s1")
            # Invalid name type triggers a PyO3 TypeError caught and logged by MmapSpan
            span.update_name(12345)  # type: ignore[arg-type]
            span.end()

            logger = sdk.logger_provider.get_logger("err-logger")
            # Invalid severity_text type triggers a PyO3 TypeError caught and logged by MmapLogger
            logger.emit(body="hello", severity_text=12345)  # type: ignore[arg-type]

    assert any(
        rec.name == "otlp_mmap_sdk.trace" and rec.levelno >= logging.ERROR
        for rec in caplog.records
    ), f"Expected trace ERROR log record, got: {caplog.records}"
    assert any(
        rec.name == "otlp_mmap_sdk.logs" and rec.levelno >= logging.ERROR
        for rec in caplog.records
    ), f"Expected logs ERROR log record, got: {caplog.records}"
