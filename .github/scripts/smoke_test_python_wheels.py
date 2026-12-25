#!/usr/bin/env python3
"""Smoke-test installed release wheels for `otlp-mmap-sdk` and `otlp-mmap-pybindings`.

What this script verifies:
  1. Both `otlp_mmap_pybindings` (native PyO3 extension) and `otlp_mmap_sdk`
     (pure-Python OpenTelemetry SDK) import cleanly from the target virtual
     environment rather than from repository source directories.
  2. `otlp_mmap_sdk.__version__` matches the expected release version.
  3. End-to-end shared-memory round-trip: `OtlpMmapSdk` / `OtlpMmapClient`
     creates an `.otlp` file, records a trace span, a metric counter sample,
     and a log record, flushes cleanly, and `otlp_mmap_pybindings.TestReader`
     verifies the `OTLPMMP2` v2 header and decodes all three signals back.

Why this exists:
  Wheel packaging bugs (missing `.so` extensions, wrong Python ABI tags,
  broken `pyproject.toml` dependency constraints, or stale version metadata)
  can slip past source-tree pytest runs. Running this script from an isolated
  directory outside the repository blocks GitHub Release publication until
  freshly built wheels prove they install and work together.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import sys
import tempfile


def run_smoke_test(expected_version: str, venv_dir: pathlib.Path) -> None:
    """Import installed wheels, verify venv isolation/version, and run an mmap round-trip."""
    import otlp_mmap_pybindings as native
    import otlp_mmap_sdk
    from opentelemetry.trace import SpanKind, Status, StatusCode
    from otlp_mmap_sdk import OtlpMmapClient, OtlpMmapSdk, SeverityNumber

    if otlp_mmap_sdk.__version__ != expected_version:
        raise AssertionError(
            f"Expected otlp_mmap_sdk.__version__=={expected_version!r}, "
            f"got {otlp_mmap_sdk.__version__!r}"
        )

    venv_root = venv_dir.resolve()
    for mod_name, mod in (
        ("otlp_mmap_pybindings", native),
        ("otlp_mmap_sdk", otlp_mmap_sdk),
    ):
        mod_file = getattr(mod, "__file__", None)
        if not mod_file:
            raise AssertionError(f"{mod_name} has no __file__ attribute")
        resolved = pathlib.Path(mod_file).resolve()
        if not resolved.is_relative_to(venv_root):
            raise AssertionError(
                f"{mod_name} loaded outside expected venv {venv_root}: {resolved}"
            )

    with tempfile.TemporaryDirectory(prefix="otlp-mmap-wheel-smoke-") as tmpdir:
        mmap_path = str(pathlib.Path(tmpdir) / "wheel-smoke.otlp")
        with OtlpMmapSdk(
            mmap_path,
            service_name="wheel-smoke-test",
            preset="standard",
        ) as sdk:
            if not isinstance(sdk.client, OtlpMmapClient):
                raise AssertionError(f"Expected OtlpMmapClient, got {type(sdk.client)!r}")

            tracer = sdk.tracer_provider.get_tracer("wheel-smoke", expected_version)
            meter = sdk.meter_provider.get_meter("wheel-smoke", expected_version)
            logger = sdk.logger_provider.get_logger("wheel-smoke", expected_version)

            counter = meter.create_counter("smoke.requests", unit="{request}")
            with tracer.start_as_current_span("smoke-span", kind=SpanKind.SERVER) as span:
                span.add_event("smoke.event")
                span.set_status(Status(StatusCode.OK))
                counter.add(1, {"smoke.ok": "true"})
                logger.emit(
                    event_name="smoke.log",
                    severity_number=SeverityNumber.INFO,
                    severity_text="INFO",
                    body="wheel smoke test",
                    attributes={"smoke.ok": "true"},
                )

            if not sdk.force_flush():
                raise AssertionError("sdk.force_flush() returned False")

        out_file = pathlib.Path(mmap_path)
        if not out_file.is_file() or out_file.stat().st_size <= 256:
            raise AssertionError(f"Invalid .otlp output file: {out_file}")

        reader = native.TestReader(mmap_path)
        header = reader.header()
        if header["magic"] != b"OTLPMMP2":
            raise AssertionError(f"Unexpected header magic: {header['magic']!r}")
        if header["version"] != 2:
            raise AssertionError(f"Unexpected header version: {header['version']!r}")

        drained = reader.drain_all()
        if len(drained["metrics"]) < 1:
            raise AssertionError(f"Expected >= 1 metric, got {drained['metrics']}")
        if len(drained["spans"]) < 1:
            raise AssertionError(f"Expected >= 1 span event, got {drained['spans']}")
        if len(drained["logs"]) < 1:
            raise AssertionError(f"Expected >= 1 log record, got {drained['logs']}")

        print(
            f"Wheel smoke OK (v{otlp_mmap_sdk.__version__}): "
            f"metrics={len(drained['metrics'])}, "
            f"spans={len(drained['spans'])}, "
            f"logs={len(drained['logs'])}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify installed otlp-mmap-sdk and otlp-mmap-pybindings release wheels."
    )
    parser.add_argument(
        "--expected-version",
        default=os.environ.get("EXPECTED_VERSION") or os.environ.get("RELEASE_VERSION"),
        help="Expected otlp_mmap_sdk.__version__ (defaults to EXPECTED_VERSION/RELEASE_VERSION).",
    )
    parser.add_argument(
        "--venv-dir",
        default=pathlib.Path(sys.prefix),
        type=pathlib.Path,
        help="Virtual environment root that installed wheels must resolve under (default: sys.prefix).",
    )
    args = parser.parse_args(argv)

    if not args.expected_version:
        print(
            "ERROR: --expected-version (or EXPECTED_VERSION / RELEASE_VERSION env var) is required",
            file=sys.stderr,
        )
        return 1

    try:
        run_smoke_test(args.expected_version, args.venv_dir)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
