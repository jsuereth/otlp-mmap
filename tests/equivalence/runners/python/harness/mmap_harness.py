"""OTLP-MMAP Python SDK harness (--mode mmap).

Executes scenarios against ``otlp_mmap_sdk.OtlpMmapSdk`` writing to ``--mmap-file``
(or ``--mmap-dir`` for multi-file scenario ``H2``). Uses deterministic manual async
collection (``async_collect_interval_secs=0``) and a 350ms post-flush window so
multi-cycle scenarios align cleanly with ``otlp-mmap-collector``.
"""

from __future__ import annotations

import os
import time

from scenarios import Descriptor

from .reference import Options
from .resource import DEFAULT_SERVICE_NAME, sdk_resource


def run_mmap(desc: Descriptor, opts: Options) -> None:
    """Executes ``desc`` against the OTLP-MMAP Python SDK."""
    if desc.id == "H2":
        _run_mmap_multifile_h2(desc, opts)
        return

    from otlp_mmap_sdk import OtlpMmapSdk

    if not opts.mmap_file:
        raise ValueError("--mmap-file is required in mmap mode")

    parent_dir = os.path.dirname(os.path.abspath(opts.mmap_file))
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)

    schema_url, res_attrs = sdk_resource(desc.id)
    service_name = str(res_attrs.get("service.name", DEFAULT_SERVICE_NAME))

    sdk = OtlpMmapSdk(
        opts.mmap_file,
        service_name=service_name,
        resource_attributes=res_attrs,
        schema_url=schema_url,
        async_collect_interval_secs=0,  # deterministic async collection strictly on flush()
    )

    flush_sleep = 0.35 if opts.flush_sleep_secs is None else opts.flush_sleep_secs

    def flush_fn() -> None:
        sdk.force_flush()
        if flush_sleep > 0:
            time.sleep(flush_sleep)

    run_err: Exception | None = None
    try:
        desc.run(
            sdk.tracer_provider,
            sdk.meter_provider,
            sdk.logger_provider,
            flush_fn,
        )
    except Exception as exc:
        run_err = exc
    finally:
        sdk.shutdown()

    if run_err is not None:
        raise run_err


def _run_mmap_multifile_h2(desc: Descriptor, opts: Options) -> None:
    """Writes both audit-app.otlp (critical) and app.otlp (best_effort) in --mmap-dir."""
    from otlp_mmap_sdk import OtlpMmapSdk

    target_dir = opts.mmap_dir
    if not target_dir and opts.mmap_file:
        target_dir = os.path.dirname(os.path.abspath(opts.mmap_file))
    if not target_dir:
        raise ValueError("--mmap-dir (or --mmap-file) is required for scenario H2")

    os.makedirs(target_dir, exist_ok=True)

    targets = [
        ("audit-app.otlp", "audit-svc"),
        ("app.otlp", DEFAULT_SERVICE_NAME),
    ]

    errors: list[Exception] = []
    for filename, service_name in targets:
        path = os.path.join(target_dir, filename)
        sdk = OtlpMmapSdk(
            path,
            service_name=service_name,
            resource_attributes={"service.name": service_name},
            async_collect_interval_secs=0,
        )
        try:
            desc.run(
                sdk.tracer_provider,
                sdk.meter_provider,
                sdk.logger_provider,
                lambda s=sdk: s.force_flush(),
            )
        except Exception as exc:
            errors.append(RuntimeError(f"H2 workload failed on {filename}: {exc}"))
        finally:
            sdk.shutdown()

    if errors:
        raise errors[0]
