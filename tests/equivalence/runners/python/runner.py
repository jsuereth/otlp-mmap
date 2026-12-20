#!/usr/bin/env python3
"""OpenTelemetry SDK Equivalence Test Specification Runner (Python).

Executes all 45 canonical scenarios (A1-H2) in either:
  - ``--mode reference``: official ``opentelemetry-sdk`` + OTLP/gRPC exporter
  - ``--mode mmap``     : ``otlp_mmap_sdk.OtlpMmapSdk`` -> ``.otlp`` shared memory
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Ensure this runner directory is importable regardless of current working directory.
_RUNNER_DIR = Path(__file__).resolve().parent
if str(_RUNNER_DIR) not in sys.path:
    sys.path.insert(0, str(_RUNNER_DIR))

from scenarios import all_scenarios, resolve  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="OTLP-MMAP vs Reference OpenTelemetry Python SDK Equivalence Runner",
    )
    parser.add_argument(
        "--mode",
        default="",
        help="Execution mode: reference or mmap",
    )
    parser.add_argument(
        "--scenario",
        default="",
        help="Scenario ID (e.g. A1, B3, C5, D2, E3, F1_trace_based, G3, H2)",
    )
    parser.add_argument(
        "--endpoint",
        default="",
        help="OTLP/gRPC endpoint URL for --mode reference (e.g. http://127.0.0.1:4317)",
    )
    parser.add_argument(
        "--mmap-file",
        dest="mmap_file",
        default="",
        help="Target .otlp shared-memory file path for --mode mmap",
    )
    parser.add_argument(
        "--mmap-dir",
        dest="mmap_dir",
        default="",
        help="Target directory for multi-file scenarios (e.g. H2) in --mode mmap",
    )
    parser.add_argument(
        "--config",
        dest="config_path",
        default="",
        help="Optional path to OTel 1.0 declarative YAML config",
    )
    parser.add_argument(
        "--list",
        dest="list_only",
        action="store_true",
        help="List all supported scenario IDs and exit",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list_only:
        for desc in all_scenarios():
            print(f"{desc.id}\t[{desc.suite}]\t{desc.title}")
        return 0

    if not args.scenario:
        print(
            "error: --scenario is required (use --list to inspect available scenarios)",
            file=sys.stderr,
        )
        return 2

    try:
        desc = resolve(args.scenario)
    except KeyError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    from harness import Options, run_mmap, run_reference

    mode = args.mode.strip().lower()
    opts = Options(
        mode=mode,
        scenario_id=desc.id,
        endpoint=args.endpoint,
        mmap_file=args.mmap_file,
        mmap_dir=args.mmap_dir,
        config_path=args.config_path,
    )

    try:
        if mode == "reference":
            run_reference(desc, opts)
        elif mode == "mmap":
            run_mmap(desc, opts)
        else:
            print(
                f"error: invalid --mode {args.mode!r} (expected 'reference' or 'mmap')",
                file=sys.stderr,
            )
            return 2
    except Exception as exc:
        print(f"scenario {desc.id} ({mode}) failed: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
