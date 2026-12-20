"""Native pytest suite for the Python Differential Equivalence Runner.

Verifies:
  1. Zero ``otlp_mmap_sdk`` / ``otlp_mmap_pybindings`` imports anywhere in ``scenarios/`` (AST check).
  2. Registry completeness across all 45 canonical scenario IDs (`A1`-`H2`) and aliases.
  3. OTel 1.0 YAML config parsing, single-pass ``${VAR:-default}`` / ``$$`` substitution,
     ``attributes_list`` percent-decoding, type coercion, and glob matching.
  4. All shared scenario YAMLs under ``tests/equivalence/configs/`` parse cleanly.
  5. Reference SDK in-process self-checks across all 45 scenarios.
  6. OTLP-MMAP Python SDK self-checks across all 45 scenarios (when ``otlp_mmap_sdk`` is available).

Known unfixed P1 scenarios are skipped with ``PENDING(...)`` unless ``OTLP_MMAP_RUN_PENDING=1``.
"""

from __future__ import annotations

import ast
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any

import pytest

_RUNNER_DIR = Path(__file__).resolve().parent
if str(_RUNNER_DIR) not in sys.path:
    sys.path.insert(0, str(_RUNNER_DIR))

_REPO_ROOT = _RUNNER_DIR.parents[3]
_SDK_SRC = _REPO_ROOT / "sdk" / "python" / "src"
if _SDK_SRC.is_dir() and str(_SDK_SRC) not in sys.path:
    sys.path.insert(0, str(_SDK_SRC))

from config import load_file, match_glob, parse, parse_severity  # noqa: E402
from harness import (  # noqa: E402
    Options,
    build_reference_resource,
    run_mmap,
    strip_scheme,
)
from harness.reference import (  # noqa: E402
    build_reference_logger_provider,
    build_reference_meter_provider,
    build_reference_tracer_provider,
    default_config_for_scenario,
)
from scenarios import Descriptor, all_scenarios, resolve  # noqa: E402

_EXPECTED_CANONICAL_IDS = [
    "A1",
    "A2",
    "A3_fill_missing",
    "A3_override",
    "A3_sdk_only",
    "A4",
    "A5",
    "B1",
    "B2",
    "B3",
    "B4",
    "B5",
    "B6_shared_sdk",
    "B6_post_sample_off",
    "B6_post_sample_on",
    "B7",
    "C1",
    "C2",
    "C3",
    "C4",
    "C5",
    "C6",
    "C7",
    "C8",
    "D1",
    "D2",
    "D3",
    "E1",
    "E2",
    "E3",
    "E4",
    "E5",
    "F1_trace_based",
    "F1_always_off",
    "F1_always_on",
    "F2",
    "F3",
    "F4",
    "G1",
    "G2",
    "G3",
    "G4",
    "H1_disabled",
    "H1_otap",
    "H2",
]

_RUN_PENDING = os.environ.get("OTLP_MMAP_RUN_PENDING") == "1"


def _has_mmap_sdk() -> bool:
    return (
        importlib.util.find_spec("otlp_mmap_pybindings") is not None
        and importlib.util.find_spec("otlp_mmap_sdk") is not None
    )


def _scenario_param(desc: Descriptor) -> Any:
    if desc.pending_reason and not _RUN_PENDING:
        return pytest.param(
            desc,
            id=desc.id,
            marks=pytest.mark.skip(reason=desc.pending_reason),
        )
    return pytest.param(desc, id=desc.id)


# ---------------------------------------------------------------------------
# 1. Architectural Invariant: Zero otlp_mmap imports in scenarios/
# ---------------------------------------------------------------------------


def test_scenarios_have_zero_otlp_mmap_imports() -> None:
    """Enforces that every file under scenarios/ imports ONLY standard OTel APIs."""
    scenarios_dir = _RUNNER_DIR / "scenarios"
    py_files = sorted(scenarios_dir.glob("*.py"))
    assert py_files, "expected scenario source files in scenarios/"

    forbidden_prefixes = ("otlp_mmap_sdk", "otlp_mmap_pybindings", "otlp_mmap")
    violations: list[str] = []

    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if any(
                        alias.name == p or alias.name.startswith(p + ".")
                        for p in forbidden_prefixes
                    ):
                        violations.append(f"{path.name}:{node.lineno} imports {alias.name!r}")
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if any(mod == p or mod.startswith(p + ".") for p in forbidden_prefixes):
                    violations.append(f"{path.name}:{node.lineno} imports from {mod!r}")
                for alias in node.names:
                    if any(
                        alias.name == p or alias.name.startswith(p + ".")
                        for p in forbidden_prefixes
                    ):
                        violations.append(
                            f"{path.name}:{node.lineno} imports {alias.name!r} from {mod!r}"
                        )

    assert not violations, (
        "scenarios/ must use standard OpenTelemetry APIs only; found forbidden imports:\n"
        + "\n".join(violations)
    )


# ---------------------------------------------------------------------------
# 2. Registry Completeness
# ---------------------------------------------------------------------------


def test_scenario_registry_complete() -> None:
    registered = [d.id for d in all_scenarios()]
    assert len(registered) == 45
    assert sorted(_EXPECTED_CANONICAL_IDS) == registered

    for cid in _EXPECTED_CANONICAL_IDS:
        desc = resolve(cid)
        assert desc.id == cid
        assert callable(desc.run)

    short_aliases = {
        "A3": "A3_fill_missing",
        "B6": "B6_shared_sdk",
        "F1": "F1_trace_based",
        "H1": "H1_otap",
    }
    for alias, want in short_aliases.items():
        assert resolve(alias).id == want


# ---------------------------------------------------------------------------
# 3. Declarative YAML Config Parsing, Env Substitution & Glob Matching
# ---------------------------------------------------------------------------


def test_env_substitution_and_resource_parsing() -> None:
    env = {
        "OTLP_EQ_ENV_SVC": "env-service",
        "OTLP_EQ_ENV_INT": "42",
        "OTLP_EQ_ENV_BOOL": "true",
        "OTLP_EQ_ENV_DOUBLE": "3.25",
        "OTLP_EQ_NO_DOUBLE_SUB": "${OTLP_EQ_ENV_SVC}",
        "_OTLP_EQ_LEADING_UNDERSCORE": "underscore-ok",
    }
    raw = """
file_format: "1.0"
resource:
  attributes_list: "deployment.environment.name=from_list,cloud.region=us%20east%2C1,team.owner=observability"
  attributes:
    - name: deployment.environment.name
      value: staging
    - name: env.svc
      value: ${OTLP_EQ_ENV_SVC}
    - name: env.fallback
      value: ${OTLP_EQ_UNSET:-fallback-val}
    - name: env.unset
      value: ${OTLP_EQ_UNSET}
    - name: env.escaped
      value: "$$LITERAL"
    - name: env.leading_underscore
      value: ${_OTLP_EQ_LEADING_UNDERSCORE}
    - name: env.no_double_sub
      value: ${OTLP_EQ_NO_DOUBLE_SUB}
    - name: env.int
      value: ${OTLP_EQ_ENV_INT}
    - name: env.bool
      value: ${OTLP_EQ_ENV_BOOL}
    - name: env.double
      value: ${OTLP_EQ_ENV_DOUBLE}
    - name: env.str_coerced
      type: string
      value: ${OTLP_EQ_ENV_INT}
"""
    doc = parse(raw, env.get)
    assert doc.resource is not None
    attrs = doc.resource.parse_resource_attributes()

    assert attrs["deployment.environment.name"] == "staging"
    assert attrs["cloud.region"] == "us east,1"
    assert attrs["team.owner"] == "observability"
    assert attrs["env.svc"] == "env-service"
    assert attrs["env.fallback"] == "fallback-val"
    assert "env.unset" not in attrs
    assert attrs["env.escaped"] == "$LITERAL"
    assert attrs["env.leading_underscore"] == "underscore-ok"
    assert attrs["env.no_double_sub"] == "${OTLP_EQ_ENV_SVC}"
    assert attrs["env.int"] == 42 and type(attrs["env.int"]) is int
    assert attrs["env.bool"] is True and type(attrs["env.bool"]) is bool
    assert attrs["env.double"] == pytest.approx(3.25) and type(attrs["env.double"]) is float
    assert attrs["env.str_coerced"] == "42" and type(attrs["env.str_coerced"]) is str


def test_match_glob_and_severity_and_strip_scheme() -> None:
    assert match_glob("http.server.*", "HTTP.Server.Duration", True)
    assert not match_glob("http.server.*", "HTTP.Server.Duration", False)
    assert match_glob("db.?.time", "db.q.time", False)
    assert not match_glob("db.?.time", "db.query.time", False)

    assert parse_severity("info") == 9
    assert parse_severity("DEBUG") == 5
    assert parse_severity(17) == 17
    assert parse_severity(0) == 0
    assert parse_severity(None) is None

    assert strip_scheme("http://127.0.0.1:4317") == "127.0.0.1:4317"
    assert strip_scheme("https://localhost:4317") == "localhost:4317"
    assert strip_scheme("127.0.0.1:4317/") == "127.0.0.1:4317"


def test_all_shared_configs_parse() -> None:
    configs_dir = _REPO_ROOT / "tests" / "equivalence" / "configs"
    yamls = sorted(configs_dir.glob("*.yaml"))
    assert len(yamls) >= 25
    for path in yamls:
        doc = load_file(str(path))
        assert doc.file_format == "1.0", f"unexpected file_format in {path.name}"


# ---------------------------------------------------------------------------
# 4. Reference SDK In-Process Self-Checks
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("desc", [_scenario_param(d) for d in all_scenarios()])
def test_scenario_reference_self_check(desc: Descriptor) -> None:
    """Runs each scenario workload against in-process official OTel Python SDK providers."""
    from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter
    from opentelemetry.sdk.metrics.export import MetricExportResult, MetricExporter
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    class _NopMetricExporter(MetricExporter):
        def export(self, metrics_data, timeout_millis: float = 10_000, **kwargs):
            return MetricExportResult.SUCCESS

        def shutdown(self, timeout_millis: float = 30_000, **kwargs) -> None:
            pass

        def force_flush(self, timeout_millis: float = 10_000) -> bool:
            return True

    doc = default_config_for_scenario(desc.id)
    res = build_reference_resource(desc.id, doc)

    span_exp = InMemorySpanExporter()
    tp = build_reference_tracer_provider(res, doc, span_exp)
    mp = build_reference_meter_provider(res, doc, _NopMetricExporter(), desc.multi_cycle)
    log_exp = InMemoryLogRecordExporter()
    lp = build_reference_logger_provider(res, doc, log_exp)

    try:
        desc.run(tp, mp, lp, lambda: mp.force_flush(timeout_millis=5000))
        mp.force_flush(timeout_millis=5000)
    finally:
        tp.shutdown()
        mp.shutdown()
        lp.shutdown()


# ---------------------------------------------------------------------------
# 5. OTLP-MMAP Python SDK Self-Checks
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    not _has_mmap_sdk(),
    reason="otlp_mmap_pybindings native wheel not installed in current Python environment",
)
@pytest.mark.parametrize("desc", [_scenario_param(d) for d in all_scenarios()])
def test_scenario_mmap_self_check(desc: Descriptor, tmp_path: Path) -> None:
    """Runs each scenario through OtlpMmapSdk and verifies non-empty .otlp output."""
    opts = Options(
        mode="mmap",
        scenario_id=desc.id,
        mmap_file=str(tmp_path / f"{desc.id}.otlp"),
        mmap_dir=str(tmp_path),
        flush_sleep_secs=0.001,  # fast self-check without external collector
    )
    run_mmap(desc, opts)

    if desc.id == "H2":
        for name in ("audit-app.otlp", "app.otlp"):
            target = tmp_path / name
            assert target.is_file(), f"H2 missing expected file {name}"
            assert target.stat().st_size > 0, f"H2 file {name} is empty"
        return

    target = Path(opts.mmap_file)
    assert target.is_file(), f"missing mmap file {target}"
    assert target.stat().st_size > 0, f"mmap file {target} is empty"
