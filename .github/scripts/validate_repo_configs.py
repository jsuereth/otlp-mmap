#!/usr/bin/env python3
"""Validate repository YAML/JSON configs and GitHub Actions commit-SHA pinning.

What this script validates:
  1. YAML syntax across `demos/`, `deploy/`, `spec/telemetry/`,
     `tests/equivalence/`, `.github/workflows/`, and `.github/actions/`
     (excluding Helm Go templates under `/templates/`, which are validated by
     `helm lint` and `helm template`).
  2. JSON syntax across Renovate config, committed Node.js `package-lock.json`
     lockfiles, and vendored/extension OpenTelemetry configuration JSON schemas.
  3. Supply-chain pinning: every external `uses:` reference in
     `.github/workflows/*.yml` and `.github/actions/**/*.yml` must pin a full
     40-character hexadecimal commit SHA (local `./...` paths are allowed).

Why this lives in a standalone script instead of inline workflow YAML:
  Keeping validation logic as real, unit-tested Python code makes CI rules easy
  to review, evolve, and run locally before opening a pull request.
"""

from __future__ import annotations

import argparse
import glob
import json
import pathlib
import re
import sys
from collections.abc import Iterable

import yaml

YAML_GLOBS: tuple[str, ...] = (
    "demos/**/*.yaml",
    "demos/**/*.yml",
    "deploy/**/*.yaml",
    "deploy/**/*.yml",
    "spec/telemetry/**/*.yaml",
    "tests/equivalence/**/*.yaml",
    ".github/workflows/*.yml",
    ".github/actions/**/*.yml",
)

JSON_FILES: tuple[str, ...] = (
    ".github/renovate.json",
    "sdk/nodejs/package-lock.json",
    "demos/vs-pure-sdk/nodejs-server/package-lock.json",
    "tests/equivalence/runners/nodejs/package-lock.json",
    "spec/otlp-mmap-configuration.json",
    "spec/upstream/opentelemetry-configuration/opentelemetry_configuration.json",
)

WORKFLOW_GLOBS: tuple[str, ...] = (
    ".github/workflows/*.yml",
    ".github/actions/**/*.yml",
)

ACTION_USES_RE = re.compile(r"^\s*-?\s*uses:\s*([^\s#]+)")
FULL_COMMIT_SHA_RE = re.compile(r"@([0-9a-f]{40})$")


def discover_yaml_files(repo_root: pathlib.Path) -> list[pathlib.Path]:
    """Return sorted non-template YAML files tracked under validated directories."""
    found: set[pathlib.Path] = set()
    for pattern in YAML_GLOBS:
        for match in glob.glob(str(repo_root / pattern), recursive=True):
            rel_posix = pathlib.Path(match).relative_to(repo_root).as_posix()
            if "/templates/" not in f"/{rel_posix}":
                found.add(pathlib.Path(match))
    return sorted(found)


def discover_workflow_files(repo_root: pathlib.Path) -> list[pathlib.Path]:
    """Return sorted GitHub workflow and composite action YAML files."""
    found: set[pathlib.Path] = set()
    for pattern in WORKFLOW_GLOBS:
        for match in glob.glob(str(repo_root / pattern), recursive=True):
            found.add(pathlib.Path(match))
    return sorted(found)


def validate_yaml_files(
    paths: Iterable[pathlib.Path], *, repo_root: pathlib.Path
) -> list[pathlib.Path]:
    """Parse every YAML file (supporting multi-document files) with safe_load_all."""
    validated = list(paths)
    if not validated:
        raise ValueError("No YAML files found to validate")
    for path in validated:
        with path.open("r", encoding="utf-8") as fh:
            list(yaml.safe_load_all(fh))
        print(f"YAML OK: {path.relative_to(repo_root).as_posix()}")
    return validated


def validate_json_files(
    paths: Iterable[pathlib.Path], *, repo_root: pathlib.Path
) -> list[pathlib.Path]:
    """Parse every required JSON file with stdlib json.load."""
    validated = list(paths)
    for path in validated:
        with path.open("r", encoding="utf-8") as fh:
            json.load(fh)
        print(f"JSON OK: {path.relative_to(repo_root).as_posix()}")
    return validated


def find_unpinned_action_refs(workflow_text: str) -> list[tuple[int, str]]:
    """Return `(lineno, ref)` pairs for external `uses:` entries lacking a 40-char SHA."""
    unpinned: list[tuple[int, str]] = []
    for lineno, line in enumerate(workflow_text.splitlines(), start=1):
        match = ACTION_USES_RE.match(line)
        if not match:
            continue
        ref = match.group(1)
        if ref.startswith("./"):
            continue
        if not FULL_COMMIT_SHA_RE.search(ref):
            unpinned.append((lineno, ref))
    return unpinned


def validate_workflow_action_pins(
    paths: Iterable[pathlib.Path], *, repo_root: pathlib.Path
) -> list[pathlib.Path]:
    """Assert that every external `uses:` entry across workflows is SHA-pinned."""
    validated = list(paths)
    if not validated:
        raise ValueError("No workflow or action files found to validate")
    errors: list[str] = []
    for path in validated:
        rel = path.relative_to(repo_root).as_posix()
        text = path.read_text(encoding="utf-8")
        unpinned = find_unpinned_action_refs(text)
        if unpinned:
            for lineno, ref in unpinned:
                errors.append(f"{rel}:{lineno} action not pinned to 40-char commit SHA: {ref}")
        else:
            print(f"SHAs OK: {rel}")
    if errors:
        raise ValueError("\n".join(errors))
    return validated


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate repository YAML/JSON syntax and GitHub Actions SHA pinning."
    )
    parser.add_argument(
        "--repo-root",
        type=pathlib.Path,
        default=pathlib.Path(__file__).resolve().parents[2],
        help="Repository root directory (defaults to the parent of .github/).",
    )
    args = parser.parse_args(argv)
    repo_root = args.repo_root.resolve()

    try:
        validate_yaml_files(discover_yaml_files(repo_root), repo_root=repo_root)
        validate_json_files(
            (repo_root / rel for rel in JSON_FILES),
            repo_root=repo_root,
        )
        validate_workflow_action_pins(
            discover_workflow_files(repo_root),
            repo_root=repo_root,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
