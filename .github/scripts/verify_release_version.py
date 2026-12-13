#!/usr/bin/env python3
"""Validate a release tag and verify it matches the Rust workspace version.

Used by `.github/workflows/release.yml` (`resolve-version` job) before creating
tags or building release artifacts. Checking `rust/Cargo.toml` up front ensures
Rust git-tag consumers (`tag = "vX.Y.Z"`) and native PyO3 wheels
(`otlp-mmap-pybindings`, which inherits `version.workspace = true`) always
match the release tag.

Example:
    python3 .github/scripts/verify_release_version.py \\
        --tag v0.2.0 \\
        --cargo-toml rust/Cargo.toml
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys
import tomllib

SEMVER_TAG_RE = re.compile(r"^v[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$")


def verify_release_version(tag: str, cargo_toml: pathlib.Path) -> str:
    """Validate `tag` syntax and confirm `cargo_toml` workspace version matches.

    Returns the normalized version string without the leading ``v``.
    Raises ``ValueError`` with an actionable message on mismatch.
    """
    if not SEMVER_TAG_RE.match(tag):
        raise ValueError(f"Invalid release tag '{tag}' (expected vX.Y.Z)")

    expected = tag[1:]
    with cargo_toml.open("rb") as fh:
        data = tomllib.load(fh)

    cargo_ver = data.get("workspace", {}).get("package", {}).get("version")
    if cargo_ver != expected:
        raise ValueError(
            f"{cargo_toml} [workspace.package].version is '{cargo_ver}', "
            f"which does not match release tag '{tag}' (expected '{expected}'). "
            f"Run `python3 scripts/bump_version.py --set {expected}` before cutting this release."
        )

    # Also verify full multi-SDK, Helm, Kustomize, and documentation parity against root VERSION.
    repo_root = cargo_toml.resolve().parent.parent
    bump_script = repo_root / "scripts" / "bump_version.py"
    if bump_script.is_file():
        import importlib.util

        spec = importlib.util.spec_from_file_location("bump_version", bump_script)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
        results = mod.sync_all(expected, root=repo_root, apply=False)
        failures = [r for r in results if not r.ok]
        if failures:
            details = "\n".join(f"  - {r.path}: {r.message}" for r in failures)
            raise ValueError(
                f"Version parity check failed for tag '{tag}' (expected '{expected}'):\n"
                f"{details}\n"
                f"Run `python3 scripts/bump_version.py --set {expected}` before cutting this release."
            )
    return expected


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Validate release tag format and Rust workspace version parity."
    )
    parser.add_argument("--tag", required=True, help="Release tag (e.g. v0.2.0)")
    parser.add_argument(
        "--cargo-toml",
        default="rust/Cargo.toml",
        type=pathlib.Path,
        help="Path to workspace Cargo.toml (default: rust/Cargo.toml)",
    )
    args = parser.parse_args()

    try:
        version = verify_release_version(args.tag, args.cargo_toml)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    print(f"Verified {args.cargo_toml} [workspace.package].version == {version}")


if __name__ == "__main__":
    main()
