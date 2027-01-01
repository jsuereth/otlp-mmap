#!/usr/bin/env python3
"""Generate and verify SHA256SUMS.txt across all OTLP-MMAP GitHub Release assets.

What this script does:
  1. Discovers every distributable release asset (`*.jar`, `*.pom`, `*.whl`,
     `*.tgz`) in `--assets-dir` in deterministic sorted order.
  2. Fails loudly if any required artifact category is missing:
       - Java SDK JAR & POM (`otlp-mmap-sdk-*.jar`, `otlp-mmap-sdk-*.pom`)
       - All 4 Python native PyO3 wheel targets (`x86_64`/`aarch64` ×
         `manylinux`/`musllinux`)
       - Pure-Python SDK wheel (`otlp_mmap_sdk-*.whl`)
       - Node.js SDK tarball (`jsuereth-otlp-mmap-*.tgz`)
       - Kubernetes Helm chart archive (`otlp-mmap-collector-*.tgz`)
  3. When `--version` is provided, additionally asserts the exact versioned
     filenames exist for Java, Node.js, and Helm archives.
  4. Writes GNU `sha256sum`-compatible `SHA256SUMS.txt` (`<64-hex>  <filename>`)
     suitable for both `sha256sum -c` and `actions/attest` (`subject-checksums`).
  5. Verifies the generated checksum file both in Python and via `sha256sum -c`.

Why this lives in a standalone script instead of inline workflow YAML:
  Silent missing-artifact releases (for example a dropped matrix leg or renamed
  Helm tarball) must fail the release job before attestations or GitHub Release
  uploads run. Encoding coverage rules and checksum verification in unit-tested
  Python keeps `.github/workflows/release.yml` purely declarative.

Zero third-party dependencies (Python 3.11+ standard library only).
"""

from __future__ import annotations

import argparse
import hashlib
import pathlib
import re
import subprocess
import sys

ASSET_EXTENSIONS: tuple[str, ...] = (".jar", ".pom", ".whl", ".tgz")

REQUIRED_ARTIFACT_CATEGORIES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("java-jar", re.compile(r"^otlp-mmap-sdk-.+\.jar$")),
    ("java-pom", re.compile(r"^otlp-mmap-sdk-.+\.pom$")),
    (
        "python-native-x86_64-manylinux",
        re.compile(r"^otlp_mmap_pybindings-.*manylinux.*x86_64\.whl$"),
    ),
    (
        "python-native-x86_64-musllinux",
        re.compile(r"^otlp_mmap_pybindings-.*musllinux.*x86_64\.whl$"),
    ),
    (
        "python-native-aarch64-manylinux",
        re.compile(r"^otlp_mmap_pybindings-.*manylinux.*aarch64\.whl$"),
    ),
    (
        "python-native-aarch64-musllinux",
        re.compile(r"^otlp_mmap_pybindings-.*musllinux.*aarch64\.whl$"),
    ),
    ("python-sdk-wheel", re.compile(r"^otlp_mmap_sdk-.+\.whl$")),
    ("nodejs-tarball", re.compile(r"^jsuereth-otlp-mmap-.+\.tgz$")),
    ("helm-chart", re.compile(r"^otlp-mmap-collector-.+\.tgz$")),
)

CHECKSUM_LINE_RE = re.compile(r"^([0-9a-f]{64})  (\S+)$")


def sha256_file(path: pathlib.Path) -> str:
    """Compute the lowercase hex SHA-256 digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def discover_release_assets(assets_dir: pathlib.Path) -> list[pathlib.Path]:
    """Return sorted distributable release asset files in `assets_dir`."""
    if not assets_dir.is_dir():
        raise FileNotFoundError(f"Release assets directory does not exist: {assets_dir}")

    assets = sorted(
        (
            entry
            for entry in assets_dir.iterdir()
            if entry.is_file() and entry.name.endswith(ASSET_EXTENSIONS)
        ),
        key=lambda p: p.name,
    )
    if not assets:
        raise ValueError(
            f"No release assets ({', '.join(ASSET_EXTENSIONS)}) found in {assets_dir}"
        )
    return assets


def validate_required_artifacts(
    asset_names: list[str],
    *,
    expected_version: str | None = None,
) -> dict[str, list[str]]:
    """Assert that every required release artifact category (and version) is present."""
    matched_by_category: dict[str, list[str]] = {}
    missing_categories: list[str] = []

    for category, pattern in REQUIRED_ARTIFACT_CATEGORIES:
        matches = [name for name in asset_names if pattern.match(name)]
        if not matches:
            missing_categories.append(category)
        else:
            matched_by_category[category] = matches

    errors: list[str] = []
    if missing_categories:
        errors.append(
            "Missing required release artifact categories: "
            + ", ".join(missing_categories)
        )

    if expected_version:
        clean_version = expected_version.lstrip("v")
        expected_exact = (
            f"otlp-mmap-sdk-{clean_version}.jar",
            f"otlp-mmap-sdk-{clean_version}.pom",
            f"jsuereth-otlp-mmap-{clean_version}.tgz",
            f"otlp-mmap-collector-{clean_version}.tgz",
        )
        asset_set = set(asset_names)
        missing_exact = [name for name in expected_exact if name not in asset_set]
        if missing_exact:
            errors.append(
                f"Missing expected version {clean_version} assets: "
                + ", ".join(missing_exact)
            )

    if errors:
        found_summary = ", ".join(asset_names) if asset_names else "(none)"
        raise ValueError("\n".join(errors) + f"\nFound assets: {found_summary}")

    return matched_by_category


def verify_checksums_file(
    assets_dir: pathlib.Path,
    checksums_path: pathlib.Path,
    *,
    run_sha256sum_cli: bool = True,
) -> dict[str, str]:
    """Verify every entry in `checksums_path` matches disk contents and `sha256sum -c`."""
    if not checksums_path.is_file():
        raise FileNotFoundError(f"Checksum file not found: {checksums_path}")

    lines = checksums_path.read_text(encoding="utf-8").splitlines()
    if not lines:
        raise ValueError(f"Checksum file is empty: {checksums_path}")

    parsed: dict[str, str] = {}
    for lineno, line in enumerate(lines, start=1):
        match = CHECKSUM_LINE_RE.match(line)
        if not match:
            raise ValueError(
                f"Malformed checksum line {lineno} in {checksums_path}: {line!r}"
            )
        expected_digest, filename = match.group(1), match.group(2)
        if filename == checksums_path.name:
            raise ValueError(
                f"Checksum file {checksums_path.name} must not include itself"
            )
        if filename in parsed:
            raise ValueError(f"Duplicate filename in {checksums_path}: {filename}")
        target = assets_dir / filename
        if not target.is_file():
            raise FileNotFoundError(
                f"Asset listed in {checksums_path.name} does not exist: {target}"
            )
        actual_digest = sha256_file(target)
        if actual_digest != expected_digest:
            raise ValueError(
                f"SHA-256 mismatch for {filename}: expected {expected_digest}, got {actual_digest}"
            )
        parsed[filename] = actual_digest

    if run_sha256sum_cli:
        proc = subprocess.run(
            ["sha256sum", "-c", str(checksums_path.resolve())],
            cwd=assets_dir,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"`sha256sum -c {checksums_path.name}` failed (exit {proc.returncode}):\n"
                f"{proc.stdout}{proc.stderr}"
            )

    return parsed


def generate_checksums(
    assets_dir: pathlib.Path,
    *,
    output_path: pathlib.Path | None = None,
    expected_version: str | None = None,
    run_sha256sum_cli: bool = True,
) -> tuple[pathlib.Path, dict[str, str]]:
    """Validate all release assets, write sorted `SHA256SUMS.txt`, and verify it."""
    assets = discover_release_assets(assets_dir)
    asset_names = [p.name for p in assets]
    validate_required_artifacts(asset_names, expected_version=expected_version)

    target_output = output_path or (assets_dir / "SHA256SUMS.txt")
    entries: dict[str, str] = {}
    lines: list[str] = []
    for asset in assets:
        digest = sha256_file(asset)
        entries[asset.name] = digest
        lines.append(f"{digest}  {asset.name}")

    target_output.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    verified = verify_checksums_file(
        assets_dir,
        target_output,
        run_sha256sum_cli=run_sha256sum_cli,
    )
    if set(verified.keys()) != set(entries.keys()):
        raise RuntimeError("Verified checksum set does not match generated entries")
    return target_output, verified


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate and verify SHA256SUMS.txt for all OTLP-MMAP release artifacts."
    )
    parser.add_argument(
        "--assets-dir",
        required=True,
        type=pathlib.Path,
        help="Directory containing downloaded release artifacts.",
    )
    parser.add_argument(
        "--output",
        type=pathlib.Path,
        default=None,
        help="Output checksum file path (defaults to <assets-dir>/SHA256SUMS.txt).",
    )
    parser.add_argument(
        "--version",
        default=None,
        help="Optional expected release version (e.g. 0.2.0) for exact filename checks.",
    )
    parser.add_argument(
        "--skip-sha256sum-cli",
        action="store_true",
        help="Skip invoking external `sha256sum -c` (Python SHA-256 verification still runs).",
    )
    args = parser.parse_args(argv)

    try:
        out_path, verified = generate_checksums(
            args.assets_dir,
            output_path=args.output,
            expected_version=args.version,
            run_sha256sum_cli=not args.skip_sha256sum_cli,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(out_path.read_text(encoding="utf-8"), end="")
    print(f"Verified {len(verified)} release artifact checksums in {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
