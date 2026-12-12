#!/usr/bin/env python3
"""Stamp a release version into a language package manifest during CI builds.

Used by `.github/workflows/release.yml` so release builds stamp the exact tag
version into `sdk/java/pom.xml` (without pulling ~40 uncached transitive JARs
for `versions-maven-plugin`) and `sdk/python/pyproject.toml` before invoking
standard `mvn deploy` and `pip wheel`.

After editing, each subcommand re-parses the manifest with the standard library
(`xml.etree.ElementTree` or `tomllib`) to guarantee the resulting file is valid
and carries the requested version.

Examples:
    python3 .github/scripts/set_package_version.py maven \\
        --pom sdk/java/pom.xml --version 0.2.0

    python3 .github/scripts/set_package_version.py pyproject \\
        --file sdk/python/pyproject.toml --version 0.2.0
"""

from __future__ import annotations

import argparse
import pathlib
import re
import sys
import tomllib
import xml.etree.ElementTree as ET

POM_NS = "{http://maven.apache.org/POM/4.0.0}"


def set_maven_version(pom_path: pathlib.Path, version: str) -> None:
    """Update the top-level project `<version>` in a Maven `pom.xml`.

    Preserves comments and XML formatting via a targeted substitution anchored
    on the project's `<artifactId>`, then verifies the parsed `<project>/<version>`
    matches `version`.
    """
    tree = ET.parse(pom_path)
    root = tree.getroot()
    artifact_el = root.find(f"{POM_NS}artifactId")
    if artifact_el is None:
        artifact_el = root.find("artifactId")
    if artifact_el is None or not artifact_el.text:
        raise ValueError(f"Could not locate top-level <artifactId> in {pom_path}")
    artifact_id = artifact_el.text.strip()

    original = pom_path.read_text(encoding="utf-8")
    pattern = re.compile(
        rf"(<artifactId>{re.escape(artifact_id)}</artifactId>\s*<version>)[^<]+(</version>)"
    )
    updated, count = pattern.subn(rf"\g<1>{version}\g<2>", original, count=1)
    if count != 1:
        raise ValueError(
            f"Expected 1 <version> immediately following <artifactId>{artifact_id}</artifactId> "
            f"in {pom_path}, matched {count}"
        )

    pom_path.write_text(updated, encoding="utf-8")

    # Verify the written XML parses cleanly and reports the new project version.
    verified_root = ET.parse(pom_path).getroot()
    ver_el = verified_root.find(f"{POM_NS}version")
    if ver_el is None:
        ver_el = verified_root.find("version")
    if ver_el is None or (ver_el.text or "").strip() != version:
        raise ValueError(f"Verification failed: parsed <version> in {pom_path} != '{version}'")


def set_pyproject_version(pyproject_path: pathlib.Path, version: str) -> None:
    """Update `[project].version` in a PEP 621 `pyproject.toml` and verify with `tomllib`."""
    original = pyproject_path.read_text(encoding="utf-8")
    updated, count = re.subn(
        r'^(version\s*=\s*")[^"]+(")',
        rf"\g<1>{version}\g<2>",
        original,
        count=1,
        flags=re.MULTILINE,
    )
    if count != 1:
        raise ValueError(f"Expected 1 version line in {pyproject_path}, matched {count}")

    pyproject_path.write_text(updated, encoding="utf-8")

    with pyproject_path.open("rb") as fh:
        parsed = tomllib.load(fh)
    actual = parsed.get("project", {}).get("version")
    if actual != version:
        raise ValueError(
            f"Verification failed: parsed [project].version in {pyproject_path} is '{actual}' "
            f"(expected '{version}')"
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Stamp a release version into a Maven pom.xml or Python pyproject.toml."
    )
    sub = parser.add_subparsers(dest="kind", required=True)

    p_mvn = sub.add_parser("maven", help="Update top-level <version> in a Maven pom.xml")
    p_mvn.add_argument("--pom", required=True, type=pathlib.Path, help="Path to pom.xml")
    p_mvn.add_argument("--version", required=True, help="Release version (e.g. 0.2.0)")

    p_py = sub.add_parser("pyproject", help="Update [project].version in a pyproject.toml")
    p_py.add_argument(
        "--file", required=True, type=pathlib.Path, help="Path to pyproject.toml"
    )
    p_py.add_argument("--version", required=True, help="Release version (e.g. 0.2.0)")

    args = parser.parse_args()
    try:
        if args.kind == "maven":
            set_maven_version(args.pom, args.version)
            print(f"Updated {args.pom} project version -> {args.version}")
        elif args.kind == "pyproject":
            set_pyproject_version(args.file, args.version)
            print(f"Updated {args.file} [project].version -> {args.version}")
    except (ValueError, ET.ParseError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
