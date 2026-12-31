#!/usr/bin/env python3
"""Single-source-of-truth version manager and CI parity checker for OTLP-MMAP.

Reads the canonical semantic version from the root ``VERSION`` file and either:
  * verifies every SDK manifest, Helm chart, Kustomize manifest, and versioned
    documentation snippet matches ``VERSION`` (``--check``), or
  * atomically updates ``VERSION`` and all tracked files to a new version
    (``--set X.Y.Z`` or ``--bump patch|minor|major``).

Zero third-party dependencies (Python 3.11+ standard library only).

Examples:
    python3 scripts/bump_version.py --check
    python3 scripts/bump_version.py --bump patch --dry-run
    python3 scripts/bump_version.py --set 0.3.0
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
import tomllib
import xml.etree.ElementTree as ET
from dataclasses import dataclass

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
VERSION_FILE = REPO_ROOT / "VERSION"
SEMVER_RE = re.compile(r"^([0-9]+)\.([0-9]+)\.([0-9]+)(-[0-9A-Za-z.-]+)?$")
# Matches any semver string in anchored contexts when rewriting/checking.
ANY_VER = r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?"
POM_NS = "{http://maven.apache.org/POM/4.0.0}"


@dataclass
class CheckResult:
    path: str
    ok: bool
    message: str
    changed: bool = False


def read_canonical_version(root: pathlib.Path = REPO_ROOT) -> str:
    vf = root / "VERSION"
    if not vf.is_file():
        raise ValueError(f"Missing canonical version file: {vf}")
    ver = vf.read_text(encoding="utf-8").strip()
    if not SEMVER_RE.match(ver):
        raise ValueError(f"Invalid semver in {vf}: '{ver}' (expected X.Y.Z)")
    return ver


def compute_bumped_version(current: str, part: str) -> str:
    m = SEMVER_RE.match(current)
    if not m:
        raise ValueError(f"Invalid current semver '{current}'")
    major, minor, patch = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if part == "major":
        return f"{major + 1}.0.0"
    if part == "minor":
        return f"{major}.{minor + 1}.0"
    if part == "patch":
        return f"{major}.{minor}.{patch + 1}"
    raise ValueError(f"Unknown bump kind: {part}")


def _regex_sync(
    rel_path: str,
    rules: list[tuple[str, str, int | None]],
    *,
    root: pathlib.Path,
    apply: bool,
    dry_run: bool,
) -> CheckResult:
    """Apply or check anchored regex substitutions on a text file.

    Each rule is ``(pattern, replacement, expected_min_matches)``.
    """
    path = root / rel_path
    if not path.is_file():
        return CheckResult(rel_path, False, "file not found")

    original = path.read_text(encoding="utf-8")
    updated = original
    for idx, (pattern, repl, expected_min) in enumerate(rules):
        new_text, count = re.subn(pattern, repl, updated, flags=re.MULTILINE)
        if expected_min is not None and count < expected_min:
            return CheckResult(
                rel_path,
                False,
                f"rule #{idx + 1} matched {count} time(s), expected >= {expected_min}",
            )
        updated = new_text

    if updated == original:
        return CheckResult(rel_path, True, "in sync", changed=False)

    if apply:
        if not dry_run:
            path.write_text(updated, encoding="utf-8", newline="")
        verb = "would update" if dry_run else "updated"
        return CheckResult(rel_path, True, verb, changed=True)

    return CheckResult(rel_path, False, "out of sync with VERSION", changed=True)


def _sync_json_version(
    rel_path: str,
    version: str,
    *,
    is_lockfile: bool = False,
    extra_package_keys: tuple[str, ...] = (),
    root: pathlib.Path,
    apply: bool,
    dry_run: bool,
) -> CheckResult:
    path = root / rel_path
    if not path.is_file():
        return CheckResult(rel_path, False, "file not found")

    original = path.read_text(encoding="utf-8")
    data = json.loads(original)
    mismatches: list[str] = []

    if data.get("version") != version:
        mismatches.append(f'top-level "version"={data.get("version")!r} != {version!r}')
    if is_lockfile:
        packages = data.get("packages", {})
        for pkg_key in ("", *extra_package_keys):
            pkg_entry = packages.get(pkg_key)
            if not isinstance(pkg_entry, dict):
                mismatches.append(f"missing packages[{pkg_key!r}] entry")
            elif pkg_entry.get("version") != version:
                mismatches.append(
                    f'packages[{pkg_key!r}].version={pkg_entry.get("version")!r} != {version!r}'
                )

    if not mismatches:
        return CheckResult(rel_path, True, "in sync", changed=False)

    if not apply:
        return CheckResult(rel_path, False, "; ".join(mismatches), changed=True)

    # Preserve indentation & formatting via targeted anchored replacements.
    updated, top_count = re.subn(
        rf'^(\s*"version"\s*:\s*"){ANY_VER}(")',
        rf"\g<1>{version}\g<2>",
        original,
        count=1,
        flags=re.MULTILINE,
    )
    if top_count != 1:
        return CheckResult(
            rel_path, False, 'failed to locate top-level "version" field', changed=False
        )

    if is_lockfile:
        for pkg_key in ("", *extra_package_keys):
            updated, pkg_count = re.subn(
                rf'^(\s*"{re.escape(pkg_key)}"\s*:\s*\{{[^{{}}]*?"version"\s*:\s*"){ANY_VER}(")',
                rf"\g<1>{version}\g<2>",
                updated,
                count=1,
                flags=re.MULTILINE | re.DOTALL,
            )
            if pkg_count != 1:
                return CheckResult(
                    rel_path,
                    False,
                    f"failed to locate packages[{pkg_key!r}].version field",
                    changed=False,
                )

    # Re-parse to guarantee valid JSON and exact expected values.
    verified = json.loads(updated)
    if verified.get("version") != version:
        return CheckResult(
            rel_path, False, "post-edit JSON verification failed (top-level)", changed=False
        )
    if is_lockfile:
        v_pkgs = verified.get("packages", {})
        for pkg_key in ("", *extra_package_keys):
            if v_pkgs.get(pkg_key, {}).get("version") != version:
                return CheckResult(
                    rel_path,
                    False,
                    f"post-edit JSON verification failed (packages[{pkg_key!r}])",
                    changed=False,
                )
    if not dry_run:
        path.write_text(updated, encoding="utf-8", newline="")
    return CheckResult(
        rel_path, True, "would update" if dry_run else "updated", changed=True
    )


def _sync_maven_pom(
    rel_path: str,
    version: str,
    *,
    also_update_sdk_dep: bool = False,
    root: pathlib.Path,
    apply: bool,
    dry_run: bool,
) -> CheckResult:
    """Sync `<version>X.Y.Z-SNAPSHOT</version>` in Maven POMs."""
    snap = f"{version}-SNAPSHOT"
    rules: list[tuple[str, str, int | None]] = [
        (
            rf"(<artifactId>otlp-mmap-[^<]+</artifactId>\s*<version>){ANY_VER}(</version>)",
            rf"\g<1>{snap}\g<2>",
            2 if also_update_sdk_dep else 1,
        )
    ]
    res = _regex_sync(rel_path, rules, root=root, apply=apply, dry_run=dry_run)
    if res.ok and apply and not dry_run:
        # Verify resulting XML parses cleanly.
        ET.parse(root / rel_path)
    return res


def sync_all(
    version: str,
    *,
    root: pathlib.Path = REPO_ROOT,
    apply: bool = False,
    dry_run: bool = False,
) -> list[CheckResult]:
    """Check or update every versioned manifest, chart, K8s YAML, telemetry schema, and doc file."""
    sem = SEMVER_RE.match(version)
    if not sem:
        raise ValueError(f"Invalid semver '{version}' (expected X.Y.Z)")

    tag = f"v{version}"
    minor_series = f"{sem.group(1)}.{sem.group(2)}.x"
    results: list[CheckResult] = []

    # 0. Root VERSION file
    vf = root / "VERSION"
    cur_vf = vf.read_text(encoding="utf-8").strip() if vf.is_file() else ""
    if cur_vf == version:
        results.append(CheckResult("VERSION", True, "in sync", changed=False))
    elif apply:
        if not dry_run:
            vf.write_text(f"{version}\n", encoding="utf-8", newline="\n")
        results.append(
            CheckResult(
                "VERSION", True, "would update" if dry_run else "updated", changed=True
            )
        )
    else:
        results.append(
            CheckResult("VERSION", False, f"found '{cur_vf}', expected '{version}'", True)
        )

    # 1. Rust workspace & equivalence runner Cargo.toml
    res = _regex_sync(
        "rust/Cargo.toml",
        [
            (
                rf'(\[workspace\.package\]\r?\nversion\s*=\s*"){ANY_VER}(")',
                rf"\g<1>{version}\g<2>",
                1,
            )
        ],
        root=root,
        apply=apply,
        dry_run=dry_run,
    )
    if res.ok and apply and not dry_run:
        with (root / "rust/Cargo.toml").open("rb") as fh:
            parsed = tomllib.load(fh)
        assert parsed["workspace"]["package"]["version"] == version
    results.append(res)

    res_rust_runner = _regex_sync(
        "tests/equivalence/runners/rust/Cargo.toml",
        [
            (
                rf'(\[package\](?:\r?\n(?!\[)[^\r\n]*)*?\r?\nversion\s*=\s*"){ANY_VER}(")',
                rf"\g<1>{version}\g<2>",
                1,
            )
        ],
        root=root,
        apply=apply,
        dry_run=dry_run,
    )
    if res_rust_runner.ok and apply and not dry_run:
        with (root / "tests/equivalence/runners/rust/Cargo.toml").open("rb") as fh:
            parsed = tomllib.load(fh)
        assert parsed["package"]["version"] == version
    results.append(res_rust_runner)

    # 2. Python PyO3 & pure-Python manifests
    results.append(
        _regex_sync(
            "rust/crates/otlp-mmap-pybindings/pyproject.toml",
            [(rf'^(version\s*=\s*"){ANY_VER}(")', rf"\g<1>{version}\g<2>", 1)],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _regex_sync(
            "sdk/python/pyproject.toml",
            [
                (
                    rf'("otlp-mmap-pybindings>=){ANY_VER}(")',
                    rf"\g<1>{version}\g<2>",
                    1,
                ),
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _regex_sync(
            "sdk/python/src/otlp_mmap_sdk/_version.py",
            [(rf'^(__version__\s*=\s*"){ANY_VER}(")', rf"\g<1>{version}\g<2>", 1)],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 3. Node.js SDK, demo server & equivalence runner package manifests
    results.append(
        _sync_json_version(
            "sdk/nodejs/package.json",
            version,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_json_version(
            "sdk/nodejs/package-lock.json",
            version,
            is_lockfile=True,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_json_version(
            "demos/vs-pure-sdk/nodejs-server/package.json",
            version,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_json_version(
            "demos/vs-pure-sdk/nodejs-server/package-lock.json",
            version,
            is_lockfile=True,
            extra_package_keys=("../../../sdk/nodejs",),
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_json_version(
            "tests/equivalence/runners/nodejs/package.json",
            version,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_json_version(
            "tests/equivalence/runners/nodejs/package-lock.json",
            version,
            is_lockfile=True,
            extra_package_keys=("../../../../sdk/nodejs",),
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 4. Java SDK, demo server & equivalence runner Maven POMs
    results.append(
        _sync_maven_pom(
            "sdk/java/pom.xml",
            version,
            also_update_sdk_dep=False,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_maven_pom(
            "demos/vs-pure-sdk/java-server/pom.xml",
            version,
            also_update_sdk_dep=True,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _sync_maven_pom(
            "tests/equivalence/runners/java/pom.xml",
            version,
            also_update_sdk_dep=True,
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 4b. Go SDK fallback Version constant (Rust/Java/Python/Node.js derive version from their manifests)
    results.append(
        _regex_sync(
            "sdk/go/otel/resource.go",
            [(rf'^(\s*Version\s*=\s*"){ANY_VER}(")', rf"\g<1>{version}\g<2>", 1)],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 5. Helm chart & Kubernetes manifests
    results.append(
        _regex_sync(
            "deploy/helm/otlp-mmap-collector/Chart.yaml",
            [
                (rf"^(version:\s*){ANY_VER}(\r?)$", rf"\g<1>{version}\g<2>", 1),
                (rf'^(appVersion:\s*"){ANY_VER}("\r?)$', rf"\g<1>{version}\g<2>", 1),
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _regex_sync(
            "deploy/helm/otlp-mmap-collector/values.yaml",
            [
                (
                    rf"(repository:\s*ghcr\.io/jsuereth/otlp-mmap-(?:csi-driver|collector)\r?\n\s*tag:\s*)v{ANY_VER}",
                    rf"\g<1>{tag}",
                    2,
                )
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _regex_sync(
            "deploy/k8s/daemonset.yaml",
            [
                (
                    rf"(ghcr\.io/jsuereth/otlp-mmap-(?:collector|csi-driver):)v{ANY_VER}",
                    rf"\g<1>{tag}",
                    2,
                )
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 6. Weaver self-observability telemetry schema & generated Rust schema URL
    results.append(
        _regex_sync(
            "spec/telemetry/registry/manifest.yaml",
            [
                (
                    rf"^(schema_url:\s*https://jsuereth\.github\.io/otlp-mmap/schemas/){ANY_VER}(\r?)$",
                    rf"\g<1>{version}\g<2>",
                    1,
                )
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )
    results.append(
        _regex_sync(
            "rust/crates/otlp-mmap-collector/src/observability_generated.rs",
            [
                (
                    rf"^(// Schema URL:\s*https://jsuereth\.github\.io/otlp-mmap/schemas/){ANY_VER}(\r?)$",
                    rf"\g<1>{version}\g<2>",
                    1,
                ),
                (
                    rf'^(pub const TELEMETRY_SCHEMA_URL:\s*&str\s*=\s*"https://jsuereth\.github\.io/otlp-mmap/schemas/){ANY_VER}(";\r?)$',
                    rf"\g<1>{version}\g<2>",
                    1,
                ),
            ],
            root=root,
            apply=apply,
            dry_run=dry_run,
        )
    )

    # 7. Versioned documentation, security policy & install snippets
    doc_specs: list[tuple[str, list[tuple[str, str, int | None]]]] = [
        (
            "SECURITY.md",
            [
                (
                    r"^(\|\s*`)[0-9]+\.[0-9]+\.x(`\s*\(`main`\)\s*\|)",
                    rf"\g<1>{minor_series}\g<2>",
                    1,
                )
            ],
        ),
        (
            "docs/deploying-the-collector.md",
            [(rf"(ghcr\.io/jsuereth/otlp-mmap-collector:)v{ANY_VER}", rf"\g<1>{tag}", 2)],
        ),
        (
            "docs/kubernetes-deployment.md",
            [
                (
                    rf"(ghcr\.io/jsuereth/otlp-mmap-(?:collector|csi-driver):)v{ANY_VER}",
                    rf"\g<1>{tag}",
                    5,
                ),
                (
                    rf"(oci://ghcr\.io/jsuereth/charts/otlp-mmap-collector(?:\s*\\\r?\n\s*|\s+)--version\s+){ANY_VER}",
                    rf"\g<1>{version}",
                    2,
                ),
            ],
        ),
        (
            "docs/sdks/go.md",
            [(rf"(github\.com/jsuereth/otlp-mmap/sdk/go@)v{ANY_VER}", rf"\g<1>{tag}", 1)],
        ),
        (
            "docs/sdks/rust.md",
            [
                (
                    rf'(github\.com/jsuereth/otlp-mmap\.git",\s*tag\s*=\s*")v{ANY_VER}(")',
                    rf"\g<1>{tag}\g<2>",
                    1,
                )
            ],
        ),
        (
            "docs/sdks/java.md",
            [
                (rf"(<version>){ANY_VER}(</version>)", rf"\g<1>{version}\g<2>", 1),
                (rf"(the released `){ANY_VER}(` JAR)", rf"\g<1>{version}\g<2>", 1),
            ],
        ),
        (
            "docs/sdks/python.md",
            [(rf"(otlp-mmap-sdk==){ANY_VER}", rf"\g<1>{version}", 2)],
        ),
        (
            "docs/sdks/nodejs.md",
            [
                (
                    rf"(releases/download/)v{ANY_VER}(/jsuereth-otlp-mmap-){ANY_VER}(\.tgz)",
                    rf"\g<1>{tag}\g<2>{version}\g<3>",
                    1,
                ),
                (rf"(the prebuilt `){ANY_VER}(` release tarball)", rf"\g<1>{version}\g<2>", 1),
            ],
        ),
        (
            "README.md",
            [
                (rf"(releases/tag/)v{ANY_VER}", rf"\g<1>{tag}", 1),
                (rf"(ghcr\.io/jsuereth/otlp-mmap-collector:)v{ANY_VER}", rf"\g<1>{tag}", 3),
                (rf"(Install Released Artifact \(`)v{ANY_VER}(`\))", rf"\g<1>{tag}\g<2>", 1),
                (
                    rf'(github\.com/jsuereth/otlp-mmap\.git",\s*tag\s*=\s*")v{ANY_VER}(")',
                    rf"\g<1>{tag}\g<2>",
                    1,
                ),
                (rf"(github\.com/jsuereth/otlp-mmap/sdk/go@)v{ANY_VER}", rf"\g<1>{tag}", 1),
                (rf"(com\.github\.jsuereth:otlp-mmap-sdk:){ANY_VER}", rf"\g<1>{version}", 1),
                (rf"(otlp-mmap-sdk==){ANY_VER}", rf"\g<1>{version}", 1),
                (
                    rf"(releases/download/)v{ANY_VER}(/jsuereth-otlp-mmap-){ANY_VER}(\.tgz)",
                    rf"\g<1>{tag}\g<2>{version}\g<3>",
                    1,
                ),
            ],
        ),
        (
            "RELEASING.md",
            [
                (
                    rf"(ghcr\.io/jsuereth/otlp-mmap-(?:collector|csi-driver):)v{ANY_VER}",
                    rf"\g<1>{tag}",
                    6,
                ),
                (
                    rf"(oci://ghcr\.io/jsuereth/charts/otlp-mmap-collector(?:\s*\\\r?\n\s*|\s+)--version\s+){ANY_VER}",
                    rf"\g<1>{version}",
                    1,
                ),
                (
                    rf"(oci://ghcr\.io/jsuereth/charts/otlp-mmap-collector:){ANY_VER}",
                    rf"\g<1>{version}",
                    1,
                ),
                (
                    rf"(otlp-mmap-collector-){ANY_VER}(\.tgz)",
                    rf"\g<1>{version}\g<2>",
                    2,
                ),
                (rf"(github\.com/jsuereth/otlp-mmap/sdk/go@)v{ANY_VER}", rf"\g<1>{tag}", 1),
                (
                    rf'(github\.com/jsuereth/otlp-mmap\.git",\s*tag\s*=\s*")v{ANY_VER}(")',
                    rf"\g<1>{tag}\g<2>",
                    1,
                ),
                (
                    rf"(otlp-mmap-sdk/){ANY_VER}(/otlp-mmap-sdk-){ANY_VER}(\.jar(?:\.sha(?:256|512))?)",
                    rf"\g<1>{version}\g<2>{version}\g<3>",
                    3,
                ),
                (rf"(otlp-mmap-sdk==){ANY_VER}", rf"\g<1>{version}", 1),
                (
                    rf"(releases/download/)v{ANY_VER}(/jsuereth-otlp-mmap-){ANY_VER}(\.tgz)",
                    rf"\g<1>{tag}\g<2>{version}\g<3>",
                    1,
                ),
                (rf"(releases/tag/)v{ANY_VER}", rf"\g<1>{tag}", 1),
                (rf"(gh release download )v{ANY_VER}", rf"\g<1>{tag}", 1),
            ],
        ),
    ]
    for rel_path, rules in doc_specs:
        results.append(
            _regex_sync(rel_path, rules, root=root, apply=apply, dry_run=dry_run)
        )

    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify or bump the canonical OTLP-MMAP version across all SDKs, charts, and docs."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--check",
        action="store_true",
        help="Verify all manifests, charts, and docs match root VERSION (exits non-zero on drift).",
    )
    mode.add_argument(
        "--set",
        dest="set_version",
        help="Set all tracked files to exact semver X.Y.Z (without leading 'v').",
    )
    mode.add_argument(
        "--bump",
        choices=("patch", "minor", "major"),
        help="Increment root VERSION and update all tracked files.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview changes without modifying any files.",
    )
    parser.add_argument(
        "--root",
        type=pathlib.Path,
        default=REPO_ROOT,
        help="Repository root directory (defaults to the repo containing this script).",
    )
    args = parser.parse_args()

    try:
        root = args.root.resolve()
        current = read_canonical_version(root)
        if args.check:
            target = current
            apply = False
        elif args.set_version:
            target = args.set_version.lstrip("v")
            apply = True
        else:
            target = compute_bumped_version(current, args.bump)
            apply = True

        results = sync_all(target, root=root, apply=apply, dry_run=args.dry_run)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    failures = [r for r in results if not r.ok]
    changed = [r for r in results if r.changed]

    if args.check:
        if failures:
            print(
                f"Version parity FAILED against VERSION={target} ({len(failures)} drift(s)):",
                file=sys.stderr,
            )
            for r in failures:
                print(f"  [DRIFT] {r.path}: {r.message}", file=sys.stderr)
            print(
                f"\nFix automatically with: python3 scripts/bump_version.py --set {target}",
                file=sys.stderr,
            )
            sys.exit(1)
        print(
            f"Version parity OK: all {len(results)} manifests, charts, and docs match VERSION={target}"
        )
        return

    if failures:
        for r in failures:
            print(f"  [ERROR] {r.path}: {r.message}", file=sys.stderr)
        sys.exit(1)

    prefix = "[DRY-RUN] " if args.dry_run else ""
    print(f"{prefix}Version {current} -> {target} ({len(changed)}/{len(results)} files):")
    for r in changed:
        print(f"  [{r.message.upper()}] {r.path}")
    if not args.dry_run:
        print(
            "\nNext step: refresh Cargo.lock files "
            "((cd rust && cargo update --workspace) && "
            "(cd tests/equivalence/runners/rust && cargo update --workspace)) "
            "and run CI checks (including `./scripts/sync_telemetry_schema.sh --check`)."
        )


if __name__ == "__main__":
    main()
