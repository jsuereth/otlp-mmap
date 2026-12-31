#!/usr/bin/env python3
"""Unit tests for scripts/bump_version.py.

Verifies that:
  * ``python3 scripts/bump_version.py --check`` passes against the current repo.
  * ``--set 0.3.0`` updates every tracked manifest, lockfile, POM, Cargo.toml,
    telemetry schema, security policy, Helm chart, K8s manifest, and doc file
    in an isolated temporary copy with zero stale ``0.2.0`` / ``0.2.x`` drift.
  * ``--check`` passes on the bumped copy and fails on targeted single-file drift.
  * ``--bump patch|minor|major`` and ``--dry-run`` behave as expected.

Zero third-party dependencies (Python 3.11+ standard library only).
"""

from __future__ import annotations

import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
import xml.etree.ElementTree as ET

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import bump_version  # noqa: E402


REQUIRED_TRACKED_PATHS = {
    "VERSION",
    "rust/Cargo.toml",
    "tests/equivalence/runners/rust/Cargo.toml",
    "rust/crates/otlp-mmap-pybindings/pyproject.toml",
    "sdk/python/pyproject.toml",
    "sdk/python/src/otlp_mmap_sdk/_version.py",
    "sdk/nodejs/package.json",
    "sdk/nodejs/package-lock.json",
    "demos/vs-pure-sdk/nodejs-server/package.json",
    "demos/vs-pure-sdk/nodejs-server/package-lock.json",
    "tests/equivalence/runners/nodejs/package.json",
    "tests/equivalence/runners/nodejs/package-lock.json",
    "sdk/java/pom.xml",
    "demos/vs-pure-sdk/java-server/pom.xml",
    "tests/equivalence/runners/java/pom.xml",
    "sdk/go/otel/resource.go",
    "deploy/helm/otlp-mmap-collector/Chart.yaml",
    "deploy/helm/otlp-mmap-collector/values.yaml",
    "deploy/k8s/daemonset.yaml",
    "spec/telemetry/registry/manifest.yaml",
    "rust/crates/otlp-mmap-collector/src/observability_generated.rs",
    "SECURITY.md",
    "README.md",
    "RELEASING.md",
}


def _tracked_paths() -> list[str]:
    """Return the live ordered list of paths tracked by bump_version.sync_all."""
    current = bump_version.read_canonical_version(REPO_ROOT)
    return [r.path for r in bump_version.sync_all(current, root=REPO_ROOT, apply=False)]


def _copy_tracked_files(dest_root: pathlib.Path) -> list[str]:
    """Copy every tracked file from REPO_ROOT into ``dest_root`` preserving paths."""
    paths = _tracked_paths()
    for rel in paths:
        src = REPO_ROOT / rel
        dst = dest_root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    return paths


class BumpVersionTests(unittest.TestCase):
    def test_current_repo_passes_check(self) -> None:
        current = bump_version.read_canonical_version(REPO_ROOT)
        results = bump_version.sync_all(current, root=REPO_ROOT, apply=False)
        tracked_paths = {r.path for r in results}
        missing = REQUIRED_TRACKED_PATHS - tracked_paths
        self.assertEqual(missing, set(), f"Missing critical tracked paths: {sorted(missing)}")
        failures = [r for r in results if not r.ok]
        self.assertEqual(
            failures,
            [],
            f"Unexpected version drift in live repo: {failures}",
        )

    def test_cli_check_passes_on_repo(self) -> None:
        current = bump_version.read_canonical_version(REPO_ROOT)
        proc = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "bump_version.py"), "--check"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
        self.assertIn("Version parity OK:", proc.stdout)
        self.assertIn(f"match VERSION={current}", proc.stdout)

    def test_set_0_3_0_on_temp_copy_updates_all_files_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = pathlib.Path(td) / "repo"
            _copy_tracked_files(tmp_root)

            # Bump via CLI --set 0.3.0 --root <tmp_root>
            set_proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "bump_version.py"),
                    "--root",
                    str(tmp_root),
                    "--set",
                    "0.3.0",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(
                set_proc.returncode,
                0,
                f"--set failed:\nstderr:\n{set_proc.stderr}\nstdout:\n{set_proc.stdout}",
            )

            # Verify --check passes on the bumped copy
            chk_proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "bump_version.py"),
                    "--root",
                    str(tmp_root),
                    "--check",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(
                chk_proc.returncode,
                0,
                f"--check failed after --set:\nstderr:\n{chk_proc.stderr}\nstdout:\n{chk_proc.stdout}",
            )

            # Zero remaining 0.2.0 / 0.2.x references in newly-audited manifests & specs
            strict_zero_stale_files = [
                "VERSION",
                "rust/Cargo.toml",
                "tests/equivalence/runners/rust/Cargo.toml",
                "tests/equivalence/runners/java/pom.xml",
                "sdk/go/otel/resource.go",
                "sdk/python/src/otlp_mmap_sdk/_version.py",
                "tests/equivalence/runners/nodejs/package.json",
                "tests/equivalence/runners/nodejs/package-lock.json",
                "demos/vs-pure-sdk/nodejs-server/package.json",
                "demos/vs-pure-sdk/nodejs-server/package-lock.json",
                "SECURITY.md",
                "docs/kubernetes-deployment.md",
                "spec/telemetry/registry/manifest.yaml",
                "rust/crates/otlp-mmap-collector/src/observability_generated.rs",
            ]
            for rel in strict_zero_stale_files:
                text = (tmp_root / rel).read_text(encoding="utf-8")
                self.assertNotIn("0.2.0", text, f"Stale 0.2.0 left behind in {rel}")
                self.assertNotIn("0.2.x", text, f"Stale 0.2.x left behind in {rel}")

            # Verify Helm OCI and attestation commands in docs/kubernetes-deployment.md & RELEASING.md
            k8s_doc_text = (tmp_root / "docs/kubernetes-deployment.md").read_text(encoding="utf-8")
            self.assertIn(
                "oci://ghcr.io/jsuereth/charts/otlp-mmap-collector \\\n  --version 0.3.0",
                k8s_doc_text,
            )
            releasing_text = (tmp_root / "RELEASING.md").read_text(encoding="utf-8")
            self.assertIn(
                "helm pull oci://ghcr.io/jsuereth/charts/otlp-mmap-collector --version 0.3.0",
                releasing_text,
            )
            self.assertIn(
                "gh attestation verify oci://ghcr.io/jsuereth/charts/otlp-mmap-collector:0.3.0 --repo jsuereth/otlp-mmap",
                releasing_text,
            )
            self.assertIn(
                "gh release download v0.3.0 --repo jsuereth/otlp-mmap",
                releasing_text,
            )

            # Semantic verification of Java equivalence runner POM (both runner + SDK dep)
            pom_tree = ET.parse(tmp_root / "tests/equivalence/runners/java/pom.xml")
            pom_root = pom_tree.getroot()
            ns = {"m": "http://maven.apache.org/POM/4.0.0"}
            self.assertEqual(pom_root.findtext("m:version", namespaces=ns), "0.3.0-SNAPSHOT")
            sdk_dep_versions = [
                dep.findtext("m:version", namespaces=ns)
                for dep in pom_root.findall("m:dependencies/m:dependency", namespaces=ns)
                if dep.findtext("m:artifactId", namespaces=ns) == "otlp-mmap-sdk"
            ]
            self.assertEqual(sdk_dep_versions, ["0.3.0-SNAPSHOT"])

            # Semantic verification of Node.js equivalence runner & demo lockfiles
            for rel, local_key in [
                ("tests/equivalence/runners/nodejs/package-lock.json", "../../../../sdk/nodejs"),
                ("demos/vs-pure-sdk/nodejs-server/package-lock.json", "../../../sdk/nodejs"),
            ]:
                lock = json.loads((tmp_root / rel).read_text(encoding="utf-8"))
                self.assertEqual(lock["version"], "0.3.0", rel)
                self.assertEqual(lock["packages"][""]["version"], "0.3.0", rel)
                self.assertEqual(lock["packages"][local_key]["version"], "0.3.0", rel)

            # Semantic verification of Go SDK fallback Version constant
            go_res_text = (tmp_root / "sdk/go/otel/resource.go").read_text(encoding="utf-8")
            self.assertIn('Version = "0.3.0"', go_res_text)

            # Semantic verification of Python SDK single-source-of-truth _version.py
            py_ver_text = (
                tmp_root / "sdk/python/src/otlp_mmap_sdk/_version.py"
            ).read_text(encoding="utf-8")
            self.assertIn('__version__ = "0.3.0"', py_ver_text)

            # Semantic verification of Rust equivalence runner Cargo.toml
            with (tmp_root / "tests/equivalence/runners/rust/Cargo.toml").open("rb") as fh:
                runner_toml = tomllib.load(fh)
            self.assertEqual(runner_toml["package"]["version"], "0.3.0")

            # Semantic verification of SECURITY.md minor series row
            sec_text = (tmp_root / "SECURITY.md").read_text(encoding="utf-8")
            self.assertIn("| `0.3.x` (`main`) |", sec_text)

            # Semantic verification of Weaver telemetry manifest & generated Rust schema URL
            manifest_text = (tmp_root / "spec/telemetry/registry/manifest.yaml").read_text(
                encoding="utf-8"
            )
            self.assertIn(
                "schema_url: https://jsuereth.github.io/otlp-mmap/schemas/0.3.0",
                manifest_text,
            )
            obs_text = (
                tmp_root / "rust/crates/otlp-mmap-collector/src/observability_generated.rs"
            ).read_text(encoding="utf-8")
            self.assertIn(
                "// Schema URL: https://jsuereth.github.io/otlp-mmap/schemas/0.3.0",
                obs_text,
            )
            self.assertIn(
                'pub const TELEMETRY_SCHEMA_URL: &str = "https://jsuereth.github.io/otlp-mmap/schemas/0.3.0";',
                obs_text,
            )

    def test_patch_and_major_bumps_update_security_series_correctly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = pathlib.Path(td) / "repo"
            _copy_tracked_files(tmp_root)

            # Patch bump: 0.2.0 -> 0.2.1 keeps SECURITY.md at 0.2.x
            results = bump_version.sync_all("0.2.1", root=tmp_root, apply=True)
            self.assertEqual([r for r in results if not r.ok], [])
            self.assertIn(
                "| `0.2.x` (`main`) |",
                (tmp_root / "SECURITY.md").read_text(encoding="utf-8"),
            )
            self.assertEqual(
                [r for r in bump_version.sync_all("0.2.1", root=tmp_root, apply=False) if not r.ok],
                [],
            )

            # Major bump: 0.2.1 -> 1.0.0 updates SECURITY.md to 1.0.x
            results = bump_version.sync_all("1.0.0", root=tmp_root, apply=True)
            self.assertEqual([r for r in results if not r.ok], [])
            self.assertIn(
                "| `1.0.x` (`main`) |",
                (tmp_root / "SECURITY.md").read_text(encoding="utf-8"),
            )
            self.assertEqual(
                [r for r in bump_version.sync_all("1.0.0", root=tmp_root, apply=False) if not r.ok],
                [],
            )

    def test_dry_run_does_not_modify_files(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = pathlib.Path(td) / "repo"
            tracked_paths = _copy_tracked_files(tmp_root)
            before = {rel: (tmp_root / rel).read_bytes() for rel in tracked_paths}

            results = bump_version.sync_all("0.3.0", root=tmp_root, apply=True, dry_run=True)
            self.assertEqual([r for r in results if not r.ok], [])
            self.assertTrue(all(r.changed for r in results))
            for rel, orig_bytes in before.items():
                self.assertEqual((tmp_root / rel).read_bytes(), orig_bytes, f"{rel} was modified")

    def test_drift_detection_catches_single_field_mismatches(self) -> None:
        cases = [
            (
                "tests/equivalence/runners/java/pom.xml",
                "<artifactId>otlp-mmap-sdk</artifactId>\n            <version>0.2.0-SNAPSHOT</version>",
                "<artifactId>otlp-mmap-sdk</artifactId>\n            <version>0.1.0-SNAPSHOT</version>",
            ),
            (
                "tests/equivalence/runners/nodejs/package-lock.json",
                '"../../../../sdk/nodejs": {\n      "name": "@jsuereth/otlp-mmap",\n      "version": "0.2.0",',
                '"../../../../sdk/nodejs": {\n      "name": "@jsuereth/otlp-mmap",\n      "version": "0.1.0",',
            ),
            (
                "demos/vs-pure-sdk/nodejs-server/package-lock.json",
                '"../../../sdk/nodejs": {\n      "name": "@jsuereth/otlp-mmap",\n      "version": "0.2.0",',
                '"../../../sdk/nodejs": {\n      "name": "@jsuereth/otlp-mmap",\n      "version": "0.1.0",',
            ),
            (
                "tests/equivalence/runners/rust/Cargo.toml",
                'version = "0.2.0"',
                'version = "0.1.0"',
            ),
            (
                "sdk/go/otel/resource.go",
                'Version = "0.2.0"',
                'Version = "0.1.0"',
            ),
            (
                "sdk/python/src/otlp_mmap_sdk/_version.py",
                '__version__ = "0.2.0"',
                '__version__ = "0.1.0"',
            ),
            (
                "SECURITY.md",
                "| `0.2.x` (`main`) |",
                "| `0.1.x` (`main`) |",
            ),
            (
                "spec/telemetry/registry/manifest.yaml",
                "schema_url: https://jsuereth.github.io/otlp-mmap/schemas/0.2.0",
                "schema_url: https://jsuereth.github.io/otlp-mmap/schemas/0.1.0",
            ),
            (
                "docs/kubernetes-deployment.md",
                "oci://ghcr.io/jsuereth/charts/otlp-mmap-collector \\\n  --version 0.2.0",
                "oci://ghcr.io/jsuereth/charts/otlp-mmap-collector \\\n  --version 0.1.0",
            ),
            (
                "RELEASING.md",
                "oci://ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0",
                "oci://ghcr.io/jsuereth/charts/otlp-mmap-collector:0.1.0",
            ),
            (
                "rust/crates/otlp-mmap-collector/src/observability_generated.rs",
                'pub const TELEMETRY_SCHEMA_URL: &str = "https://jsuereth.github.io/otlp-mmap/schemas/0.2.0";',
                'pub const TELEMETRY_SCHEMA_URL: &str = "https://jsuereth.github.io/otlp-mmap/schemas/0.1.0";',
            ),
        ]

        for rel, old, bad in cases:
            with self.subTest(file=rel), tempfile.TemporaryDirectory() as td:
                tmp_root = pathlib.Path(td) / "repo"
                _copy_tracked_files(tmp_root)
                target = tmp_root / rel
                content = target.read_text(encoding="utf-8")
                self.assertIn(old, content, f"Test fixture mismatch for {rel}")
                target.write_text(content.replace(old, bad, 1), encoding="utf-8", newline="")

                check_results = bump_version.sync_all("0.2.0", root=tmp_root, apply=False)
                failed_paths = [r.path for r in check_results if not r.ok]
                self.assertEqual(failed_paths, [rel])

                # Applying --set 0.2.0 repairs the single-field drift cleanly
                repair_results = bump_version.sync_all("0.2.0", root=tmp_root, apply=True)
                self.assertEqual([r for r in repair_results if not r.ok], [])
                recheck = bump_version.sync_all("0.2.0", root=tmp_root, apply=False)
                self.assertEqual([r for r in recheck if not r.ok], [])


if __name__ == "__main__":
    unittest.main()
