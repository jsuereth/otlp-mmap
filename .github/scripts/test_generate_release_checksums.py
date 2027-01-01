#!/usr/bin/env python3
"""Unit tests for .github/scripts/generate_release_checksums.py."""

from __future__ import annotations

import hashlib
import pathlib
import subprocess
import sys
import tempfile
import unittest

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import generate_release_checksums as checksums  # noqa: E402


def _make_full_release_assets(assets_dir: pathlib.Path, version: str = "0.2.0") -> dict[str, bytes]:
    """Populate a temporary directory with a complete set of OTLP-MMAP release assets."""
    assets_dir.mkdir(parents=True, exist_ok=True)
    files = {
        f"otlp-mmap-sdk-{version}.jar": b"java-jar-bytes",
        f"otlp-mmap-sdk-{version}.pom": b"<project>pom</project>",
        f"otlp_mmap_pybindings-{version}-cp313-cp313-manylinux_2_28_x86_64.whl": b"pyb-x86-gnu-313",
        f"otlp_mmap_pybindings-{version}-cp314-cp314-manylinux_2_28_x86_64.whl": b"pyb-x86-gnu-314",
        f"otlp_mmap_pybindings-{version}-cp313-cp313-musllinux_1_2_x86_64.whl": b"pyb-x86-musl-313",
        f"otlp_mmap_pybindings-{version}-cp314-cp314-musllinux_1_2_x86_64.whl": b"pyb-x86-musl-314",
        f"otlp_mmap_pybindings-{version}-cp313-cp313-manylinux_2_28_aarch64.whl": b"pyb-arm-gnu-313",
        f"otlp_mmap_pybindings-{version}-cp314-cp314-manylinux_2_28_aarch64.whl": b"pyb-arm-gnu-314",
        f"otlp_mmap_pybindings-{version}-cp313-cp313-musllinux_1_2_aarch64.whl": b"pyb-arm-musl-313",
        f"otlp_mmap_pybindings-{version}-cp314-cp314-musllinux_1_2_aarch64.whl": b"pyb-arm-musl-314",
        f"otlp_mmap_sdk-{version}-py3-none-any.whl": b"pure-python-sdk-wheel",
        f"jsuereth-otlp-mmap-{version}.tgz": b"nodejs-tgz-bytes",
        f"otlp-mmap-collector-{version}.tgz": b"helm-chart-tgz-bytes",
    }
    for name, payload in files.items():
        (assets_dir / name).write_bytes(payload)
    return files


class GenerateReleaseChecksumsTests(unittest.TestCase):
    def test_generates_sorted_checksums_and_passes_sha256sum_check(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            assets_dir = pathlib.Path(td) / "release-assets"
            files = _make_full_release_assets(assets_dir, version="0.2.0")

            out_path, verified = checksums.generate_checksums(
                assets_dir,
                expected_version="0.2.0",
                run_sha256sum_cli=True,
            )

            self.assertEqual(out_path, assets_dir / "SHA256SUMS.txt")
            lines = out_path.read_text(encoding="utf-8").splitlines()
            expected_sorted = sorted(files.keys())
            self.assertEqual(len(lines), len(expected_sorted))
            self.assertEqual([line.split("  ")[1] for line in lines], expected_sorted)
            self.assertNotIn("SHA256SUMS.txt", verified)

            for name, payload in files.items():
                self.assertEqual(verified[name], hashlib.sha256(payload).hexdigest())

    def test_fails_loudly_when_any_required_category_is_missing(self) -> None:
        for category, pattern in checksums.REQUIRED_ARTIFACT_CATEGORIES:
            with self.subTest(missing_category=category), tempfile.TemporaryDirectory() as td:
                assets_dir = pathlib.Path(td) / "release-assets"
                _make_full_release_assets(assets_dir, version="0.2.0")
                for path in list(assets_dir.iterdir()):
                    if pattern.match(path.name):
                        path.unlink()

                with self.assertRaisesRegex(ValueError, category):
                    checksums.generate_checksums(assets_dir, expected_version="0.2.0")

    def test_fails_on_version_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            assets_dir = pathlib.Path(td) / "release-assets"
            _make_full_release_assets(assets_dir, version="0.2.0")
            with self.assertRaisesRegex(ValueError, "Missing expected version 0.3.0 assets"):
                checksums.generate_checksums(assets_dir, expected_version="0.3.0")

    def test_verify_detects_tampered_asset(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            assets_dir = pathlib.Path(td) / "release-assets"
            _make_full_release_assets(assets_dir, version="0.2.0")
            out_path, _ = checksums.generate_checksums(assets_dir, expected_version="0.2.0")

            # Tamper with Helm chart archive after generating SHA256SUMS.txt
            (assets_dir / "otlp-mmap-collector-0.2.0.tgz").write_bytes(b"tampered-bytes")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                checksums.verify_checksums_file(assets_dir, out_path)

    def test_cli_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            assets_dir = pathlib.Path(td) / "release-assets"
            _make_full_release_assets(assets_dir, version="0.2.0")
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT_DIR / "generate_release_checksums.py"),
                    "--assets-dir",
                    str(assets_dir),
                    "--version",
                    "0.2.0",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
            self.assertIn("otlp-mmap-collector-0.2.0.tgz", proc.stdout)
            self.assertIn("Verified 13 release artifact checksums", proc.stdout)
            self.assertTrue((assets_dir / "SHA256SUMS.txt").is_file())


if __name__ == "__main__":
    unittest.main()
