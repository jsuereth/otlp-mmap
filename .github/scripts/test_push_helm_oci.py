#!/usr/bin/env python3
"""Unit tests for .github/scripts/push_helm_oci.py."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import push_helm_oci  # noqa: E402

SAMPLE_DIGEST = "sha256:" + "a1b2c3d4" * 8


class PushHelmOciTests(unittest.TestCase):
    def test_normalize_registry_prefix(self) -> None:
        self.assertEqual(
            push_helm_oci.normalize_registry_prefix("oci://ghcr.io/Jsuereth/Charts/"),
            "oci://ghcr.io/jsuereth/charts",
        )
        for bad in ("https://ghcr.io/jsuereth/charts", "ghcr.io/jsuereth/charts", "oci://ghcr.io"):
            with self.assertRaises(ValueError):
                push_helm_oci.normalize_registry_prefix(bad)

    def test_strip_oci_reference_tag_preserves_registry_port(self) -> None:
        self.assertEqual(
            push_helm_oci.strip_oci_reference_tag(
                "ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0"
            ),
            "ghcr.io/jsuereth/charts/otlp-mmap-collector",
        )
        self.assertEqual(
            push_helm_oci.strip_oci_reference_tag(
                "localhost:5000/charts/otlp-mmap-collector:0.3.0-rc.1"
            ),
            "localhost:5000/charts/otlp-mmap-collector",
        )
        self.assertEqual(
            push_helm_oci.strip_oci_reference_tag(
                f"oci://ghcr.io/Jsuereth/charts/otlp-mmap-collector@{SAMPLE_DIGEST}"
            ),
            "ghcr.io/jsuereth/charts/otlp-mmap-collector",
        )

    def test_parse_helm_push_output_standard_and_noisy(self) -> None:
        output = (
            "WARNING: Kubernetes configuration file is group-readable.\n"
            "Pushed: ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0\n"
            f"Digest: {SAMPLE_DIGEST.upper().replace('SHA256:', 'sha256:')}\n"
        )
        parsed = push_helm_oci.parse_helm_push_output(output)
        self.assertEqual(
            parsed.pushed_ref, "ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0"
        )
        self.assertEqual(
            parsed.subject_name, "ghcr.io/jsuereth/charts/otlp-mmap-collector"
        )
        self.assertEqual(parsed.digest, SAMPLE_DIGEST)

    def test_parse_helm_push_output_fallback_subject_when_pushed_line_omitted(self) -> None:
        output = f"Digest: {SAMPLE_DIGEST}\n"
        parsed = push_helm_oci.parse_helm_push_output(
            output,
            fallback_subject_name="ghcr.io/jsuereth/charts/otlp-mmap-collector",
        )
        self.assertEqual(
            parsed.subject_name, "ghcr.io/jsuereth/charts/otlp-mmap-collector"
        )
        self.assertEqual(parsed.digest, SAMPLE_DIGEST)
        self.assertEqual(
            parsed.pushed_ref,
            f"ghcr.io/jsuereth/charts/otlp-mmap-collector@{SAMPLE_DIGEST}",
        )

    def test_parse_helm_push_output_rejects_missing_or_malformed_digest(self) -> None:
        for bad_output in (
            "Pushed: ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0\n",
            "Pushed: ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0\nDigest: sha256:tooshort\n",
            "Pushed: ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0\nDigest: md5:" + "0" * 32 + "\n",
        ):
            with self.assertRaises(ValueError):
                push_helm_oci.parse_helm_push_output(bad_output)

    def test_push_chart_invokes_helm_and_writes_github_output(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = pathlib.Path(td)
            chart = tmp / "otlp-mmap-collector-0.2.0.tgz"
            chart.write_bytes(b"fake-helm-tgz")
            gh_out = tmp / "github_output.txt"

            fake_proc = subprocess.CompletedProcess(
                args=["helm", "push", str(chart), "oci://ghcr.io/jsuereth/charts"],
                returncode=0,
                stdout=(
                    "Pushed: ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0\n"
                    f"Digest: {SAMPLE_DIGEST}\n"
                ),
            )
            with mock.patch.object(subprocess, "run", return_value=fake_proc) as mock_run:
                result = push_helm_oci.push_chart(
                    chart,
                    "oci://ghcr.io/Jsuereth/charts",
                    github_output=gh_out,
                )

            mock_run.assert_called_once_with(
                ["helm", "push", str(chart), "oci://ghcr.io/jsuereth/charts"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
            self.assertEqual(result.digest, SAMPLE_DIGEST)
            self.assertEqual(
                result.subject_name, "ghcr.io/jsuereth/charts/otlp-mmap-collector"
            )
            out_lines = gh_out.read_text(encoding="utf-8").splitlines()
            self.assertEqual(
                out_lines,
                [
                    f"digest={SAMPLE_DIGEST}",
                    "subject_name=ghcr.io/jsuereth/charts/otlp-mmap-collector",
                    "pushed_ref=ghcr.io/jsuereth/charts/otlp-mmap-collector:0.2.0",
                ],
            )

    def test_push_chart_fails_on_missing_file_or_nonzero_exit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = pathlib.Path(td)
            missing = tmp / "otlp-mmap-collector-0.2.0.tgz"
            with self.assertRaises(FileNotFoundError):
                push_helm_oci.push_chart(missing, "oci://ghcr.io/jsuereth/charts")

            missing.write_bytes(b"fake-helm-tgz")
            failed_proc = subprocess.CompletedProcess(
                args=["helm", "push"],
                returncode=1,
                stdout="Error: unauthorized: authentication required\n",
            )
            with mock.patch.object(subprocess, "run", return_value=failed_proc):
                with self.assertRaises(RuntimeError):
                    push_helm_oci.push_chart(missing, "oci://ghcr.io/jsuereth/charts")


if __name__ == "__main__":
    unittest.main()
