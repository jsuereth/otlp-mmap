#!/usr/bin/env python3
"""Unit tests for validate_k8s_collector_configs.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import validate_k8s_collector_configs as k8s_cfg  # noqa: E402


class TestExtractCollectorConfig(unittest.TestCase):
    """Verify ConfigMap extraction from multi-document K8s manifests."""

    def test_valid_single_configmap_ignores_other_kinds_and_empty_docs(self) -> None:
        rendered = """
---
apiVersion: v1
kind: Namespace
metadata:
  name: observability
---
---
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: otlp-mmap-collector
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: unrelated-cm
data:
  other.yaml: "ignored: true"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: otlp-mmap-collector-config
data:
  config.yaml: |
    file_format: "1.0"
    log_level: info
"""
        extracted = k8s_cfg.extract_collector_config_from_manifests(
            rendered, source_label="test-manifests"
        )
        self.assertIn('file_format: "1.0"', extracted)
        self.assertIn("log_level: info", extracted)

    def test_missing_configmap_raises(self) -> None:
        rendered = """
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: otlp-mmap-collector
"""
        with self.assertRaisesRegex(ValueError, "found 0"):
            k8s_cfg.extract_collector_config_from_manifests(rendered, source_label="empty")

    def test_duplicate_configmaps_raise(self) -> None:
        rendered = """
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-a
data:
  config.yaml: |
    file_format: "1.0"
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-b
data:
  config.yaml: |
    file_format: "1.0"
"""
        with self.assertRaisesRegex(ValueError, "found 2"):
            k8s_cfg.extract_collector_config_from_manifests(rendered, source_label="dup")

    def test_empty_config_payload_raises(self) -> None:
        rendered = """
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm-empty
data:
  config.yaml: "   "
"""
        with self.assertRaisesRegex(ValueError, "non-empty string"):
            k8s_cfg.extract_collector_config_from_manifests(rendered, source_label="blank")


class TestRunValidation(unittest.TestCase):
    """Verify end-to-end orchestration calls collector --validate-config on all 3 configs."""

    def test_run_validation_invokes_collector_on_direct_kustomize_and_helm(self) -> None:
        cm_yaml = (
            "apiVersion: v1\n"
            "kind: ConfigMap\n"
            "metadata:\n"
            "  name: otlp-mmap-collector-config\n"
            "data:\n"
            "  config.yaml: |\n"
            '    file_format: "1.0"\n'
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            direct = root / "direct.yaml"
            direct.write_text('file_format: "1.0"\n', encoding="utf-8")
            fake_bin = root / "otlp-mmap-collector"
            temp_out = root / "out"

            with (
                mock.patch.object(k8s_cfg, "render_manifests", return_value=cm_yaml) as m_render,
                mock.patch.object(k8s_cfg, "validate_config_file") as m_validate,
            ):
                rc = k8s_cfg.main(
                    [
                        "--collector-bin",
                        str(fake_bin),
                        "--direct-config",
                        str(direct),
                        "--kustomize-dir",
                        "deploy/k8s",
                        "--helm-chart",
                        "deploy/helm/otlp-mmap-collector",
                        "--helm-release",
                        "otlp-mmap",
                        "--temp-dir",
                        str(temp_out),
                    ]
                )

            self.assertEqual(rc, 0)
            self.assertEqual(
                m_render.call_args_list,
                [
                    mock.call(["kubectl", "kustomize", "deploy/k8s"]),
                    mock.call(["helm", "template", "otlp-mmap", "deploy/helm/otlp-mmap-collector"]),
                ],
            )
            self.assertEqual(
                m_validate.call_args_list,
                [
                    mock.call(fake_bin, direct),
                    mock.call(fake_bin, temp_out / "kustomize-collector-config.yaml"),
                    mock.call(fake_bin, temp_out / "helm-collector-config.yaml"),
                ],
            )
            self.assertEqual(
                (temp_out / "kustomize-collector-config.yaml").read_text(encoding="utf-8"),
                'file_format: "1.0"\n',
            )
            self.assertEqual(
                (temp_out / "helm-collector-config.yaml").read_text(encoding="utf-8"),
                'file_format: "1.0"\n',
            )


if __name__ == "__main__":
    unittest.main()
