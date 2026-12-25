#!/usr/bin/env python3
"""Unit tests for validate_repo_configs.py."""

from __future__ import annotations

import pathlib
import sys
import tempfile
import unittest

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import validate_repo_configs as validator  # noqa: E402


class TestWorkflowActionPinning(unittest.TestCase):
    """Verify 40-char commit SHA pinning enforcement for GitHub Actions."""

    def test_pinned_40_char_sha_passes(self) -> None:
        workflow = """
        jobs:
          build:
            steps:
              - name: Checkout
                uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
              - uses: actions/setup-python@5fda3b95a4ea91299a34e894583c3862153e4b97
        """
        self.assertEqual(validator.find_unpinned_action_refs(workflow), [])

    def test_local_actions_and_reusable_workflows_pass(self) -> None:
        workflow = """
        jobs:
          build:
            uses: ./.github/workflows/conformance.yml
          cache:
            steps:
              - name: Restore cache
                uses: ./.github/actions/setup-maven-cache
        """
        self.assertEqual(validator.find_unpinned_action_refs(workflow), [])

    def test_mutable_tag_fails(self) -> None:
        workflow = (
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - uses: actions/checkout@v4\n"
            "      - name: Setup\n"
            "        uses: actions/setup-node@main\n"
        )
        self.assertEqual(
            validator.find_unpinned_action_refs(workflow),
            [
                (4, "actions/checkout@v4"),
                (6, "actions/setup-node@main"),
            ],
        )

    def test_short_or_non_hex_sha_fails(self) -> None:
        workflow = (
            "steps:\n"
            "  - uses: actions/checkout@3d3c42e\n"
            "  - uses: actions/checkout@3D3C42E5AAC5BA805825DA76410C181273BA90B1\n"
            "  - uses: actions/checkout@zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\n"
        )
        unpinned = validator.find_unpinned_action_refs(workflow)
        self.assertEqual(len(unpinned), 3)
        self.assertEqual([lineno for lineno, _ in unpinned], [2, 3, 4])

    def test_validate_workflow_action_pins_raises_on_unpinned(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            wf = root / ".github" / "workflows" / "bad.yml"
            wf.parent.mkdir(parents=True)
            wf.write_text("steps:\n  - uses: actions/checkout@v4\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, r"bad\.yml:2.*actions/checkout@v4"):
                validator.validate_workflow_action_pins([wf], repo_root=root)


class TestYamlAndJsonValidation(unittest.TestCase):
    """Verify YAML/JSON validation helpers."""

    def test_discover_yaml_skips_helm_templates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            values = root / "deploy" / "helm" / "chart" / "values.yaml"
            tmpl = root / "deploy" / "helm" / "chart" / "templates" / "configmap.yaml"
            values.parent.mkdir(parents=True)
            tmpl.parent.mkdir(parents=True)
            values.write_text("key: value\n", encoding="utf-8")
            tmpl.write_text("data: {{ .Values.key }}\n", encoding="utf-8")
            discovered = validator.discover_yaml_files(root)
            self.assertEqual(discovered, [values])

    def test_invalid_yaml_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            bad = root / "bad.yaml"
            bad.write_text("a: [1, 2\n", encoding="utf-8")
            with self.assertRaises(Exception):
                validator.validate_yaml_files([bad], repo_root=root)

    def test_invalid_json_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            bad = root / "bad.json"
            bad.write_text('{"a": 1,}', encoding="utf-8")
            with self.assertRaises(Exception):
                validator.validate_json_files([bad], repo_root=root)


if __name__ == "__main__":
    unittest.main()
