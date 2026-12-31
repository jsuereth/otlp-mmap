#!/usr/bin/env python3
"""Unit tests for merge_docker_manifests.py."""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Sequence
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import merge_docker_manifests as merger  # noqa: E402

AMD64_DIGEST = "sha256:" + "a" * 64
ARM64_DIGEST = "sha256:" + "b" * 64
MERGED_DIGEST = "sha256:" + "c" * 64


def _sample_multiarch_index(*, arm_variant: str | None = "v8") -> dict[str, object]:
    arm_platform: dict[str, str] = {"os": "linux", "architecture": "arm64"}
    if arm_variant is not None:
        arm_platform["variant"] = arm_variant
    return {
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": [
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": AMD64_DIGEST,
                "size": 1234,
                "platform": {"os": "linux", "architecture": "amd64"},
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": ARM64_DIGEST,
                "size": 1235,
                "platform": arm_platform,
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": "sha256:" + "d" * 64,
                "size": 600,
                "platform": {"os": "unknown", "architecture": "unknown"},
                "annotations": {
                    "vnd.docker.reference.type": "attestation-manifest",
                    "vnd.docker.reference.digest": AMD64_DIGEST,
                },
            },
            {
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": "sha256:" + "e" * 64,
                "size": 601,
                "platform": {"os": "unknown", "architecture": "unknown"},
                "annotations": {
                    "vnd.docker.reference.type": "attestation-manifest",
                    "vnd.docker.reference.digest": ARM64_DIGEST,
                },
            },
        ],
    }


class TestValidationHelpers(unittest.TestCase):
    """Test image name, digest, and tag parsing/validation."""

    def test_validate_image_name(self) -> None:
        self.assertEqual(
            merger.validate_image_name("ghcr.io/jsuereth/otlp-mmap-collector"),
            "ghcr.io/jsuereth/otlp-mmap-collector",
        )
        self.assertEqual(
            merger.validate_image_name("localhost:5000/jsuereth/otlp-mmap-collector"),
            "localhost:5000/jsuereth/otlp-mmap-collector",
        )
        for bad in (
            "",
            "   ",
            "ghcr.io/jsuereth/otlp-mmap-collector:latest",
            f"ghcr.io/jsuereth/otlp-mmap-collector@{AMD64_DIGEST}",
            "ghcr.io/jsuereth/otlp mmap",
        ):
            with self.assertRaises(ValueError):
                merger.validate_image_name(bad)

    def test_validate_digest(self) -> None:
        self.assertEqual(merger.validate_digest(f"  {AMD64_DIGEST}\n"), AMD64_DIGEST)
        for bad in (
            "",
            "sha256:short",
            "sha256:" + "A" * 64,
            "sha512:" + "a" * 64,
            "a" * 64,
        ):
            with self.assertRaises(ValueError):
                merger.validate_digest(bad)

    def test_load_digests_recursive_and_sorted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            (root / "arm64").mkdir()
            (root / "amd64.digest").write_text(f"{AMD64_DIGEST}\n", encoding="utf-8")
            (root / "arm64" / "arm64.digest").write_text(
                f" {ARM64_DIGEST} ", encoding="utf-8"
            )
            loaded = merger.load_digests(root)
            self.assertEqual(
                loaded,
                [("amd64", AMD64_DIGEST), ("arm64", ARM64_DIGEST)],
            )

    def test_load_digests_rejects_duplicates_and_empty_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with self.assertRaisesRegex(ValueError, "No '\\*.digest' files"):
                merger.load_digests(root)

            (root / "amd64.digest").write_text(AMD64_DIGEST, encoding="utf-8")
            (root / "arm64.digest").write_text(AMD64_DIGEST, encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Duplicate digest"):
                merger.load_digests(root)

    def test_parse_tags_deduplicates_multiline_and_comma(self) -> None:
        blob = (
            "ghcr.io/jsuereth/otlp-mmap-collector:main\n"
            "ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c, "
            "ghcr.io/jsuereth/otlp-mmap-collector:main\n\n"
        )
        tags = merger.parse_tags(
            ["ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0"],
            tags_blob=blob,
        )
        self.assertEqual(
            tags,
            [
                "ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0",
                "ghcr.io/jsuereth/otlp-mmap-collector:main",
                "ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c",
            ],
        )

    def test_select_inspection_tag_prefers_sha_tag(self) -> None:
        tags = [
            "ghcr.io/jsuereth/otlp-mmap-collector:main",
            "ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c",
        ]
        self.assertEqual(
            merger.select_inspection_tag(tags),
            "ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c",
        )
        self.assertEqual(
            merger.select_inspection_tag(["ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0"]),
            "ghcr.io/jsuereth/otlp-mmap-collector:v0.2.0",
        )


class TestPlatformVerification(unittest.TestCase):
    """Test OCI Image Index platform extraction and matching."""

    def test_extract_and_verify_arm64_with_and_without_variant(self) -> None:
        for variant in ("v8", None):
            platforms, attestations = merger.extract_platforms_from_index(
                _sample_multiarch_index(arm_variant=variant)
            )
            self.assertEqual(attestations, 2)
            merger.verify_expected_platforms(platforms, ("linux/amd64", "linux/arm64"))

    def test_missing_platform_raises_actionable_error(self) -> None:
        single_arch = {
            "manifests": [
                {
                    "digest": AMD64_DIGEST,
                    "platform": {"os": "linux", "architecture": "amd64"},
                }
            ]
        }
        platforms, attestations = merger.extract_platforms_from_index(single_arch)
        self.assertEqual(platforms, ["linux/amd64"])
        self.assertEqual(attestations, 0)
        with self.assertRaisesRegex(ValueError, "missing required platform.*linux/arm64"):
            merger.verify_expected_platforms(platforms, ("linux/amd64", "linux/arm64"))

    def test_non_index_manifest_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "not a multi-arch OCI image index"):
            merger.extract_platforms_from_index({"schemaVersion": 2, "layers": []})


class TestMergeAndVerifyFlow(unittest.TestCase):
    """Test end-to-end command construction, metadata capture, fallback, and output."""

    def test_merge_and_verify_uses_metadata_file_descriptor_digest(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            digests_dir = root / "digests"
            digests_dir.mkdir()
            (digests_dir / "amd64.digest").write_text(AMD64_DIGEST, encoding="utf-8")
            (digests_dir / "arm64.digest").write_text(ARM64_DIGEST, encoding="utf-8")
            gh_output = root / "github_output.txt"

            commands: list[list[str]] = []

            def fake_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess[str]:
                cmd_list = list(cmd)
                commands.append(cmd_list)
                if cmd_list[:4] == ["docker", "buildx", "imagetools", "create"]:
                    meta_idx = cmd_list.index("--metadata-file") + 1
                    meta_path = pathlib.Path(cmd_list[meta_idx])
                    meta_path.write_text(
                        json.dumps(
                            {
                                "containerimage.descriptor": {
                                    "mediaType": "application/vnd.oci.image.index.v1+json",
                                    "digest": MERGED_DIGEST,
                                    "size": 2048,
                                }
                            }
                        ),
                        encoding="utf-8",
                    )
                    return subprocess.CompletedProcess(cmd_list, 0, stdout="", stderr="")
                if cmd_list[:5] == ["docker", "buildx", "imagetools", "inspect", "--raw"]:
                    return subprocess.CompletedProcess(
                        cmd_list,
                        0,
                        stdout=json.dumps(_sample_multiarch_index()),
                        stderr="",
                    )
                raise AssertionError(f"Unexpected command: {cmd_list}")

            digest = merger.merge_and_verify(
                image="ghcr.io/jsuereth/otlp-mmap-collector",
                digests_dir=digests_dir,
                tags=[
                    "ghcr.io/jsuereth/otlp-mmap-collector:main",
                    "ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c",
                ],
                github_output=gh_output,
                runner=fake_runner,
            )

            self.assertEqual(digest, MERGED_DIGEST)
            self.assertEqual(gh_output.read_text(encoding="utf-8"), f"digest={MERGED_DIGEST}\n")
            self.assertEqual(len(commands), 2)
            # Verify create args contain both tags and both digest refs in sorted order.
            create_cmd = commands[0]
            self.assertIn("--tag", create_cmd)
            self.assertIn("ghcr.io/jsuereth/otlp-mmap-collector:main", create_cmd)
            self.assertIn("ghcr.io/jsuereth/otlp-mmap-collector:sha-d89b95c", create_cmd)
            self.assertEqual(
                create_cmd[-2:],
                [
                    f"ghcr.io/jsuereth/otlp-mmap-collector@{AMD64_DIGEST}",
                    f"ghcr.io/jsuereth/otlp-mmap-collector@{ARM64_DIGEST}",
                ],
            )
            self.assertEqual(
                commands[1],
                [
                    "docker",
                    "buildx",
                    "imagetools",
                    "inspect",
                    "--raw",
                    f"ghcr.io/jsuereth/otlp-mmap-collector@{MERGED_DIGEST}",
                ],
            )

    def test_merge_and_verify_falls_back_to_inspect_format_when_no_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            digests_dir = root / "digests"
            digests_dir.mkdir()
            (digests_dir / "amd64.digest").write_text(AMD64_DIGEST, encoding="utf-8")
            (digests_dir / "arm64.digest").write_text(ARM64_DIGEST, encoding="utf-8")

            commands: list[list[str]] = []

            def fake_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess[str]:
                cmd_list = list(cmd)
                commands.append(cmd_list)
                if cmd_list[:4] == ["docker", "buildx", "imagetools", "create"]:
                    return subprocess.CompletedProcess(cmd_list, 0, stdout="", stderr="")
                if "--format" in cmd_list:
                    return subprocess.CompletedProcess(
                        cmd_list, 0, stdout=f"{MERGED_DIGEST}\n", stderr=""
                    )
                if "--raw" in cmd_list:
                    return subprocess.CompletedProcess(
                        cmd_list,
                        0,
                        stdout=json.dumps(_sample_multiarch_index(arm_variant=None)),
                        stderr="",
                    )
                raise AssertionError(f"Unexpected command: {cmd_list}")

            digest = merger.merge_and_verify(
                image="ghcr.io/jsuereth/otlp-mmap-csi-driver",
                digests_dir=digests_dir,
                tags=[
                    "ghcr.io/jsuereth/otlp-mmap-csi-driver:main",
                    "ghcr.io/jsuereth/otlp-mmap-csi-driver:sha-d89b95c",
                ],
                runner=fake_runner,
            )

            self.assertEqual(digest, MERGED_DIGEST)
            self.assertEqual(len(commands), 3)
            self.assertEqual(
                commands[1][-1],
                "ghcr.io/jsuereth/otlp-mmap-csi-driver:sha-d89b95c",
            )

    def test_merge_fails_fast_if_fewer_digests_than_expected_platforms(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            digests_dir = root / "digests"
            digests_dir.mkdir()
            (digests_dir / "amd64.digest").write_text(AMD64_DIGEST, encoding="utf-8")

            called = False

            def never_called(cmd: Sequence[str]) -> subprocess.CompletedProcess[str]:
                nonlocal called
                called = True
                raise AssertionError(f"Should not invoke {cmd}")

            with self.assertRaisesRegex(ValueError, "Expected at least 2 per-arch digest"):
                merger.merge_and_verify(
                    image="ghcr.io/jsuereth/otlp-mmap-collector",
                    digests_dir=digests_dir,
                    tags=["ghcr.io/jsuereth/otlp-mmap-collector:main"],
                    runner=never_called,
                )
            self.assertFalse(called)

    def test_cli_main_reads_tags_env(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            digests_dir = root / "digests"
            digests_dir.mkdir()
            (digests_dir / "amd64.digest").write_text(AMD64_DIGEST, encoding="utf-8")
            (digests_dir / "arm64.digest").write_text(ARM64_DIGEST, encoding="utf-8")

            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "TEST_IMAGE_TAGS": (
                            "ghcr.io/jsuereth/otlp-mmap-collector:main\n"
                            "ghcr.io/jsuereth/otlp-mmap-collector:sha-1234567\n"
                        )
                    },
                    clear=False,
                ),
                mock.patch.object(merger, "merge_and_verify", return_value=MERGED_DIGEST) as fn,
            ):
                rc = merger.main(
                    [
                        "--image",
                        "ghcr.io/jsuereth/otlp-mmap-collector",
                        "--digests-dir",
                        str(digests_dir),
                        "--tags-env",
                        "TEST_IMAGE_TAGS",
                    ]
                )

            self.assertEqual(rc, 0)
            fn.assert_called_once()
            _, kwargs = fn.call_args
            self.assertEqual(
                kwargs["tags"],
                [
                    "ghcr.io/jsuereth/otlp-mmap-collector:main",
                    "ghcr.io/jsuereth/otlp-mmap-collector:sha-1234567",
                ],
            )
            self.assertEqual(kwargs["expected_platforms"], ["linux/amd64", "linux/arm64"])


if __name__ == "__main__":
    unittest.main()
