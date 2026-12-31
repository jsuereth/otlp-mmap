#!/usr/bin/env python3
"""Push a packaged Helm chart archive to an OCI registry and extract its digest.

What this script does:
  1. Validates that the packaged Helm chart `.tgz` file exists and normalizes
     the target `oci://` registry prefix to lowercase (required by GHCR).
  2. Executes `helm push <chart.tgz> <oci://registry/prefix>` and captures both
     stdout and stderr (Helm 3 prints `Pushed:` and `Digest:` to stderr).
  3. Parses the immutable `sha256:<64-hex>` OCI digest and tag-free OCI subject
     name (`ghcr.io/<owner>/charts/<chart>`) from the command output.
  4. Optionally appends `digest`, `subject_name`, and `pushed_ref` outputs to
     `$GITHUB_OUTPUT` so `actions/attest` can sign and push an SLSA build
     provenance attestation for the exact pushed chart digest.

Why this lives in a standalone script instead of inline workflow YAML:
  Parsing `helm push` output reliably across Helm versions (stdout vs. stderr,
  warning lines, registry ports, prerelease version tags) is real logic that
  belongs in documented, unit-tested Python rather than fragile shell pipes in
  GitHub Actions YAML.

Zero third-party dependencies (Python 3.11+ standard library only).
"""

from __future__ import annotations

import argparse
import dataclasses
import pathlib
import re
import subprocess
import sys

PUSHED_RE = re.compile(r"^\s*Pushed:\s*(\S+)\s*$", re.MULTILINE)
DIGEST_RE = re.compile(r"^\s*Digest:\s*(sha256:[0-9a-fA-F]{64})\s*$", re.MULTILINE)
CHART_ARCHIVE_VERSION_RE = re.compile(
    r"^(?P<name>.+)-(?P<version>[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)\.tgz$"
)


@dataclasses.dataclass(frozen=True)
class HelmPushResult:
    """Parsed metadata from a successful `helm push` invocation."""

    pushed_ref: str
    subject_name: str
    digest: str


def normalize_registry_prefix(prefix: str) -> str:
    """Validate and normalize an `oci://` registry prefix for GHCR/OCI pushes."""
    stripped = prefix.strip().rstrip("/")
    if not stripped.startswith("oci://"):
        raise ValueError(
            f"Invalid OCI registry prefix {prefix!r}: must start with 'oci://'"
        )
    remainder = stripped[len("oci://") :]
    if not remainder or "/" not in remainder:
        raise ValueError(
            f"Invalid OCI registry prefix {prefix!r}: expected 'oci://<registry>/<namespace>'"
        )
    return f"oci://{remainder.lower()}"


def strip_oci_reference_tag(ref: str) -> str:
    """Return the tag-free and digest-free OCI repository name from a reference.

    Preserves registry port colons such as `localhost:5000/charts/app:0.2.0`.
    """
    clean = ref.strip()
    if clean.startswith("oci://"):
        clean = clean[len("oci://") :]
    if "@" in clean:
        clean = clean.split("@", 1)[0]
    last_slash = clean.rfind("/")
    last_colon = clean.rfind(":")
    if last_colon > last_slash:
        clean = clean[:last_colon]
    if not clean:
        raise ValueError(f"Could not extract OCI subject name from {ref!r}")
    return clean.lower()


def infer_chart_name(chart_path: pathlib.Path) -> str:
    """Infer the Helm chart name from a packaged `<name>-<version>.tgz` filename."""
    match = CHART_ARCHIVE_VERSION_RE.match(chart_path.name)
    if match:
        return match.group("name").lower()
    if chart_path.suffix == ".tgz":
        return chart_path.stem.lower()
    raise ValueError(f"Expected a packaged Helm '.tgz' archive, got {chart_path.name!r}")


def parse_helm_push_output(
    output: str,
    *,
    fallback_subject_name: str | None = None,
) -> HelmPushResult:
    """Extract `pushed_ref`, `subject_name`, and `digest` from `helm push` output.

    Raises `ValueError` if a valid `Digest: sha256:<64-hex>` line is missing or
    if neither `Pushed:` nor `fallback_subject_name` provides a subject name.
    """
    digest_match = DIGEST_RE.search(output)
    if not digest_match:
        raise ValueError(
            "Failed to parse 'Digest: sha256:<64-hex>' from `helm push` output:\n"
            f"{output.strip()}"
        )
    digest = digest_match.group(1).lower()

    pushed_match = PUSHED_RE.search(output)
    if pushed_match:
        pushed_ref = pushed_match.group(1).strip()
        subject_name = strip_oci_reference_tag(pushed_ref)
    elif fallback_subject_name:
        subject_name = strip_oci_reference_tag(fallback_subject_name)
        pushed_ref = f"{subject_name}@{digest}"
    else:
        raise ValueError(
            "Failed to parse 'Pushed: <ref>' from `helm push` output and no fallback "
            f"subject name was provided:\n{output.strip()}"
        )

    return HelmPushResult(
        pushed_ref=pushed_ref,
        subject_name=subject_name,
        digest=digest,
    )


def write_github_outputs(output_path: pathlib.Path, result: HelmPushResult) -> None:
    """Append `digest`, `subject_name`, and `pushed_ref` to `$GITHUB_OUTPUT`."""
    for key, value in (
        ("digest", result.digest),
        ("subject_name", result.subject_name),
        ("pushed_ref", result.pushed_ref),
    ):
        if "\n" in value or "\r" in value:
            raise ValueError(f"Refusing to write multiline GitHub output for {key!r}")

    with output_path.open("a", encoding="utf-8") as fh:
        fh.write(f"digest={result.digest}\n")
        fh.write(f"subject_name={result.subject_name}\n")
        fh.write(f"pushed_ref={result.pushed_ref}\n")


def push_chart(
    chart_path: pathlib.Path,
    registry_prefix: str,
    *,
    helm_bin: str = "helm",
    github_output: pathlib.Path | None = None,
) -> HelmPushResult:
    """Push `chart_path` to `registry_prefix` using `helm push` and return parsed metadata."""
    if not chart_path.is_file():
        raise FileNotFoundError(f"Packaged Helm chart not found: {chart_path}")
    if chart_path.suffix != ".tgz":
        raise ValueError(f"Helm chart must be a .tgz archive, got: {chart_path}")

    normalized_prefix = normalize_registry_prefix(registry_prefix)
    chart_name = infer_chart_name(chart_path)
    fallback_subject = f"{normalized_prefix[len('oci://'):]}/{chart_name}"

    cmd = [helm_bin, "push", str(chart_path), normalized_prefix]
    proc = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    combined_output = proc.stdout or ""
    if combined_output:
        print(combined_output, end="" if combined_output.endswith("\n") else "\n")

    if proc.returncode != 0:
        raise RuntimeError(
            f"`{' '.join(cmd)}` failed with exit code {proc.returncode}"
        )

    result = parse_helm_push_output(
        combined_output,
        fallback_subject_name=fallback_subject,
    )
    if github_output is not None:
        write_github_outputs(github_output, result)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Push a packaged Helm chart to an OCI registry and emit its digest."
    )
    parser.add_argument(
        "--chart",
        required=True,
        type=pathlib.Path,
        help="Path to the packaged Helm chart archive (e.g. dist-helm/otlp-mmap-collector-0.2.0.tgz).",
    )
    parser.add_argument(
        "--registry-prefix",
        required=True,
        help="Target OCI registry prefix (e.g. oci://ghcr.io/jsuereth/charts).",
    )
    parser.add_argument(
        "--helm-bin",
        default="helm",
        help="Path to the helm binary (default: helm).",
    )
    parser.add_argument(
        "--github-output",
        type=pathlib.Path,
        default=None,
        help="Optional path to $GITHUB_OUTPUT to append digest/subject_name/pushed_ref.",
    )
    args = parser.parse_args(argv)

    try:
        result = push_chart(
            args.chart,
            args.registry_prefix,
            helm_bin=args.helm_bin,
            github_output=args.github_output,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"Captured OCI Helm push metadata: subject_name={result.subject_name} "
        f"digest={result.digest}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
