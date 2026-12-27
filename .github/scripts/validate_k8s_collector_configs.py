#!/usr/bin/env python3
"""Render Kubernetes Kustomize & Helm collector configs and validate them.

What this script validates:
  1. Direct raw collector config (`deploy/k8s/otlp-mmap-collector-config.yaml`).
  2. The `data["config.yaml"]` entry extracted from the `ConfigMap` produced by
     `kubectl kustomize deploy/k8s/`.
  3. The `data["config.yaml"]` entry extracted from the `ConfigMap` produced by
     `helm template otlp-mmap deploy/helm/otlp-mmap-collector`.

Each config is validated offline against the compiled `otlp-mmap-collector`
binary via `--validate-config --config <file>`.

Why this exists:
  Generic YAML parsing and `helm lint` do not understand OpenTelemetry
  Declarative Configuration (`file_format: "1.0"`) or `distribution.otlp_mmap`
  semantics. Validating the exact rendered ConfigMap payloads with the real
  collector binary catches schema drift, Go-template indentation bugs, and
  invalid transport/policy settings before deployment.
"""

from __future__ import annotations

import argparse
import os
import pathlib
import subprocess
import sys
import tempfile

import yaml


def extract_collector_config_from_manifests(
    rendered_yaml: str,
    *,
    config_key: str = "config.yaml",
    source_label: str = "<manifests>",
) -> str:
    """Extract the unique `ConfigMap` `data[config_key]` payload from rendered K8s YAML."""
    matches: list[str] = []
    for doc in yaml.safe_load_all(rendered_yaml):
        if not isinstance(doc, dict) or doc.get("kind") != "ConfigMap":
            continue
        data = doc.get("data")
        if not isinstance(data, dict) or config_key not in data:
            continue
        payload = data[config_key]
        if not isinstance(payload, str) or not payload.strip():
            raise ValueError(
                f"ConfigMap data[{config_key!r}] from {source_label} must be a non-empty string"
            )
        matches.append(payload)

    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly 1 ConfigMap with data[{config_key!r}] from "
            f"{source_label}, found {len(matches)}"
        )
    return matches[0]


def render_manifests(cmd: list[str]) -> str:
    """Run a manifest renderer (`kubectl kustomize` or `helm template`) and return stdout."""
    return subprocess.check_output(cmd, text=True)


def validate_config_file(collector_bin: pathlib.Path, config_path: pathlib.Path) -> None:
    """Invoke `otlp-mmap-collector --validate-config --config <path>` and fail on error."""
    print(f"Validating collector config: {config_path}")
    subprocess.run(
        [str(collector_bin), "--validate-config", "--config", str(config_path)],
        check=True,
    )


def run_validation(
    *,
    collector_bin: pathlib.Path,
    direct_config: pathlib.Path,
    kustomize_dir: pathlib.Path,
    helm_chart: pathlib.Path,
    helm_release: str,
    config_key: str,
    temp_dir: pathlib.Path | None,
) -> None:
    """Render Kustomize and Helm ConfigMaps and validate all three collector configs."""
    kustomize_cmd = ["kubectl", "kustomize", str(kustomize_dir)]
    helm_cmd = ["helm", "template", helm_release, str(helm_chart)]

    kustomize_yaml = extract_collector_config_from_manifests(
        render_manifests(kustomize_cmd),
        config_key=config_key,
        source_label=" ".join(kustomize_cmd),
    )
    helm_yaml = extract_collector_config_from_manifests(
        render_manifests(helm_cmd),
        config_key=config_key,
        source_label=" ".join(helm_cmd),
    )

    if temp_dir is not None:
        temp_dir.mkdir(parents=True, exist_ok=True)
        k8s_out = temp_dir / "kustomize-collector-config.yaml"
        helm_out = temp_dir / "helm-collector-config.yaml"
        k8s_out.write_text(kustomize_yaml, encoding="utf-8")
        helm_out.write_text(helm_yaml, encoding="utf-8")
        validate_config_file(collector_bin, direct_config)
        validate_config_file(collector_bin, k8s_out)
        validate_config_file(collector_bin, helm_out)
        return

    with tempfile.TemporaryDirectory(prefix="otlp-mmap-validate-cfg-") as tmp:
        out_root = pathlib.Path(tmp)
        k8s_out = out_root / "kustomize-collector-config.yaml"
        helm_out = out_root / "helm-collector-config.yaml"
        k8s_out.write_text(kustomize_yaml, encoding="utf-8")
        helm_out.write_text(helm_yaml, encoding="utf-8")
        validate_config_file(collector_bin, direct_config)
        validate_config_file(collector_bin, k8s_out)
        validate_config_file(collector_bin, helm_out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Validate direct, Kustomize-rendered, and Helm-rendered collector configs "
            "using `otlp-mmap-collector --validate-config`."
        )
    )
    parser.add_argument(
        "--collector-bin",
        required=True,
        type=pathlib.Path,
        help="Path to the compiled otlp-mmap-collector binary.",
    )
    parser.add_argument(
        "--direct-config",
        default=pathlib.Path("deploy/k8s/otlp-mmap-collector-config.yaml"),
        type=pathlib.Path,
        help="Path to the standalone K8s collector YAML config file.",
    )
    parser.add_argument(
        "--kustomize-dir",
        default=pathlib.Path("deploy/k8s"),
        type=pathlib.Path,
        help="Directory passed to `kubectl kustomize`.",
    )
    parser.add_argument(
        "--helm-chart",
        default=pathlib.Path("deploy/helm/otlp-mmap-collector"),
        type=pathlib.Path,
        help="Helm chart directory passed to `helm template`.",
    )
    parser.add_argument(
        "--helm-release",
        default="otlp-mmap",
        help="Helm release name passed to `helm template`.",
    )
    parser.add_argument(
        "--config-key",
        default="config.yaml",
        help="ConfigMap data key containing the collector YAML (default: config.yaml).",
    )
    parser.add_argument(
        "--temp-dir",
        default=pathlib.Path(os.environ["RUNNER_TEMP"]) if "RUNNER_TEMP" in os.environ else None,
        type=pathlib.Path,
        help="Directory for extracted temporary YAML files (defaults to RUNNER_TEMP or a mkdtemp dir).",
    )
    args = parser.parse_args(argv)

    try:
        run_validation(
            collector_bin=args.collector_bin,
            direct_config=args.direct_config,
            kustomize_dir=args.kustomize_dir,
            helm_chart=args.helm_chart,
            helm_release=args.helm_release,
            config_key=args.config_key,
            temp_dir=args.temp_dir,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
