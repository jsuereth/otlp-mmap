#!/usr/bin/env python3
"""Builds the static GitHub Pages package index for OTLP-MMAP.

Generates a 100% GitHub-hosted, zero-auth static site containing:
  - /index.html                   Landing page with install snippets, conformance & telemetry links
  - /pypi/simple/...              PEP 503 Simple Repository for pip (--extra-index-url)
  - /maven/com/github/jsuereth/   Static Maven repository (POM, JAR, sources, javadoc, metadata)
  - /conformance/...              Interactive OpenTelemetry SDK equivalence diff reports
  - /telemetry/...                Weaver-generated collector self-observability telemetry reference

Durable release binaries live on GitHub Releases; this script merges the current
release staging directory with any previously published GitHub Releases so older
versions remain installable across releases, while preserving /conformance/ and
/telemetry/ pages between release, conformance, and telemetry-docs workflow deploys.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import os
import pathlib
import re
import shutil
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any

GROUP_PATH = pathlib.Path("com/github/jsuereth/otlp-mmap-sdk")
ARTIFACT_ID = "otlp-mmap-sdk"
GROUP_ID = "com.github.jsuereth"

CONFORMANCE_STATIC_FILES = (
    "index.html",
    "sdk-conformance-matrix.svg",
    "summary.json",
    "go.html",
    "java.html",
    "python.html",
    "nodejs.html",
    "rust.html",
)

TELEMETRY_STATIC_FILES = ("index.html",)

PYPI_PACKAGES = {
    "otlp-mmap-sdk": re.compile(r"^otlp_mmap_sdk-.*\.(whl|tar\.gz)$"),
    "otlp-mmap-pybindings": re.compile(r"^otlp_mmap_pybindings-.*\.(whl|tar\.gz)$"),
}


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def write_checksums(path: pathlib.Path) -> None:
    data = path.read_bytes()
    for algo in ("md5", "sha1", "sha256"):
        digest = hashlib.new(algo, data).hexdigest()
        path.with_name(f"{path.name}.{algo}").write_text(digest + "\n", encoding="utf-8")


def parse_sha256sums(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2 and re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]):
            out[parts[1].lstrip("*")] = parts[0].lower()
    return out


def fetch_json(url: str, token: str | None) -> Any:
    req = urllib.request.Request(url)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("User-Agent", "otlp-mmap-release-pages-builder")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def download_bytes(url: str, token: str | None) -> bytes:
    req = urllib.request.Request(url)
    req.add_header("User-Agent", "otlp-mmap-release-pages-builder")
    if token and "api.github.com" in url:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read()


def semver_sort_key(version: str) -> tuple[int, int, int, int, str]:
    m = re.match(r"^v?(\d+)\.(\d+)\.(\d+)(.*)$", version)
    if not m:
        return (0, 0, 0, 0, version)
    suffix = m.group(4)
    is_final = 1 if suffix == "" else 0
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)), is_final, suffix)


def write_maven_metadata(artifact_dir: pathlib.Path, versions: list[str]) -> None:
    ordered = sorted(set(versions), key=semver_sort_key)
    if not ordered:
        return
    latest = ordered[-1]
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    version_lines = "\n".join(f"      <version>{html.escape(v)}</version>" for v in ordered)
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<metadata>\n"
        f"  <groupId>{GROUP_ID}</groupId>\n"
        f"  <artifactId>{ARTIFACT_ID}</artifactId>\n"
        "  <versioning>\n"
        f"    <latest>{html.escape(latest)}</latest>\n"
        f"    <release>{html.escape(latest)}</release>\n"
        "    <versions>\n"
        f"{version_lines}\n"
        "    </versions>\n"
        f"    <lastUpdated>{timestamp}</lastUpdated>\n"
        "  </versioning>\n"
        "</metadata>\n"
    )
    meta_path = artifact_dir / "maven-metadata.xml"
    meta_path.write_text(xml, encoding="utf-8")
    write_checksums(meta_path)


def write_pep503_index(
    pypi_simple_dir: pathlib.Path,
    pkg_links: dict[str, list[tuple[str, str, str | None]]],
) -> None:
    pypi_simple_dir.mkdir(parents=True, exist_ok=True)
    root_items = []
    for pkg in sorted(PYPI_PACKAGES):
        root_items.append(f'    <a href="{html.escape(pkg)}/">{html.escape(pkg)}</a><br/>')
        pkg_dir = pypi_simple_dir / pkg
        pkg_dir.mkdir(parents=True, exist_ok=True)
        links_html = []
        seen: set[str] = set()
        for filename, url, digest in sorted(pkg_links.get(pkg, []), key=lambda x: x[0]):
            if filename in seen:
                continue
            seen.add(filename)
            href = f"{url}#sha256={digest}" if digest else url
            links_html.append(
                f'    <a href="{html.escape(href, quote=True)}">{html.escape(filename)}</a><br/>'
            )
        pkg_html = (
            "<!DOCTYPE html>\n"
            "<html>\n"
            f"  <head><meta charset=\"utf-8\"><title>Links for {html.escape(pkg)}</title></head>\n"
            "  <body>\n"
            f"    <h1>Links for {html.escape(pkg)}</h1>\n"
            + "\n".join(links_html)
            + "\n  </body>\n"
            "</html>\n"
        )
        (pkg_dir / "index.html").write_text(pkg_html, encoding="utf-8")

    root_html = (
        "<!DOCTYPE html>\n"
        "<html>\n"
        "  <head><meta charset=\"utf-8\"><title>OTLP-MMAP Simple Index</title></head>\n"
        "  <body>\n"
        "    <h1>OTLP-MMAP Simple Package Index</h1>\n"
        + "\n".join(root_items)
        + "\n  </body>\n"
        "</html>\n"
    )
    (pypi_simple_dir / "index.html").write_text(root_html, encoding="utf-8")


def preserve_live_conformance(out_dir: pathlib.Path, repo: str) -> list[str]:
    """Best-effort download of existing /conformance/ HTML reports from live GitHub Pages."""
    owner, name = repo.split("/", 1)
    base_url = f"https://{owner}.github.io/{name}/conformance"
    conf_dir = out_dir / "conformance"
    copied: list[str] = []
    for filename in CONFORMANCE_STATIC_FILES:
        url = f"{base_url}/{filename}"
        try:
            data = download_bytes(url, token=None)
        except urllib.error.HTTPError as err:
            if err.code == 404:
                continue
            print(f"Warning: could not fetch {url} (HTTP {err.code}); skipping")
            continue
        except Exception as err:
            print(f"Warning: could not fetch {url} ({err}); skipping")
            continue
        conf_dir.mkdir(parents=True, exist_ok=True)
        (conf_dir / filename).write_bytes(data)
        copied.append(filename)
    return copied


def preserve_live_telemetry(out_dir: pathlib.Path, repo: str) -> list[str]:
    """Best-effort download of existing /telemetry/ HTML docs from live GitHub Pages."""
    owner, name = repo.split("/", 1)
    base_url = f"https://{owner}.github.io/{name}/telemetry"
    tel_dir = out_dir / "telemetry"
    copied: list[str] = []
    for filename in TELEMETRY_STATIC_FILES:
        url = f"{base_url}/{filename}"
        try:
            data = download_bytes(url, token=None)
        except urllib.error.HTTPError as err:
            if err.code == 404:
                continue
            print(f"Warning: could not fetch {url} (HTTP {err.code}); skipping")
            continue
        except Exception as err:
            print(f"Warning: could not fetch {url} ({err}); skipping")
            continue
        tel_dir.mkdir(parents=True, exist_ok=True)
        (tel_dir / filename).write_bytes(data)
        copied.append(filename)
    return copied


def write_landing_page(
    out_dir: pathlib.Path,
    repo: str,
    latest_version: str,
    has_conformance: bool = False,
    has_telemetry: bool = False,
) -> None:
    owner, name = repo.split("/", 1)
    pages_base = f"https://{owner}.github.io/{name}"
    ver_clean = latest_version.lstrip("v")
    tag = latest_version if latest_version.startswith("v") else f"v{latest_version}"
    conformance_nav = (
        ' &middot;\n     <a href="./conformance/">SDK Conformance Reports</a>'
        if has_conformance
        else ""
    )
    telemetry_nav = (
        ' &middot;\n     <a href="./telemetry/">Collector Self-Observability Telemetry</a>'
        if has_telemetry
        else ""
    )
    conformance_section = (
        f"""
  <h2>OpenTelemetry SDK Conformance Reports</h2>
  <p>Inspect live cross-language differential equivalence results and side-by-side normalized OTLP JSON diffs across Go, Java, Python, Node.js, and Rust:</p>
  <p><a href="./conformance/"><strong>Open Interactive Conformance Dashboard &rarr;</strong></a></p>
"""
        if has_conformance
        else ""
    )
    telemetry_section = (
        f"""
  <h2>Collector Self-Observability Telemetry</h2>
  <p>Browse all <code>otlp-mmap-collector</code> Prometheus self-observability metrics, units, histogram buckets, and typed attribute enums generated from the OpenTelemetry Weaver v2 registry:</p>
  <p><a href="./telemetry/"><strong>Open Collector Self-Observability Telemetry Reference &rarr;</strong></a></p>
"""
        if has_telemetry
        else ""
    )
    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>OTLP-MMAP Packages, Conformance &amp; Telemetry</title>
  <style>
    body {{ font-family: system-ui, -apple-system, sans-serif; max-width: 860px; margin: 2rem auto; padding: 0 1rem; line-height: 1.5; }}
    pre {{ background: #f4f6f8; padding: 0.9rem 1rem; border-radius: 6px; overflow-x: auto; }}
    code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
  </style>
</head>
<body>
  <h1>OTLP-MMAP GitHub Package Index</h1>
  <p>Latest release: <strong>{html.escape(tag)}</strong> &middot;
     <a href="https://github.com/{html.escape(repo)}">Source Repository</a> &middot;
     <a href="https://github.com/{html.escape(repo)}/releases">Releases</a>{conformance_nav}{telemetry_nav}</p>
{conformance_section}{telemetry_section}
  <h2>Collector (Docker / GHCR)</h2>
  <pre><code>docker pull ghcr.io/{html.escape(owner)}/otlp-mmap-collector:{html.escape(tag)}</code></pre>

  <h2>Go</h2>
  <pre><code>go get github.com/{html.escape(repo)}/sdk/go@{html.escape(tag)}</code></pre>

  <h2>Rust</h2>
  <pre><code>otlp-mmap-sdk = {{ git = "https://github.com/{html.escape(repo)}.git", tag = "{html.escape(tag)}" }}</code></pre>

  <h2>Java (Maven)</h2>
  <p>Static Maven repository: <a href="{html.escape(pages_base)}/maven/">{html.escape(pages_base)}/maven</a></p>
  <pre><code>&lt;repository&gt;
  &lt;id&gt;jsuereth-otlp-mmap&lt;/id&gt;
  &lt;url&gt;{html.escape(pages_base)}/maven&lt;/url&gt;
&lt;/repository&gt;

&lt;dependency&gt;
  &lt;groupId&gt;{GROUP_ID}&lt;/groupId&gt;
  &lt;artifactId&gt;{ARTIFACT_ID}&lt;/artifactId&gt;
  &lt;version&gt;{html.escape(ver_clean)}&lt;/version&gt;
&lt;/dependency&gt;</code></pre>

  <h2>Python (Prebuilt Wheels)</h2>
  <p>PEP 503 Simple Index: <a href="{html.escape(pages_base)}/pypi/simple/">{html.escape(pages_base)}/pypi/simple/</a></p>
  <pre><code>pip install --extra-index-url {html.escape(pages_base)}/pypi/simple/ otlp-mmap-sdk=={html.escape(ver_clean)}</code></pre>

  <h2>Node.js</h2>
  <pre><code>npm install https://github.com/{html.escape(repo)}/releases/download/{html.escape(tag)}/jsuereth-otlp-mmap-{html.escape(ver_clean)}.tgz</code></pre>
</body>
</html>
"""
    (out_dir / "index.html").write_text(page, encoding="utf-8")
    (out_dir / ".nojekyll").write_text("", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build GitHub Pages Maven + PEP 503 + Conformance + Telemetry site"
    )
    parser.add_argument("--repo", required=True, help="GitHub owner/repo, e.g. jsuereth/otlp-mmap")
    parser.add_argument(
        "--version",
        required=False,
        default=None,
        help="Current release tag, e.g. v0.2.0 (auto-detected from latest GitHub Release if omitted)",
    )
    parser.add_argument(
        "--maven-stage",
        required=False,
        default=None,
        type=pathlib.Path,
        help="Optional staged Maven repo dir from a release build",
    )
    parser.add_argument(
        "--conformance-dir",
        required=False,
        default=None,
        type=pathlib.Path,
        help="Optional directory containing interactive HTML conformance reports to publish under /conformance/",
    )
    parser.add_argument(
        "--preserve-live-conformance",
        action="store_true",
        help="When --conformance-dir is not provided, fetch existing /conformance/ files from live Pages to avoid clobbering",
    )
    parser.add_argument(
        "--telemetry-dir",
        required=False,
        default=None,
        type=pathlib.Path,
        help="Optional directory containing Weaver-generated HTML telemetry docs to publish under /telemetry/",
    )
    parser.add_argument(
        "--preserve-live-telemetry",
        action="store_true",
        help="When --telemetry-dir is not provided, fetch existing /telemetry/ files from live Pages to avoid clobbering",
    )
    parser.add_argument("--out-dir", required=True, type=pathlib.Path, help="Output Pages directory")
    parser.add_argument("--offline", action="store_true", help="Skip GitHub Releases API query (local test)")
    args = parser.parse_args()

    out_dir: pathlib.Path = args.out_dir
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    maven_out = out_dir / "maven"
    if args.maven_stage is not None and args.maven_stage.exists():
        shutil.copytree(args.maven_stage, maven_out, dirs_exist_ok=True)
    else:
        maven_out.mkdir(parents=True, exist_ok=True)

    artifact_dir = maven_out / GROUP_PATH
    artifact_dir.mkdir(parents=True, exist_ok=True)

    maven_versions: list[str] = []
    for child in artifact_dir.iterdir():
        if child.is_dir():
            maven_versions.append(child.name)

    pkg_links: dict[str, list[tuple[str, str, str | None]]] = {k: [] for k in PYPI_PACKAGES}
    token = os.environ.get("GITHUB_TOKEN")
    detected_tags: list[str] = []

    if not args.offline:
        releases = fetch_json(
            f"https://api.github.com/repos/{args.repo}/releases?per_page=100",
            token,
        )
        for rel in releases:
            if rel.get("draft"):
                continue
            tag_name = rel.get("tag_name", "")
            if tag_name:
                detected_tags.append(tag_name)
            ver_clean = tag_name.lstrip("v")
            assets = rel.get("assets", [])

            # Fetch SHA256SUMS.txt for this release if present
            sums: dict[str, str] = {}
            for asset in assets:
                if asset.get("name") == "SHA256SUMS.txt":
                    try:
                        raw = download_bytes(asset["browser_download_url"], token)
                        sums = parse_sha256sums(raw.decode("utf-8", errors="replace"))
                    except Exception:
                        pass
                    break

            for asset in assets:
                name = asset.get("name", "")
                dl_url = asset.get("browser_download_url", "")
                if not name or not dl_url:
                    continue

                # 1. PEP 503 wheel/sdist entries
                for pkg, pat in PYPI_PACKAGES.items():
                    if pat.match(name):
                        pkg_links[pkg].append((name, dl_url, sums.get(name)))

                # 2. Historical Maven artifacts from previous releases
                if name.startswith(f"{ARTIFACT_ID}-{ver_clean}") and name.endswith(
                    (".jar", ".pom")
                ):
                    ver_dir = artifact_dir / ver_clean
                    target = ver_dir / name
                    if not target.exists():
                        ver_dir.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(download_bytes(dl_url, token))
                        write_checksums(target)
                    maven_versions.append(ver_clean)

    conformance_files: list[str] = []
    if args.conformance_dir is not None and args.conformance_dir.exists():
        conf_out = out_dir / "conformance"
        shutil.copytree(args.conformance_dir, conf_out, dirs_exist_ok=True)
        conformance_files = sorted(p.name for p in conf_out.iterdir() if p.is_file())
    elif args.preserve_live_conformance and not args.offline:
        conformance_files = preserve_live_conformance(out_dir, args.repo)

    telemetry_files: list[str] = []
    if args.telemetry_dir is not None and args.telemetry_dir.exists():
        tel_out = out_dir / "telemetry"
        shutil.copytree(args.telemetry_dir, tel_out, dirs_exist_ok=True)
        telemetry_files = sorted(p.name for p in tel_out.iterdir() if p.is_file())
    elif args.preserve_live_telemetry and not args.offline:
        telemetry_files = preserve_live_telemetry(out_dir, args.repo)

    resolved_version = args.version
    if not resolved_version:
        if detected_tags:
            resolved_version = sorted(set(detected_tags), key=semver_sort_key)[-1]
        elif maven_versions:
            resolved_version = f"v{sorted(set(maven_versions), key=semver_sort_key)[-1]}"
        else:
            resolved_version = "v0.2.0"

    write_maven_metadata(artifact_dir, maven_versions)
    write_pep503_index(out_dir / "pypi" / "simple", pkg_links)
    write_landing_page(
        out_dir,
        args.repo,
        resolved_version,
        has_conformance=bool(conformance_files),
        has_telemetry=bool(telemetry_files),
    )
    print(
        f"Built GitHub Pages index in {out_dir}: "
        f"version={resolved_version}, "
        f"maven_versions={sorted(set(maven_versions))}, "
        f"pypi_assets={ {k: len(v) for k, v in pkg_links.items()} }, "
        f"conformance_files={conformance_files}, "
        f"telemetry_files={telemetry_files}"
    )


if __name__ == "__main__":
    main()
