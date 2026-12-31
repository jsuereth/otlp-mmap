#!/usr/bin/env python3
"""Builds the static GitHub Pages package, conformance, and telemetry site for OTLP-MMAP.

Generates a 100% GitHub-hosted, zero-auth static site containing:
  - /index.html                   Landing page with install snippets and versioned doc links
  - /versions.json                Machine-readable manifest of published doc/report versions
  - /pypi/simple/...              PEP 503 Simple Repository for pip (--extra-index-url)
  - /maven/com/github/jsuereth/   Static Maven repository (POM, JAR, checksums, metadata)
  - /conformance/                 Version picker + /conformance/latest/ + /conformance/vX.Y.Z/
  - /telemetry/                   Version picker + /telemetry/latest/ + /telemetry/vX.Y.Z/

Durable release binaries live on GitHub Releases; this script merges the current
release staging directory with any previously published GitHub Releases so older
versions remain installable across releases, while preserving all published
versions of /conformance/ and /telemetry/ across release, conformance, and
telemetry-docs workflow deploys.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import os
import pathlib
import posixpath
import re
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any

GROUP_PATH = pathlib.Path("com/github/jsuereth/otlp-mmap-sdk")
ARTIFACT_ID = "otlp-mmap-sdk"
GROUP_ID = "com.github.jsuereth"

VERSION_SLOT_RE = re.compile(r"^(?:latest|v[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?)$")
MANIFEST_SCHEMA_VERSION = 1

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

CONFORMANCE_LANGUAGE_REPORTS = (
    ("go.html", "Go"),
    ("java.html", "Java"),
    ("python.html", "Python"),
    ("nodejs.html", "Node.js"),
    ("rust.html", "Rust"),
)

TELEMETRY_STATIC_FILES = ("index.html",)

PYPI_PACKAGES = {
    "otlp-mmap-sdk": re.compile(r"^otlp_mmap_sdk-.*\.(whl|tar\.gz)$"),
    "otlp-mmap-pybindings": re.compile(r"^otlp_mmap_pybindings-.*\.(whl|tar\.gz)$"),
}

SECTION_FALLBACK_FILES: dict[str, tuple[str, ...]] = {
    "conformance": CONFORMANCE_STATIC_FILES,
    "telemetry": TELEMETRY_STATIC_FILES,
}


MAVEN_CHECKSUM_ALGOS: tuple[str, ...] = ("md5", "sha1", "sha256", "sha512")
MAVEN_CHECKSUM_SUFFIXES: frozenset[str] = frozenset(f".{algo}" for algo in MAVEN_CHECKSUM_ALGOS) | {
    ".asc"
}


def sha256_file(path: pathlib.Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def write_checksums(path: pathlib.Path) -> None:
    data = path.read_bytes()
    for algo in MAVEN_CHECKSUM_ALGOS:
        digest = hashlib.new(algo, data).hexdigest()
        path.with_name(f"{path.name}.{algo}").write_text(digest + "\n", encoding="utf-8")


def ensure_maven_checksums(maven_root: pathlib.Path) -> list[pathlib.Path]:
    """Verify existing and generate missing md5/sha1/sha256/sha512 files for all Maven artifacts.

    `mvn deploy` writes `.md5` and `.sha1` by default, omitting `.sha256` and
    `.sha512`. This ensures 100% checksum coverage across staged artifacts,
    historical release artifacts, and `maven-metadata.xml` while failing loudly
    if any pre-existing checksum sidecar disagrees with the artifact bytes.
    """
    if not maven_root.is_dir():
        return []

    verified_artifacts: list[pathlib.Path] = []
    for path in sorted(maven_root.rglob("*")):
        if not path.is_file() or path.suffix.lower() in MAVEN_CHECKSUM_SUFFIXES:
            continue
        data = path.read_bytes()
        for algo in MAVEN_CHECKSUM_ALGOS:
            expected = hashlib.new(algo, data).hexdigest()
            sidecar = path.with_name(f"{path.name}.{algo}")
            if sidecar.is_file():
                raw = sidecar.read_text(encoding="utf-8").strip()
                recorded = raw.split()[0].lower() if raw else ""
                if recorded != expected:
                    raise ValueError(
                        f"Maven {algo} checksum mismatch for {path.name}: "
                        f"recorded {recorded!r}, expected {expected!r}"
                    )
            else:
                sidecar.write_text(expected + "\n", encoding="utf-8")
        verified_artifacts.append(path)
    return verified_artifacts


def parse_sha256sums(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2 and re.fullmatch(r"[0-9a-fA-F]{64}", parts[0]):
            out[parts[1].lstrip("*")] = parts[0].lower()
    return out


def validate_version_slot(slot: str) -> str:
    """Validate that a version directory name is either 'latest' or a 'vX.Y.Z' tag."""
    if not VERSION_SLOT_RE.fullmatch(slot):
        raise ValueError(
            f"Invalid version slot {slot!r}: expected 'latest' or a semver tag like 'v0.3.0'"
        )
    return slot


def validate_rel_posix_path(rel_path: str) -> str | None:
    """Return a normalized safe relative POSIX path, or None if invalid/unsafe."""
    if not rel_path or "\\" in rel_path or "\x00" in rel_path or rel_path.startswith("/"):
        return None
    norm = posixpath.normpath(rel_path)
    if norm in ("", ".", "..") or norm.startswith("../") or norm.startswith("/"):
        return None
    return norm


def with_cache_bust(url: str, cache_bust: str | None = None) -> str:
    """Append a cache-busting query parameter to avoid stale CDN reads after deploys."""
    token = cache_bust or str(int(time.time() * 1000))
    parsed = urllib.parse.urlsplit(url)
    query_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    query_pairs = [(k, v) for k, v in query_pairs if k != "_cb"]
    query_pairs.append(("_cb", token))
    new_query = urllib.parse.urlencode(query_pairs)
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, new_query, parsed.fragment)
    )


def fetch_json(url: str, token: str | None) -> Any:
    req = urllib.request.Request(url)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("User-Agent", "otlp-mmap-release-pages-builder")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8"))


def download_bytes(
    url: str,
    token: str | None,
    *,
    no_cache: bool = False,
    retries: int = 1,
    retry_delay: float = 1.0,
) -> bytes:
    last_err: Exception | None = None
    attempts = max(1, retries)
    for attempt in range(attempts):
        req_url = with_cache_bust(url) if no_cache else url
        req = urllib.request.Request(req_url)
        req.add_header("User-Agent", "otlp-mmap-release-pages-builder")
        if no_cache:
            req.add_header("Cache-Control", "no-cache, no-store, max-age=0")
            req.add_header("Pragma", "no-cache")
        if token and "api.github.com" in url:
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.read()
        except urllib.error.HTTPError as err:
            if err.code == 404 or err.code < 500 or attempt + 1 >= attempts:
                raise
            last_err = err
        except (urllib.error.URLError, TimeoutError, OSError) as err:
            if attempt + 1 >= attempts:
                raise
            last_err = err
        if retry_delay > 0:
            time.sleep(retry_delay * (attempt + 1))
    assert last_err is not None
    raise last_err


def semver_sort_key(version: str) -> tuple[int, int, int, int, str]:
    m = re.match(r"^v?(\d+)\.(\d+)\.(\d+)(.*)$", version)
    if not m:
        return (0, 0, 0, 0, version)
    suffix = m.group(4)
    is_final = 1 if suffix == "" else 0
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)), is_final, suffix)


def ordered_version_slots(slots: list[str] | set[str]) -> list[str]:
    """Order version slots with 'latest' first, then released tags newest-first."""
    unique = set(slots)
    ordered: list[str] = []
    if "latest" in unique:
        ordered.append("latest")
        unique.remove("latest")
    ordered.extend(sorted(unique, key=semver_sort_key, reverse=True))
    return ordered


def list_relative_files(directory: pathlib.Path) -> list[str]:
    """Return sorted relative POSIX file paths under a directory."""
    files: list[str] = []
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            files.append(path.relative_to(directory).as_posix())
    return sorted(files)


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
            f'  <head><meta charset="utf-8"><title>Links for {html.escape(pkg)}</title></head>\n'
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
        '  <head><meta charset="utf-8"><title>OTLP-MMAP Simple Index</title></head>\n'
        "  <body>\n"
        "    <h1>OTLP-MMAP Simple Package Index</h1>\n"
        + "\n".join(root_items)
        + "\n  </body>\n"
        "</html>\n"
    )
    (pypi_simple_dir / "index.html").write_text(root_html, encoding="utf-8")


def fetch_live_versions_manifest(
    pages_base: str,
    *,
    retries: int = 3,
    retry_delay: float = 1.0,
) -> dict[str, Any] | None:
    """Fetch /versions.json from live GitHub Pages (returns None on 404)."""
    url = f"{pages_base.rstrip('/')}/versions.json"
    try:
        raw = download_bytes(
            url,
            token=None,
            no_cache=True,
            retries=retries,
            retry_delay=retry_delay,
        )
    except urllib.error.HTTPError as err:
        if err.code == 404:
            return None
        raise RuntimeError(
            f"Failed to fetch live versions manifest {url} (HTTP {err.code})"
        ) from err
    except Exception as err:
        raise RuntimeError(f"Failed to fetch live versions manifest {url}: {err}") from err

    try:
        parsed = json.loads(raw.decode("utf-8"))
    except Exception as err:
        print(f"Warning: live versions.json at {url} is not valid JSON ({err}); falling back")
        return None
    if not isinstance(parsed, dict):
        print(f"Warning: live versions.json at {url} is not a JSON object; falling back")
        return None
    return parsed


def _download_version_files(
    source_base_url: str,
    target_dir: pathlib.Path,
    rel_files: list[str] | tuple[str, ...],
    *,
    retries: int = 3,
    retry_delay: float = 1.0,
) -> list[str]:
    copied: list[str] = []
    for raw_rel in rel_files:
        rel = validate_rel_posix_path(raw_rel)
        if rel is None:
            print(f"Warning: skipping unsafe relative path {raw_rel!r} from live manifest")
            continue
        url = f"{source_base_url.rstrip('/')}/{rel}"
        try:
            data = download_bytes(
                url,
                token=None,
                no_cache=True,
                retries=retries,
                retry_delay=retry_delay,
            )
        except urllib.error.HTTPError as err:
            if err.code == 404:
                continue
            print(f"Warning: could not fetch {url} (HTTP {err.code}); skipping")
            continue
        except Exception as err:
            print(f"Warning: could not fetch {url} ({err}); skipping")
            continue
        dest = target_dir / pathlib.PurePosixPath(rel)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        copied.append(rel)
    return sorted(set(copied))


def preserve_live_section(
    out_dir: pathlib.Path,
    pages_base: str,
    section: str,
    *,
    manifest: dict[str, Any] | None,
    skip_version: str | None = None,
    fallback_tags: list[str] | None = None,
    retries: int = 3,
    retry_delay: float = 1.0,
) -> dict[str, list[str]]:
    """Download all previously published versions of a section from live Pages.

    Uses ``versions.json`` when present. On initial migration (when ``versions.json``
    does not yet exist on live Pages), checks ``/<section>/latest/``, falls back to
    legacy flat ``/<section>/`` (migrating it into ``/<section>/latest/``), and probes
    any known release tags.
    """
    section_base = f"{pages_base.rstrip('/')}/{section}"
    section_out = out_dir / section
    fallback_files = SECTION_FALLBACK_FILES[section]
    preserved: dict[str, list[str]] = {}

    if manifest is not None and isinstance(manifest.get(section), dict):
        raw_versions: dict[str, Any] = manifest[section]
        for raw_ver, raw_files in raw_versions.items():
            if not isinstance(raw_ver, str) or not VERSION_SLOT_RE.fullmatch(raw_ver):
                print(f"Warning: skipping invalid version slot {raw_ver!r} in live manifest")
                continue
            if raw_ver == skip_version:
                continue
            if isinstance(raw_files, list):
                files_to_fetch = [f for f in raw_files if isinstance(f, str)]
            else:
                files_to_fetch = list(fallback_files)
            if not files_to_fetch:
                continue
            copied = _download_version_files(
                f"{section_base}/{raw_ver}",
                section_out / raw_ver,
                files_to_fetch,
                retries=retries,
                retry_delay=retry_delay,
            )
            if copied:
                preserved[raw_ver] = copied
        return preserved

    # Bootstrap / fallback mode when versions.json is not yet present on live Pages.
    if skip_version != "latest":
        copied = _download_version_files(
            f"{section_base}/latest",
            section_out / "latest",
            fallback_files,
            retries=retries,
            retry_delay=retry_delay,
        )
        if not copied:
            # Migrate legacy unversioned /<section>/* into /<section>/latest/*
            copied = _download_version_files(
                section_base,
                section_out / "latest",
                fallback_files,
                retries=retries,
                retry_delay=retry_delay,
            )
        if copied:
            preserved["latest"] = copied

    for tag in sorted(set(fallback_tags or []), key=semver_sort_key):
        if tag == skip_version or not VERSION_SLOT_RE.fullmatch(tag):
            continue
        copied = _download_version_files(
            f"{section_base}/{tag}",
            section_out / tag,
            fallback_files,
            retries=retries,
            retry_delay=retry_delay,
        )
        if copied:
            preserved[tag] = copied

    return preserved


def stage_local_section_version(
    out_dir: pathlib.Path,
    section: str,
    version_slot: str,
    source_dir: pathlib.Path,
) -> list[str]:
    """Copy a locally generated docs/report directory into /<section>/<version_slot>/."""
    validate_version_slot(version_slot)
    target_dir = out_dir / section / version_slot
    if target_dir.exists():
        shutil.rmtree(target_dir)
    shutil.copytree(source_dir, target_dir)
    return list_relative_files(target_dir)


def mirror_latest_conformance_svg(
    out_dir: pathlib.Path,
    conformance_versions: dict[str, list[str]],
) -> bool:
    """Mirror latest sdk-conformance-matrix.svg to /conformance/sdk-conformance-matrix.svg.

    Preserves backwards compatibility for README badges and bookmarks linking directly to
    /conformance/sdk-conformance-matrix.svg.
    """
    for slot in ordered_version_slots(list(conformance_versions.keys())):
        if "sdk-conformance-matrix.svg" in conformance_versions.get(slot, []):
            src = out_dir / "conformance" / slot / "sdk-conformance-matrix.svg"
            if src.is_file():
                dst = out_dir / "conformance" / "sdk-conformance-matrix.svg"
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dst)
                return True
    return False


def write_versions_manifest(
    out_dir: pathlib.Path,
    latest_release: str,
    conformance_versions: dict[str, list[str]],
    telemetry_versions: dict[str, list[str]],
) -> dict[str, Any]:
    """Write machine-readable /versions.json manifest for downstream workflows & tools."""
    manifest: dict[str, Any] = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_release": latest_release,
        "conformance": {
            slot: sorted(set(conformance_versions[slot]))
            for slot in ordered_version_slots(list(conformance_versions.keys()))
        },
        "telemetry": {
            slot: sorted(set(telemetry_versions[slot]))
            for slot in ordered_version_slots(list(telemetry_versions.keys()))
        },
    }
    (out_dir / "versions.json").write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


def _version_badge(slot: str, latest_release: str) -> str:
    if slot == "latest":
        return '<span class="badge badge-main">main</span>'
    if slot == latest_release:
        return '<span class="badge badge-release">latest release</span>'
    return '<span class="badge">release</span>'


def write_conformance_index(
    out_dir: pathlib.Path,
    repo: str,
    latest_release: str,
    conformance_versions: dict[str, list[str]],
    *,
    has_telemetry: bool = False,
    has_mirrored_svg: bool = False,
) -> None:
    """Write /conformance/index.html version picker and landing page."""
    if not conformance_versions:
        return
    ordered = ordered_version_slots(list(conformance_versions.keys()))
    primary_slot = ordered[0]
    primary_label = (
        "latest (main branch)" if primary_slot == "latest" else f"{primary_slot} (latest release)"
    )

    telemetry_link = (
        ' &middot; <a href="../telemetry/">Telemetry Reference</a>' if has_telemetry else ""
    )

    matrix_preview = ""
    if has_mirrored_svg:
        matrix_preview = (
            f'  <div class="matrix-preview">\n'
            f'    <a href="./{html.escape(primary_slot)}/" title="Open {html.escape(primary_slot)} conformance dashboard">\n'
            f'      <img src="./sdk-conformance-matrix.svg" alt="OTLP-MMAP OpenTelemetry SDK Conformance Matrix" />\n'
            f"    </a>\n"
            f"  </div>\n"
        )

    rows_html: list[str] = []
    for slot in ordered:
        files = set(conformance_versions.get(slot, []))
        esc_slot = html.escape(slot)
        label = "latest (main)" if slot == "latest" else slot
        lang_links: list[str] = []
        for fname, lang_label in CONFORMANCE_LANGUAGE_REPORTS:
            if fname in files:
                lang_links.append(f'<a href="./{esc_slot}/{fname}">{lang_label}</a>')
        if "sdk-conformance-matrix.svg" in files:
            lang_links.append(f'<a href="./{esc_slot}/sdk-conformance-matrix.svg">SVG</a>')
        if "summary.json" in files:
            lang_links.append(f'<a href="./{esc_slot}/summary.json">JSON</a>')
        artifacts_cell = " &middot; ".join(lang_links) if lang_links else "—"
        rows_html.append(
            "      <tr>\n"
            f'        <td><a href="./{esc_slot}/"><strong>{html.escape(label)}</strong></a> '
            f"{_version_badge(slot, latest_release)}</td>\n"
            f'        <td><a href="./{esc_slot}/">Open Dashboard &rarr;</a></td>\n'
            f"        <td>{artifacts_cell}</td>\n"
            "      </tr>"
        )

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>OTLP-MMAP SDK Conformance Reports — Versions</title>
  <style>
    :root {{
      --bg: #ffffff; --surface: #f6f8fa; --border: #d0d7de;
      --text: #1f2328; --muted: #656d76; --accent: #0969da;
      --badge-bg: #eaeef2; --badge-fg: #24292f;
      --badge-main-bg: #ddf4ff; --badge-main-fg: #0969da;
      --badge-rel-bg: #dafbe1; --badge-rel-fg: #116329;
    }}
    @media (prefers-color-scheme: dark) {{
      :root {{
        --bg: #0d1117; --surface: #161b22; --border: #30363d;
        --text: #e6edf3; --muted: #8b949e; --accent: #58a6ff;
        --badge-bg: #21262d; --badge-fg: #c9d1d9;
        --badge-main-bg: #132c47; --badge-main-fg: #79c0ff;
        --badge-rel-bg: #12361f; --badge-rel-fg: #56d364;
      }}
    }}
    body {{ font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); max-width: 980px; margin: 2rem auto; padding: 0 1.25rem 3rem; line-height: 1.55; }}
    a {{ color: var(--accent); text-decoration: none; }}
    a:hover {{ text-decoration: underline; }}
    .nav {{ color: var(--muted); font-size: 0.95rem; margin-bottom: 1.5rem; }}
    .cta {{ display: inline-block; background: var(--accent); color: #ffffff; padding: 0.55rem 1rem; border-radius: 6px; font-weight: 600; margin: 0.5rem 0 1.25rem; }}
    .cta:hover {{ text-decoration: none; opacity: 0.92; }}
    .matrix-preview {{ margin: 1rem 0 1.5rem; padding: 0.75rem; border: 1px solid var(--border); border-radius: 8px; background: var(--surface); overflow-x: auto; }}
    .matrix-preview img {{ max-width: 100%; height: auto; display: block; }}
    table {{ width: 100%; border-collapse: collapse; margin-top: 0.75rem; }}
    th, td {{ border: 1px solid var(--border); padding: 0.6rem 0.75rem; text-align: left; }}
    th {{ background: var(--surface); }}
    .badge {{ display: inline-block; font-size: 0.75rem; font-weight: 600; padding: 0.1rem 0.45rem; border-radius: 999px; background: var(--badge-bg); color: var(--badge-fg); margin-left: 0.35rem; }}
    .badge-main {{ background: var(--badge-main-bg); color: var(--badge-main-fg); }}
    .badge-release {{ background: var(--badge-rel-bg); color: var(--badge-rel-fg); }}
  </style>
</head>
<body>
  <p class="nav">
    <a href="../">&larr; OTLP-MMAP Portal</a>{telemetry_link} &middot;
    <a href="../versions.json">versions.json</a> &middot;
    <a href="https://github.com/{html.escape(repo)}">GitHub</a>
  </p>
  <h1>OpenTelemetry SDK Conformance Reports</h1>
  <p>Select a version to inspect 5-language differential equivalence results (Go, Java, Python, Node.js, Rust) and side-by-side normalized OTLP JSON diffs.</p>
  <p><a class="cta" href="./{html.escape(primary_slot)}/">Open {html.escape(primary_label)} Dashboard &rarr;</a></p>
{matrix_preview}
  <h2>Available Versions</h2>
  <table>
    <thead>
      <tr>
        <th>Version</th>
        <th>Dashboard</th>
        <th>Per-Language Reports &amp; Data</th>
      </tr>
    </thead>
    <tbody>
{chr(10).join(rows_html)}
    </tbody>
  </table>
</body>
</html>
"""
    conf_dir = out_dir / "conformance"
    conf_dir.mkdir(parents=True, exist_ok=True)
    (conf_dir / "index.html").write_text(page, encoding="utf-8")


def write_telemetry_index(
    out_dir: pathlib.Path,
    repo: str,
    latest_release: str,
    telemetry_versions: dict[str, list[str]],
    *,
    has_conformance: bool = False,
) -> None:
    """Write /telemetry/index.html version picker and landing page."""
    if not telemetry_versions:
        return
    ordered = ordered_version_slots(list(telemetry_versions.keys()))
    primary_slot = ordered[0]
    primary_label = (
        "latest (main branch)" if primary_slot == "latest" else f"{primary_slot} (latest release)"
    )

    conformance_link = (
        ' &middot; <a href="../conformance/">SDK Conformance Reports</a>'
        if has_conformance
        else ""
    )

    rows_html: list[str] = []
    for slot in ordered:
        esc_slot = html.escape(slot)
        label = "latest (main)" if slot == "latest" else slot
        source_note = (
            "Continuous build from <code>main</code>"
            if slot == "latest"
            else f"Release snapshot for tag <code>{esc_slot}</code>"
        )
        rows_html.append(
            "      <tr>\n"
            f'        <td><a href="./{esc_slot}/"><strong>{html.escape(label)}</strong></a> '
            f"{_version_badge(slot, latest_release)}</td>\n"
            f'        <td><a href="./{esc_slot}/">Open Telemetry Reference &rarr;</a></td>\n'
            f"        <td>{source_note}</td>\n"
            "      </tr>"
        )

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>OTLP-MMAP Collector Self-Observability Telemetry — Versions</title>
  <style>
    :root {{
      --bg: #ffffff; --surface: #f6f8fa; --border: #d0d7de;
      --text: #1f2328; --muted: #656d76; --accent: #0969da;
      --badge-bg: #eaeef2; --badge-fg: #24292f;
      --badge-main-bg: #ddf4ff; --badge-main-fg: #0969da;
      --badge-rel-bg: #dafbe1; --badge-rel-fg: #116329;
    }}
    @media (prefers-color-scheme: dark) {{
      :root {{
        --bg: #0d1117; --surface: #161b22; --border: #30363d;
        --text: #e6edf3; --muted: #8b949e; --accent: #58a6ff;
        --badge-bg: #21262d; --badge-fg: #c9d1d9;
        --badge-main-bg: #132c47; --badge-main-fg: #79c0ff;
        --badge-rel-bg: #12361f; --badge-rel-fg: #56d364;
      }}
    }}
    body {{ font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); max-width: 980px; margin: 2rem auto; padding: 0 1.25rem 3rem; line-height: 1.55; }}
    a {{ color: var(--accent); text-decoration: none; }}
    a:hover {{ text-decoration: underline; }}
    code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.9em; background: var(--surface); padding: 0.1rem 0.3rem; border-radius: 4px; }}
    .nav {{ color: var(--muted); font-size: 0.95rem; margin-bottom: 1.5rem; }}
    .cta {{ display: inline-block; background: var(--accent); color: #ffffff; padding: 0.55rem 1rem; border-radius: 6px; font-weight: 600; margin: 0.5rem 0 1.25rem; }}
    .cta:hover {{ text-decoration: none; opacity: 0.92; }}
    table {{ width: 100%; border-collapse: collapse; margin-top: 0.75rem; }}
    th, td {{ border: 1px solid var(--border); padding: 0.6rem 0.75rem; text-align: left; }}
    th {{ background: var(--surface); }}
    .badge {{ display: inline-block; font-size: 0.75rem; font-weight: 600; padding: 0.1rem 0.45rem; border-radius: 999px; background: var(--badge-bg); color: var(--badge-fg); margin-left: 0.35rem; }}
    .badge-main {{ background: var(--badge-main-bg); color: var(--badge-main-fg); }}
    .badge-release {{ background: var(--badge-rel-bg); color: var(--badge-rel-fg); }}
  </style>
</head>
<body>
  <p class="nav">
    <a href="../">&larr; OTLP-MMAP Portal</a>{conformance_link} &middot;
    <a href="../versions.json">versions.json</a> &middot;
    <a href="https://github.com/{html.escape(repo)}">GitHub</a>
  </p>
  <h1>Collector Self-Observability Telemetry Reference</h1>
  <p>Select a version to browse all <code>otlp-mmap-collector</code> Prometheus self-observability metrics, units, histogram buckets, and typed attribute enums generated from the OpenTelemetry Weaver v2 registry.</p>
  <p><a class="cta" href="./{html.escape(primary_slot)}/">Open {html.escape(primary_label)} Reference &rarr;</a></p>

  <h2>Available Versions</h2>
  <table>
    <thead>
      <tr>
        <th>Version</th>
        <th>Reference</th>
        <th>Source</th>
      </tr>
    </thead>
    <tbody>
{chr(10).join(rows_html)}
    </tbody>
  </table>
</body>
</html>
"""
    tel_dir = out_dir / "telemetry"
    tel_dir.mkdir(parents=True, exist_ok=True)
    (tel_dir / "index.html").write_text(page, encoding="utf-8")


def _format_version_links(section: str, slots: list[str]) -> str:
    links: list[str] = []
    for slot in ordered_version_slots(slots):
        esc_slot = html.escape(slot)
        label = "latest (main)" if slot == "latest" else slot
        links.append(f'<a href="./{section}/{esc_slot}/"><code>{html.escape(label)}</code></a>')
    return " &middot; ".join(links)


def write_landing_page(
    out_dir: pathlib.Path,
    repo: str,
    latest_version: str,
    conformance_versions: list[str] | None = None,
    telemetry_versions: list[str] | None = None,
) -> None:
    owner, name = repo.split("/", 1)
    pages_base = f"https://{owner}.github.io/{name}"
    ver_clean = latest_version.lstrip("v")
    tag = latest_version if latest_version.startswith("v") else f"v{latest_version}"

    conf_slots = ordered_version_slots(conformance_versions or [])
    tel_slots = ordered_version_slots(telemetry_versions or [])
    has_conformance = bool(conf_slots)
    has_telemetry = bool(tel_slots)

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
    conformance_section = ""
    if has_conformance:
        primary_conf = conf_slots[0]
        ver_links = _format_version_links("conformance", conf_slots)
        conformance_section = f"""
  <h2>OpenTelemetry SDK Conformance Reports</h2>
  <p>Inspect cross-language differential equivalence results and side-by-side normalized OTLP JSON diffs across Go, Java, Python, Node.js, and Rust:</p>
  <p><a href="./conformance/{html.escape(primary_conf)}/"><strong>Open Interactive Conformance Dashboard ({html.escape(primary_conf)}) &rarr;</strong></a> &middot; <a href="./conformance/">All Versions</a></p>
  <p class="versions">Versions: {ver_links}</p>
"""

    telemetry_section = ""
    if has_telemetry:
        primary_tel = tel_slots[0]
        ver_links = _format_version_links("telemetry", tel_slots)
        telemetry_section = f"""
  <h2>Collector Self-Observability Telemetry</h2>
  <p>Browse all <code>otlp-mmap-collector</code> Prometheus self-observability metrics, units, histogram buckets, and typed attribute enums generated from the OpenTelemetry Weaver v2 registry:</p>
  <p><a href="./telemetry/{html.escape(primary_tel)}/"><strong>Open Collector Self-Observability Telemetry Reference ({html.escape(primary_tel)}) &rarr;</strong></a> &middot; <a href="./telemetry/">All Versions</a></p>
  <p class="versions">Versions: {ver_links}</p>
"""

    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>OTLP-MMAP Packages, Conformance &amp; Telemetry</title>
  <style>
    body {{ font-family: system-ui, -apple-system, sans-serif; max-width: 860px; margin: 2rem auto; padding: 0 1rem; line-height: 1.5; }}
    pre {{ background: #f4f6f8; padding: 0.9rem 1rem; border-radius: 6px; overflow-x: auto; }}
    code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }}
    .versions {{ font-size: 0.92rem; color: #57606a; }}
  </style>
</head>
<body>
  <h1>OTLP-MMAP GitHub Package Index</h1>
  <p>Latest release: <strong>{html.escape(tag)}</strong> &middot;
     <a href="https://github.com/{html.escape(repo)}">Source Repository</a> &middot;
     <a href="https://github.com/{html.escape(repo)}/releases">Releases</a>{conformance_nav}{telemetry_nav}</p>
{conformance_section}{telemetry_section}
  <h2>Collector (Docker / GHCR)</h2>
  <pre><code>docker pull ghcr.io/{html.escape(owner.lower())}/otlp-mmap-collector:{html.escape(tag)}</code></pre>

  <h2>Kubernetes Helm Chart (GHCR OCI)</h2>
  <pre><code>helm upgrade --install otlp-mmap oci://ghcr.io/{html.escape(owner.lower())}/charts/otlp-mmap-collector --version {html.escape(ver_clean)} --namespace observability --create-namespace</code></pre>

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


def build_site(
    *,
    repo: str,
    out_dir: pathlib.Path,
    version: str | None = None,
    maven_stage: pathlib.Path | None = None,
    conformance_dir: pathlib.Path | None = None,
    conformance_version: str = "latest",
    preserve_live_conformance: bool = False,
    telemetry_dir: pathlib.Path | None = None,
    telemetry_version: str = "latest",
    preserve_live_telemetry: bool = False,
    offline: bool = False,
    pages_base_url: str | None = None,
    token: str | None = None,
    retry_delay: float = 1.0,
) -> dict[str, Any]:
    """Build the complete static GitHub Pages output directory and return build summary."""
    validate_version_slot(conformance_version)
    validate_version_slot(telemetry_version)

    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    owner, name = repo.split("/", 1)
    effective_pages_base = (pages_base_url or f"https://{owner}.github.io/{name}").rstrip("/")

    maven_out = out_dir / "maven"
    if maven_stage is not None and maven_stage.exists():
        shutil.copytree(maven_stage, maven_out, dirs_exist_ok=True)
    else:
        maven_out.mkdir(parents=True, exist_ok=True)

    artifact_dir = maven_out / GROUP_PATH
    artifact_dir.mkdir(parents=True, exist_ok=True)

    maven_versions: list[str] = []
    for child in artifact_dir.iterdir():
        if child.is_dir():
            maven_versions.append(child.name)

    pkg_links: dict[str, list[tuple[str, str, str | None]]] = {k: [] for k in PYPI_PACKAGES}
    detected_tags: list[str] = []

    if not offline:
        releases = fetch_json(
            f"https://api.github.com/repos/{repo}/releases?per_page=100",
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
                asset_name = asset.get("name", "")
                dl_url = asset.get("browser_download_url", "")
                if not asset_name or not dl_url:
                    continue

                # 1. PEP 503 wheel/sdist entries (always carry #sha256= fragment)
                for pkg, pat in PYPI_PACKAGES.items():
                    if pat.match(asset_name):
                        digest = sums.get(asset_name)
                        if not digest:
                            digest = hashlib.sha256(download_bytes(dl_url, token)).hexdigest()
                        pkg_links[pkg].append((asset_name, dl_url, digest))

                # 2. Historical Maven artifacts from previous releases
                if asset_name.startswith(f"{ARTIFACT_ID}-{ver_clean}") and asset_name.endswith(
                    (".jar", ".pom")
                ):
                    ver_dir = artifact_dir / ver_clean
                    target = ver_dir / asset_name
                    if not target.exists():
                        ver_dir.mkdir(parents=True, exist_ok=True)
                        payload = download_bytes(dl_url, token)
                        expected_sha = sums.get(asset_name)
                        if expected_sha:
                            actual_sha = hashlib.sha256(payload).hexdigest()
                            if actual_sha != expected_sha:
                                raise ValueError(
                                    f"Historical Maven asset {asset_name} SHA-256 mismatch: "
                                    f"got {actual_sha}, expected {expected_sha}"
                                )
                        target.write_bytes(payload)
                        write_checksums(target)
                    maven_versions.append(ver_clean)

    # Fetch live versions.json once if either section needs live preservation.
    live_manifest: dict[str, Any] | None = None
    should_fetch_live = (preserve_live_conformance or preserve_live_telemetry) and (
        not offline or pages_base_url is not None
    )
    if should_fetch_live:
        live_manifest = fetch_live_versions_manifest(
            effective_pages_base,
            retries=3,
            retry_delay=retry_delay,
        )

    conformance_versions: dict[str, list[str]] = {}
    if preserve_live_conformance and should_fetch_live:
        skip_conf = (
            conformance_version
            if (conformance_dir is not None and conformance_dir.exists())
            else None
        )
        conformance_versions.update(
            preserve_live_section(
                out_dir,
                effective_pages_base,
                "conformance",
                manifest=live_manifest,
                skip_version=skip_conf,
                fallback_tags=detected_tags,
                retries=3,
                retry_delay=retry_delay,
            )
        )
    if conformance_dir is not None and conformance_dir.exists():
        staged_files = stage_local_section_version(
            out_dir, "conformance", conformance_version, conformance_dir
        )
        if staged_files:
            conformance_versions[conformance_version] = staged_files

    telemetry_versions: dict[str, list[str]] = {}
    if preserve_live_telemetry and should_fetch_live:
        skip_tel = (
            telemetry_version if (telemetry_dir is not None and telemetry_dir.exists()) else None
        )
        telemetry_versions.update(
            preserve_live_section(
                out_dir,
                effective_pages_base,
                "telemetry",
                manifest=live_manifest,
                skip_version=skip_tel,
                fallback_tags=detected_tags,
                retries=3,
                retry_delay=retry_delay,
            )
        )
    if telemetry_dir is not None and telemetry_dir.exists():
        staged_files = stage_local_section_version(
            out_dir, "telemetry", telemetry_version, telemetry_dir
        )
        if staged_files:
            telemetry_versions[telemetry_version] = staged_files

    resolved_version = version
    if not resolved_version:
        if detected_tags:
            resolved_version = sorted(set(detected_tags), key=semver_sort_key)[-1]
        elif maven_versions:
            resolved_version = f"v{sorted(set(maven_versions), key=semver_sort_key)[-1]}"
        elif isinstance(live_manifest, dict) and isinstance(
            live_manifest.get("latest_release"), str
        ):
            resolved_version = live_manifest["latest_release"]
        else:
            resolved_version = "v0.2.0"

    write_maven_metadata(artifact_dir, maven_versions)
    ensure_maven_checksums(maven_out)
    write_pep503_index(out_dir / "pypi" / "simple", pkg_links)

    has_mirrored_svg = mirror_latest_conformance_svg(out_dir, conformance_versions)
    write_conformance_index(
        out_dir,
        repo,
        resolved_version,
        conformance_versions,
        has_telemetry=bool(telemetry_versions),
        has_mirrored_svg=has_mirrored_svg,
    )
    write_telemetry_index(
        out_dir,
        repo,
        resolved_version,
        telemetry_versions,
        has_conformance=bool(conformance_versions),
    )
    manifest = write_versions_manifest(
        out_dir,
        resolved_version,
        conformance_versions,
        telemetry_versions,
    )
    write_landing_page(
        out_dir,
        repo,
        resolved_version,
        conformance_versions=list(conformance_versions.keys()),
        telemetry_versions=list(telemetry_versions.keys()),
    )
    return {
        "version": resolved_version,
        "maven_versions": sorted(set(maven_versions)),
        "pypi_assets": {k: len(v) for k, v in pkg_links.items()},
        "conformance_versions": manifest["conformance"],
        "telemetry_versions": manifest["telemetry"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build GitHub Pages Maven + PEP 503 + Versioned Conformance + Telemetry site"
    )
    parser.add_argument("--repo", required=True, help="GitHub owner/repo, e.g. jsuereth/otlp-mmap")
    parser.add_argument(
        "--version",
        required=False,
        default=None,
        help="Current release tag, e.g. v0.3.0 (auto-detected from latest GitHub Release if omitted)",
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
        help="Optional directory containing interactive HTML conformance reports to publish under /conformance/<version>/",
    )
    parser.add_argument(
        "--conformance-version",
        required=False,
        default="latest",
        help="Target version directory under /conformance/ (default: latest; use vX.Y.Z for release snapshots)",
    )
    parser.add_argument(
        "--preserve-live-conformance",
        action="store_true",
        help="Fetch existing /conformance/<ver>/ versions from live Pages to preserve them alongside any newly published slot",
    )
    parser.add_argument(
        "--telemetry-dir",
        required=False,
        default=None,
        type=pathlib.Path,
        help="Optional directory containing Weaver-generated HTML telemetry docs to publish under /telemetry/<version>/",
    )
    parser.add_argument(
        "--telemetry-version",
        required=False,
        default="latest",
        help="Target version directory under /telemetry/ (default: latest; use vX.Y.Z for release snapshots)",
    )
    parser.add_argument(
        "--preserve-live-telemetry",
        action="store_true",
        help="Fetch existing /telemetry/<ver>/ versions from live Pages to preserve them alongside any newly published slot",
    )
    parser.add_argument(
        "--pages-base-url",
        required=False,
        default=None,
        help="Override live GitHub Pages base URL (defaults to https://<owner>.github.io/<repo>; useful for local testing)",
    )
    parser.add_argument("--out-dir", required=True, type=pathlib.Path, help="Output Pages directory")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip GitHub Releases API query (local test; --pages-base-url still honored if provided)",
    )
    args = parser.parse_args()

    summary = build_site(
        repo=args.repo,
        out_dir=args.out_dir,
        version=args.version,
        maven_stage=args.maven_stage,
        conformance_dir=args.conformance_dir,
        conformance_version=args.conformance_version,
        preserve_live_conformance=args.preserve_live_conformance,
        telemetry_dir=args.telemetry_dir,
        telemetry_version=args.telemetry_version,
        preserve_live_telemetry=args.preserve_live_telemetry,
        offline=args.offline,
        pages_base_url=args.pages_base_url,
        token=os.environ.get("GITHUB_TOKEN"),
    )
    print(
        f"Built GitHub Pages index in {args.out_dir}: "
        f"version={summary['version']}, "
        f"maven_versions={summary['maven_versions']}, "
        f"pypi_assets={summary['pypi_assets']}, "
        f"conformance_versions={list(summary['conformance_versions'].keys())}, "
        f"telemetry_versions={list(summary['telemetry_versions'].keys())}"
    )


if __name__ == "__main__":
    main()
