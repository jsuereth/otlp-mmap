#!/usr/bin/env python3
"""Unit tests for build_gh_pages_index.py (versioned /conformance/ & /telemetry/ Pages)."""

from __future__ import annotations

import functools
import hashlib
import html.parser
import http.server
import json
import pathlib
import sys
import tempfile
import threading
import unittest
import urllib.parse
from typing import Any
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_gh_pages_index as pages  # noqa: E402


class _LinkExtractor(html.parser.HTMLParser):
    """Extract all href and src attributes from an HTML document."""

    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for attr, val in attrs:
            if attr in ("href", "src") and val:
                self.links.append(val)


class _RecordingHandler(http.server.SimpleHTTPRequestHandler):
    """Quiet HTTP handler that records requests and supports fault injection."""

    requests_log: list[tuple[str, dict[str, str]]] = []
    fail_paths: dict[str, int] = {}

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        self.requests_log.append((self.path, {k.lower(): v for k, v in self.headers.items()}))
        if parsed.path in self.fail_paths:
            self.send_error(self.fail_paths[parsed.path], "Injected error")
            return
        super().do_GET()

    def log_message(self, format: str, *args: Any) -> None:
        return


class _LocalStaticServer:
    """Context manager serving a directory over localhost HTTP."""

    def __init__(self, root: pathlib.Path, fail_paths: dict[str, int] | None = None) -> None:
        self.root = root
        self.fail_paths = dict(fail_paths or {})
        self.requests_log: list[tuple[str, dict[str, str]]] = []
        self._httpd: http.server.ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def __enter__(self) -> _LocalStaticServer:
        requests_log = self.requests_log
        fail_paths = self.fail_paths

        class Handler(_RecordingHandler):
            pass

        Handler.requests_log = requests_log
        Handler.fail_paths = fail_paths

        bound = functools.partial(Handler, directory=str(self.root))
        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), bound)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    @property
    def base_url(self) -> str:
        assert self._httpd is not None
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"

    def __exit__(self, *args: Any) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)


def _write_file(path: pathlib.Path, content: str | bytes) -> pathlib.Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    return path


def _make_conformance_dir(base: pathlib.Path, tag: str) -> pathlib.Path:
    base.mkdir(parents=True, exist_ok=True)
    _write_file(base / "index.html", f"<html><body>Conformance {tag}</body></html>")
    _write_file(base / "sdk-conformance-matrix.svg", f"<svg data-ver='{tag}'></svg>")
    _write_file(base / "summary.json", json.dumps({"version": tag, "pass": 45}))
    for lang in ("go", "java", "python", "nodejs", "rust"):
        _write_file(base / f"{lang}.html", f"<html><body>{lang} {tag}</body></html>")
    return base


def _make_telemetry_dir(base: pathlib.Path, tag: str) -> pathlib.Path:
    base.mkdir(parents=True, exist_ok=True)
    _write_file(base / "index.html", f"<html><body>Telemetry {tag}</body></html>")
    return base


def _make_maven_stage(base: pathlib.Path, version: str) -> pathlib.Path:
    ver_dir = base / pages.GROUP_PATH / version
    jar = _write_file(ver_dir / f"otlp-mmap-sdk-{version}.jar", f"jar-bytes-{version}".encode())
    pom = _write_file(ver_dir / f"otlp-mmap-sdk-{version}.pom", f"<project>{version}</project>")
    pages.write_checksums(jar)
    pages.write_checksums(pom)
    return base


def _make_mock_releases(
    assets_root: pathlib.Path,
    server_base_url: str,
    versions: list[str],
) -> list[dict[str, Any]]:
    """Create mock GitHub Releases API payloads backed by files on the local HTTP server."""
    releases: list[dict[str, Any]] = []
    for tag in versions:
        ver_clean = tag.lstrip("v")
        rel_dir = assets_root / "releases" / tag
        jar_name = f"otlp-mmap-sdk-{ver_clean}.jar"
        pom_name = f"otlp-mmap-sdk-{ver_clean}.pom"
        sdk_whl = f"otlp_mmap_sdk-{ver_clean}-py3-none-any.whl"
        pyb_whl = f"otlp_mmap_pybindings-{ver_clean}-cp313-cp313-manylinux_2_28_x86_64.whl"

        asset_files = {
            jar_name: f"release-jar-{ver_clean}".encode(),
            pom_name: f"<project><version>{ver_clean}</version></project>".encode(),
            sdk_whl: f"wheel-sdk-{ver_clean}".encode(),
            pyb_whl: f"wheel-pyb-{ver_clean}".encode(),
        }
        checksum_lines = []
        assets_payload = []
        for fname, payload in asset_files.items():
            _write_file(rel_dir / fname, payload)
            digest = hashlib.sha256(payload).hexdigest()
            checksum_lines.append(f"{digest}  {fname}")
            assets_payload.append(
                {
                    "name": fname,
                    "browser_download_url": f"{server_base_url}/releases/{tag}/{fname}",
                }
            )
        _write_file(rel_dir / "SHA256SUMS.txt", "\n".join(checksum_lines) + "\n")
        assets_payload.append(
            {
                "name": "SHA256SUMS.txt",
                "browser_download_url": f"{server_base_url}/releases/{tag}/SHA256SUMS.txt",
            }
        )
        releases.append({"tag_name": tag, "draft": False, "assets": assets_payload})
    return releases


def _assert_relative_links_exist(
    test_case: unittest.TestCase,
    site_root: pathlib.Path,
    html_file: pathlib.Path,
) -> list[str]:
    """Verify every relative href/src in html_file resolves inside site_root."""
    parser = _LinkExtractor()
    parser.feed(html_file.read_text(encoding="utf-8"))
    relative_links: list[str] = []
    for link in parser.links:
        if link.startswith(("http://", "https://", "mailto:", "#")):
            continue
        relative_links.append(link)
        clean = link.split("#", 1)[0].split("?", 1)[0]
        resolved = (html_file.parent / clean).resolve()
        test_case.assertTrue(
            str(resolved).startswith(str(site_root.resolve())),
            f"Relative link {link!r} in {html_file} escaped site root",
        )
        if clean.endswith("/") or resolved.is_dir():
            test_case.assertTrue(
                (resolved / "index.html").is_file(),
                f"Broken directory link {link!r} in {html_file}: missing {resolved / 'index.html'}",
            )
        else:
            test_case.assertTrue(
                resolved.is_file(),
                f"Broken file link {link!r} in {html_file}: missing {resolved}",
            )
    return relative_links


class BuildGhPagesIndexTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = pathlib.Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_live_versioned_site(
        self,
        live_root: pathlib.Path,
        *,
        conformance_tags: list[str],
        telemetry_tags: list[str],
        latest_release: str,
    ) -> None:
        conf_manifest: dict[str, list[str]] = {}
        for slot in conformance_tags:
            d = _make_conformance_dir(live_root / "conformance" / slot, f"live-conf-{slot}")
            conf_manifest[slot] = pages.list_relative_files(d)

        tel_manifest: dict[str, list[str]] = {}
        for slot in telemetry_tags:
            d = _make_telemetry_dir(live_root / "telemetry" / slot, f"live-tel-{slot}")
            tel_manifest[slot] = pages.list_relative_files(d)

        pages.write_versions_manifest(live_root, latest_release, conf_manifest, tel_manifest)

    def test_publish_main_conformance_preserves_releases_telemetry_maven_and_pypi(self) -> None:
        """Publishing `main` conformance (`latest`) preserves v0.2.0, v0.3.0, telemetry, maven & pypi."""
        live_root = self.tmp / "live"
        self._seed_live_versioned_site(
            live_root,
            conformance_tags=["latest", "v0.2.0", "v0.3.0"],
            telemetry_tags=["latest", "v0.2.0", "v0.3.0"],
            latest_release="v0.3.0",
        )
        new_conf = _make_conformance_dir(self.tmp / "new-conf", "main-commit-abc123")
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root) as srv:
            mock_releases = _make_mock_releases(live_root, srv.base_url, ["v0.2.0", "v0.3.0"])
            with mock.patch.object(pages, "fetch_json", return_value=mock_releases):
                summary = pages.build_site(
                    repo="jsuereth/otlp-mmap",
                    out_dir=out_dir,
                    conformance_dir=new_conf,
                    conformance_version="latest",
                    preserve_live_conformance=True,
                    preserve_live_telemetry=True,
                    pages_base_url=srv.base_url,
                    retry_delay=0.0,
                )

            # Verify cache-busting query & headers were sent on live Pages reads.
            manifest_reqs = [r for r in srv.requests_log if r[0].startswith("/versions.json")]
            self.assertEqual(len(manifest_reqs), 1)
            self.assertIn("_cb=", manifest_reqs[0][0])
            self.assertIn("no-cache", manifest_reqs[0][1].get("cache-control", ""))

        # New `latest` conformance published; v0.2.0 & v0.3.0 preserved intact.
        self.assertIn("main-commit-abc123", (out_dir / "conformance/latest/index.html").read_text())
        self.assertIn("live-conf-v0.2.0", (out_dir / "conformance/v0.2.0/index.html").read_text())
        self.assertIn("live-conf-v0.3.0", (out_dir / "conformance/v0.3.0/index.html").read_text())

        # Mirrored badge SVG matches `latest`.
        self.assertIn(
            "main-commit-abc123",
            (out_dir / "conformance/sdk-conformance-matrix.svg").read_text(),
        )

        # All telemetry versions preserved intact.
        self.assertIn("live-tel-latest", (out_dir / "telemetry/latest/index.html").read_text())
        self.assertIn("live-tel-v0.2.0", (out_dir / "telemetry/v0.2.0/index.html").read_text())
        self.assertIn("live-tel-v0.3.0", (out_dir / "telemetry/v0.3.0/index.html").read_text())

        # Maven and PEP 503 PyPI indexes preserved from GitHub Releases.
        maven_meta = (
            out_dir / "maven" / pages.GROUP_PATH / "maven-metadata.xml"
        ).read_text(encoding="utf-8")
        self.assertIn("<version>0.2.0</version>", maven_meta)
        self.assertIn("<version>0.3.0</version>", maven_meta)
        self.assertIn("<latest>0.3.0</latest>", maven_meta)
        self.assertTrue((out_dir / "maven" / pages.GROUP_PATH / "0.2.0/otlp-mmap-sdk-0.2.0.jar").is_file())
        self.assertTrue((out_dir / "maven" / pages.GROUP_PATH / "0.3.0/otlp-mmap-sdk-0.3.0.jar").is_file())

        pypi_sdk = (out_dir / "pypi/simple/otlp-mmap-sdk/index.html").read_text(encoding="utf-8")
        self.assertIn("otlp_mmap_sdk-0.2.0-py3-none-any.whl#sha256=", pypi_sdk)
        self.assertIn("otlp_mmap_sdk-0.3.0-py3-none-any.whl#sha256=", pypi_sdk)
        pypi_pyb = (out_dir / "pypi/simple/otlp-mmap-pybindings/index.html").read_text(encoding="utf-8")
        self.assertIn("otlp_mmap_pybindings-0.2.0-", pypi_pyb)
        self.assertIn("otlp_mmap_pybindings-0.3.0-", pypi_pyb)

        # Manifest ordering: latest first, then newest release first.
        manifest = json.loads((out_dir / "versions.json").read_text(encoding="utf-8"))
        self.assertEqual(list(manifest["conformance"].keys()), ["latest", "v0.3.0", "v0.2.0"])
        self.assertEqual(list(manifest["telemetry"].keys()), ["latest", "v0.3.0", "v0.2.0"])
        self.assertEqual(summary["version"], "v0.3.0")

        # Validate all relative links in root, conformance, and telemetry index pages.
        _assert_relative_links_exist(self, out_dir, out_dir / "index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "conformance/index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "telemetry/index.html")

    def test_publish_main_telemetry_preserves_releases_and_conformance(self) -> None:
        """Publishing `main` telemetry (`latest`) preserves v0.2.0/v0.3.0 telemetry and all conformance."""
        live_root = self.tmp / "live"
        self._seed_live_versioned_site(
            live_root,
            conformance_tags=["latest", "v0.2.0", "v0.3.0"],
            telemetry_tags=["latest", "v0.2.0", "v0.3.0"],
            latest_release="v0.3.0",
        )
        new_tel = _make_telemetry_dir(self.tmp / "new-tel", "main-weaver-999")
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root) as srv:
            pages.build_site(
                repo="jsuereth/otlp-mmap",
                out_dir=out_dir,
                telemetry_dir=new_tel,
                telemetry_version="latest",
                preserve_live_conformance=True,
                preserve_live_telemetry=True,
                offline=True,
                pages_base_url=srv.base_url,
                retry_delay=0.0,
            )

        self.assertIn("main-weaver-999", (out_dir / "telemetry/latest/index.html").read_text())
        self.assertIn("live-tel-v0.2.0", (out_dir / "telemetry/v0.2.0/index.html").read_text())
        self.assertIn("live-tel-v0.3.0", (out_dir / "telemetry/v0.3.0/index.html").read_text())
        self.assertIn("live-conf-latest", (out_dir / "conformance/latest/index.html").read_text())
        self.assertIn("live-conf-v0.3.0", (out_dir / "conformance/v0.3.0/index.html").read_text())
        self.assertIn("live-conf-v0.2.0", (out_dir / "conformance/v0.2.0/index.html").read_text())

        _assert_relative_links_exist(self, out_dir, out_dir / "index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "conformance/index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "telemetry/index.html")

    def test_publish_release_tag_preserves_latest_prior_releases_maven_and_pypi(self) -> None:
        """Publishing release tag v0.3.0 adds v0.3.0 snapshots while preserving latest, v0.2.0, maven & pypi."""
        live_root = self.tmp / "live"
        self._seed_live_versioned_site(
            live_root,
            conformance_tags=["latest", "v0.2.0"],
            telemetry_tags=["latest", "v0.2.0"],
            latest_release="v0.2.0",
        )
        maven_stage = _make_maven_stage(self.tmp / "maven-stage", "0.3.0")
        rel_conf = _make_conformance_dir(self.tmp / "rel-conf", "release-v0.3.0")
        rel_tel = _make_telemetry_dir(self.tmp / "rel-tel", "release-v0.3.0")
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root) as srv:
            mock_releases = _make_mock_releases(live_root, srv.base_url, ["v0.2.0", "v0.3.0"])
            with mock.patch.object(pages, "fetch_json", return_value=mock_releases):
                pages.build_site(
                    repo="jsuereth/otlp-mmap",
                    out_dir=out_dir,
                    version="v0.3.0",
                    maven_stage=maven_stage,
                    conformance_dir=rel_conf,
                    conformance_version="v0.3.0",
                    preserve_live_conformance=True,
                    telemetry_dir=rel_tel,
                    telemetry_version="v0.3.0",
                    preserve_live_telemetry=True,
                    pages_base_url=srv.base_url,
                    retry_delay=0.0,
                )

        # New v0.3.0 snapshots published alongside preserved `latest` and `v0.2.0`.
        self.assertIn("release-v0.3.0", (out_dir / "conformance/v0.3.0/index.html").read_text())
        self.assertIn("live-conf-latest", (out_dir / "conformance/latest/index.html").read_text())
        self.assertIn("live-conf-v0.2.0", (out_dir / "conformance/v0.2.0/index.html").read_text())

        self.assertIn("release-v0.3.0", (out_dir / "telemetry/v0.3.0/index.html").read_text())
        self.assertIn("live-tel-latest", (out_dir / "telemetry/latest/index.html").read_text())
        self.assertIn("live-tel-v0.2.0", (out_dir / "telemetry/v0.2.0/index.html").read_text())

        # Maven stage (0.3.0) merged with historical 0.2.0 release.
        maven_meta = (
            out_dir / "maven" / pages.GROUP_PATH / "maven-metadata.xml"
        ).read_text(encoding="utf-8")
        self.assertIn("<version>0.2.0</version>", maven_meta)
        self.assertIn("<version>0.3.0</version>", maven_meta)
        self.assertIn("<release>0.3.0</release>", maven_meta)
        # Staged 0.3.0 JAR takes precedence over re-downloading.
        self.assertEqual(
            (out_dir / "maven" / pages.GROUP_PATH / "0.3.0/otlp-mmap-sdk-0.3.0.jar").read_bytes(),
            b"jar-bytes-0.3.0",
        )

        # Version picker pages list latest, v0.3.0, and v0.2.0 in descending order.
        conf_idx = (out_dir / "conformance/index.html").read_text(encoding="utf-8")
        self.assertLess(conf_idx.index("./latest/"), conf_idx.index("./v0.3.0/"))
        self.assertLess(conf_idx.index("./v0.3.0/"), conf_idx.index("./v0.2.0/"))
        self.assertIn('href="./v0.3.0/go.html"', conf_idx)

        tel_idx = (out_dir / "telemetry/index.html").read_text(encoding="utf-8")
        self.assertLess(tel_idx.index("./latest/"), tel_idx.index("./v0.3.0/"))
        self.assertLess(tel_idx.index("./v0.3.0/"), tel_idx.index("./v0.2.0/"))

        root_idx = (out_dir / "index.html").read_text(encoding="utf-8")
        for expected in (
            "./conformance/latest/",
            "./conformance/v0.3.0/",
            "./conformance/v0.2.0/",
            "./telemetry/latest/",
            "./telemetry/v0.3.0/",
            "./telemetry/v0.2.0/",
            "/maven/",
            "/pypi/simple/",
        ):
            self.assertIn(expected, root_idx)

        _assert_relative_links_exist(self, out_dir, out_dir / "index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "conformance/index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "telemetry/index.html")

    def test_bootstrap_migration_from_legacy_flat_pages(self) -> None:
        """When live Pages has legacy flat /conformance/* (no versions.json), migrate into latest/."""
        live_root = self.tmp / "legacy-live"
        _make_conformance_dir(live_root / "conformance", "legacy-flat-conf")
        _make_telemetry_dir(live_root / "telemetry", "legacy-flat-tel")
        new_tel = _make_telemetry_dir(self.tmp / "new-tel", "fresh-main-tel")
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root) as srv:
            pages.build_site(
                repo="jsuereth/otlp-mmap",
                out_dir=out_dir,
                version="v0.2.0",
                telemetry_dir=new_tel,
                telemetry_version="latest",
                preserve_live_conformance=True,
                preserve_live_telemetry=True,
                offline=True,
                pages_base_url=srv.base_url,
                retry_delay=0.0,
            )

        self.assertIn("legacy-flat-conf", (out_dir / "conformance/latest/index.html").read_text())
        self.assertIn("legacy-flat-conf", (out_dir / "conformance/sdk-conformance-matrix.svg").read_text())
        self.assertIn("fresh-main-tel", (out_dir / "telemetry/latest/index.html").read_text())

        manifest = json.loads((out_dir / "versions.json").read_text(encoding="utf-8"))
        self.assertEqual(list(manifest["conformance"].keys()), ["latest"])
        self.assertEqual(list(manifest["telemetry"].keys()), ["latest"])

        _assert_relative_links_exist(self, out_dir, out_dir / "index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "conformance/index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "telemetry/index.html")

    def test_manifest_fetch_500_fails_loudly_instead_of_clobbering(self) -> None:
        """Persistent 5xx on live versions.json raises RuntimeError so prior versions aren't wiped."""
        live_root = self.tmp / "live-err"
        live_root.mkdir(parents=True, exist_ok=True)
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root, fail_paths={"/versions.json": 503}) as srv:
            with self.assertRaises(RuntimeError):
                pages.build_site(
                    repo="jsuereth/otlp-mmap",
                    out_dir=out_dir,
                    version="v0.3.0",
                    preserve_live_conformance=True,
                    preserve_live_telemetry=True,
                    offline=True,
                    pages_base_url=srv.base_url,
                    retry_delay=0.0,
                )
            # Confirm retries occurred (3 attempts).
            attempts = [r for r in srv.requests_log if r[0].startswith("/versions.json")]
            self.assertEqual(len(attempts), 3)

    def test_rejects_invalid_version_slots_and_unsafe_manifest_paths(self) -> None:
        """Reject path-traversal slots on CLI and ignore unsafe paths in remote versions.json."""
        for bad_slot in ("", "../evil", "main", "0.3.0", "v0.3.0/../../x"):
            with self.assertRaises(ValueError):
                pages.validate_version_slot(bad_slot)

        live_root = self.tmp / "live-unsafe"
        _make_telemetry_dir(live_root / "telemetry" / "v0.2.0", "safe-tel")
        _write_file(
            live_root / "versions.json",
            json.dumps(
                {
                    "schema_version": 1,
                    "latest_release": "v0.2.0",
                    "conformance": {},
                    "telemetry": {
                        "../escape": ["index.html"],
                        "v0.2.0": ["index.html", "../secret.txt", "/etc/passwd", "a\\b"],
                    },
                }
            ),
        )
        out_dir = self.tmp / "out"

        with _LocalStaticServer(live_root) as srv:
            pages.build_site(
                repo="jsuereth/otlp-mmap",
                out_dir=out_dir,
                version="v0.2.0",
                preserve_live_telemetry=True,
                offline=True,
                pages_base_url=srv.base_url,
                retry_delay=0.0,
            )

        manifest = json.loads((out_dir / "versions.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["telemetry"], {"v0.2.0": ["index.html"]})
        self.assertFalse((out_dir / "telemetry/secret.txt").exists())

    def test_cli_invocation_release_only_without_latest_builds_valid_pickers(self) -> None:
        """CLI invocation works cleanly even when only release tags (no `latest`) exist yet."""
        import subprocess

        rel_conf = _make_conformance_dir(self.tmp / "cli-conf", "v0.3.0")
        rel_tel = _make_telemetry_dir(self.tmp / "cli-tel", "v0.3.0")
        maven_stage = _make_maven_stage(self.tmp / "cli-maven", "0.3.0")
        out_dir = self.tmp / "cli-out"

        proc = subprocess.run(
            [
                sys.executable,
                str(SCRIPT_DIR / "build_gh_pages_index.py"),
                "--repo",
                "jsuereth/otlp-mmap",
                "--version",
                "v0.3.0",
                "--maven-stage",
                str(maven_stage),
                "--conformance-dir",
                str(rel_conf),
                "--conformance-version",
                "v0.3.0",
                "--telemetry-dir",
                str(rel_tel),
                "--telemetry-version",
                "v0.3.0",
                "--out-dir",
                str(out_dir),
                "--offline",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        self.assertIn("conformance_versions=['v0.3.0']", proc.stdout)
        self.assertIn("telemetry_versions=['v0.3.0']", proc.stdout)
        self.assertTrue((out_dir / "conformance/sdk-conformance-matrix.svg").is_file())
        self.assertIn("v0.3.0 (latest release)", (out_dir / "conformance/index.html").read_text())
        self.assertIn("v0.3.0 (latest release)", (out_dir / "telemetry/index.html").read_text())
        _assert_relative_links_exist(self, out_dir, out_dir / "index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "conformance/index.html")
        _assert_relative_links_exist(self, out_dir, out_dir / "telemetry/index.html")

    def test_maven_stage_gets_sha256_and_sha512_checksums_and_catches_corruption(self) -> None:
        """Staged Maven repo with only md5/sha1 gets sha256 & sha512 for every artifact & metadata."""
        maven_stage = self.tmp / "maven-stage-mvn-deploy"
        ver_dir = maven_stage / pages.GROUP_PATH / "0.3.0"
        jar_bytes = b"staged-jar-0.3.0"
        pom_bytes = b"<project><version>0.3.0</version></project>"
        jar = _write_file(ver_dir / "otlp-mmap-sdk-0.3.0.jar", jar_bytes)
        pom = _write_file(ver_dir / "otlp-mmap-sdk-0.3.0.pom", pom_bytes)
        # Simulate default `mvn deploy` which emits only bare .md5 and .sha1 without newlines.
        for path, data in ((jar, jar_bytes), (pom, pom_bytes)):
            for algo in ("md5", "sha1"):
                _write_file(path.with_name(f"{path.name}.{algo}"), hashlib.new(algo, data).hexdigest())

        out_dir = self.tmp / "out-maven-checksums"
        pages.build_site(
            repo="jsuereth/otlp-mmap",
            out_dir=out_dir,
            version="v0.3.0",
            maven_stage=maven_stage,
            offline=True,
            retry_delay=0.0,
        )

        out_art_dir = out_dir / "maven" / pages.GROUP_PATH
        for target in (
            out_art_dir / "maven-metadata.xml",
            out_art_dir / "0.3.0" / "otlp-mmap-sdk-0.3.0.jar",
            out_art_dir / "0.3.0" / "otlp-mmap-sdk-0.3.0.pom",
        ):
            payload = target.read_bytes()
            for algo in ("md5", "sha1", "sha256", "sha512"):
                sidecar = target.with_name(f"{target.name}.{algo}")
                self.assertTrue(sidecar.is_file(), f"Missing {sidecar}")
                self.assertEqual(
                    sidecar.read_text(encoding="utf-8").strip(),
                    hashlib.new(algo, payload).hexdigest(),
                )

        # Corrupting a pre-existing checksum sidecar must fail loudly.
        _write_file(jar.with_name(f"{jar.name}.sha1"), "0" * 40)
        with self.assertRaisesRegex(ValueError, "Maven sha1 checksum mismatch"):
            pages.build_site(
                repo="jsuereth/otlp-mmap",
                out_dir=self.tmp / "out-maven-bad",
                version="v0.3.0",
                maven_stage=maven_stage,
                offline=True,
                retry_delay=0.0,
            )

    def test_pep503_computes_sha256_fallback_when_release_missing_checksums_file(self) -> None:
        """Even if a historical release lacks SHA256SUMS.txt, PEP 503 links still include #sha256=."""
        live_root = self.tmp / "live-no-sums"
        whl_bytes = b"wheel-without-sha256sums-entry"
        whl_name = "otlp_mmap_sdk-0.1.0-py3-none-any.whl"
        _write_file(live_root / "releases" / "v0.1.0" / whl_name, whl_bytes)
        out_dir = self.tmp / "out-pep503-fallback"

        with _LocalStaticServer(live_root) as srv:
            releases = [
                {
                    "tag_name": "v0.1.0",
                    "draft": False,
                    "assets": [
                        {
                            "name": whl_name,
                            "browser_download_url": f"{srv.base_url}/releases/v0.1.0/{whl_name}",
                        }
                    ],
                }
            ]
            with mock.patch.object(pages, "fetch_json", return_value=releases):
                pages.build_site(
                    repo="jsuereth/otlp-mmap",
                    out_dir=out_dir,
                    version="v0.1.0",
                    pages_base_url=srv.base_url,
                    retry_delay=0.0,
                )

        expected_sha = hashlib.sha256(whl_bytes).hexdigest()
        pypi_sdk = (out_dir / "pypi/simple/otlp-mmap-sdk/index.html").read_text(encoding="utf-8")
        self.assertIn(f"{whl_name}#sha256={expected_sha}", pypi_sdk)


if __name__ == "__main__":
    unittest.main()
