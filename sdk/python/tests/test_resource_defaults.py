"""Tests for OpenTelemetry Resource SDK defaults, env vars, and merge precedence."""

from __future__ import annotations

import importlib.metadata
import tomllib
from pathlib import Path

import otlp_mmap_pybindings as native
import pytest

from otlp_mmap_sdk import (
    OtlpMmapSdk,
    TELEMETRY_SDK_LANGUAGE,
    TELEMETRY_SDK_NAME,
    __version__,
    default_service_name,
    parse_otel_resource_attributes,
    resolve_resource_attributes,
    sdk_version,
)
from otlp_mmap_sdk._version import __version__ as _module_version


def test_sdk_version_single_source_of_truth() -> None:
    assert __version__ == _module_version
    assert sdk_version() == _module_version
    assert __version__ != "unknown"

    pyproject = Path(__file__).resolve().parents[1] / "pyproject.toml"
    with pyproject.open("rb") as fh:
        data = tomllib.load(fh)
    assert "version" in data["project"]["dynamic"]
    assert (
        data["tool"]["setuptools"]["dynamic"]["version"]["attr"]
        == "otlp_mmap_sdk._version.__version__"
    )

    try:
        assert importlib.metadata.version("otlp-mmap-sdk") == __version__
    except importlib.metadata.PackageNotFoundError:
        pass


def test_default_service_name() -> None:
    assert default_service_name("/usr/bin/python3") == "unknown_service:python3"
    assert default_service_name("") == "unknown_service"
    assert default_service_name("   ") == "unknown_service"


def test_parse_otel_resource_attributes_percent_decoding_and_malformed() -> None:
    raw = (
        " cloud.region = us%20east%2C1 , eq.val = a%3Db , "
        "utf8.val = %E6%97%A5%E6%9C%AC%E8%AA%9E%F0%9F%9A%80 , "
        "plus.val = a+b , padded = %20hi%20 , empty.val = , "
        "no_equals , =empty_key , bad.hex = %ZZ , bad.trunc = %2 , "
        "bad.utf8 = %FF%FE , , dup = first , dup = second "
    )
    parsed = parse_otel_resource_attributes(raw)
    assert parsed == {
        "cloud.region": "us east,1",
        "eq.val": "a=b",
        "utf8.val": "日本語🚀",
        "plus.val": "a+b",
        "padded": " hi ",
        "empty.val": "",
        "dup": "second",
    }


def test_resolve_resource_attributes_precedence() -> None:
    # 1. Defaults only
    r0 = resolve_resource_attributes(env={}, executable="/usr/bin/python3")
    assert r0 == {
        "service.name": "unknown_service:python3",
        "telemetry.sdk.name": TELEMETRY_SDK_NAME,
        "telemetry.sdk.language": TELEMETRY_SDK_LANGUAGE,
        "telemetry.sdk.version": __version__,
    }

    # 2. OTEL_RESOURCE_ATTRIBUTES overrides default service.name
    r1 = resolve_resource_attributes(
        env={"OTEL_RESOURCE_ATTRIBUTES": "service.name=attr-svc,env=prod"},
        executable="/usr/bin/python3",
    )
    assert r1["service.name"] == "attr-svc"
    assert r1["env"] == "prod"

    # 3. OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES service.name
    r2 = resolve_resource_attributes(
        env={
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=attr-svc,env=prod",
            "OTEL_SERVICE_NAME": "env-svc",
        },
        executable="/usr/bin/python3",
    )
    assert r2["service.name"] == "env-svc"
    assert r2["env"] == "prod"

    # 4. Empty OTEL_SERVICE_NAME is treated as unset
    r_empty = resolve_resource_attributes(
        env={
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=attr-svc",
            "OTEL_SERVICE_NAME": "   ",
        },
        executable="/usr/bin/python3",
    )
    assert r_empty["service.name"] == "attr-svc"

    # 5. Explicit programmatic service_name overrides OTEL_SERVICE_NAME
    r3 = resolve_resource_attributes(
        service_name="code-svc",
        env={
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=attr-svc,env=prod",
            "OTEL_SERVICE_NAME": "env-svc",
        },
        executable="/usr/bin/python3",
    )
    assert r3["service.name"] == "code-svc"

    # 6. Explicit resource_attributes wins over everything (including cross-type override)
    r4 = resolve_resource_attributes(
        service_name="code-svc",
        resource_attributes={
            "service.name": "dict-svc",
            "env": "staging",
            "count": 42,
        },
        env={
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=attr-svc,env=prod,count=99",
            "OTEL_SERVICE_NAME": "env-svc",
        },
        executable="/usr/bin/python3",
    )
    assert r4["service.name"] == "dict-svc"
    assert r4["env"] == "staging"
    assert r4["count"] == 42


def test_sdk_mmap_readback_defaults_and_env_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Defaults only (no env vars, no explicit service_name)
    monkeypatch.delenv("OTEL_RESOURCE_ATTRIBUTES", raising=False)
    monkeypatch.delenv("OTEL_SERVICE_NAME", raising=False)
    p1 = str(tmp_path / "defaults.otlp")
    with OtlpMmapSdk(p1, preset="edge", async_collect_interval_secs=0) as sdk:
        res_ref = sdk.client.resource_ref
    reader1 = native.TestReader(p1)
    attrs1 = reader1.dict_get_resource(res_ref)["attributes"]
    assert attrs1["service.name"].startswith("unknown_service")
    assert attrs1["telemetry.sdk.name"] == "otlp-mmap"
    assert attrs1["telemetry.sdk.language"] == "python"
    assert attrs1["telemetry.sdk.version"] == __version__

    # 2. Env vars active without programmatic override
    monkeypatch.setenv(
        "OTEL_RESOURCE_ATTRIBUTES",
        "service.name=attr-svc,cloud.region=us%20east%2C1,team=obs",
    )
    monkeypatch.setenv("OTEL_SERVICE_NAME", "env-svc")
    p2 = str(tmp_path / "env.otlp")
    with OtlpMmapSdk(p2, preset="edge", async_collect_interval_secs=0) as sdk:
        res_ref2 = sdk.client.resource_ref
    attrs2 = native.TestReader(p2).dict_get_resource(res_ref2)["attributes"]
    assert attrs2["service.name"] == "env-svc"
    assert attrs2["cloud.region"] == "us east,1"
    assert attrs2["team"] == "obs"
    assert attrs2["telemetry.sdk.name"] == "otlp-mmap"
    assert attrs2["telemetry.sdk.language"] == "python"

    # 3. Explicit programmatic service_name & resource_attributes win over env vars
    p3 = str(tmp_path / "override.otlp")
    with OtlpMmapSdk(
        p3,
        service_name="explicit-svc",
        resource_attributes={"team": "platform"},
        preset="edge",
        async_collect_interval_secs=0,
    ) as sdk:
        res_ref3 = sdk.client.resource_ref
    attrs3 = native.TestReader(p3).dict_get_resource(res_ref3)["attributes"]
    assert attrs3["service.name"] == "explicit-svc"
    assert attrs3["team"] == "platform"
    assert attrs3["cloud.region"] == "us east,1"
