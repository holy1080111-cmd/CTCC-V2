"""Synthetic private-file contracts. No credential/configuration is installed."""

import os
from pathlib import Path

import certifi
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from app.okx_live import native_runtime_v1 as subject


def _declared_directory_seam(monkeypatch):
    # Temporary test roots are NOT claimed as validated deployment ACLs.
    monkeypatch.setattr(subject, "require_private_evidence_base_v2", lambda path: path)
    monkeypatch.setattr(subject, "_windows_private", lambda path: None)


def test_runtime_secret_file_hardlink_is_refused_before_reading(monkeypatch, tmp_path):
    _declared_directory_seam(monkeypatch)
    private = tmp_path / "private"
    private.mkdir()
    outside = tmp_path / "outside-synthetic"
    outside.write_bytes(b"synthetic-no-secret")
    inside = private / "runtime.json"
    os.link(outside, inside)
    with pytest.raises(subject.LiveRuntimeConfigurationError):
        subject._read(inside, private)


def test_runtime_file_replacement_or_change_during_read_is_refused(
    monkeypatch, tmp_path
):
    _declared_directory_seam(monkeypatch)
    path = tmp_path / "runtime.json"
    path.write_bytes(b"synthetic")
    if os.name != "nt":
        path.chmod(0o600)
    original = subject._read_bounded_regular_file_v1

    def late_change(file, maximum):
        value = original(file, maximum)
        file.write_bytes(b"changed-synthetic")
        return value

    monkeypatch.setattr(subject, "_read_bounded_regular_file_v1", late_change)
    with pytest.raises(subject.LiveRuntimeConfigurationError):
        subject._read(path, tmp_path)


def test_runtime_file_cannot_escape_explicit_private_base(monkeypatch, tmp_path):
    _declared_directory_seam(monkeypatch)
    private = tmp_path / "private"
    private.mkdir()
    path = tmp_path / "runtime.json"
    path.write_bytes(b"synthetic")
    with pytest.raises(subject.LiveRuntimeConfigurationError):
        subject._read(path, private)


@pytest.fixture
def runtime_file(monkeypatch, tmp_path):
    _declared_directory_seam(monkeypatch)
    base = tmp_path / "CTCC" / "private"
    base.mkdir(parents=True)

    def private_file(name, raw):
        path = base / name
        path.write_bytes(raw)
        if os.name != "nt":
            path.chmod(0o600)
        return path

    begin = b"-----BEGIN CERTIFICATE-----"
    end = b"-----END CERTIFICATE-----"
    pem = Path(certifi.where()).read_bytes().split(begin, 1)[1].split(end, 1)[0]
    ca = private_file("ca.crt", begin + pem + end + b"\n")
    key = private_file("key.bin", b"synthetic-fixture-only")
    doc = {
        "schema": subject.SCHEMA,
        "region": "global",
        "database_oid": 17000,
        "owner_oid": 17001,
        "ca_file": str(ca),
        "ca_sha256": subject.sha(ca.read_bytes()),
        "journal_key_file": {"path": str(key), "sha256": subject.sha(key.read_bytes())},
    }
    for name in ("account_source_root", "public_root", "evidence_root"):
        root = base / name
        root.mkdir()
        doc[name] = str(root)
    for oid, name in enumerate(
        ("operator", "writer", "collector", "reconciler"), 17002
    ):
        doc[name] = {
            "oid": oid,
            "name": name,
            "dsn": f"postgresql+asyncpg://{name}:synthetic@pg.invalid:5432/fixture",
        }
    path = private_file("runtime.json", subject.canonical(doc))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    monkeypatch.setenv(subject.ENVIRONMENT_NAME, str(path))
    for marker in (
        subject.WINDOWS_TOOL_PROFILE_ENVIRONMENT_NAME,
        subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME,
    ):
        monkeypatch.delenv(marker, raising=False)

    def no_connection(*_args, **_kwargs):
        pytest.fail("private configuration must not connect to PostgreSQL")

    monkeypatch.setattr(AsyncEngine, "connect", no_connection)
    return path, doc


@pytest.mark.asyncio
@pytest.mark.parametrize("windows_wrapper", [False, True])
async def test_matching_wrapped_and_legacy_standalone_runtime(
    runtime_file, monkeypatch, windows_wrapper
):
    path, doc = runtime_file
    if windows_wrapper:
        monkeypatch.setenv(
            subject.WINDOWS_TOOL_PROFILE_ENVIRONMENT_NAME, "fixture-wrapper"
        )
        monkeypatch.setenv(
            subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, subject.sha(path.read_bytes())
        )
    async with subject.configured_live_runtime_v1() as owner:
        assert (
            subject._replay_live_runtime_v1(owner, key=subject._KEY)["region"]
            == doc["region"]
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["replaced", "missing", "invalid", "orphan-hash", "orphan-runtime-path"]
)
async def test_windows_runtime_custody_refuses_before_engine_creation(
    runtime_file, monkeypatch, fault
):
    path, original = runtime_file
    prior = subject.sha(path.read_bytes())
    monkeypatch.setenv(subject.WINDOWS_TOOL_PROFILE_ENVIRONMENT_NAME, "fixture-wrapper")
    if fault == "replaced":
        replacement = {**original, "database_oid": 17100}
        raw = subject.canonical(replacement)
        assert subject._document(raw, path.parent) == replacement
        path.write_bytes(raw)
        monkeypatch.setenv(subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, prior)
    elif fault == "invalid":
        monkeypatch.setenv(subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, "A" * 64)
    elif fault == "orphan-hash":
        monkeypatch.delenv(subject.ENVIRONMENT_NAME)
        monkeypatch.setenv(subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, prior)
    elif fault == "orphan-runtime-path":
        monkeypatch.delenv(subject.WINDOWS_TOOL_PROFILE_ENVIRONMENT_NAME)
        monkeypatch.setenv(subject.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, prior)

    def no_engine(*_args, **_kwargs):
        pytest.fail("an invalid runtime binding must not construct a database engine")

    monkeypatch.setattr(subject, "create_async_engine", no_engine)
    with pytest.raises(
        subject.LiveRuntimeConfigurationError,
        match="native_live_runtime_configuration_refused",
    ):
        async with subject.configured_live_runtime_v1():
            pytest.fail("an invalid runtime binding must not be admitted")
