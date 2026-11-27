"""Inert scope checks for the two fixed-purpose disposable native entrypoints."""

import json
from dataclasses import asdict

import pytest

from scripts import retained_pg_bootstrap_custody_v1 as subject

FRESH_SCHEMA = "ctcc.retained_pg.fresh_acceptance_request.v1"
STOP_SCHEMA = "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_request.v1"
SOURCE = {
    "commit": "1" * 40,
    "tree": "2" * 40,
    "archive": "3" * 64,
    "manifest": "4" * 64,
}


def _packet(root, schema=STOP_SCHEMA):
    return {
        "schema": schema,
        "source": SOURCE.copy(),
        "resources": {
            key: str(root / key)
            for key in subject.FreshCanonical17ResourcesV1.__dataclass_fields__
        },
    }


def _offer_bytes(monkeypatch, path, raw):
    def read(actual_path, maximum):
        assert actual_path == path and maximum == 65536
        return raw

    monkeypatch.setattr(subject, "_private_bytes", read)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("ascii")


@pytest.mark.parametrize(
    ("entrypoint", "schema", "other_schema", "origin"),
    [
        (
            "run_fresh_canonical17_acceptance_supervisor_v1",
            FRESH_SCHEMA,
            STOP_SCHEMA,
            subject._Origin.FRESH_FIXTURE,
        ),
        (
            "run_fresh_stopped0055_negative_acceptance_supervisor_v1",
            STOP_SCHEMA,
            FRESH_SCHEMA,
            subject._Origin.FRESH_STOPPED55_NEGATIVE,
        ),
    ],
)
def test_fixed_workers_route_only_their_own_schema(
    tmp_path, monkeypatch, entrypoint, schema, other_schema, origin
):
    path = tmp_path / "request"
    packet = _packet(tmp_path, schema)
    _offer_bytes(monkeypatch, path, _canonical(packet))
    monkeypatch.setattr(subject, "_linux", lambda: None)
    calls = []
    receipt = object()

    def launch(request, resources, source, actual_origin):
        calls.append((request, resources, source, actual_origin))
        return receipt

    monkeypatch.setattr(subject, "_run_fixed_supervisor_v1", launch)
    run = getattr(subject, entrypoint)
    assert run(path) is receipt
    [(request, resources, source, actual_origin)] = calls
    assert actual_origin is origin
    assert request == packet and source == SOURCE
    assert type(resources) is subject.FreshCanonical17ResourcesV1
    assert asdict(resources) == packet["resources"]

    _offer_bytes(monkeypatch, path, _canonical(_packet(tmp_path, other_schema)))
    with pytest.raises(subject.RetainedBootstrapRefused):
        run(path)
    assert len(calls) == 1


@pytest.mark.parametrize(
    ("scope", "key"),
    [
        ("request", "eligibility"),
        ("request", "callback"),
        ("request", "confirmation"),
        ("request", "predecessor"),
        ("resources", "cold_directory"),
        ("resources", "cold_manifest_file"),
        ("resources", "callback"),
        ("source", "source_override"),
    ],
)
def test_fresh_stop_request_rejects_unreviewed_input_fields(
    tmp_path, monkeypatch, scope, key
):
    path = tmp_path / "request"
    packet = _packet(tmp_path)
    target = packet if scope == "request" else packet[scope]
    target[key] = str(tmp_path / "unexpected")
    _offer_bytes(monkeypatch, path, _canonical(packet))
    with pytest.raises(subject.RetainedBootstrapRefused):
        subject._read_fresh_request(path, expected_schema=STOP_SCHEMA)


def test_fresh_stop_schema_requires_canonical_bytes(tmp_path, monkeypatch):
    path = tmp_path / "request"
    packet = _packet(tmp_path)
    exact = _canonical(packet)
    duplicate_schema = b'{"schema":"' + STOP_SCHEMA.encode("ascii") + b'",' + exact[1:]
    for raw in (exact + b"\n", duplicate_schema):
        _offer_bytes(monkeypatch, path, raw)
        with pytest.raises(subject.RetainedBootstrapRefused):
            subject._read_fresh_request(path, expected_schema=STOP_SCHEMA)


def test_fresh_stop_rejects_wrong_source_fields_or_digest_encoding(
    tmp_path, monkeypatch
):
    path = tmp_path / "request"
    packet = _packet(tmp_path)
    for key, bad_digest in (
        ("commit", "f" * 64),
        ("tree", "A" * 40),
        ("archive", "f" * 40),
        ("manifest", False),
    ):
        invalid = packet | {"source": SOURCE | {key: bad_digest}}
        _offer_bytes(monkeypatch, path, _canonical(invalid))
        with pytest.raises(subject.RetainedBootstrapRefused):
            subject._read_fresh_request(path, expected_schema=STOP_SCHEMA)


@pytest.mark.asyncio
async def test_same_shape_unminted_stopped_fixture_refuses_with_missing_resources(
    tmp_path,
):
    files = subject.RetainedBootstrapFilesV1(
        **{
            key: str(tmp_path / key)
            for key in subject.RetainedBootstrapFilesV1.__dataclass_fields__
        }
    )
    forged = subject._StoppedFresh55(
        directory=tmp_path / "cold_directory",
        directory_identity=(1, 2),
        inventory_path=tmp_path / "cold_manifest_file",
        inventory_sha256="a" * 64,
        inventory=((), (), {}, "b" * 64),
        source_after_sha256="c" * 64,
        namespaces={},
    )
    request = {
        "source": SOURCE.copy(),
        "route": {
            "source_manifest_sha256": SOURCE["manifest"],
            "ca_sha256": "a" * 64,
            "cluster_system_identifier_sha256": "b" * 64,
            "host": "127.0.0.1",
            "port": subject.PORT,
            "database": "ctcc_fixture_db",
            "owner": "ctcc_fixture_owner",
            "database_oid": 100,
            "owner_oid": 10,
            "database_head": "0055",
        },
    }
    assert id(forged) not in subject._FRESH_STOPPED55
    with pytest.raises(subject.RetainedBootstrapRefused):
        await subject._execute_stopped55_v1(
            request, files, negative_stop=True, fresh_stopped=forged
        )
    assert list(tmp_path.iterdir()) == []
    assert id(forged) not in subject._FRESH_STOPPED55
