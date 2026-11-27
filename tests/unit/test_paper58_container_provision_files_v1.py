"""Pure Linux Paper profile mechanics using offline synthetic credentials."""

import hashlib
import os
import stat
import sys
from pathlib import Path

import certifi
import pytest

from app.core.owned_paper58_runtime_v1 import Paper58DatabaseBinding
from scripts import paper58_container_provision_files_v1 as provision
from scripts import run_paper58_container_v1 as launcher


@pytest.fixture
def inputs():
    # Extract exactly one locked public CA, which is enough to test parsing.
    # This fixture makes no database or TLS connection.
    begin = b"-----BEGIN CERTIFICATE-----"
    end = b"-----END CERTIFICATE-----"
    ca = begin + Path(certifi.where()).read_bytes().split(begin, 1)[1].split(end, 1)[0]
    return {
        "source_manifest_sha256": "a" * 64,
        "port": 18058,
        "ca_pem": ca + end + b"\n",
        "database_binding": Paper58DatabaseBinding("b" * 64, 16400, 16401, 16402),
        "api_token": "T" * 64,
        "owner_database_url": "postgresql+asyncpg://paper_owner:fixture-owner@pg.invalid:5432/paper",
        "actor_database_url": "postgresql+asyncpg://paper_actor:fixture-actor@pg.invalid:5432/paper",
    }


def test_profile_roundtrips_through_the_launcher(inputs, monkeypatch):
    plan = provision.build_paper58_container_profile_v1(**inputs)
    stored = provision._contents(plan)
    monkeypatch.setenv("CTCC_PAPER_PUBLIC_PORT", "18058")
    readback = launcher._profile(stored)
    assert readback["source_manifest_sha256"] == inputs["source_manifest_sha256"]
    assert readback["database_binding"]["actor_oid"] == 16402
    assert stored["pg-ca.pem"] == inputs["ca_pem"]
    for name in ("api_token", "owner_database_url", "actor_database_url"):
        assert inputs[name] not in repr(plan)
        assert inputs[name].encode("ascii") not in stored["paper-profile.json"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_manifest_sha256", "A" * 64),
        ("port", True),
        ("port", 1023),
        ("api_token", "T" * 64 + "\n"),
        (
            "ca_pem",
            b"-----BEGIN CERTIFICATE REQUEST-----\nQUJD\n-----END CERTIFICATE REQUEST-----\n",
        ),
        ("database_binding", {"system_sha256": "b" * 64}),
        ("actor_database_url", "postgresql+asyncpg://actor:actor@pg.other:5432/paper"),
        ("actor_database_url", "postgresql+asyncpg://actor:actor@pg.invalid/paper"),
        ("actor_database_url", "postgresql+asyncpg://actor@pg.invalid:5432/paper"),
        (
            "actor_database_url",
            "postgresql+asyncpg://actor:fixture-owner@pg.invalid:5432/paper",
        ),
    ],
)
def test_profile_rejects_invalid_private_input_without_echoing_it(inputs, field, value):
    inputs[field] = value
    with pytest.raises(provision.Paper58ContainerProfileRefused) as exc:
        provision.build_paper58_container_profile_v1(**inputs)
    assert str(exc.value) == "paper58_container_profile_invalid"


def _target_ids():
    if os.geteuid() == 0:
        return 65534, 65534
    return os.geteuid(), os.getegid()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux volume custody contract")
def test_linux_profile_ready_once_with_exact_owners_and_no_clobber(tmp_path, inputs):
    directory = tmp_path / "new-volume"
    directory.mkdir(mode=0o755)
    plan = provision.build_paper58_container_profile_v1(**inputs)
    uid, gid = _target_ids()
    published = provision.publish_paper58_container_profile_v1(
        directory, plan, uid=uid, gid=gid
    )
    assert {child.name for child in directory.iterdir()} == launcher._PROFILE_MEMBERS
    assert (
        published
        == hashlib.sha256((directory / "paper-profile.json").read_bytes()).hexdigest()
    )
    original = {path: path.read_bytes() for path in directory.iterdir()}
    info = directory.stat()
    assert (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (uid, gid, 0o700)
    for child in original:
        info = child.stat()
        assert (
            info.st_uid,
            info.st_gid,
            stat.S_IMODE(info.st_mode),
            info.st_nlink,
        ) == (uid, gid, 0o600, 1)
    with pytest.raises(provision.Paper58ContainerProfileRefused):
        provision.publish_paper58_container_profile_v1(
            directory, plan, uid=uid, gid=gid
        )
    assert {path: path.read_bytes() for path in directory.iterdir()} == original


@pytest.mark.skipif(sys.platform != "linux", reason="Linux volume custody contract")
def test_linux_partial_publication_retains_claim_and_refuses_reuse(
    tmp_path, inputs, monkeypatch
):
    directory = tmp_path / "partial-volume"
    directory.mkdir(mode=0o700)
    plan = provision.build_paper58_container_profile_v1(**inputs)
    uid, gid = _target_ids()
    write = provision._write_member

    def interrupt(fd, name, contents, member_uid, member_gid):
        if name == provision._CA:
            raise OSError("synthetic write refusal")
        return write(fd, name, contents, member_uid, member_gid)

    with monkeypatch.context() as patch:
        patch.setattr(provision, "_write_member", interrupt)
        with pytest.raises(provision.Paper58ContainerProfileRefused) as exc:
            provision.publish_paper58_container_profile_v1(
                directory, plan, uid=uid, gid=gid
            )
    assert str(exc.value) == "paper58_container_profile_publication_refused"
    original = {path: path.read_bytes() for path in directory.iterdir()}
    assert {path.name for path in original} == {
        *provision._SECRET_NAMES,
        provision._LOCK,
    }
    with pytest.raises(provision.Paper58ContainerProfileRefused):
        provision.publish_paper58_container_profile_v1(
            directory, plan, uid=uid, gid=gid
        )
    assert {path: path.read_bytes() for path in directory.iterdir()} == original
