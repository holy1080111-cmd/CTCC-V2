"""Failure-point tests for the stopped Paper TLS worker without venue access."""

import json
from types import SimpleNamespace

import pytest

from scripts import renew_paper58_container_tls_v1 as renewal
from scripts.run_paper58_container_v1 import _SCHEME

_MANIFEST = "b" * 64
_INSTALLATION = "c" * 32


class _Interrupted(Exception):
    pass


class _StoredFiles:
    """Model persisted names and individual atomic renames across restarts."""

    tls = 1
    profile = 2
    tls_stage = 3
    profile_stage = 4

    def __init__(self, old, new, journal, secrets, *, prepared=False):
        self.events = []
        self.interrupt = None
        self.files = {
            self.tls: {
                renewal._PG_HBA: b"approved-hba",
                renewal._STAGE: self.tls_stage,
            },
            self.profile: {**secrets, renewal._STAGE: self.profile_stage},
            self.tls_stage: {},
            self.profile_stage: {},
        }
        for name in renewal._CHANGING:
            fd = self.root_for(name)
            self.files[fd][name] = old[name]
            self.files[self.files[fd][renewal._STAGE]][name] = new[name]
        journal_fd = self.profile_stage if prepared else self.profile
        self.files[journal_fd][renewal._MARKER] = journal

    def entries(self, _stack):
        return {
            fd: self.files[fd].get(renewal._STAGE) for fd in (self.tls, self.profile)
        }

    def root_for(self, name):
        return self.profile if name in renewal._PROFILE_MEMBERS else self.tls

    def read(self, fd, name):
        return self.files[fd][name]

    def active(self, hba):
        assert self.files[self.tls][renewal._PG_HBA] == hba
        return {
            name: self.read(self.root_for(name), name) for name in renewal._CHANGING
        }

    def secrets(self):
        return {name: self.read(self.profile, name) for name in renewal._SECRET_NAMES}

    def listdir(self, fd):
        return list(self.files[fd])

    def replace(self, old, new, *, src_dir_fd, dst_dir_fd):
        self.files[dst_dir_fd][new] = self.files[src_dir_fd].pop(old)
        self.events.append(("replace", new))

    def fsync(self, fd):
        self.events.append(("sync", fd))
        if self.interrupt and self.interrupt(self.events):
            self.interrupt = None
            raise _Interrupted

    def fstat(self, fd):
        return SimpleNamespace(st_dev=1, st_ino=fd)

    def stat(self, name, *, dir_fd, follow_symlinks):
        assert not follow_symlinks
        return self.fstat(self.files[dir_fd][name])

    def rmdir(self, name, *, dir_fd):
        fd = self.files[dir_fd][name]
        assert not self.files.pop(fd)
        del self.files[dir_fd][name]
        self.events.append(("rmdir", dir_fd))

    def unlink(self, name, *, dir_fd):
        del self.files[dir_fd][name]
        self.events.append(("unlink", name))


@pytest.fixture
def materials(monkeypatch):
    monkeypatch.setenv("CTCC_PAPER_PUBLIC_PORT", "18105")
    secrets = {name: ("fixture " + name).encode() for name in renewal._SECRET_NAMES}
    profile = {
        "schema": _SCHEME,
        "source_manifest_sha256": _MANIFEST,
        "port": 18105,
        "secret_files_sha256": {
            name: renewal._sha(raw) for name, raw in secrets.items()
        },
        "database_binding": {
            "system_sha256": "d" * 64,
            "database_oid": 16398,
            "owner_oid": 16399,
            "actor_oid": 16400,
        },
    }
    old, new = (
        {
            renewal._PG_CA: tag + b"-ca",
            renewal._PG_CERT: tag + b"-leaf",
            renewal._PG_KEY: tag + b"-key",
            renewal._CA: tag + b"-ca",
            renewal._PROFILE: renewal.canonical(
                {**profile, "ca_sha256": renewal._sha(tag + b"-ca")}
            )
            + b"\n",
        }
        for tag in (b"old", b"new")
    )
    plan = {
        "schema": renewal._SCHEMA,
        "manifest": _MANIFEST,
        "installation": _INSTALLATION,
        "binding": renewal._binding_sha(profile),
        "old": renewal._pins(old),
        "new": renewal._pins(new),
    }
    return old, new, renewal.canonical(plan) + b"\n", secrets


def _storage(monkeypatch, materials, *, prepared=False):
    store = _StoredFiles(*materials, prepared=prepared)
    monkeypatch.setattr(renewal, "os", store)
    expected = materials[1]

    def verify_pair(material, *, current):
        assert current is True
        assert material == expected

    monkeypatch.setattr(renewal, "_verify_pair", verify_pair)
    return store


def _finish(store):
    return renewal._finish(store, _MANIFEST, _INSTALLATION, b"approved-hba")


@pytest.mark.parametrize("last_sync", [None, 1, 2, 3, 4, 5])
def test_completion_resumes_between_any_replacements(monkeypatch, materials, last_sync):
    store = _storage(monkeypatch, materials, prepared=True)
    old, new, _, secrets = materials
    if last_sync is not None:
        store.interrupt = lambda events: (
            sum(op == "replace" and member != renewal._MARKER for op, member in events)
            == last_sync
        )
        with pytest.raises(_Interrupted):
            _finish(store)
        assert renewal._MARKER in store.files[store.profile]
    result = _finish(store)
    assert result == {
        "status": "PAPER_TLS_RENEWED",
        "previous_ca_sha256": renewal._sha(old[renewal._PG_CA]),
        "ca_sha256": renewal._sha(new[renewal._PG_CA]),
    }
    assert store.events[0] == ("replace", renewal._MARKER)
    assert store.events[1:3] == [
        ("sync", store.profile),
        ("sync", store.profile_stage),
    ]
    assert [name for op, name in store.events if op == "replace"] == [
        renewal._MARKER,
        *renewal._CHANGING,
    ]
    assert store.events[-2:] == [("unlink", renewal._MARKER), ("sync", store.profile)]
    assert store.active(b"approved-hba") == new
    assert store.secrets() == secrets


@pytest.mark.parametrize("stages_removed", [1, 2])
def test_resume_keeps_marker_through_late_cleanup(
    monkeypatch, materials, stages_removed
):
    store = _storage(monkeypatch, materials)
    store.interrupt = lambda events: (
        sum(op == "rmdir" for op, _ in events) == stages_removed
    )
    with pytest.raises(_Interrupted):
        _finish(store)
    assert renewal._MARKER in store.files[store.profile]
    assert store.active(b"approved-hba") == materials[1]
    assert _finish(store)["status"] == "PAPER_TLS_RENEWED"
    assert set(store.listdir(store.profile)) == renewal._PROFILE_MEMBERS
    assert set(store.listdir(store.tls)) == renewal._POSTGRES_MEMBERS


@pytest.mark.parametrize(
    "invalid", ["active", "staged", "foreign", "secret", "incomplete"]
)
def test_unknown_state_never_promotes_files(monkeypatch, materials, invalid):
    store = _storage(monkeypatch, materials)
    if invalid == "active":
        store.files[store.tls][renewal._PG_CA] = b"unknown"
    elif invalid == "staged":
        store.files[store.tls_stage][renewal._PG_CA] = b"unknown"
    elif invalid == "foreign":
        value = json.loads(store.files[store.profile][renewal._MARKER])
        value["installation"] = "f" * 32
        store.files[store.profile][renewal._MARKER] = renewal.canonical(value) + b"\n"
    elif invalid == "secret":
        store.files[store.profile][renewal._SECRET_NAMES[0]] = b"changed"
    else:
        store.files[store.profile].pop(renewal._MARKER)
    with pytest.raises(ValueError, match="container_paper_admission_failed"):
        _finish(store)
    assert not store.events


def test_cli_redacts_private_failures(monkeypatch, capsys):
    def raised(*_args):
        raise RuntimeError("fixture secret data")

    monkeypatch.setattr(renewal, "_rotate", raised)
    assert renewal.main(["resume", _MANIFEST, _INSTALLATION]) == 1
    captured = capsys.readouterr()
    assert json.loads(captured.out) == {"status": "PAPER_TLS_RENEWAL_REFUSED"}
    assert captured.err == ""
