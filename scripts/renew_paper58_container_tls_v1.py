"""Rotate the CA and server certificate for a stopped Docker Paper profile."""

from __future__ import annotations

import json
import os
import re
import socket
import ssl
import stat
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from app.domain.source_primitives import canonical
from scripts.evidence_json import read_evidence_json
from scripts.paper58_container_provision_files_v1 import _write_member
from scripts.run_paper58_container_v1 import (
    _CA,
    _PROFILE,
    _PROFILE_MEMBERS,
    _SECRET_NAMES,
    _directory,
    _file_state,
    _identity,
    _need,
    _profile,
    _read_regular,
    _sha,
    _valid_digest,
    _verify_source,
)

_STAGE = ".paper58-tls-next"
_MARKER = ".paper58-tls-renewal.json"
_SCHEMA = "ctcc.paper58.tls_renewal.v1"
_PG_CA = "ca.pem"
_PG_CERT = "server.pem"
_PG_KEY = "server.key"
_PG_HBA = "pg_hba.conf"
_POSTGRES_MEMBERS = {_PG_CA, _PG_CERT, _PG_KEY, _PG_HBA}
_CHANGING = (_PG_CA, _PG_CERT, _PG_KEY, _CA, _PROFILE)
_PROFILE_CHANGING = {_CA, _PROFILE}
_IDENTIFIER = re.compile(r"[0-9a-f]{32}\Z", re.ASCII)
_TMPFS = Path("/tmp")


def _attributes(info):
    return info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)


def _read_owned(fd, name, uid, gid, modes, maximum=4096):
    before = os.stat(name, dir_fd=fd, follow_symlinks=False)
    _need(_attributes(before)[:2] == (uid, gid))
    _need(stat.S_IMODE(before.st_mode) in modes)
    raw = _read_regular(fd, name, maximum, private=False)
    _need(
        _file_state(os.stat(name, dir_fd=fd, follow_symlinks=False))
        == _file_state(before)
    )
    return raw


def _scratch():
    return tempfile.TemporaryDirectory(prefix="paper58-tls-renew-", dir=_TMPFS)


def _verify_pair(material, *, current):
    from scripts.paper58_container_provision_worker_v1 import _openssl

    with _scratch() as directory:
        root = Path(directory)
        for name in (_PG_CA, _PG_CERT, _PG_KEY):
            path = root / name
            fd = os.open(
                path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            with os.fdopen(fd, "wb") as stream:
                _need(stream.write(material[name]) == len(material[name]))
        _openssl(
            "verify",
            *(() if current else ("-no_check_time",)),
            "-no-CApath",
            "-no-CAstore",
            "-CAfile",
            str(root / _PG_CA),
            "-purpose",
            "sslserver",
            "-verify_hostname",
            "postgres",
            str(root / _PG_CERT),
        )
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(root / _PG_CERT, root / _PG_KEY, password=lambda: b"")


def _profile_binding(material, secrets, manifest):
    _need(material[_CA] == material[_PG_CA])
    profile = _profile({**secrets, _PROFILE: material[_PROFILE], _CA: material[_CA]})
    _need(profile["source_manifest_sha256"] == manifest)
    return profile, _binding_sha(profile)


def _binding_sha(profile):
    return _sha(
        canonical(
            {name: value for name, value in profile.items() if name != "ca_sha256"}
        )
    )


def _pins(material):
    return {name: _sha(material[name]) for name in _CHANGING}


def _read_plan(raw, manifest, installation):
    value = read_evidence_json(raw)
    _need(
        type(value) is dict
        and set(value)
        == {"schema", "manifest", "installation", "binding", "old", "new"}
        and value["schema"] == _SCHEMA
        and value["manifest"] == manifest
        and value["installation"] == installation
        and _valid_digest(value["binding"])
        and raw == canonical(value) + b"\n"
    )
    for generation in (value["old"], value["new"]):
        _need(
            type(generation) is dict
            and set(generation) == set(_CHANGING)
            and all(_valid_digest(digest) for digest in generation.values())
            and generation[_PG_CA] == generation[_CA]
        )
    _need(all(value["old"][name] != value["new"][name] for name in _CHANGING))
    return value


def _next_file(name, active, staged, plan):
    digest = _sha(active)
    if digest == plan["new"][name]:
        _need(staged is None)
        return active
    _need(
        digest == plan["old"][name]
        and staged is not None
        and _sha(staged) == plan["new"][name]
    )
    return staged


@contextmanager
def _staged(fd):
    try:
        child = os.open(_STAGE, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
    except FileNotFoundError:
        yield None
        return
    try:
        info = os.fstat(child)
        _need(
            _attributes(info) == (0, 0, 0o700)
            and info.st_dev == os.fstat(fd).st_dev
            and _identity(info)
            == _identity(os.stat(_STAGE, dir_fd=fd, follow_symlinks=False))
        )
        yield child
    finally:
        os.close(child)


class _Volumes:
    def __init__(self, tls, profile, uid, gid, postgres_id):
        self.tls = tls
        self.profile = profile
        self.uid = uid
        self.gid = gid
        self.postgres_id = postgres_id

    def entries(self, stack):
        roots = {
            self.tls: _POSTGRES_MEMBERS,
            self.profile: _PROFILE_MEMBERS | {_MARKER},
        }
        stages = {fd: stack.enter_context(_staged(fd)) for fd in roots}
        for fd, base in roots.items():
            extras = {_STAGE} if stages[fd] is not None else set()
            required = base - {_MARKER}
            names = set(os.listdir(fd))
            _need(required <= names <= base | extras and extras <= names)
        allowed = (
            (self.tls, _POSTGRES_MEMBERS - {_PG_HBA}),
            (self.profile, _PROFILE_CHANGING | {_MARKER}),
        )
        for fd, base in allowed:
            stage = stages[fd]
            if stage is not None:
                _need(set(os.listdir(stage)) <= base)
        return stages

    def root_for(self, name):
        return self.profile if name in _PROFILE_MEMBERS else self.tls

    def read(self, fd, name):
        if name in _PROFILE_MEMBERS:
            return _read_owned(
                fd,
                name,
                self.uid,
                self.gid,
                (0o600,) if name in _PROFILE_CHANGING else (0o400, 0o600),
                64 * 1024 if name == _CA else 4096,
            )
        if name == _MARKER:
            return _read_owned(fd, name, 0, 0, (0o600,))
        if name == _PG_KEY:
            return _read_owned(
                fd, name, self.postgres_id, self.postgres_id, (0o600,), 64 * 1024
            )
        return _read_owned(fd, name, 0, 0, (0o444,), 64 * 1024)

    def write(self, fd, name, raw):
        from scripts.paper58_container_provision_worker_v1 import _write_tls_file

        if name in _PROFILE_MEMBERS:
            _write_member(fd, name, raw, self.uid, self.gid)
        else:
            owner = self.postgres_id if name == _PG_KEY else 0
            mode = 0o600 if name in {_PG_KEY, _MARKER} else 0o444
            _write_tls_file(fd, name, raw, owner=owner, mode=mode)
        _need(self.read(fd, name) == raw)

    def active(self, hba):
        _need(self.read(self.tls, _PG_HBA) == hba)
        return {name: self.read(self.root_for(name), name) for name in _CHANGING}

    def secrets(self):
        return {name: self.read(self.profile, name) for name in _SECRET_NAMES}


def _prepare(volumes, manifest, installation, hba):
    from scripts.paper58_container_provision_worker_v1 import _new_tls_material

    _need(
        set(os.listdir(volumes.tls)) == _POSTGRES_MEMBERS
        and set(os.listdir(volumes.profile)) == _PROFILE_MEMBERS
    )
    active = volumes.active(hba)
    secrets = volumes.secrets()
    profile, binding = _profile_binding(active, secrets, manifest)
    _verify_pair(active, current=False)
    with _scratch() as directory:
        candidate = _new_tls_material(Path(directory))
    candidate[_CA] = candidate[_PG_CA]
    candidate[_PROFILE] = (
        canonical({**profile, "ca_sha256": _sha(candidate[_CA])}) + b"\n"
    )
    _need(_profile_binding(candidate, secrets, manifest)[1] == binding)
    _verify_pair(candidate, current=True)
    plan = {
        "schema": _SCHEMA,
        "manifest": manifest,
        "installation": installation,
        "binding": binding,
        "old": _pins(active),
        "new": _pins(candidate),
    }
    journal = canonical(plan) + b"\n"
    _read_plan(journal, manifest, installation)
    # Create the profile stage first so every interruption during preparation
    # is visible to the Paper admission check before any active file changes.
    for root in (volumes.profile, volumes.tls):
        os.mkdir(_STAGE, 0o700, dir_fd=root)
        os.fsync(root)
    with ExitStack() as stack:
        stages = volumes.entries(stack)
        for name in _CHANGING:
            volumes.write(stages[volumes.root_for(name)], name, candidate[name])
        for stage in stages.values():
            os.fsync(stage)
        volumes.write(stages[volumes.profile], _MARKER, journal)
        os.fsync(stages[volumes.profile])


def _promote(volumes, root, stage, name, active, staged, candidate):
    _need(volumes.read(root, name) == active)
    if staged is not None:
        _need(volumes.read(stage, name) == staged)
        os.replace(name, name, src_dir_fd=stage, dst_dir_fd=root)
        os.fsync(root)
        os.fsync(stage)
    _need(volumes.read(root, name) == candidate)


def _finish(volumes, manifest, installation, hba):
    with ExitStack() as stack:
        stages = volumes.entries(stack)
        profile_stage = stages[volumes.profile]
        marked = _MARKER in os.listdir(volumes.profile)
        prepared = profile_stage is not None and _MARKER in os.listdir(profile_stage)
        _need(marked != prepared)
        journal_fd = volumes.profile if marked else profile_stage
        raw = volumes.read(journal_fd, _MARKER)
        plan = _read_plan(raw, manifest, installation)
        active = volumes.active(hba)
        secrets = volumes.secrets()
        staged = {}
        for name in _CHANGING:
            stage = stages[volumes.root_for(name)]
            if stage is not None and name in os.listdir(stage):
                staged[name] = volumes.read(stage, name)
        candidate = {
            name: _next_file(name, active[name], staged.get(name), plan)
            for name in _CHANGING
        }
        _need(_profile_binding(candidate, secrets, manifest)[1] == plan["binding"])
        _verify_pair(candidate, current=True)
        # After both CA copies are replaced the previous certificate need not
        # exist. The active profile must still match its journal generation
        # and preserve every field already validated in the replacement.
        active_profile = read_evidence_json(active[_PROFILE])
        generation = "old" if _sha(active[_PROFILE]) == plan["old"][_PROFILE] else "new"
        _need(
            type(active_profile) is dict
            and active_profile.get("ca_sha256") == plan[generation][_PG_CA]
            and _binding_sha(active_profile) == plan["binding"]
        )
        if prepared:
            _need(_pins(active) == plan["old"])
            _need(volumes.read(profile_stage, _MARKER) == raw)
            _need(_MARKER not in os.listdir(volumes.profile))
            os.replace(
                _MARKER, _MARKER, src_dir_fd=profile_stage, dst_dir_fd=volumes.profile
            )
            os.fsync(volumes.profile)
            os.fsync(profile_stage)
        else:
            os.fsync(volumes.profile)
        _need(volumes.read(volumes.profile, _MARKER) == raw)
        for name in _CHANGING:
            root = volumes.root_for(name)
            _promote(
                volumes,
                root,
                stages[root],
                name,
                active[name],
                staged.get(name),
                candidate[name],
            )
        completed = volumes.active(hba)
        _need(_pins(completed) == plan["new"])
        _need(
            _profile_binding(completed, volumes.secrets(), manifest)[1]
            == plan["binding"]
        )
        _verify_pair(completed, current=True)
        for root, stage in stages.items():
            if stage is not None:
                _need(
                    not os.listdir(stage)
                    and _identity(os.fstat(stage))
                    == _identity(os.stat(_STAGE, dir_fd=root, follow_symlinks=False))
                )
                os.rmdir(_STAGE, dir_fd=root)
                os.fsync(root)
        _need(set(os.listdir(volumes.tls)) == _POSTGRES_MEMBERS)
        _need(set(os.listdir(volumes.profile)) == _PROFILE_MEMBERS | {_MARKER})
        _need(volumes.read(volumes.profile, _MARKER) == raw)
        os.unlink(_MARKER, dir_fd=volumes.profile)
        os.fsync(volumes.profile)
    return {
        "status": "PAPER_TLS_RENEWED",
        "previous_ca_sha256": plan["old"][_PG_CA],
        "ca_sha256": plan["new"][_PG_CA],
    }


def _rotate(mode, manifest, installation):
    import fcntl
    import pwd

    from scripts.paper58_container_provision_worker_v1 import (
        _HBA,
        _POSTGRES_ID,
        PROFILE_VOLUME,
        TLS_VOLUME,
        _require_mount,
    )

    _need((os.geteuid(), os.getegid()) == (0, 0))
    _need({name for _, name in socket.if_nameindex()} == {"lo"})
    _verify_source(manifest)
    _need(
        Path(__file__).resolve(strict=True)
        == Path.cwd().resolve(strict=True) / "scripts/renew_paper58_container_tls_v1.py"
    )
    for path in (TLS_VOLUME, PROFILE_VOLUME, _TMPFS):
        _require_mount(path, read_only=False)
    with open("/proc/self/mountinfo", "rb") as mountinfo:
        scratch_mount = [
            (fields[2].split()[0], field_options)
            for line in mountinfo
            if (fields := line.partition(b" - "))[0].split()[4:5] == [b"/tmp"]
            and (field_options := set(fields[0].split()[5].split(b",")))
        ]
    _need(
        len(scratch_mount) == 1
        and scratch_mount[0][0] == b"tmpfs"
        and {b"nodev", b"nosuid", b"noexec"} <= scratch_mount[0][1]
        and _TMPFS.resolve(strict=True) == _TMPFS
        and _attributes(_TMPFS.stat()) == (0, 0, 0o700)
    )
    user = pwd.getpwnam("ctcc")
    _need(user.pw_uid > 0 and user.pw_gid > 0)
    with _directory(TLS_VOLUME) as tls, _directory(PROFILE_VOLUME) as profile:
        _need(_identity(os.fstat(tls)) != _identity(os.fstat(profile)))
        for fd in (tls, profile):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _need(_attributes(os.fstat(tls)) == (0, 0, 0o755))
        profile_owner = _attributes(os.fstat(profile))
        _need(
            profile_owner[:2] == (user.pw_uid, user.pw_gid)
            and profile_owner[2] in (0o500, 0o700)
        )
        volumes = _Volumes(tls, profile, user.pw_uid, user.pw_gid, _POSTGRES_ID)
        if mode == "renew":
            _prepare(volumes, manifest, installation, _HBA)
        return _finish(volumes, manifest, installation, _HBA)


def main(argv=None):
    try:
        mode, manifest, installation = sys.argv[1:] if argv is None else argv
        _need(
            mode in {"renew", "resume"}
            and _valid_digest(manifest)
            and _IDENTIFIER.fullmatch(installation) is not None
        )
        result = _rotate(mode, manifest, installation)
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 -- Never log private input.
        print('{"status":"PAPER_TLS_RENEWAL_REFUSED"}')
        return 1
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
